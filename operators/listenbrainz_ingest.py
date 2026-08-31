"""ListenBrainz public dump ingest: discovery, Bronze download, Silver Parquet.

Only the daily *incremental* listens dumps are used. The one full export on the
server is the 191GB spark variant, and the ~30 incrementals the server keeps
already cover ~135M listens, so the full export is never downloaded.
"""

import hashlib
import re
import shutil
import tarfile
from pathlib import Path

import duckdb
import requests
import zstandard

DUMP_BASE_URL = (
    "https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/"
)

# listenbrainz-dump-<id>-<yyyymmdd>-<hhmmss>-incremental
_DUMP_DIR_RE = re.compile(
    r'href="(listenbrainz-dump-(\d+)-\d{8}-\d{6}-incremental)/"'
)


def parse_dump_listing(listing_html):
    """(dump_id, directory_name) for every incremental dump in an nginx index,
    oldest id first."""
    found = [
        (int(dump_id), directory)
        for directory, dump_id in _DUMP_DIR_RE.findall(listing_html)
    ]
    return sorted(found)


def pending_dump_ids(available, ingested_ids):
    """The subset of `available` not yet ingested, oldest first.

    Diffs against the ingested set rather than tracking a high-water mark: dump
    ids on the server are not contiguous (2614 and 2629 are both absent from
    the live listing), so "last ingested + 1" would stall on a gap forever.
    """
    ingested = set(ingested_ids)
    return sorted(
        (dump_id, directory)
        for dump_id, directory in available
        if dump_id not in ingested
    )


# Top-level columns are pinned explicitly and track_metadata is read as JSON.
# read_json_auto samples rows to infer a struct and then aborts on the first
# record carrying a key it didn't sample -- on real dump 2638 that's
# "brainzplayer_metadata" at line 323,799. Typing track_metadata as JSON and
# plucking with ->> makes the reader immune to arbitrary additional_info keys.
_BRONZE_COLUMNS = (
    "{'user_id': 'BIGINT', 'user_name': 'VARCHAR', 'timestamp': 'BIGINT', "
    "'recording_msid': 'VARCHAR', 'track_metadata': 'JSON'}"
)


def bronze_to_silver(listens_paths, out_path, memory_limit="4GB", temp_directory=None):
    """Convert Bronze .listens files into one Silver Parquet file.

    Returns the number of rows written. No dedup is performed: measurement of
    dump 2638 found 0 true duplicates on (user_id, listened_at,
    recording_msid), so Bronze lines and Silver rows must match exactly and any
    discrepancy is a real bug rather than expected shrinkage.

    listened_at is written as a timezone-NAIVE UTC timestamp, matching
    spotify_songs.played_at_utc. The personal Spotify side converts to
    America/Chicago for its own dashboards; letting that leak in here would sit
    personal listens 5-6 hours away from every ListenBrainz row.
    """
    sources = "[" + ", ".join(f"'{_as_sql_path(p)}'" for p in listens_paths) + "]"

    con = duckdb.connect()
    try:
        con.execute("SET enable_progress_bar=false")
        con.execute(f"SET memory_limit='{memory_limit}'")
        if temp_directory:
            con.execute(f"SET temp_directory='{_as_sql_path(temp_directory)}'")
        con.execute(
            f"""
            COPY (
                SELECT
                    -- AT TIME ZONE 'UTC' converts the TIMESTAMPTZ that
                    -- to_timestamp returns into a NAIVE UTC timestamp, matching
                    -- spotify_songs.played_at_utc. Leaving it TIMESTAMPTZ makes
                    -- the later UNION with the naive personal timestamps
                    -- reinterpret those as local time, shifting every personal
                    -- listen by the session's UTC offset -- 0h under UTC, 5h
                    -- under America/Chicago. Correct-looking in the container,
                    -- wrong anywhere else.
                    to_timestamp("timestamp") AT TIME ZONE 'UTC'         AS listened_at,
                    user_name                                            AS user_id,
                    "user_id"                                            AS lb_user_id,
                    recording_msid,
                    track_metadata ->> '$.artist_name'                   AS artist_name,
                    track_metadata ->> '$.track_name'                    AS track_name,
                    track_metadata ->> '$.release_name'                  AS release_name,
                    TRY_CAST(track_metadata ->> '$.additional_info.duration_ms' AS BIGINT)
                                                                         AS duration_ms,
                    track_metadata ->> '$.additional_info.spotify_id'    AS spotify_id,
                    'listenbrainz'                                       AS source
                FROM read_json(
                    {sources},
                    format='newline_delimited',
                    maximum_object_size=20000000,
                    columns={_BRONZE_COLUMNS}
                )
            ) TO '{_as_sql_path(out_path)}' (FORMAT parquet, COMPRESSION zstd)
            """
        )
        return con.execute(
            f"SELECT count(*) FROM read_parquet('{_as_sql_path(out_path)}')"
        ).fetchone()[0]
    finally:
        con.close()


def listens_tarball_name(dump_directory):
    """Filename of the listens tarball inside `dump_directory`.

    Each dump directory holds a listens dump and a spark dump; only the listens
    one is used (the spark incremental is ~221M and its full export is 191G).
    The name is derivable, so this costs no extra request.
    """
    return (
        dump_directory.replace("listenbrainz-dump-", "listenbrainz-listens-dump-", 1)
        + ".tar.zst"
    )


def list_available_dumps(base_url=DUMP_BASE_URL, session=None):
    """(dump_id, directory) for every incremental dump the server currently
    offers. The server keeps a rolling ~30-day window."""
    session = session or requests
    response = session.get(base_url, timeout=60)
    response.raise_for_status()
    return parse_dump_listing(response.text)


def download_dump(dump_directory, dest_dir, base_url=DUMP_BASE_URL, session=None):
    """Download `dump_directory`'s listens tarball into `dest_dir` and verify
    it against the server's published .sha256. Returns the local path.

    Idempotent: an existing file that already passes the checksum is left
    alone, so re-running a task doesn't re-fetch 212MiB. An existing file that
    fails the checksum is re-downloaded -- that's the interrupted-download case.
    """
    session = session or requests
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)

    name = listens_tarball_name(dump_directory)
    dump_url = f"{base_url.rstrip('/')}/{dump_directory}/{name}"
    local_path = dest_dir / name

    checksum_response = session.get(dump_url + ".sha256", timeout=60)
    checksum_response.raise_for_status()
    expected = checksum_response.text

    if local_path.exists():
        try:
            verify_sha256(local_path, expected)
            return local_path
        except ValueError:
            pass  # corrupt or partial from an interrupted run -- refetch

    with session.get(dump_url, stream=True, timeout=600) as response:
        response.raise_for_status()
        with open(local_path, "wb") as out:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    out.write(chunk)

    verify_sha256(local_path, expected)
    return local_path


def extract_listens(tarball_path, dest_dir):
    """Extract the `.listens` members of a Bronze tarball into `dest_dir`.

    Returns the extracted paths, sorted. Everything else in the tarball
    (SCHEMA_SEQUENCE, START/END_TIMESTAMP, COPYING) is skipped.

    Members are written under a flattened `<year>-<month>.listens` name rather
    than their archive path: the basename alone collides across years
    (2025/8.listens vs 2026/8.listens), and honouring the archive path would
    mean trusting third-party member names.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    extracted = []

    with open(tarball_path, "rb") as raw:
        with zstandard.ZstdDecompressor().stream_reader(raw) as stream:
            with tarfile.open(fileobj=stream, mode="r|") as tar:
                for member in tar:
                    if not (member.isfile() and member.name.endswith(".listens")):
                        continue

                    parts = Path(member.name).parts
                    if ".." in parts or Path(member.name).is_absolute():
                        raise ValueError(f"unsafe path in tarball: {member.name}")

                    # .../listens/<year>/<month>.listens -> "<year>-<month>.listens"
                    out_name = (
                        f"{parts[-2]}-{parts[-1]}" if len(parts) >= 2 else parts[-1]
                    )
                    out_path = dest_dir / _safe_filename(out_name)

                    source = tar.extractfile(member)
                    if source is None:
                        continue
                    with open(out_path, "wb") as out:
                        while True:
                            chunk = source.read(1024 * 1024)
                            if not chunk:
                                break
                            out.write(chunk)
                    extracted.append(out_path)

    return sorted(extracted)


def _safe_filename(name):
    """Reduce a tarball-derived name to characters that are safe both on disk
    and inside a single-quoted DuckDB SQL literal.

    bronze_to_silver interpolates these paths into a COPY statement, so a
    member named `8'.listens` would otherwise terminate the literal.
    """
    return re.sub(r"[^A-Za-z0-9_.-]", "_", name)


def verify_sha256(path, expected):
    """Raise ValueError unless `path` hashes to `expected`.

    `expected` may be a bare hex digest or the whole published `.sha256` line,
    which is "<hex>  <filename>".

    An empty or whitespace-only body is treated as a checksum FAILURE, not as
    a crash: a mirror can answer 200 with nothing in it, and `.split()[0]`
    would raise IndexError, which download_dump's `except ValueError` resume
    path does not catch. The dump would then fail with a misleading traceback
    instead of being refetched as corrupt.
    """
    parts = (expected or "").split()
    if not parts:
        raise ValueError(f"empty sha256 body for {path}")
    expected_hex = parts[0].strip().lower()

    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    actual = digest.hexdigest()

    if actual != expected_hex:
        raise ValueError(
            f"checksum mismatch for {path}: expected {expected_hex}, got {actual}"
        )


def _as_sql_path(path):
    """DuckDB takes forward slashes on every platform; Windows paths don't."""
    return str(path).replace("\\", "/")


def count_lines(path):
    """Line count of a Bronze .listens file, for reconciliation."""
    with open(path, "rb") as f:
        return sum(1 for _ in f)


def ingest_dump(
    dump_id,
    dump_directory,
    bronze_dir,
    silver_dir,
    work_dir,
    base_url=DUMP_BASE_URL,
    session=None,
    memory_limit="4GB",
    temp_directory=None,
):
    """Download, extract and convert one dump. Returns ingest statistics.

    The extracted JSONL is deleted afterwards but the tarball is kept: the
    tarball IS Bronze, and the JSONL is ~11x its size (2.29GiB per real dump,
    so ~69GiB across a 30-dump backfill) and is reproducible from it in ~8s.

    Raises ValueError if Bronze lines and Silver rows disagree. No dedup
    happens anywhere in this path, so they must match exactly; a mismatch means
    rows were dropped or duplicated and the run should fail loudly rather than
    quietly land short data.
    """
    silver_dir = Path(silver_dir)
    silver_dir.mkdir(parents=True, exist_ok=True)
    dump_work_dir = Path(work_dir) / str(dump_id)

    tarball = download_dump(
        dump_directory, bronze_dir, base_url=base_url, session=session
    )
    try:
        members = extract_listens(tarball, dump_work_dir)
        if not members:
            raise ValueError(f"dump {dump_id} contains no .listens members")

        bronze_lines = sum(count_lines(m) for m in members)

        silver_path = silver_dir / f"listens-{dump_id}.parquet"
        rows = bronze_to_silver(
            members,
            silver_path,
            memory_limit=memory_limit,
            temp_directory=temp_directory,
        )

        if rows != bronze_lines:
            silver_path.unlink(missing_ok=True)
            raise ValueError(
                f"dump {dump_id} failed reconciliation: {bronze_lines} Bronze "
                f"lines but {rows} Silver rows"
            )

        return {
            "dump_id": dump_id,
            "bronze_lines": bronze_lines,
            "rows": rows,
            "silver_path": str(silver_path),
            "bronze_path": str(tarball),
        }
    finally:
        shutil.rmtree(dump_work_dir, ignore_errors=True)
