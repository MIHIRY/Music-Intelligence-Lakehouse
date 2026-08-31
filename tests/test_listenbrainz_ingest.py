"""Unit tests for operators/listenbrainz_ingest.py -- dump discovery, Bronze
download, and the Bronze -> Silver conversion.

Fixture shapes throughout mirror what was measured in real dump 2638
(2026-08-23 00:00:03Z -> 2026-08-24 00:00:03Z, 4,493,191 rows).
"""
import hashlib

import pytest

from listenbrainz_ingest import (
    bronze_to_silver,
    download_dump,
    extract_listens,
    ingest_dump,
    listens_tarball_name,
    parse_dump_listing,
    pending_dump_ids,
    verify_sha256,
)

duckdb = pytest.importorskip("duckdb")
zstandard = pytest.importorskip("zstandard")


# Trimmed from the real nginx index at
# data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental/ (2026-08-24).
# 2614 and 2629 are genuinely absent from the server -- dump ids are not
# contiguous, which is why resolution diffs a set instead of incrementing.
LISTING = """<html><head><title>Index of /pub/musicbrainz/listenbrainz/incremental/</title></head>
<body><h1>Index of /pub/musicbrainz/listenbrainz/incremental/</h1><hr><pre><a href="../">../</a>
<a href="listenbrainz-dump-2612-20260731-000003-incremental/">listenbrainz-dump-2612-20260731-000003-incremental</a>  31-Jul-2026 00:05  -
<a href="listenbrainz-dump-2613-20260801-000002-incremental/">listenbrainz-dump-2613-20260801-000002-incremental</a>  01-Aug-2026 00:05  -
<a href="listenbrainz-dump-2615-20260802-000003-incremental/">listenbrainz-dump-2615-20260802-000003-incremental</a>  02-Aug-2026 00:05  -
</pre><hr></body></html>"""


def _make_tarball(dest_dir, members, name="dump.tar.zst"):
    """Build a real .tar.zst so extraction is exercised end to end."""
    import io
    import tarfile

    dest_dir.mkdir(parents=True, exist_ok=True)
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        for member_name, body in members.items():
            data = body.encode()
            info = tarfile.TarInfo(member_name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    path = dest_dir / name
    path.write_bytes(zstandard.ZstdCompressor().compress(raw.getvalue()))
    return path


class _FakeResponse:
    def __init__(self, body):
        self._body = body if isinstance(body, bytes) else body.encode()
        self.status_code = 200

    @property
    def text(self):
        return self._body.decode()

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size=1):
        yield self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _FakeSession:
    """Stands in for the network boundary only. Everything it serves is real
    bytes run through the real checksum, extraction and parsing code."""

    def __init__(self, files):
        self.files = files
        self.requested = []

    def get(self, url, stream=False, timeout=None):
        self.requested.append(url)
        return _FakeResponse(self.files[url.rsplit("/", 1)[-1]])


class TestParseDumpListing:
    def test_returns_id_and_directory_for_each_dump(self):
        assert parse_dump_listing(LISTING) == [
            (2612, "listenbrainz-dump-2612-20260731-000003-incremental"),
            (2613, "listenbrainz-dump-2613-20260801-000002-incremental"),
            (2615, "listenbrainz-dump-2615-20260802-000003-incremental"),
        ]

    def test_ignores_the_parent_directory_link(self):
        assert all(directory != "../" for _, directory in parse_dump_listing(LISTING))

    def test_returns_empty_list_for_a_listing_with_no_dumps(self):
        assert parse_dump_listing('<html><pre><a href="../">../</a></pre></html>') == []


class TestPendingDumpIds:
    def test_skips_already_ingested_dumps(self):
        available = [(2612, "d2612"), (2613, "d2613"), (2615, "d2615")]
        assert pending_dump_ids(available, {2612, 2613}) == [(2615, "d2615")]

    def test_gap_in_server_ids_does_not_stall_resolution(self):
        """2614 does not exist on the server. Resolving by 'max ingested + 1'
        would wait for it forever; diffing the set moves straight to 2615."""
        assert pending_dump_ids([(2613, "d2613"), (2615, "d2615")], {2613}) == [
            (2615, "d2615")
        ]

    def test_returns_oldest_first_so_backfill_loads_chronologically(self):
        available = [(2615, "d2615"), (2612, "d2612"), (2613, "d2613")]
        assert [i for i, _ in pending_dump_ids(available, set())] == [2612, 2613, 2615]

    def test_nothing_pending_when_all_ingested(self):
        assert pending_dump_ids([(2612, "d2612")], {2612}) == []


class TestListensTarballName:
    def test_derives_the_listens_tarball_from_the_directory_name(self):
        assert (
            listens_tarball_name("listenbrainz-dump-2638-20260824-000003-incremental")
            == "listenbrainz-listens-dump-2638-20260824-000003-incremental.tar.zst"
        )

    def test_does_not_derive_the_spark_dump(self):
        """The spark dump sharing that directory is 221M and is never fetched."""
        assert "spark" not in listens_tarball_name(
            "listenbrainz-dump-2638-20260824-000003-incremental"
        )


class TestVerifySha256:
    """Bronze downloads are checksum-verified against the server's published
    .sha256. Not belt-and-braces: a truncated .tar.zst can decompress to fewer
    rows without erroring, and the Bronze==Silver reconciliation cannot catch
    that -- both sides would be equally wrong."""

    def test_accepts_a_file_matching_its_checksum(self, tmp_path):
        f = tmp_path / "dump.tar.zst"
        f.write_bytes(b"listenbrainz")
        verify_sha256(f, hashlib.sha256(b"listenbrainz").hexdigest())

    def test_rejects_a_truncated_file(self, tmp_path):
        f = tmp_path / "dump.tar.zst"
        f.write_bytes(b"listenbr")
        with pytest.raises(ValueError, match="checksum mismatch"):
            verify_sha256(f, hashlib.sha256(b"listenbrainz").hexdigest())

    def test_an_empty_checksum_body_is_a_failure_not_a_crash(self, tmp_path):
        """A mirror can answer 200 with an empty body. split()[0] would raise
        IndexError, which download_dump's `except ValueError` resume path does
        not catch -- so the dump failed with a misleading traceback instead of
        being refetched as corrupt."""
        f = tmp_path / "dump.tar.zst"
        f.write_bytes(b"listenbrainz")
        for body in ("", "    "):
            with pytest.raises(ValueError):
                verify_sha256(f, body)

    def test_accepts_the_servers_two_field_checksum_line(self, tmp_path):
        """The published .sha256 is '<hex>  <filename>', not a bare digest."""
        f = tmp_path / "dump.tar.zst"
        f.write_bytes(b"listenbrainz")
        verify_sha256(
            f, f"{hashlib.sha256(b'listenbrainz').hexdigest()}  dump.tar.zst\n"
        )


class TestBronzeToSilver:
    """Records mirror shapes measured in real dump 2638:
      - the dump's timestamp field is `timestamp`, not `listened_at`
      - additional_info carries arbitrary keys (brainzplayer_metadata is the
        one that aborts read_json_auto at line 323,799 of the real dump)
      - duration_ms ~24% filled, release_name ~94%, spotify_id ~6%
      - the same (user, second) legitimately holds several distinct listens
    """

    RECORDS = [
        '{"user_id":1,"user_name":"alice","timestamp":1700000000,'
        '"recording_msid":"msid-a","track_metadata":{"track_name":"Track A",'
        '"artist_name":"Artist A","release_name":"Album A",'
        '"additional_info":{"duration_ms":210000,"spotify_id":'
        '"https://open.spotify.com/track/abc"}}}',
        '{"user_id":2,"user_name":"bob","timestamp":1700000001,'
        '"recording_msid":"msid-b","track_metadata":{"track_name":"Track B",'
        '"artist_name":"Artist B","additional_info":{"submission_client":"x"}}}',
        '{"user_id":2,"user_name":"bob","timestamp":1700000002,'
        '"recording_msid":"msid-c","track_metadata":{"track_name":"Track C",'
        '"artist_name":"Artist C","additional_info":{}}}',
        '{"user_id":2,"user_name":"bob","timestamp":1700000002,'
        '"recording_msid":"msid-d","track_metadata":{"track_name":"Track D",'
        '"artist_name":"Artist D","additional_info":{}}}',
        '{"user_id":3,"user_name":"carol","timestamp":1700000003,'
        '"recording_msid":"msid-e","track_metadata":{"track_name":"Track E",'
        '"artist_name":"Artist E","additional_info":{"duration_ms":90000,'
        '"brainzplayer_metadata":{"artist_name":"Artist E"}}}}',
    ]

    @pytest.fixture
    def bronze(self, tmp_path):
        path = tmp_path / "2026-8.listens"
        path.write_text("\n".join(self.RECORDS) + "\n", encoding="utf-8")
        return path

    def _rows(self, parquet_path):
        con = duckdb.connect()
        try:
            cur = con.execute(
                "SELECT * FROM read_parquet(?) ORDER BY listened_at, recording_msid",
                [str(parquet_path).replace("\\", "/")],
            )
            columns = [d[0] for d in cur.description]
            return [dict(zip(columns, row)) for row in cur.fetchall()]
        finally:
            con.close()

    def test_every_bronze_line_becomes_exactly_one_silver_row(self, bronze, tmp_path):
        """No dedup: dump 2638 measured 0 true duplicates on the four-column
        grain, so Bronze and Silver counts reconcile as exact equality."""
        out = tmp_path / "silver.parquet"
        assert bronze_to_silver([bronze], out) == len(self.RECORDS)
        assert len(self._rows(out)) == len(self.RECORDS)

    def test_unknown_additional_info_keys_do_not_abort_the_parse(self, bronze, tmp_path):
        out = tmp_path / "silver.parquet"
        bronze_to_silver([bronze], out)
        carol = [r for r in self._rows(out) if r["user_id"] == "carol"]
        assert len(carol) == 1
        assert carol[0]["duration_ms"] == 90000

    def test_listened_at_is_read_from_the_timestamp_field(self, bronze, tmp_path):
        import datetime as dt

        out = tmp_path / "silver.parquet"
        bronze_to_silver([bronze], out)
        assert self._rows(out)[0]["listened_at"] == dt.datetime(2023, 11, 14, 22, 13, 20)

    def test_listened_at_is_timezone_naive_utc(self, bronze, tmp_path):
        """Must be naive UTC, matching spotify_songs.played_at_utc.

        A TIMESTAMP WITH TIME ZONE here is silently destructive: unioning it
        with the naive personal timestamps makes DuckDB reinterpret those as
        *local* time, shifting every personal listen by the session's UTC
        offset -- 5 hours under America/Chicago, 0 under UTC. That makes the
        result depend on the machine's timezone, so it would look correct in a
        UTC container and be wrong everywhere else.
        """
        out = tmp_path / "silver.parquet"
        bronze_to_silver([bronze], out)
        assert self._rows(out)[0]["listened_at"].tzinfo is None

    def test_same_user_and_second_with_different_msids_both_survive(
        self, bronze, tmp_path
    ):
        out = tmp_path / "silver.parquet"
        bronze_to_silver([bronze], out)
        same_second = [
            r for r in self._rows(out) if r["recording_msid"] in ("msid-c", "msid-d")
        ]
        assert len(same_second) == 2

    def test_absent_optional_fields_become_null(self, bronze, tmp_path):
        out = tmp_path / "silver.parquet"
        bronze_to_silver([bronze], out)
        bob = [r for r in self._rows(out) if r["recording_msid"] == "msid-b"][0]
        assert bob["release_name"] is None
        assert bob["duration_ms"] is None
        assert bob["spotify_id"] is None

    def test_source_column_marks_every_row_listenbrainz(self, bronze, tmp_path):
        out = tmp_path / "silver.parquet"
        bronze_to_silver([bronze], out)
        assert {r["source"] for r in self._rows(out)} == {"listenbrainz"}


class TestExtractListens:
    """Real dump 2638 contains SCHEMA_SEQUENCE, START_TIMESTAMP,
    END_TIMESTAMP, COPYING and listens/2026/8.listens. Only the last is wanted."""

    def test_extracts_only_listens_members(self, tmp_path):
        tarball = _make_tarball(
            tmp_path / "fixture",
            {
                "d/SCHEMA_SEQUENCE": "1",
                "d/COPYING": "license text",
                "d/listens/2026/8.listens": '{"a":1}\n',
            },
        )
        out = tmp_path / "extracted"
        paths = extract_listens(tarball, out)

        assert len(paths) == 1
        assert paths[0].read_text() == '{"a":1}\n'
        assert not (out / "COPYING").exists()

    def test_same_month_in_different_years_does_not_collide(self, tmp_path):
        """Flattening on basename alone would make 2025/8 clobber 2026/8."""
        tarball = _make_tarball(
            tmp_path / "fixture",
            {
                "d/listens/2025/8.listens": '{"year":2025}\n',
                "d/listens/2026/8.listens": '{"year":2026}\n',
            },
        )
        paths = extract_listens(tarball, tmp_path / "extracted")

        assert len(paths) == 2
        assert {p.read_text() for p in paths} == {'{"year":2025}\n', '{"year":2026}\n'}

    def test_sanitises_quotes_out_of_member_derived_filenames(self, tmp_path):
        """Member names are third-party input and the derived filename is
        interpolated into DuckDB SQL by bronze_to_silver. A single quote in a
        member name would terminate the SQL literal. The module already
        refuses to trust member names for the directory path; the filename
        must not be trusted either."""
        tarball = _make_tarball(
            tmp_path / "fixture",
            {"d/listens/2026/8'; drop table x--.listens": '{"a":1}\n'},
        )
        paths = extract_listens(tarball, tmp_path / "extracted")

        assert len(paths) == 1
        assert "'" not in paths[0].name

    def test_rejects_a_member_escaping_the_destination(self, tmp_path):
        """Path traversal guard -- these tarballs are third-party input."""
        tarball = _make_tarball(tmp_path / "fixture", {"../../evil.listens": "pwned"})
        with pytest.raises(ValueError, match="unsafe path"):
            extract_listens(tarball, tmp_path / "extracted")


class TestDownloadDump:
    DIR = "listenbrainz-dump-2638-20260824-000003-incremental"
    TARBALL = "listenbrainz-listens-dump-2638-20260824-000003-incremental.tar.zst"

    def _session(self, body=b"dump-bytes"):
        return _FakeSession(
            {
                self.TARBALL: body,
                self.TARBALL
                + ".sha256": f"{hashlib.sha256(body).hexdigest()}  {self.TARBALL}",
            }
        )

    def test_downloads_and_returns_the_verified_tarball_path(self, tmp_path):
        path = download_dump(self.DIR, tmp_path, session=self._session())
        assert path.name == self.TARBALL
        assert path.read_bytes() == b"dump-bytes"

    def test_does_not_refetch_a_tarball_already_present_and_valid(self, tmp_path):
        """Bronze is immutable; a re-run must not pay the 212MiB again."""
        session = self._session()
        download_dump(self.DIR, tmp_path, session=session)
        download_dump(self.DIR, tmp_path, session=session)

        tarball_requests = [u for u in session.requested if u.endswith(".tar.zst")]
        assert len(tarball_requests) == 1

    def test_refetches_when_the_existing_file_is_corrupt(self, tmp_path):
        (tmp_path / self.TARBALL).write_bytes(b"truncated")
        path = download_dump(self.DIR, tmp_path, session=self._session())
        assert path.read_bytes() == b"dump-bytes"

    def test_raises_when_the_download_itself_fails_the_checksum(self, tmp_path):
        session = _FakeSession(
            {
                self.TARBALL: b"corrupted-in-flight",
                self.TARBALL
                + ".sha256": hashlib.sha256(b"the-real-thing").hexdigest(),
            }
        )
        with pytest.raises(ValueError, match="checksum mismatch"):
            download_dump(self.DIR, tmp_path, session=session)

    def test_never_requests_the_spark_dump(self, tmp_path):
        session = self._session()
        download_dump(self.DIR, tmp_path, session=session)
        assert not any("spark" in url for url in session.requested)


class TestIngestDump:
    """One dump end to end: download -> extract -> Silver -> clean up."""

    DIR = "listenbrainz-dump-2638-20260824-000003-incremental"
    TARBALL = "listenbrainz-listens-dump-2638-20260824-000003-incremental.tar.zst"
    RECORD = (
        '{"user_id":1,"user_name":"alice","timestamp":1700000000,'
        '"recording_msid":"msid-a","track_metadata":{"track_name":"T",'
        '"artist_name":"A","additional_info":{"duration_ms":1000}}}'
    )

    @pytest.fixture
    def session(self, tmp_path):
        tarball = _make_tarball(
            tmp_path / "fixture",
            {f"{self.DIR}/listens/2026/8.listens": self.RECORD + "\n"},
        )
        body = tarball.read_bytes()
        return _FakeSession(
            {
                self.TARBALL: body,
                self.TARBALL + ".sha256": hashlib.sha256(body).hexdigest(),
            }
        )

    def _ingest(self, tmp_path, session):
        return ingest_dump(
            2638,
            self.DIR,
            bronze_dir=tmp_path / "bronze",
            silver_dir=tmp_path / "silver",
            work_dir=tmp_path / "work",
            session=session,
        )

    def test_writes_silver_named_for_the_dump_id(self, tmp_path, session):
        result = self._ingest(tmp_path, session)
        assert (tmp_path / "silver" / "listens-2638.parquet").exists()
        assert result["rows"] == 1

    def test_reconciles_bronze_lines_against_silver_rows(self, tmp_path, session):
        result = self._ingest(tmp_path, session)
        assert result["bronze_lines"] == result["rows"]

    def test_deletes_the_extracted_jsonl_but_keeps_the_bronze_tarball(
        self, tmp_path, session
    ):
        """Extracted JSONL is ~11x the tarball -- 2.29GiB per real dump, so
        ~69GiB across a 30-dump backfill if it is left behind. The tarball IS
        Bronze and must survive."""
        self._ingest(tmp_path, session)
        assert (tmp_path / "bronze" / self.TARBALL).exists()
        assert list((tmp_path / "work").rglob("*.listens")) == []
