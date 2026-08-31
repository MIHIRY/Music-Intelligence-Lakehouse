"""Backfill artist genres from Last.fm into Silver as `dim_artists_genre`.

ListenBrainz dumps carry no genre. Artist plays follow a power law, so
resolving the head covers most listens: the top ~50k artists by play count is
the default target.

Resolution is by artist NAME. `artist.getTopTags` takes a name directly, so
there is no search step, and name is the only key shared with the public data
anyway (`mbid_mapping` was measured at 0.02% coverage).

Live probe of 40 real top artists (2026-08-24): 39/40 resolved, ~2.2 req/s,
zero HTTP errors. At that rate 50k artists is roughly one overnight run.
"""

import glob
import json
import re
import time
import urllib.parse
import urllib.request
from pathlib import Path

import duckdb

LASTFM_API_URL = "https://ws.audioscrobbler.com/2.0/"

# Tags that are not genres. Kept deliberately short: the live probe showed the
# highest-count tag is a real genre nearly every time, so an aggressive
# stoplist would discard more signal than noise. These are the ones observed
# ranking first, plus the well-known meta tags.
_STOP_TAGS = {
    "seen live",
    "live",
    "favorites",
    "favourites",
    "my favourites",
    "my favorites",
    "favorite songs",
    "favourite songs",
    "albums i own",
    "vinyl",
    "spotify",
    "radio",
    "music",
    "awesome",
    "beautiful",
    "cool",
    "love",
    "love at first listen",
    "under 2000 listeners",
    "female vocalists",
    "male vocalists",
    "female fronted",
}

# Nationality / language tags. Real descriptors, but not genres -- an
# "artist_genre" of "british" answers nothing a Radar or Graph model asks.
_STOP_NATIONALITIES = {
    "american", "british", "english", "scottish", "irish", "welsh",
    "canadian", "australian", "german", "french", "italian", "spanish",
    "swedish", "norwegian", "finnish", "danish", "dutch", "belgian",
    "japanese", "korean", "chinese", "russian", "polish", "brazilian",
    "mexican", "argentine", "icelandic", "usa", "uk", "u.s.a.",
}

# 60s, 80s, 1990s, 2000s, 20s ...
_DECADE_RE = re.compile(r"^(19|20)?\d0s$")


def build_artist_url(artist, api_key):
    """Last.fm artist.getTopTags URL for `artist`."""
    query = urllib.parse.urlencode(
        {
            "method": "artist.getTopTags",
            "artist": artist,
            "api_key": api_key,
            "format": "json",
            "autocorrect": "1",
        }
    )
    return f"{LASTFM_API_URL}?{query}"


def fetch_top_tags(artist, api_key, opener=None, timeout=20):
    """Tag dicts for `artist`, highest-count first. Empty list on any
    not-found / error / untagged response.

    Unknown artists are routine at this scale (1 in 40 in the live probe), so
    they must never abort a 50k-artist run.
    """
    opener = opener or urllib.request.urlopen
    with opener(build_artist_url(artist, api_key), timeout=timeout) as response:
        payload = json.loads(response.read().decode("utf-8"))

    if "error" in payload:
        return []

    tags = (payload.get("toptags") or {}).get("tag") or []
    if isinstance(tags, dict):  # Last.fm collapses a single tag to an object
        return [tags]
    return tags


def choose_genre(tags, artist_name):
    """Highest-count tag that is actually a genre, or None.

    Filters, in order of how much they matter:
      1. the artist's OWN NAME -- the one failure observed in the live probe
         ("bts" ranked first for both BTS and RM), and the most damaging,
         since it collapses a whole fandom into a meaningless bucket
      2. non-genre meta tags ("seen live", "favourites")
      3. decades and nationalities
    """
    if isinstance(tags, dict):
        tags = [tags]
    if not tags:
        return None

    artist_key = (artist_name or "").strip().lower()

    best = None
    for tag in tags:
        name = (tag.get("name") or "").strip()
        key = name.lower()
        if not key or key == artist_key:
            continue
        if key in _STOP_TAGS or key in _STOP_NATIONALITIES:
            continue
        if _DECADE_RE.match(key):
            continue

        try:
            count = int(tag.get("count") or 0)
        except (TypeError, ValueError):
            count = 0

        if best is None or count > best[0]:
            best = (count, name)

    return best[1] if best else None


def pending_artists(artists, resolved):
    """Artists not yet attempted, in the order given.

    `resolved` holds every artist already written -- including those resolved
    to a NULL genre. Retrying those would spend the whole rate limit re-asking
    about artists Last.fm has already said it cannot classify.
    """
    resolved = set(resolved)
    return [a for a in artists if a not in resolved]


def top_artists_from_silver(silver_glob, limit=50000, con=None):
    """Artist names ordered by play count, most played first.

    Returns [] when the glob matches nothing, rather than raising. read_parquet
    RAISES on an empty glob ("No files found that match the pattern") -- the
    same trap the dbt models probe around with glob(), and Silver being empty
    is a reachable state: wiped for disk space, LB_INGESTED_DUMP_IDS pre-seeded,
    or ingest cleared and marked success. This function sits upstream of
    dbt_run in the DAG, so raising here takes the whole nightly build down;
    the no-API-key path already degrades gracefully and this makes the API-key
    path match it.
    """
    if not glob.glob(str(silver_glob)):
        return []
    owns_connection = con is None
    con = con or duckdb.connect()
    try:
        con.execute("SET enable_progress_bar=false")
        rows = con.execute(
            """
            SELECT artist_name, count(*) AS plays
            FROM read_parquet(?, union_by_name=true)
            WHERE artist_name IS NOT NULL AND artist_name <> ''
            GROUP BY artist_name
            ORDER BY plays DESC
            LIMIT ?
            """,
            [str(silver_glob).replace("\\", "/"), limit],
        ).fetchall()
        return [r[0] for r in rows]
    finally:
        if owns_connection:
            con.close()


def already_resolved(out_path):
    """Artist names already present in the dim, so a run can resume."""
    out_path = Path(out_path)
    if not out_path.exists():
        return set()
    con = duckdb.connect()
    try:
        con.execute("SET enable_progress_bar=false")
        rows = con.execute(
            "SELECT artist_name FROM read_parquet(?)",
            [str(out_path).replace("\\", "/")],
        ).fetchall()
        return {r[0] for r in rows}
    finally:
        con.close()


def write_dim(records, out_path):
    """Write `dim_artists_genre` to Silver. Rewrites the whole file."""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        con.execute("SET enable_progress_bar=false")
        con.execute(
            "CREATE TABLE dim (artist_name VARCHAR, artist_genre VARCHAR)"
        )
        if records:
            con.executemany("INSERT INTO dim VALUES (?, ?)", records)
        con.execute(
            "COPY dim TO ? (FORMAT parquet, COMPRESSION zstd)",
            [str(out_path).replace("\\", "/")],
        )
        return len(records)
    finally:
        con.close()


def backfill_genres(
    silver_glob,
    out_path,
    api_key,
    limit=50000,
    requests_per_second=3.0,
    checkpoint_every=500,
    max_new=None,
    opener=None,
    log=print,
):
    """Resolve genres for the top `limit` artists and write dim_artists_genre.

    Resumable: artists already in the output file are skipped, and the file is
    rewritten every `checkpoint_every` artists, so an interrupted overnight run
    resumes rather than restarting. Artists are processed most-played-first, so
    an interrupted run has still covered the artists that matter most.

    `max_new` caps how many NEW artists one invocation resolves. The full
    ~50k-artist scope runs at a measured 1.87 artists/sec (~7.4 hours), which
    is fine as a manual one-off but far too long for a task inside the daily
    DAG -- so the DAG passes a cap and each day's run picks up where the last
    one stopped.
    """
    artists = top_artists_from_silver(silver_glob, limit=limit)
    resolved = already_resolved(out_path)
    pending = pending_artists(artists, resolved)

    capped = ""
    if max_new is not None and len(pending) > max_new:
        pending = pending[:max_new]
        capped = f", capped to {max_new} this run"

    log(
        f"{len(artists)} artists in scope, {len(resolved)} already resolved, "
        f"{len(pending)} pending{capped}"
    )

    records = []
    if resolved:
        con = duckdb.connect()
        try:
            records = con.execute(
                "SELECT artist_name, artist_genre FROM read_parquet(?)",
                [str(Path(out_path)).replace("\\", "/")],
            ).fetchall()
            records = [list(r) for r in records]
        finally:
            con.close()

    delay = 1.0 / requests_per_second if requests_per_second else 0
    matched = 0

    for i, artist in enumerate(pending, start=1):
        try:
            tags = fetch_top_tags(artist, api_key, opener=opener)
        except Exception as exc:  # network hiccup: record nothing, keep going
            log(f"  WARN {artist!r}: {exc.__class__.__name__}: {exc}")
            time.sleep(delay)
            continue

        genre = choose_genre(tags, artist)
        records.append([artist, genre])
        if genre:
            matched += 1

        if i % checkpoint_every == 0:
            write_dim(records, out_path)
            log(f"  checkpoint {i}/{len(pending)} ({matched} with a genre)")

        if delay:
            time.sleep(delay)

    written = write_dim(records, out_path)
    log(f"wrote {written} artists to {out_path} ({matched} newly matched)")
    return {"artists": written, "attempted": len(pending), "matched": matched}
