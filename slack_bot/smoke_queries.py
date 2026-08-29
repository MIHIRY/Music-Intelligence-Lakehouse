"""
Run every Copilot tool's real SQL against a warehouse and report what came back.

    python -m slack_bot.smoke_queries                  # local DuckDB stand-in
    python -m slack_bot.smoke_queries --postgres       # the real thing

WHY THIS EXISTS SEPARATELY FROM tests/test_slack_bot_db.py. Those tests are
pure logic: they prove the tool schemas and the Python functions agree, that
scopes do not cross, and that nothing reads a raw table. They cannot prove a
query references a column that actually exists, because they never execute one.

That gap is not hypothetical. `recommend_trending_for_me` originally took its
candidate artist->genre pairs from the personal fact, which meant every
candidate was an artist already in the play history -- and the anti-join
immediately below removed all of them. The query was valid SQL over real
columns and returned zero rows by construction. Every unit test passed. Only
running it and looking at the row count showed it.

So: EMPTY is reported as loudly as FAIL. An empty result is not automatically
wrong -- a date range with no plays is legitimately empty -- but it is how that
class of bug hides, and it should be explained rather than skimmed past.

The DuckDB path substitutes ? for psycopg2's %s and reads the file
local_dev.py builds. Everything else in these queries -- FILTER, ::numeric,
date_trunc, NULLIF, ILIKE, window functions -- is common to both dialects.
"""
import argparse
import json
import os
import sys

from . import db

# Wide enough to cover the whole history; individual tools clamp their own
# limits. Deliberately not "last 30 days": the Extended Streaming History
# export ends in 2024 and a recent window would report empty for every
# playback-detail tool, which is exactly the signal this script is watching for.
SPAN = {"start_date": "2020-01-01", "end_date": "2030-12-31"}

CALLS = [
    ("date_range_available", {}),
    ("total_listens", SPAN),
    ("top_artists", dict(SPAN, limit=3)),
    ("top_songs", dict(SPAN, limit=3)),
    ("top_genres", dict(SPAN, limit=3)),
    ("listening_activity_by_date", {"start_date": "2024-01-01", "end_date": "2024-01-31"}),
    ("recent_tracks", dict(SPAN, limit=3)),
    ("recent_tracks", dict(SPAN, limit=3, artist_filter="a")),
    ("artist_genres", {"artist_name_or_id": "a"}),
    ("listening_time", dict(SPAN, granularity="year")),
    # An unrecognised granularity must fall back to month, not error.
    ("listening_time", dict(SPAN, granularity="nonsense")),
    ("skip_and_completion", {"scope_by": "artist", "min_plays": 20, "limit": 3}),
    ("skip_and_completion", {"scope_by": "track", "min_plays": 10, "limit": 3,
                             "order": "most_completed"}),
    ("listening_context", {"limit": 3}),
    ("listening_sessions", dict(SPAN, limit=3)),
    ("taste_timeline", dict(SPAN, by="genre", limit=3)),
    ("taste_timeline", dict(SPAN, by="artist", limit=3)),
    ("discovery_timeline", SPAN),
    ("new_artists_discovered", dict(SPAN, limit=3)),
    ("playlist_quality", {"limit": 3}),
    ("playlist_quality", {"saved_only": False, "verdict": "drop", "limit": 3}),
    ("wrapped", {"year": 2024}),
    ("global_top_artists", dict(SPAN, limit=3)),
    ("global_artist_growth", {"limit": 3}),
    ("global_artist_growth", {"limit": 3, "direction": "falling"}),
    ("global_artist_lifecycle", {"limit": 3}),
    ("global_artist_lifecycle", {"limit": 3, "status": "emerging"}),
    ("global_artist_loyalty", {"limit": 3}),
    ("global_discovery_trend", {"limit": 3}),
    ("global_retention", {"limit": 3}),
    # gold.rpt_cohort_retention is the newest table in the set and the only one
    # no other call touches -- cohort_kind, months_since_cohort and
    # survival_rate reach Slack unchecked otherwise. test_slack_bot_db.py
    # cannot cover it: that suite never executes SQL.
    ("global_cohort_retention", {"limit": 3}),
    ("recommend_trending_for_me", {"limit": 5}),
]

# Tools whose emptiness is always a defect rather than a thin date range. These
# read whole-history aggregates, so an empty result means the query is wrong.
MUST_RETURN_ROWS = {
    "listening_context",
    "global_artist_lifecycle",
    "global_artist_loyalty",
    "recommend_trending_for_me",
}


def _use_duckdb(path):
    import duckdb

    con = duckdb.connect(path, read_only=True)
    con.execute("SET TimeZone='UTC'")

    def run(sql, params=()):
        # fetchall + description, NOT fetchdf: pandas coerces a SQL NULL in a
        # float column to NaN, which makes rpt_retention_rolling's deliberate
        # NULLs look like NaN and would mask a real one. psycopg2 gives None.
        cur = con.execute(sql.replace("%s", "?"), list(params))
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    db._run_query = run
    return con


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--postgres", action="store_true",
                    help="run against the real Postgres instead of the local DuckDB file")
    ap.add_argument("--duckdb", default=os.path.join(".dbt_local", "pg.duckdb"),
                    help="DuckDB stand-in built by local_dev.py (default: .dbt_local/pg.duckdb)")
    args = ap.parse_args()

    if not args.postgres:
        if not os.path.exists(args.duckdb):
            raise SystemExit(
                f"no {args.duckdb}. Run operators/dbt_platform/local_dev.py, build, and "
                f"export first -- or pass --postgres."
            )
        _use_duckdb(args.duckdb)

    ok = fail = 0
    empty = []
    for name, kwargs in CALLS:
        out = json.loads(db.run_tool(name, **kwargs))
        if isinstance(out, dict) and "error" in out:
            print(f"FAIL   {name}({kwargs})\n       {out['error']}")
            fail += 1
            continue
        rows = len(out) if isinstance(out, list) else 1
        is_empty = isinstance(out, list) and not out
        sample = json.dumps(out[0] if isinstance(out, list) and out else out,
                            default=str)[:100]
        print(f"{'EMPTY ' if is_empty else 'ok    '} {name:28} rows={rows:<4} {sample}")
        ok += 1
        if is_empty:
            empty.append(name)

    unexplained = sorted(set(empty) & MUST_RETURN_ROWS)
    print(f"\nok={ok} fail={fail} empty={empty or 'none'}")
    if unexplained:
        print(f"DEFECT: these must never be empty: {unexplained}")
    sys.exit(1 if (fail or unexplained) else 0)


if __name__ == "__main__":
    main()
