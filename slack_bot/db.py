"""
Postgres queries behind the Copilot's tools.

TWO SCOPES, TWO SCHEMAS, ONE DATABASE.

    spotify_analytics.*   one person, WITH playback detail.  Built daily by
                          listenbrainz_dag from the Spotify Extended Streaming
                          History export plus the hourly API pipeline.
    gold.*                ~37k ListenBrainz users, play counts only.

Both are Postgres. The bot NEVER opens the DuckDB file: it is a single-writer
embedded database that Airflow holds while it builds, and a second reader
would deadlock the nightly run.

WHY THIS NO LONGER READS spotify_songs DIRECTLY. It used to, and that was a
live bug rather than a shortcut. Raw spotify_songs skips two things the
warehouse applies:

  * the spotify_excluded_plays anti-join (manually flagged plays, e.g.
    overnight autoplay), so the bot counted plays the dashboards did not; and
  * the timezone conversion, so "this month" meant a UTC month to the bot and
    a local month to Superset.

The bot and the dashboards disagreed, quietly, on every question. Reading the
marts fixes both by construction.

SCOPE IS IN THE TOOL NAME, not a parameter. Personal tools carry their
original names, so an unqualified question still lands on personal data --
plan.md's locked "personal by default". Global tools are all prefixed
`global_`. A misread scope parameter would silently full-table-scan 141M rows;
a tool name cannot be half-right.
"""
import json
from contextlib import contextmanager
from typing import Optional

import psycopg2
from psycopg2.extras import RealDictCursor

from .config import get_pg_config

# --- Personal scope: spotify_analytics ---------------------------------
PLAYS = "spotify_analytics.fct_personal_plays"
SESSIONS = "spotify_analytics.fct_personal_sessions"
TRACK_QUALITY = "spotify_analytics.rpt_personal_track_quality"
CONTEXT = "spotify_analytics.rpt_personal_context"
TIMELINE = "spotify_analytics.rpt_personal_timeline"

# --- Global scope: gold ------------------------------------------------
ARTIST_DAILY = "gold.fct_artist_daily"
ARTIST_GROWTH = "gold.rpt_artist_growth"
ARTIST_LIFECYCLE = "gold.rpt_artist_lifecycle"
ARTIST_LOYALTY = "gold.rpt_artist_loyalty"
DISCOVERY = "gold.rpt_discovery"
ARTIST_GENRE = "gold.dim_artist_genre"
RETENTION = "gold.rpt_retention_rolling"
COHORTS = "gold.rpt_cohort_retention"
# Phase 4. Replaces the genre-bridge body of recommend_trending_for_me;
# the tool name and signature are unchanged, so nothing else moves.
RECOMMENDATIONS = "gold.rpt_recommendations"

# Every personal date filter uses listened_at_local, never listened_at. The
# history spans India (2020-2023) and the US (2024); on UTC a play at 00:30
# local lands on the previous day for most of it, and "what did I listen to on
# my birthday" quietly returns the wrong day.
LOCAL_DATE = "cast(listened_at_local as date)"

# Ceiling on any single answer. Claude gets 1024 output tokens; a tool that
# returns 5,000 rows spends the whole budget on data it cannot summarise.
MAX_LIMIT = 200


@contextmanager
def get_conn():
    cfg = get_pg_config()
    conn = psycopg2.connect(
        host=cfg["host"],
        port=cfg["port"],
        dbname=cfg["dbname"],
        user=cfg["user"],
        password=cfg["password"],
    )
    try:
        yield conn
    finally:
        conn.close()


def _run_query(sql: str, params: tuple = ()):
    with get_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]


def _cap(limit) -> int:
    """Clamp a model-supplied limit. Claude picks these, and it will happily
    ask for 1000 rows to be thorough."""
    try:
        return max(1, min(int(limit), MAX_LIMIT))
    except (TypeError, ValueError):
        return 20


# =======================================================================
# Personal scope
# =======================================================================

def date_range_available():
    """What the personal history covers, and where playback detail exists.

    Two ranges, deliberately: answering "how long have you got" with one span
    invites questions about skips in 2025, which cannot be answered.
    """
    rows = _run_query(f"""
        SELECT MIN({LOCAL_DATE}) AS first_date,
               MAX({LOCAL_DATE}) AS last_date,
               MIN({LOCAL_DATE}) FILTER (WHERE has_playback_detail) AS detail_first_date,
               MAX({LOCAL_DATE}) FILTER (WHERE has_playback_detail) AS detail_last_date,
               COUNT(*) AS total_plays,
               COUNT(*) FILTER (WHERE has_playback_detail) AS plays_with_detail
        FROM {PLAYS}
    """)
    out = rows[0] if rows else {}
    out["note"] = (
        "Skip, completion, minutes-listened and device context exist only "
        "between detail_first_date and detail_last_date. Outside that range "
        "only the fact that a play happened was recorded."
    )
    return out


def total_listens(start_date: str, end_date: str):
    rows = _run_query(f"""
        SELECT COUNT(*) AS total_plays,
               COUNT(DISTINCT {LOCAL_DATE}) AS days_listened,
               COUNT(DISTINCT artist_name) AS distinct_artists,
               COUNT(DISTINCT track_id) AS distinct_tracks,
               ROUND(SUM(minutes_played)::numeric, 1) AS minutes_listened,
               COUNT(*) FILTER (WHERE has_playback_detail) AS plays_with_detail
        FROM {PLAYS}
        WHERE {LOCAL_DATE} BETWEEN %s AND %s
    """, (start_date, end_date))
    return rows[0] if rows else {}


def top_artists(start_date: str, end_date: str, limit: int = 20):
    return _run_query(f"""
        SELECT artist_name,
               COUNT(*) AS play_count,
               COUNT(DISTINCT {LOCAL_DATE}) AS days_played,
               COUNT(DISTINCT track_id) AS distinct_tracks,
               ROUND(SUM(minutes_played)::numeric, 1) AS minutes_listened
        FROM {PLAYS}
        WHERE {LOCAL_DATE} BETWEEN %s AND %s
          AND artist_name IS NOT NULL
        GROUP BY artist_name
        ORDER BY play_count DESC
        LIMIT %s
    """, (start_date, end_date, _cap(limit)))


def top_songs(start_date: str, end_date: str, limit: int = 20):
    return _run_query(f"""
        SELECT track_name, artist_name, track_id,
               COUNT(*) AS play_count,
               ROUND(SUM(minutes_played)::numeric, 1) AS minutes_listened
        FROM {PLAYS}
        WHERE {LOCAL_DATE} BETWEEN %s AND %s
        GROUP BY track_name, artist_name, track_id
        ORDER BY play_count DESC
        LIMIT %s
    """, (start_date, end_date, _cap(limit)))


def top_genres(start_date: str, end_date: str, limit: int = 20):
    """Genre is resolved by artist name and covers ~75% of plays, so the
    unattributed share is returned alongside rather than silently dropped."""
    return _run_query(f"""
        SELECT COALESCE(artist_genre, '(genre unknown)') AS genre,
               COUNT(*) AS play_count,
               ROUND(SUM(minutes_played)::numeric, 1) AS minutes_listened,
               COUNT(DISTINCT artist_name) AS distinct_artists
        FROM {PLAYS}
        WHERE {LOCAL_DATE} BETWEEN %s AND %s
        GROUP BY 1
        ORDER BY play_count DESC
        LIMIT %s
    """, (start_date, end_date, _cap(limit)))


def listening_activity_by_date(start_date: str, end_date: str):
    return _run_query(f"""
        SELECT {LOCAL_DATE} AS date,
               COUNT(*) AS play_count,
               ROUND(SUM(minutes_played)::numeric, 1) AS minutes_listened
        FROM {PLAYS}
        WHERE {LOCAL_DATE} BETWEEN %s AND %s
        GROUP BY 1
        ORDER BY 1
    """, (start_date, end_date))


def recent_tracks(start_date: str, end_date: str, limit: int = 20,
                  artist_filter: Optional[str] = None):
    sql = f"""
        SELECT listened_at_local, track_name, artist_name, album_name,
               ROUND(minutes_played::numeric, 2) AS minutes_played,
               reason_end, is_completed
        FROM {PLAYS}
        WHERE {LOCAL_DATE} BETWEEN %s AND %s
    """
    params = [start_date, end_date]
    if artist_filter:
        sql += " AND artist_name ILIKE %s"
        params.append(f"%{artist_filter}%")
    sql += " ORDER BY listened_at_local DESC LIMIT %s"
    params.append(_cap(limit))
    return _run_query(sql, tuple(params))


def artist_genres(artist_name_or_id: str):
    return _run_query(f"""
        SELECT artist_name, artist_genre, COUNT(*) AS play_count
        FROM {PLAYS}
        WHERE artist_name ILIKE %s
        GROUP BY artist_name, artist_genre
        ORDER BY play_count DESC
        LIMIT 20
    """, (f"%{artist_name_or_id}%",))


def listening_time(start_date: str, end_date: str, granularity: str = "month"):
    """Genuine minutes listened -- sum of ms actually played, not track length
    times plays. This is the number the old spotify_songs-based answer could
    not produce at all."""
    if granularity not in ("day", "week", "month", "year"):
        granularity = "month"
    return _run_query(f"""
        SELECT date_trunc(%s, listened_at_local)::date AS period,
               ROUND(SUM(minutes_played)::numeric, 1) AS minutes_listened,
               ROUND(SUM(minutes_played)::numeric / 60, 1) AS hours_listened,
               COUNT(*) FILTER (WHERE has_playback_detail) AS plays_measured,
               COUNT(*) FILTER (WHERE NOT has_playback_detail) AS plays_not_measured
        FROM {PLAYS}
        WHERE {LOCAL_DATE} BETWEEN %s AND %s
        GROUP BY 1
        ORDER BY 1
    """, (granularity, start_date, end_date))


def skip_and_completion(scope_by: str = "artist", min_plays: int = 20, limit: int = 20,
                        order: str = "most_skipped"):
    """Which artists or tracks get abandoned. Only ever over rows with
    playback detail; a min_plays floor keeps one-play noise out of the top."""
    group = "artist_name" if scope_by != "track" else "track_name, artist_name"
    direction = "DESC" if order != "most_completed" else "ASC"
    return _run_query(f"""
        SELECT {group},
               COUNT(*) AS plays,
               COUNT(*) FILTER (WHERE is_completed) AS completions,
               ROUND(AVG(CASE WHEN is_completed THEN 0 ELSE 1 END)::numeric, 3) AS abandon_rate,
               ROUND(AVG(CASE WHEN reason_end = 'fwdbtn' THEN 1 ELSE 0 END)::numeric, 3) AS skip_rate,
               ROUND(SUM(minutes_played)::numeric, 1) AS minutes_listened
        FROM {PLAYS}
        WHERE has_playback_detail
        GROUP BY {group}
        HAVING COUNT(*) >= %s
        ORDER BY abandon_rate {direction}, plays DESC
        LIMIT %s
    """, (max(1, int(min_plays or 1)), _cap(limit)))


def listening_context(limit: int = 25):
    """Completion by how playback started, on what device, on/offline.

    reason_start is the axis with real signal here: completion runs from ~7%
    when the user skipped INTO a track to ~35% when autoplay carried them in.
    shuffle and incognito are near-constant in this history and are returned as
    counts only.
    """
    return _run_query(f"""
        SELECT reason_start, platform_family, offline,
               plays,
               ROUND(completion_rate::numeric, 3) AS completion_rate,
               ROUND(share_of_plays::numeric, 4) AS share_of_plays,
               ROUND(total_minutes::numeric, 1) AS total_minutes,
               shuffle_plays, incognito_plays
        FROM {CONTEXT}
        ORDER BY plays DESC
        LIMIT %s
    """, (_cap(limit),))


def listening_sessions(start_date: str, end_date: str, limit: int = 25):
    """Session shape plus the hour-of-day profile, both in local time."""
    summary = _run_query(f"""
        SELECT COUNT(*) AS sessions,
               ROUND(AVG(listen_count)::numeric, 1) AS avg_listens_per_session,
               ROUND(AVG(minutes_played)::numeric, 1) AS avg_minutes_per_session,
               ROUND(MAX(minutes_played)::numeric, 1) AS longest_session_minutes,
               ROUND(AVG(span_minutes)::numeric, 1) AS avg_span_minutes
        FROM {SESSIONS}
        WHERE start_date_local BETWEEN %s AND %s
    """, (start_date, end_date))
    by_hour = _run_query(f"""
        SELECT start_hour_local AS hour, start_day_of_week AS day_of_week,
               COUNT(*) AS sessions
        FROM {SESSIONS}
        WHERE start_date_local BETWEEN %s AND %s
        GROUP BY 1, 2
        ORDER BY sessions DESC
        LIMIT %s
    """, (start_date, end_date, _cap(limit)))
    return {"summary": summary[0] if summary else {},
            "busiest_slots_local_time": by_hour}


def taste_timeline(start_date: str, end_date: str, by: str = "genre", limit: int = 40):
    """Share of listening per period, which is what makes taste change
    readable -- raw counts move with how much was listened overall."""
    dimension = "artist_name" if by == "artist" else "COALESCE(artist_genre, '(genre unknown)')"
    return _run_query(f"""
        SELECT period_month::date AS period,
               {dimension} AS dimension,
               SUM(plays) AS plays,
               ROUND(SUM(minutes_played)::numeric, 1) AS minutes_listened,
               ROUND(SUM(artist_share_of_plays)::numeric, 4) AS share_of_period
        FROM {TIMELINE}
        WHERE period_month BETWEEN %s AND %s
        GROUP BY 1, 2
        ORDER BY period, plays DESC
        LIMIT %s
    """, (start_date, end_date, _cap(limit)))


def discovery_timeline(start_date: str, end_date: str):
    """When new artists entered the rotation, and whether they stuck."""
    return _run_query(f"""
        SELECT period_month::date AS period,
               COUNT(*) FILTER (WHERE is_first_month) AS artists_discovered,
               COUNT(*) AS artists_played,
               ROUND((COUNT(*) FILTER (WHERE is_first_month))::numeric
                     / NULLIF(COUNT(*), 0), 3) AS discovery_rate,
               SUM(plays) AS plays
        FROM {TIMELINE}
        WHERE period_month BETWEEN %s AND %s
        GROUP BY 1
        ORDER BY 1
    """, (start_date, end_date))


def new_artists_discovered(start_date: str, end_date: str, limit: int = 25):
    return _run_query(f"""
        SELECT artist_name, artist_genre, period_month::date AS discovered_in,
               plays AS plays_that_month
        FROM {TIMELINE}
        WHERE is_first_month
          AND period_month BETWEEN %s AND %s
        ORDER BY plays DESC
        LIMIT %s
    """, (start_date, end_date, _cap(limit)))


def playlist_quality(verdict: Optional[str] = None, saved_only: bool = True,
                     limit: int = 25):
    """Keep/drop recommendations for the Liked Songs library.

    saved_only defaults true: a track you abandon but never saved is taste, not
    a playlist defect worth acting on.
    """
    sql = f"""
        SELECT track_name, artist_name, artist_genre, plays,
               ROUND(completion_rate::numeric, 3) AS completion_rate,
               ROUND(skip_rate::numeric, 3) AS skip_rate,
               ROUND(total_minutes::numeric, 1) AS total_minutes,
               is_saved, verdict, last_played
        FROM {TRACK_QUALITY}
        WHERE 1 = 1
    """
    params = []
    if saved_only:
        sql += " AND is_saved"
    if verdict:
        sql += " AND verdict = %s"
        params.append(verdict)
    sql += " ORDER BY completion_rate ASC, plays DESC LIMIT %s"
    params.append(_cap(limit))
    return _run_query(sql, tuple(params))


def wrapped(year: int):
    """A year in one call, so Claude does not have to stitch six tools."""
    start, end = f"{int(year)}-01-01", f"{int(year)}-12-31"
    return {
        "year": int(year),
        "totals": total_listens(start, end),
        "top_artists": top_artists(start, end, 10),
        "top_songs": top_songs(start, end, 10),
        "top_genres": top_genres(start, end, 10),
        "artists_discovered": new_artists_discovered(start, end, 10),
        "listening_by_month": listening_time(start, end, "month"),
    }


# =======================================================================
# Global scope -- gold.*, ~37k ListenBrainz users
# =======================================================================
#
# duration_ms is only ~26% filled on the public side, so EVERY global measure
# here is a play count. There are deliberately no global "minutes" tools:
# the number would be a quarter of the truth and look authoritative.

def global_top_artists(start_date: str, end_date: str, limit: int = 20):
    return _run_query(f"""
        SELECT artist_name,
               SUM(play_count) AS play_count,
               SUM(distinct_listeners) AS listener_days,
               COUNT(DISTINCT listened_date) AS days_charted
        FROM {ARTIST_DAILY}
        WHERE listened_date BETWEEN %s AND %s
        GROUP BY artist_name
        ORDER BY play_count DESC
        LIMIT %s
    """, (start_date, end_date, _cap(limit)))


def global_artist_growth(limit: int = 20, direction: str = "rising",
                         artist_filter: Optional[str] = None):
    """Week-over-week movers. Ordered on the absolute change, not the
    percentage: percentage change is dominated by artists going 1 play -> 20."""
    order = "DESC" if direction != "falling" else "ASC"
    sql = f"""
        SELECT artist_name, listened_date, play_count,
               prev_week_play_count, week_over_week_change,
               ROUND(week_over_week_pct_change::numeric, 1) AS week_over_week_pct_change,
               ROUND(rolling_7day_avg::numeric, 1) AS rolling_7day_avg
        FROM {ARTIST_GROWTH}
        WHERE listened_date = (SELECT MAX(listened_date) FROM {ARTIST_GROWTH})
          AND week_over_week_change IS NOT NULL
    """
    params = []
    if artist_filter:
        sql += " AND artist_name ILIKE %s"
        params.append(f"%{artist_filter}%")
    sql += f" ORDER BY week_over_week_change {order} LIMIT %s"
    params.append(_cap(limit))
    return _run_query(sql, tuple(params))


def global_artist_lifecycle(status: Optional[str] = None, limit: int = 20,
                            artist_filter: Optional[str] = None):
    sql = f"""
        SELECT artist_name, status, first_seen, last_seen, peak_date,
               total_plays, recent_plays, prior_plays, active_days,
               days_since_last_play,
               ROUND(current_vs_peak_ratio::numeric, 3) AS current_vs_peak_ratio
        FROM {ARTIST_LIFECYCLE}
        WHERE 1 = 1
    """
    params = []
    if status:
        sql += " AND status = %s"
        params.append(status)
    if artist_filter:
        sql += " AND artist_name ILIKE %s"
        params.append(f"%{artist_filter}%")
    sql += " ORDER BY total_plays DESC LIMIT %s"
    params.append(_cap(limit))
    return _run_query(sql, tuple(params))


def global_artist_loyalty(limit: int = 20, artist_filter: Optional[str] = None):
    """Share of an artist's listeners who came back for a second play."""
    sql = f"""
        SELECT artist_name, distinct_listeners, repeat_listeners,
               ROUND(repeat_listener_ratio::numeric, 3) AS repeat_listener_ratio,
               total_plays
        FROM {ARTIST_LOYALTY}
        WHERE 1 = 1
    """
    params = []
    if artist_filter:
        sql += " AND artist_name ILIKE %s"
        params.append(f"%{artist_filter}%")
    sql += " ORDER BY repeat_listener_ratio DESC, distinct_listeners DESC LIMIT %s"
    params.append(_cap(limit))
    return _run_query(sql, tuple(params))


def global_discovery_trend(limit: int = 30):
    return _run_query(f"""
        SELECT listened_date, discoveries, plays,
               ROUND(discovery_rate::numeric, 4) AS discovery_rate
        FROM {DISCOVERY}
        ORDER BY listened_date DESC
        LIMIT %s
    """, (_cap(limit),))


def global_retention(limit: int = 20):
    """Rolling week-to-week retention. retention_rate is NULL, not zero, for
    weeks whose following week is only partially observed."""
    return _run_query(f"""
        SELECT week_start, active_users, retained_users,
               ROUND(retention_rate::numeric, 4) AS retention_rate
        FROM {RETENTION}
        ORDER BY week_start DESC
        LIMIT %s
    """, (_cap(limit),))


def global_cohort_retention(limit: int = 24, min_cohort_size: int = 50):
    """Survival by TRUE birth cohort: of the users whose first-ever listen was
    in month M, the share still listening in the observation window.

    CENSUS COHORTS ONLY. rpt_cohort_retention also carries a `post_export`
    bucket -- users who arrived after the census cut, whose survival is ~99% by
    construction because they are only visible at all through listens inside
    the window. It is in the mart so the population reconciles; surfacing it
    here would hand Claude a 99% "retention" figure with no way to know it is
    an artefact.

    NOT a D1/D7/D30 curve. Cohorts run 2002-2026 while the dumps observe ~30
    dense days at the end, so no cohort's own first weeks are visible. What is
    measurable is survival against tenure -- months_since_cohort is the x-axis.
    """
    return _run_query(f"""
        SELECT cohort_month, months_since_cohort, cohort_size, active_users,
               ROUND(survival_rate::numeric, 4) AS survival_rate
        FROM {COHORTS}
        WHERE cohort_kind = 'census'
          AND cohort_size >= %s
        ORDER BY cohort_month DESC
        LIMIT %s
    """, (max(0, int(min_cohort_size or 0)), _cap(limit)))


# =======================================================================
# Cross-scope
# =======================================================================

def recommend_trending_for_me(limit: int = 15, lookback_months: int = 12,
                              min_listeners: int = 50):
    """Artists the co-listening graph recommends for this person, excluding
    everyone they already play.

    PHASE 4 SWAPPED THE BODY, NOT THE INTERFACE. The name, the parameters and
    their defaults are unchanged, so the tool schema, the system prompt and
    every question already phrased against it keep working. What changed is
    where the candidates come from:

        was  -- my genre MIX against gold.rpt_artist_lifecycle risers. Genre
                was the bridge because it was the only attribute both scopes
                shared, and it is coarse: "alternative rock" is millions of
                artists, so the ranking fell back to global popularity.
        now  -- gold.rpt_recommendations, built from artist co-occurrence over
                141M listens: neighbours of the artists this person actually
                plays, by who else plays them. 'me' is a user_id there like any
                other, with no special-case path.

    Genre and lifecycle are still read, now as ANNOTATION rather than as the
    selection mechanism -- an answer that says "and this is 22% of your
    listening" is a better answer than a bare list, and it costs a hash join
    against tables already in Postgres.

    THE {PLAYS} ANTI-JOIN IS NOT REDUNDANT with the model's own exclusion, and
    the reason is a gap between the two halves of the personal history, not a
    weakness in the graph. rpt_recommendations excludes every artist the user
    has played in unified_listen_events -- all of them, not just their top 50.
    But 'me' enters that fact through stg_personal_listens, which reads
    staging.stg_songs and NOTHING ELSE. The Extended Streaming History export
    lives in models/personal/ and never joins the union, so 2020-12-11 to
    2024-10-19 -- the entire period where this person's listening is richest --
    is invisible to the graph's exclusion. fct_personal_plays carries both
    halves. Without this anti-join the bot would recommend artists off the
    export as if they were new.
    """
    return _run_query(f"""
        WITH my_genres AS (
            SELECT artist_genre,
                   SUM(plays) AS my_plays,
                   ROUND((SUM(plays)::numeric
                          / NULLIF(SUM(SUM(plays)) OVER (), 0)), 4) AS my_share
            FROM {TIMELINE}
            WHERE artist_genre IS NOT NULL
              AND period_month >= (
                    SELECT MAX(period_month) FROM {TIMELINE}
                  ) - (%s * INTERVAL '1 month')
            GROUP BY artist_genre
        ),
        my_artists AS (
            SELECT DISTINCT artist_name FROM {PLAYS} WHERE artist_name IS NOT NULL
        ),
        -- Genre for the GLOBAL side must come from the global dim, not from
        -- the personal fact. Deriving it from {PLAYS} restricts candidates to
        -- artists already in the play history, which the anti-join below then
        -- removes -- the query returns zero rows by construction. Both sides
        -- resolve genre from the same Last.fm backfill, so the join is
        -- apples to apples.
        genre_of AS (
            SELECT artist_name, artist_genre FROM {ARTIST_GENRE}
        )
        -- READ STRAIGHT FROM THE MART, NO ROLLUP. rpt_recommendations is
        -- grained (user_id, artist_name) -- see plan.md's frozen Phase 4
        -- contract -- so 'me' has at most one row per artist and there is
        -- nothing to collapse. An earlier version wrapped this in
        -- MAX(score) GROUP BY artist_name on the assumption that the mart was
        -- grained per (source, user_id) and that this person's two sources
        -- ('spotify' and the 'lastfm-api' backfill) would each contribute a
        -- row. They do not: int_user_top_artists carries no source column.
        -- That aggregate defended against a duplicate the grain forbids, and
        -- it cost the three explainability columns below, which cannot
        -- survive a GROUP BY that does not include them.
        SELECT r.artist_name,
               -- top_anchor is the whole reason this reads better than the
               -- genre bridge it replaced: a recommendation that names the
               -- artist it came from is one the person can judge.
               r.top_anchor AS because_you_listen_to,
               r.n_anchors  AS matched_this_many_of_my_artists,
               ROUND(r.score::numeric, 4) AS recommendation_score,
               g.artist_genre,
               mg.my_share AS my_share_of_that_genre,
               l.status,
               l.recent_plays AS global_recent_plays,
               lo.distinct_listeners AS global_listeners,
               ROUND(lo.repeat_listener_ratio::numeric, 3) AS global_loyalty
        FROM {RECOMMENDATIONS} r
        -- Every join below is LEFT. The graph, not genre, decides who is
        -- recommended: an artist Last.fm could not classify (3 in 100) is
        -- still a valid recommendation, and an inner join would silently
        -- drop it.
        --
        -- The min_listeners floor below is the ONE deliberate exception, and
        -- it is a caller-supplied quality knob rather than a join artefact.
        -- Measured over the real mart (724,566 recommendations, 36,481
        -- users): every recommended artist is present in the loyalty mart, so
        -- the COALESCE never fires on a NULL, and the default floor of 50
        -- keeps 701,587 of them -- 19.23 of 19.86 per user on average, with 2
        -- users out of 36,481 left with none. Lower min_listeners to widen it.
        LEFT JOIN genre_of  g  ON g.artist_name = r.artist_name
        LEFT JOIN my_genres mg ON mg.artist_genre = g.artist_genre
        LEFT JOIN {ARTIST_LIFECYCLE} l  ON l.artist_name  = r.artist_name
        LEFT JOIN {ARTIST_LOYALTY}   lo ON lo.artist_name = r.artist_name
        WHERE r.user_id = 'me'
          AND r.artist_name NOT IN (SELECT artist_name FROM my_artists)
          AND COALESCE(lo.distinct_listeners, 0) >= %s
        -- rec_rank is the mart's own ordering, already computed per user.
        ORDER BY r.rec_rank
        LIMIT %s
    """, (max(1, int(lookback_months or 12)), max(0, int(min_listeners or 0)), _cap(limit)))


# =======================================================================
# Dispatch
# =======================================================================
#
# A dict, not an if/elif ladder. The ladder was 40 lines for 8 tools and would
# have been ~110 for these; every branch was `out = fn(kwargs["a"], ...)`,
# restating a signature Python already knows. Keyword names in the tool schemas
# match the function parameters, so the call is just fn(**kwargs).
TOOL_FUNCS = {
    # personal
    "date_range_available": date_range_available,
    "total_listens": total_listens,
    "top_artists": top_artists,
    "top_songs": top_songs,
    "top_genres": top_genres,
    "listening_activity_by_date": listening_activity_by_date,
    "recent_tracks": recent_tracks,
    "artist_genres": artist_genres,
    "listening_time": listening_time,
    "skip_and_completion": skip_and_completion,
    "listening_context": listening_context,
    "listening_sessions": listening_sessions,
    "taste_timeline": taste_timeline,
    "discovery_timeline": discovery_timeline,
    "new_artists_discovered": new_artists_discovered,
    "playlist_quality": playlist_quality,
    "wrapped": wrapped,
    # global
    "global_top_artists": global_top_artists,
    "global_artist_growth": global_artist_growth,
    "global_artist_lifecycle": global_artist_lifecycle,
    "global_artist_loyalty": global_artist_loyalty,
    "global_discovery_trend": global_discovery_trend,
    "global_retention": global_retention,
    "global_cohort_retention": global_cohort_retention,
    # cross-scope
    "recommend_trending_for_me": recommend_trending_for_me,
}


def run_tool(name: str, **kwargs) -> str:
    """Execute a named tool and return JSON for Claude.

    Errors are returned rather than raised: a failed tool call should let the
    model apologise or try another route, not kill the Slack thread.
    """
    fn = TOOL_FUNCS.get(name)
    if fn is None:
        return json.dumps({"error": f"Unknown tool: {name}"})
    try:
        return json.dumps(fn(**kwargs), default=str)
    except TypeError as e:
        # Almost always Claude inventing or omitting an argument.
        return json.dumps({"error": f"Bad arguments for {name}: {e}"})
    except Exception as e:
        return json.dumps({"error": str(e)})
