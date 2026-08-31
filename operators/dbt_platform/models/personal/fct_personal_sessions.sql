-- When and how long do I listen? Grain: session_seq.
--
-- Same 30-minute-gap rule as the platform's fct_sessions, and it reuses the
-- same var so the two can never drift: a gap STRICTLY GREATER than the
-- threshold opens a new session, so a gap of exactly 30:00 stays inside one.
--
-- Two things the platform's sessions cannot have, both of which come from the
-- export:
--
--   1. Real minutes. sum(ms_played) is time actually listened. The platform
--      side can only count plays, because ListenBrainz duration_ms is ~26%
--      filled.
--   2. Correct local time. session_start_local drives the calendar and
--      hour-of-week heatmaps; the UTC hour is meaningless for a history split
--      between India and the US.
--
-- No user_id partition: this lane is one person by construction. The platform
-- model partitions by (source, user_id) because it holds ~37k of them.

with plays as (

    select *
    from {{ ref('fct_personal_plays') }}
    where listened_at is not null

),

marked as (

    select
        *,
        -- The first play has a null lag, which makes the comparison null, so
        -- coalesce opens a session on it explicitly rather than letting the
        -- row fall through with a null flag.
        -- INTERVAL comparison, not date_diff('minute', ...). date_diff counts
        -- minute BOUNDARIES CROSSED, so a 30:59 gap evaluates to 30 and two
        -- genuinely separate sessions silently merge. Caught by
        -- test_gap_greater_than_30_minutes_opens_a_new_session. This matches
        -- how the platform's fct_sessions does it.
        coalesce(
            listened_at - lag(listened_at) over (order by listened_at, track_id)
                > interval {{ var('intel_session_gap_minutes') }} minute,
            true
        ) as is_session_start

    from plays

),

sequenced as (

    select
        *,
        -- Running count of boundaries = a dense session number. The window
        -- must carry the SAME order as the lag above, or a session id can be
        -- assigned against a different row ordering than the gap that defined
        -- it.
        sum(case when is_session_start then 1 else 0 end) over (
            order by listened_at, track_id
            rows between unbounded preceding and current row
        ) as session_seq

    from marked

)

select
    session_seq,

    min(listened_at)                    as session_start,
    max(listened_at)                    as session_end,
    min(listened_at_local)              as session_start_local,

    -- Wall-clock span from first play to last. NOT the same as
    -- minutes_played: it excludes the final track's duration and includes any
    -- sub-threshold pauses inside the session.
    date_diff('minute', min(listened_at), max(listened_at))
                                        as span_minutes,

    -- Actual time listened. Null-safe: sum ignores nulls, so a session made
    -- entirely of API rows yields null rather than a fake zero.
    --
    -- A session that STRADDLES the export cut-over is the one case this
    -- number is not the whole session: sum ignores the API rows' nulls and
    -- returns the export half only, which looks like a real total rather than
    -- a partial one. Reachable for at most a single session -- an API play
    -- within the gap threshold of the last export play on 2024-10-19 --
    -- so it is signalled rather than corrected: compare detailed_listens with
    -- listen_count, and treat minutes_played as complete only when they match.
    sum(minutes_played)                 as minutes_played,

    count(*)                            as listen_count,
    count(distinct track_id)            as distinct_tracks,
    count(distinct artist_name)         as distinct_artists,
    count(*) filter (where is_completed)      as completions,
    count(*) filter (where has_playback_detail) as detailed_listens,

    -- Heatmap axes, from LOCAL time. 0 = Sunday, matching the hourly
    -- project's rpt_hour_of_week day_num convention.
    extract(dow  from min(listened_at_local))  as start_day_of_week,
    extract(hour from min(listened_at_local))  as start_hour_local,
    cast(min(listened_at_local) as date)       as start_date_local

from sequenced
group by session_seq
