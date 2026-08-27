-- Listening sessions. Grain: one row per (source, user_id, session_seq).
--
-- Reads unified_listen_events, NOT fct_artist_daily. Sessionisation needs
-- individual listen timestamps and a daily rollup has thrown them away.
--
-- It is NOT the only Phase 3 model reading the full fact, though it is the
-- most expensive. dim_users, rpt_artist_loyalty and rpt_discovery are all
-- user-grained or user-x-artist-grained, and the keystone rollup carries no
-- user_id at all, so none of them can be served by it. That is a real gap
-- between the keystone pattern and Phase 3's grain, not an oversight -- budget
-- for several full-fact scans per build, not one.
--
-- PARTITION IS (source, user_id), NOT user_id ALONE. user_id is a ListenBrainz
-- username on one side and the literal 'me' on the other, and nothing stops a
-- real ListenBrainz user being named 'me' -- that would splice two different
-- people's listening into shared sessions. Costs one word; pinned by
-- test_same_user_id_on_two_sources_does_not_merge.
--
-- ORDER IS (listened_at, recording_msid), NOT listened_at ALONE. Measured on
-- dump 2638: 3.326% of rows collide on (user_id, listened_at) -- genuine
-- distinct listens submitted in the same second. Ordering by listened_at alone
-- leaves those ties broken arbitrarily, so `sum() over` hands the same listen a
-- different session_seq run to run and the model is non-deterministic. The
-- tiebreaker costs nothing and cannot change a boundary, since a tied pair has
-- a gap of zero either way.
--
-- SCALE: this sorts the whole ~141M-row fact by (source, user_id, listened_at).
-- profiles.yml sets memory_limit and pins threads to 1 so it spills rather than
-- dies. It deliberately does NOT set temp_directory -- see the note there;
-- setting it raises "Cannot switch temporary directory after the current one
-- has been used" once anything has spilled. Spill lands in "<dbfile>.tmp".

{% set gap_minutes = var('intel_session_gap_minutes', 30) %}

with listens as (

    -- Only what sessionisation needs. distinct_artists / distinct_tracks per
    -- session were dropped: nothing consumed them, and two distinct-set hash
    -- aggregations over ~141M rows is a large slice of this model's cost and of
    -- the memory pressure that produced the measured threads: 4 OOM. Add them
    -- back when something actually reads them.
    select source, user_id, listened_at, recording_msid
    from {{ ref('unified_listen_events') }}

),

flagged as (

    -- 1 on every listen that opens a session: either the user's first listen
    -- ever, or one that follows a gap wider than the threshold.
    select
        source,
        user_id,
        listened_at,
        case
            when lag(listened_at) over (
                     partition by source, user_id
                     order by listened_at, recording_msid
                 ) is null
                then 1
            when listened_at - lag(listened_at) over (
                     partition by source, user_id
                     order by listened_at, recording_msid
                 ) > interval {{ gap_minutes }} minute
                then 1
            else 0
        end as opens_session,
        recording_msid
    from listens

),

numbered as (

    -- Running count of session-openers IS the session number: it increments
    -- exactly when a session starts and holds steady inside one.
    select
        source,
        user_id,
        listened_at,
        sum(opens_session) over (
            partition by source, user_id
            order by listened_at, recording_msid
            rows between unbounded preceding and current row
        ) as session_seq
    from flagged

)

select
    source || '|' || user_id || '|' || cast(session_seq as varchar) as session_id,
    source,
    user_id,
    session_seq,
    min(listened_at)                                     as session_start,
    max(listened_at)                                     as session_end,
    count(*)                                             as listen_count,
    date_diff('minute', min(listened_at), max(listened_at)) as duration_minutes

from numbered
group by source, user_id, session_seq
