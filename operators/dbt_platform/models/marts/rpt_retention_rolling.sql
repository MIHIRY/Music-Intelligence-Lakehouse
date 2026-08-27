-- Rolling week-over-week retention: of the users active in week W, how many
-- were active again in W+1.
--
-- WHY THIS INSTEAD OF COHORT RETENTION. Cohort retention needs a birth event
-- and this data has none. Incremental dumps give a ~30-day observation window,
-- so a user's first OBSERVED listen is mostly just when the window opened:
-- 81.4% of users (30,598 / 37,569) have their earliest listen inside it. A
-- cohort chart built on that would plot the ingest boundary and call it a
-- signup surge. Rolling retention never asks when anyone joined, so the
-- censoring cannot reach it. dim_users.first_seen carries the same warning.
--
-- Restore true cohorts only once a real birth date exists -- the full export at
-- fullexport/ carries all history and yields a genuine per-user first listen.

{% set window_days = var('intel_window_days', 30) %}

with bounds as (

    -- Anchored to the data, not current_date: see int_artist_daily_dense.
    select max(listened_date) as max_date from {{ ref('unified_listen_events') }}

),

weekly_active as (

    -- One row per user per week they listened at all. DISTINCT over
    -- (source, user_id) because a listener is an identity on a service; the
    -- same user_id on two sources is two people as far as this data knows.
    select distinct
        e.source,
        e.user_id,
        date_trunc('week', e.listened_date) as week_start
    from {{ ref('unified_listen_events') }} e
    cross join bounds b
    where e.listened_date > b.max_date - {{ window_days }}

),

active as (

    select week_start, count(*) as active_users
    from weekly_active
    group by week_start

),

returned as (

    select
        a.week_start,
        count(*) as retained_users
    from weekly_active a
    join weekly_active b
      on  b.source     = a.source
      and b.user_id    = a.user_id
      and b.week_start = a.week_start + interval 7 day
    group by a.week_start

)

select
    a.week_start,
    a.active_users,

    -- NULL, NOT ZERO, when the following week is not fully observed.
    --
    -- Two distinct failures live here. The newest week has no successor at all,
    -- so a 0 would paint a total-churn cliff on the most-looked-at bar of the
    -- chart. Subtler: the week BEFORE it is retained into a PARTIAL week --
    -- max_date lands mid-week, so users get 1 or 2 days to return instead of 7,
    -- and retention reads far below the truth while looking perfectly
    -- plausible. Both are ruled out by requiring the whole successor week
    -- (week_start + 7 .. week_start + 13) to be within the observed range.
    case when a.week_start + interval 13 day <= b.max_date
         then coalesce(r.retained_users, 0)
    end as retained_users,

    case when a.week_start + interval 13 day <= b.max_date
         then round(coalesce(r.retained_users, 0) * 1.0 / a.active_users, 4)
    end as retention_rate

from active a
cross join bounds b
left join returned r on r.week_start = a.week_start

-- DROP A PARTIAL FIRST WEEK ENTIRELY. Mirror of the right-edge guard above.
-- The window opens at max_date - {{ window_days - 1 }}, which is rarely a
-- Monday, so the earliest date_trunc('week') bucket observes only part of its
-- seven days. Its successor week IS fully observed, so the right-edge guard
-- passes it through -- but its denominator is only the users who happened to
-- listen inside that sliver, a self-selected heavy-listener subset, while the
-- numerator gets a whole week to return in. The published rate reads high and
-- active_users shows a dip on the leftmost bar that is an artefact of where
-- the window happens to start. A partial week is not a week.
where a.week_start >= b.max_date - {{ window_days - 1 }}
