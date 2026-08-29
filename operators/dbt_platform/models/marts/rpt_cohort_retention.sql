-- TRUE cohort retention. One row per (cohort_month, cohort_kind).
--
-- WHY THIS CAN EXIST NOW AND COULD NOT BEFORE. Cohort retention needs a birth
-- event. Every "first seen" derivable from the incremental dumps is really
-- "the earliest listen a dump happened to carry": 81.4% of users have theirs
-- inside the ~30-day dense window, and a cohort chart built on that plots the
-- ingest boundary and calls it a signup surge. rpt_retention_rolling exists
-- precisely to sidestep that. The full-export census
-- (silver.user_first_seen, 82,342 users, cut 2026-07-12) is a genuine first
-- listen per user, so cohorts built on IT are not censored.
--
-- WHAT IS MEASURED IS SURVIVAL, NOT A D1/D7/D30 TRIANGLE. Cohorts span
-- 2002-2026 but the dumps only observe ~30 dense days at the end. Nobody's
-- first week is observable, so a per-period triangle is unbuildable and always
-- will be -- each new dump adds one dense day at the front, not history at the
-- back. What IS honestly measurable: of the users born in month M, how many
-- were still listening during the observation window. That is a survival curve
-- against tenure, and it is unbiased because the denominator comes from a
-- census rather than from what we happened to ingest.
--
-- THE DENOMINATOR IS THE CENSUS, NOT SILVER. A census user absent from Silver
-- has not gone missing -- they simply did not listen during the dumps, which
-- is exactly what "did not survive" means. Restricting to Silver users would
-- make every cohort survive at 100% by construction.
--
-- THE 17.7% OF SILVER USERS THE CENSUS DOES NOT CARRY are handled as a
-- separate cohort_kind, never merged into a month:
--   * they are provably absent from an export cut 2026-07-12, so they arrived
--     after it -- the census settles that, it is not an assumption;
--   * their first OBSERVED listen is not their arrival either, because a new
--     user can backfill listens from 2005 on their first day. Nothing narrows
--     their birth date beyond "after the cut".
-- So they land in one bucket, stamped with the cut month and
-- cohort_kind = 'post_export'. Their survival rate is near 1.0 by construction
-- (they are only visible BECAUSE they listened in the window) and is reported
-- so the bucket cannot be mistaken for a real cohort.
--
-- WHY THIS READS silver.listens RATHER THAN unified_listen_events. The census
-- is keyed on lb_user_id, which stg_lb_listens drops; carrying it into the
-- fact would mean editing both sides of that union plus the fact's select
-- list. The source has both ids side by side. Nothing is lost: the fact's
-- cross-dump dedup and its artist_name guard cannot change a DISTINCT-user
-- count or a max(listened_at), which is all this model asks for.

{% set window_days = var('intel_window_days', 30) %}

with bounds as (

    -- Anchored to the data, never current_date -- same rule as every other
    -- Phase 3 model.
    select max(listened_at) as max_at from {{ source('silver', 'listens') }}

),

observed as (

    -- One row per ListenBrainz user seen in ANY ingested dump, with the last
    -- time they listened. `last_at` is all survival needs: active in the
    -- window is `last_at > max_at - window`.
    select
        lb_user_id,
        max(listened_at) as last_at
    from {{ source('silver', 'listens') }}
    group by lb_user_id

),

census as (

    select lb_user_id, first_seen
    from {{ source('silver', 'user_first_seen') }}

),

cut as (

    -- The census is a snapshot, and its newest first_seen IS the cut date to
    -- the minute. Derived rather than hardcoded so regenerating the census
    -- from a later full export moves the boundary with it. Null when the
    -- census file is the empty local_dev stand-in; the coalesce below then
    -- puts every user in the post_export bucket, which is the truthful answer
    -- when no birth event is known at all.
    select max(first_seen) as export_cut from census

),

population as (

    -- Census users: a real birth month, whether or not they ever show up in
    -- an ingested dump.
    select
        cast(date_trunc('month', c.first_seen) as date) as cohort_month,
        'census'                                        as cohort_kind,
        o.last_at
    from census c
    left join observed o on o.lb_user_id = c.lb_user_id

    union all

    -- Post-cut arrivals: seen in the dumps, absent from the census.
    select
        cast(date_trunc('month', coalesce(x.export_cut, b.max_at)) as date),
        'post_export',
        o.last_at
    from observed o
    cross join cut x
    cross join bounds b
    where not exists (select 1 from census c where c.lb_user_id = o.lb_user_id)

)

select
    p.cohort_month,
    p.cohort_kind,
    count(*)                                                         as cohort_size,
    count(*) filter (
        where p.last_at > b.max_at - interval {{ window_days }} day
    )                                                                as active_users,
    round(count(*) filter (
        where p.last_at > b.max_at - interval {{ window_days }} day
    ) * 1.0 / count(*), 4)                                           as survival_rate,

    -- Whole months between the cohort and the observation window. date_diff is
    -- correct here and not the trap the session models avoid: both sides are
    -- already month starts, so "boundaries crossed" IS the tenure.
    date_diff('month', p.cohort_month, cast(b.max_at as date))       as months_since_cohort

from population p
cross join bounds b
group by p.cohort_month, p.cohort_kind, b.max_at
order by p.cohort_month, p.cohort_kind
