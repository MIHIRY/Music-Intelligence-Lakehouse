-- Discovery: the first time a user hears an artist. Per-date counts and the
-- share of that day's plays that were discoveries.
--
-- Discovery is per (source, user_id, artist_name), never per artist -- a
-- globally famous artist is still a discovery for whoever is hearing them for
-- the first time.
--
-- CENSORING CAVEAT, READ BEFORE TRUSTING A TREND. "First listen" here means
-- first listen IN THIS DATASET. Incremental dumps only carry a ~30-day window
-- plus partial backfill, so at the start of that window nearly every artist
-- looks new to nearly every user, and the discovery rate is inflated. The
-- inflation decays across the window rather than ending on a single date, so
-- the level is not comparable to a later period's -- the SHAPE within one run
-- is what this model supports.
--
-- Fixing the level needs a genuine per-(user, artist) first listen from the
-- full export, which the per-user first_seen backfill does not collect.
-- dim_users.first_seen and rpt_retention_rolling carry the same warning.
--
-- WHY THIS READS THE FACT AND NOT fct_artist_daily. The keystone could serve
-- `bounds` and `plays` -- summing play_count per date is identical and ~45x
-- cheaper. It is deliberately not used, because dbt requires every ref() to be
-- supplied as a unit-test `given`: routing those two CTEs through the keystone
-- forces a hand-maintained fct_artist_daily fixture into all four unit tests,
-- duplicating play counts the unified fixture already implies. The two would
-- drift and discovery_rate = discoveries/plays would stop verifying anything.
-- Measured: it saves ~40s of a ~4360s build. first_listen has to scan the fact
-- regardless, so this saves one scan of two, not one of one.

{% set window_days = var('intel_window_days', 30) %}

with bounds as (

    select max(listened_date) as max_date from {{ ref('unified_listen_events') }}

),

first_listen as (

    -- Computed over ALL history, then filtered to the window below. Deriving
    -- it from the windowed rows instead would relabel every pre-window artist
    -- as a fresh discovery on the window's first date.
    select
        source,
        user_id,
        artist_name,
        min(listened_at) as discovered_at
    from {{ ref('unified_listen_events') }}
    group by source, user_id, artist_name

),

discoveries as (

    select
        cast(discovered_at as date) as listened_date,
        count(*)                    as discoveries
    from first_listen
    group by 1

),

plays as (

    select
        e.listened_date,
        count(*) as plays
    from {{ ref('unified_listen_events') }} e
    cross join bounds b
    where e.listened_date > b.max_date - {{ window_days }}
    group by e.listened_date

)

select
    p.listened_date,
    coalesce(d.discoveries, 0)                            as discoveries,
    p.plays,
    round(coalesce(d.discoveries, 0) * 1.0 / p.plays, 4)  as discovery_rate

from plays p
left join discoveries d on d.listened_date = p.listened_date
