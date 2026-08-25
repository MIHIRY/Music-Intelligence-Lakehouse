-- Dense artist x date series. The foundation every Radar trend is computed on.
--
-- WHY THIS EXISTS: fct_artist_daily is sparse -- a row exists only where plays
-- happened. Measured: 59% of artists (242,607) appear on exactly ONE day, and
-- only 2.5% appear on 50+ days. Over sparse rows,
-- `lag(play_count) over (order by listened_date)` returns the last day that had
-- plays, not yesterday, so day-over-day change silently compares across gaps of
-- arbitrary length. `rows between 27 preceding` spans 28 *rows*, not 28 days,
-- so the anomaly baseline is equally wrong. Filling gaps with zeros makes every
-- window function downstream mean what its name says.
--
-- Reads fct_artist_daily, never unified_listen_events: the keystone rollup is
-- ~3M rows against ~135M in the fact.

{{ config(materialized='table') }}

{% set window_days = var('radar_window_days', 90) %}
{% set min_plays   = var('radar_min_plays', 10) %}

with bounds as (

    -- Anchored to the newest listen in the data, NOT current_date. If ingestion
    -- falls behind, current_date would append a tail of all-zero days and read
    -- as every artist collapsing to nothing. It also keeps the model
    -- deterministic for a fixed dataset, so tests do not drift with the clock.
    select max(listened_date) as max_date from {{ ref('fct_artist_daily') }}

),

eligible_artists as (

    -- The floor is load-bearing, not tidying. Fully dense over the window is
    -- ~21.5M rows for 238k artists, and the 242k one-day artists cannot have a
    -- trend at all -- a z-score against 89 zeros and one spike is noise, not a
    -- signal. At >= 10 plays this is ~24.7k artists / ~2.2M rows.
    select f.artist_name
    from {{ ref('fct_artist_daily') }} f
    cross join bounds b
    where f.listened_date > b.max_date - {{ window_days }}
    group by f.artist_name
    having sum(f.play_count) >= {{ min_plays }}

),

date_spine as (

    select cast(d as date) as listened_date
    from bounds b,
         unnest(generate_series(
             b.max_date - {{ window_days - 1 }},
             b.max_date,
             interval 1 day
         )) as t(d)

),

actual as (

    -- Summed across `source`: Radar asks "is this artist rising", which is a
    -- question about the artist, not about which service reported the listen.
    select
        f.artist_name,
        f.listened_date,
        sum(f.play_count) as play_count
    from {{ ref('fct_artist_daily') }} f
    cross join bounds b
    where f.listened_date > b.max_date - {{ window_days }}
    group by f.artist_name, f.listened_date

),

artist_start as (

    -- Each artist's series starts at their FIRST in-window play, not at the
    -- window edge. Spanning the full window for everyone fabricates zero-play
    -- rows for dates before the artist appeared at all, which (a) consumers
    -- cannot tell apart from "released nothing that day", and (b) silently
    -- destroys debut detection: a first-ever spike gets scored against an
    -- all-zero baseline, so the `baseline_stddev > 0` and
    -- `baseline_mean >= 1.0` guards in rpt_anomalies drop exactly the most
    -- interesting rows.
    select artist_name, min(listened_date) as first_in_window
    from actual
    group by artist_name

)

select
    a.artist_name,
    s.listened_date,
    coalesce(x.play_count, 0) as play_count

from eligible_artists a
join artist_start st on st.artist_name = a.artist_name
join date_spine s on s.listened_date >= st.first_in_window
left join actual x
    on  x.artist_name   = a.artist_name
    and x.listened_date = s.listened_date
