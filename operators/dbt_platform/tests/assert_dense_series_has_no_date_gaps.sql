-- The entire reason int_artist_daily_dense exists.
--
-- fct_artist_daily is sparse: 59% of artists appear on exactly one day, and
-- lag() over those rows returns "the last day with plays", not yesterday. Every
-- DoD/WoW/MoM figure and the 28-day z-score would silently compare across gaps.
--
-- Contiguity alone is not enough to prove the spine is right. If generate_series
-- degenerated -- a bad interval, or a NULL max_date yielding one date -- every
-- artist would have n_rows = span_days = 1 and a contiguity-only test would
-- pass while every downstream window function quietly became NULL. So this also
-- pins the two ends: every series must run TO the newest date in the data, and
-- must not exceed the configured window.

with bounds as (

    select max(listened_date) as max_date from {{ ref('fct_artist_daily') }}

),

per_artist as (

    select
        d.artist_name,
        count(*)                       as n_rows,
        count(distinct d.listened_date) as n_dates,
        min(d.listened_date)           as series_start,
        max(d.listened_date)           as series_end,
        date_diff('day', min(d.listened_date), max(d.listened_date)) + 1 as span_days,
        b.max_date
    from {{ ref('int_artist_daily_dense') }} d
    cross join bounds b
    group by d.artist_name, b.max_date

)

select *
from per_artist
where n_rows   <> span_days                      -- a hole in the series
   or n_dates  <> span_days                      -- a duplicated date
   or series_end <> max_date                     -- series stops short of today
   or span_days > {{ var('radar_window_days', 90) }}   -- spine longer than configured
