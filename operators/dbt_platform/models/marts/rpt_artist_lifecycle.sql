-- Where each artist sits in its own arc: emerging / peaking / declining /
-- dormant.
--
-- Reads fct_artist_daily over ALL HISTORY (2005-2026), not the 90-day dense
-- window: first_seen and peak are only meaningful against the whole record.
-- This is pure aggregation, so the sparsity that breaks the growth model is
-- harmless here -- min/max/sum do not care about gaps.
--
-- THIS IS WHY THE MODEL LIVES IN DUCKDB. The Postgres export is windowed to
-- 365 days, so first_seen derived from it would be wrong for every artist who
-- started earlier -- which, given listens reach back to 2005, is most of them.

{{ config(materialized='table') }}

{% set min_plays   = var('radar_min_plays', 10) %}
{% set recent_days = var('radar_recent_days', 28) %}
{% set new_days    = var('radar_new_artist_days', 90) %}

with bounds as (

    -- Anchored to the data, not current_date: see int_artist_daily_dense.
    select max(listened_date) as max_date from {{ ref('fct_artist_daily') }}

),

per_artist_day as (

    -- Collapse the per-source grain first. Without this an artist listened to
    -- on both Spotify and ListenBrainz on the same day would present two rows,
    -- and the "peak day" could be one source's half of a bigger day.
    select
        artist_name,
        listened_date,
        sum(play_count) as play_count
    from {{ ref('fct_artist_daily') }}
    group by artist_name, listened_date

),

aggregated as (

    select
        d.artist_name,
        min(d.listened_date) as first_seen,
        max(d.listened_date) as last_seen,
        sum(d.play_count)    as total_plays,
        count(*)             as active_days,
        max(d.play_count)    as peak_plays,

        sum(d.play_count) filter (
            where d.listened_date > b.max_date - {{ recent_days }}
        ) as recent_plays,

        sum(d.play_count) filter (
            where d.listened_date <= b.max_date - {{ recent_days }}
              and d.listened_date >  b.max_date - {{ recent_days * 2 }}
        ) as prior_plays

    from per_artist_day d
    cross join bounds b
    group by d.artist_name

),

peaks as (

    -- Earliest date achieving the artist's maximum daily play count.
    select artist_name, min(listened_date) as peak_date, play_count as peak_plays
    from (
        select
            artist_name,
            listened_date,
            play_count,
            max(play_count) over (partition by artist_name) as max_plays
        from per_artist_day
    )
    where play_count = max_plays
    group by artist_name, play_count

),

final as (

    select
        a.artist_name,
        a.first_seen,
        a.last_seen,
        p.peak_date,
        a.peak_plays,
        a.total_plays,
        a.active_days,
        coalesce(a.recent_plays, 0) as recent_plays,
        coalesce(a.prior_plays, 0)  as prior_plays,
        date_diff('day', a.last_seen, b.max_date) as days_since_last_play,

        -- Recent daily average against the best day ever. 1.0 means the artist
        -- is sustaining its all-time peak; 0.1 means a tenth of it.
        case when a.peak_plays > 0
             then round(
                 (coalesce(a.recent_plays, 0) / {{ recent_days }}.0) / a.peak_plays, 4)
        end as current_vs_peak_ratio,

        -- Evaluated in order; the first match wins, so the branches are
        -- mutually exclusive by construction and cannot fall through to null.
        case
            -- Nothing at all recently: the artist has gone quiet.
            when date_diff('day', a.last_seen, b.max_date) > {{ recent_days }}
                then 'dormant'
            -- First appeared recently and still climbing.
            when a.first_seen > b.max_date - {{ new_days }}
                 and coalesce(a.recent_plays, 0) >= coalesce(a.prior_plays, 0)
                then 'emerging'
            -- Holding at or near its all-time high.
            when a.peak_plays > 0
                 and (coalesce(a.recent_plays, 0) / {{ recent_days }}.0) / a.peak_plays >= 0.8
                then 'peaking'
            -- Still active, but below where it has been.
            else 'declining'
        end as status

    from aggregated a
    join peaks p on p.artist_name = a.artist_name
    cross join bounds b
    where a.total_plays >= {{ min_plays }}

)

select
    artist_name,
    first_seen,
    last_seen,
    peak_date,
    peak_plays,
    total_plays,
    active_days,
    recent_plays,
    prior_plays,
    days_since_last_play,
    current_vs_peak_ratio,
    status
from final
