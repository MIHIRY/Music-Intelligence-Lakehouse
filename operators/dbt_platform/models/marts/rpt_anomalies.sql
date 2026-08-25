-- Days where an artist's play count broke sharply from its own recent
-- baseline. z-score against a trailing 28-day mean, flagged at |z| > 3.
--
-- The plan fixes this definition deliberately. "Detect anomalies" left
-- open-ended is a research project; a z-score against a rolling mean is a
-- report you can ship and reason about.
--
-- Reads int_artist_daily_dense: on the sparse rollup `rows between 28
-- preceding` would span 28 rows-with-plays rather than 28 days, so the
-- baseline would silently stretch across months for most artists.

{{ config(materialized='table') }}

{% set baseline_days = var('radar_anomaly_baseline_days', 28) %}
{% set min_baseline  = var('radar_anomaly_min_baseline', 1.0) %}
{% set threshold     = var('radar_anomaly_z_threshold', 3) %}

with dense as (

    select * from {{ ref('int_artist_daily_dense') }}

),

with_baseline as (

    select
        artist_name,
        listened_date,
        play_count,

        -- `28 preceding and 1 PRECEDING` -- the current day is deliberately
        -- OUTSIDE its own baseline. Including it lets a spike inflate the mean
        -- and the standard deviation it is being measured against, so the
        -- larger the anomaly the more it suppresses its own score. That is the
        -- classic way this metric silently stops working.
        avg(play_count)         over w as baseline_mean,
        stddev_samp(play_count) over w as baseline_stddev,
        count(*)                over w as baseline_days

    from dense
    window w as (
        partition by artist_name
        order by listened_date
        rows between {{ baseline_days }} preceding and 1 preceding
    )

),

scored as (

    select
        artist_name,
        listened_date,
        play_count,
        round(baseline_mean, 3)   as baseline_mean,
        round(baseline_stddev, 3) as baseline_stddev,
        round((play_count - baseline_mean) / baseline_stddev, 3) as z_score

    from with_baseline
    where
        -- A partial window at the start of the series gives an unstable mean.
        baseline_days >= {{ baseline_days }}

        -- Zero variance means every baseline day was identical, so the z-score
        -- is a division by zero rather than an infinitely strong signal.
        and baseline_stddev > 0

        -- Without a floor this floods. The dense series is mostly zeros: an
        -- artist averaging 0.1 plays/day has a near-zero standard deviation, so
        -- a single ordinary play scores as a massive outlier. The floor asks
        -- for a baseline of real, sustained listening before calling anything
        -- anomalous.
        and baseline_mean >= {{ min_baseline }}

)

select
    artist_name,
    listened_date,
    play_count,
    baseline_mean,
    baseline_stddev,
    z_score,
    case when z_score > 0 then 'spike' else 'drop' end as direction

from scored
where abs(z_score) > {{ threshold }}
