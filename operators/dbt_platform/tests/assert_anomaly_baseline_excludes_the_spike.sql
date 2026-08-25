-- The baseline must come from the days BEFORE the spike, never including it.
-- If the current day sits inside its own window, a large spike drags the mean
-- and the standard deviation up with it, suppressing the very z-score meant to
-- detect it -- the bigger the anomaly, the better it hides.
--
-- This test INDEPENDENTLY recomputes the trailing baseline from
-- int_artist_daily_dense and compares it to what rpt_anomalies reported.
--
-- An earlier version of this test compared play_count against
-- baseline_mean +/- baseline_stddev using the report's own columns. That could
-- never fail: the model only emits |z| > 3, and z is computed from those same
-- two columns, so the inequality held by construction. Swapping the frame to
-- `28 preceding and current row` would have shifted mean, stddev and z together
-- and the test would still have passed -- false confidence on the one property
-- this model is built around.

with recomputed as (

    select
        artist_name,
        listened_date,
        avg(play_count) over w         as expected_mean,
        stddev_samp(play_count) over w as expected_stddev
    from {{ ref('int_artist_daily_dense') }}
    window w as (
        partition by artist_name
        order by listened_date
        rows between {{ var('radar_anomaly_baseline_days', 28) }} preceding and 1 preceding
    )

)

select
    a.artist_name,
    a.listened_date,
    a.baseline_mean,
    r.expected_mean,
    a.baseline_stddev,
    r.expected_stddev
from {{ ref('rpt_anomalies') }} a
join recomputed r
    on  r.artist_name   = a.artist_name
    and r.listened_date = a.listened_date
-- Rounded to the model's own precision before comparing, so this fails on a
-- changed window frame rather than on floating-point noise.
where round(r.expected_mean, 3)   is distinct from a.baseline_mean
   or round(r.expected_stddev, 3) is distinct from a.baseline_stddev
