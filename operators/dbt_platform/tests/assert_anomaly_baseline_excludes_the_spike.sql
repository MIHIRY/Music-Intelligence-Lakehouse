-- The baseline must be computed from the days BEFORE the spike, never
-- including it. If the current day is inside its own window, a large spike
-- drags the mean up and the standard deviation with it, suppressing the very
-- z-score meant to detect it -- the bigger the anomaly, the more it hides.
--
-- Detectable without recomputing: a row whose play_count sits inside its own
-- baseline mean +/- stddev cannot legitimately be a >3-sigma outlier.
select
    artist_name,
    listened_date,
    play_count,
    baseline_mean,
    baseline_stddev,
    z_score
from {{ ref('rpt_anomalies') }}
where abs(play_count - baseline_mean) <= baseline_stddev
