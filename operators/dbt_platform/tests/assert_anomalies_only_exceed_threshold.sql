-- The report must contain only genuine outliers. A row at |z| <= 3 means the
-- filter and the reported score disagree, which would quietly widen the
-- definition of "anomaly" beyond what the plan fixes it at.
select artist_name, listened_date, z_score
from {{ ref('rpt_anomalies') }}
where z_score is null
   or not isfinite(z_score)
   or abs(z_score) <= {{ var('radar_anomaly_z_threshold', 3) }}
