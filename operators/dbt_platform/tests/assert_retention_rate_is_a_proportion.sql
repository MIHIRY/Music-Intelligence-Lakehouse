-- Null is expected and correct for weeks whose successor week is not fully
-- observed; this only checks the non-null ones.
select week_start, active_users, retained_users, retention_rate
from {{ ref('rpt_retention_rolling') }}
where retention_rate is not null
  and (retention_rate < 0 or retention_rate > 1 or retained_users > active_users)
