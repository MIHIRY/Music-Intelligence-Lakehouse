-- The partial-week guard, checked against real data rather than a fixture. Any
-- week whose successor week is not fully inside the observed range must report
-- null, not a plausible-looking understated rate.
with bounds as (select max(listened_date) as max_date from {{ ref('unified_listen_events') }})
select r.week_start, r.retention_rate
from {{ ref('rpt_retention_rolling') }} r
cross join bounds b
where r.week_start + interval 13 day > b.max_date
  and r.retention_rate is not null
