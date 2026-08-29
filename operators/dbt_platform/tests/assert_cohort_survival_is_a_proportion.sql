-- active_users is a subset of cohort_size by construction: both are counted
-- over the same population, one of them with a filter. A value outside 0..1
-- means numerator and denominator are counting different populations -- the
-- failure mode if the census left join ever became an inner join and started
-- dropping the churned users the denominator exists to keep.
select cohort_month, cohort_kind, cohort_size, active_users, survival_rate
from {{ ref('rpt_cohort_retention') }}
where cohort_size <= 0
   or active_users < 0
   or active_users > cohort_size
   or survival_rate < 0
   or survival_rate > 1
