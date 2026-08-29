-- One row per (cohort_month, cohort_kind). cohort_kind is in the grain because
-- the post-cut arrivals are stamped with the export cut month, which a real
-- census cohort also occupies -- grouping on cohort_month alone would merge a
-- bucket whose survival_rate is ~1.0 by construction into a genuine cohort.
select cohort_month, cohort_kind, count(*) as n
from {{ ref('rpt_cohort_retention') }}
group by cohort_month, cohort_kind
having count(*) > 1
