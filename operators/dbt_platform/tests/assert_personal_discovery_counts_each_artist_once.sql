-- An artist is discovered exactly once, ever. is_first_month is computed from
-- a first-listen CTE over ALL history precisely so that an artist returning
-- after a gap is not re-counted as a new discovery -- the same care
-- rpt_discovery takes on the public side.
select artist_name, count(*) as flagged_months
from {{ ref('rpt_personal_timeline') }}
where is_first_month
group by artist_name
having count(*) > 1
