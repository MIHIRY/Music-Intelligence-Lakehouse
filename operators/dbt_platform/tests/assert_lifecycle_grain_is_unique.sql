-- One row per artist. fct_artist_daily is grained per source, so a missing
-- aggregation would emit an artist once per source they appear on.
select artist_name, count(*) as n
from {{ ref('rpt_artist_lifecycle') }}
group by artist_name
having count(*) > 1
