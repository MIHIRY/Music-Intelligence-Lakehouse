-- One row per artist per day. A duplicate here means the dense series leaked
-- its per-source rows, which would double every growth figure.
select artist_name, listened_date, count(*) as n
from {{ ref('rpt_artist_growth') }}
group by artist_name, listened_date
having count(*) > 1
