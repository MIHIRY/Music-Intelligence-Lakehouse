select artist_name, listened_date, count(*) as n
from {{ ref('rpt_anomalies') }}
group by artist_name, listened_date
having count(*) > 1
