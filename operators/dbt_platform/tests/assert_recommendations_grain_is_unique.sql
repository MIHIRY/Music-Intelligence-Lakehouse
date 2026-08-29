-- One row per (user_id, artist_name). The Slack bot reads this mart filtered
-- to user_id = 'me' and does not aggregate; a duplicate would surface as the
-- same artist recommended twice.
select user_id, artist_name, count(*) as n
from {{ ref('rpt_recommendations') }}
group by user_id, artist_name
having count(*) > 1
