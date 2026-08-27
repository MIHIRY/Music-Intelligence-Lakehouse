-- One row per (source, user_id). Grouping on user_id alone would merge a
-- ListenBrainz user named 'me' into the personal history.
select source, user_id, count(*) as n
from {{ ref('dim_users') }}
group by source, user_id
having count(*) > 1
