-- One row per (user_id, artist_name). fct_artist_pairs counts rows as distinct
-- users, so a duplicate here inflates pair_count without any test downstream
-- noticing.
select user_id, artist_name, count(*) as n
from {{ ref('int_user_top_artists') }}
group by user_id, artist_name
having count(*) > 1
