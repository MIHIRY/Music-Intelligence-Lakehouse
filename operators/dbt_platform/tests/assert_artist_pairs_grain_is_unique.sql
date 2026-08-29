-- One row per (artist_a, artist_b).
select artist_a, artist_b, count(*) as n
from {{ ref('fct_artist_pairs') }}
group by artist_a, artist_b
having count(*) > 1
