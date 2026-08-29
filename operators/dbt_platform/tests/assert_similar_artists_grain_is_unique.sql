-- One row per (artist_name, similar_artist). The union that symmetrises the
-- pair table is the obvious place for a duplicate to enter.
select artist_name, similar_artist, count(*) as n
from {{ ref('rpt_similar_artists') }}
group by artist_name, similar_artist
having count(*) > 1
