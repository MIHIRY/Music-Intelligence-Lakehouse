-- artist_a < artist_b upstream makes a self-pair impossible, so this is a
-- guard on that invariant holding all the way through the symmetrising union.
select artist_name
from {{ ref('rpt_similar_artists') }}
where artist_name = similar_artist
