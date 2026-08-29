-- artist_a < artist_b is what guarantees each unordered pair exists once.
-- If this ever returns rows, the join condition has become `<>` or `!=` and
-- every pair is double-counted -- which no similarity test would catch,
-- because cosine over uniformly doubled counts still looks reasonable.
select artist_a, artist_b
from {{ ref('fct_artist_pairs') }}
where artist_a >= artist_b
