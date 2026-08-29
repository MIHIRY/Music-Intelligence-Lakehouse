-- Cosine cannot exceed 1. If it does, the denominator was counted over a
-- different population than pair_count -- the one arithmetic mistake in this
-- model that leaves the ordering intact and so passes every eyeball check.
select artist_name, similar_artist, similarity
from {{ ref('rpt_similar_artists') }}
where similarity <= 0 or similarity > 1
