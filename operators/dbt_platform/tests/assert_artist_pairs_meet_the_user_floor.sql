-- The floor bounds the table. Losing it does not fail, it multiplies the row
-- count by roughly an order of magnitude and slows every model downstream.
select artist_a, artist_b, pair_count
from {{ ref('fct_artist_pairs') }}
where pair_count < {{ var('graph_min_pair_users', 5) }}
