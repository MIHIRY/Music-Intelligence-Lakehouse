-- One row per artist. Louvain assigns each node exactly one community, so a
-- duplicate means the Parquet was written twice or the partition is torn.
select artist_name, count(*) as n
from {{ ref('dim_artist_communities') }}
group by artist_name
having count(*) > 1
