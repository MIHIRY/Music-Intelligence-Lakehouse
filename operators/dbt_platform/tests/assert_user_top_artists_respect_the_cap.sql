-- The per-user cap is the bound that makes the Phase 4 self-join finite. A
-- unit test pins it on fixtures; this pins it on the real 141M-row fact, where
-- a regression would otherwise surface only as a build that never finishes.
select user_id, count(*) as n
from {{ ref('int_user_top_artists') }}
group by user_id
having count(*) > {{ var('graph_user_top_artists', 50) }}
