-- Artist co-occurrence: how many users played BOTH artists.
--
-- The highest-risk model in the project. A naive co-occurrence self-join does
-- not run slowly, it fails to finish, and its output can exceed its input.
-- Every bound is upstream in int_user_top_artists, which is why this file is
-- short: by the time rows reach here they are already capped at 50 per user
-- and restricted to the global top 50k artists.
--
-- Measured on the real 30-dump build before this model was first run:
-- 36,758 users averaging 34.5 capped artists is sum(C(n,2)) = 27,794,294
-- intermediate pairs. That is the number the performance gate needed, computed
-- in closed form from the input rather than extrapolated from a sample.
--
-- NOT exported to Postgres. It is a fact, and exported_marts is aggregates
-- only -- same reason fct_sessions stays in DuckDB.

{{ config(materialized='table') }}

{% set min_users = var('graph_min_pair_users', 5) %}

select
    a.artist_name as artist_a,
    b.artist_name as artist_b,
    -- count(*) IS a distinct-user count: the input is one row per
    -- (user_id, artist_name), so a user can contribute at most one row to any
    -- pair. count(distinct a.user_id) would be identical and far more
    -- expensive across 27.8M groups.
    count(*)      as pair_count

from {{ ref('int_user_top_artists') }} a

join {{ ref('int_user_top_artists') }} b
  on a.user_id = b.user_id
  -- STRICTLY LESS THAN, and this is the de-duplication. `<>` would emit both
  -- (A,B) and (B,A) -- double the rows, every pair counted twice, and nothing
  -- downstream looking wrong.
 and a.artist_name < b.artist_name

group by a.artist_name, b.artist_name

-- The floor is not a nicety: pairs seen by one or two users are the long tail
-- of coincidence and they are the overwhelming majority of the groups.
having count(*) >= {{ min_users }}
