-- The one test that would catch the model recommending an artist the user
-- already listens to. Runs against the real fact, not fixtures: the failure
-- mode it guards is an exclusion built from the capped top-50 instead of the
-- full play history, and that is invisible on any small fixture where every
-- played artist is also a top artist.
select r.user_id, r.artist_name
from {{ ref('rpt_recommendations') }} r
join (
    select distinct user_id, artist_name
    from {{ ref('unified_listen_events') }}
) p
  on p.user_id = r.user_id
 and p.artist_name = r.artist_name
