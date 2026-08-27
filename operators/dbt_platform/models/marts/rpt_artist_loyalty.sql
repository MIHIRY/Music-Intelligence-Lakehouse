-- Repeat-listener ratio per artist: of everyone who played this artist at all,
-- what share came back for a second play.
--
-- Reads unified_listen_events, not fct_artist_daily -- the rollup has no
-- user_id, and "how many DISTINCT people repeated" cannot be recovered from
-- per-day counts.
--
-- A listener is a (source, user_id) pair, so the same person on two services
-- counts twice. That is the honest reading: nothing links the two identities.

{% set min_listeners = var('intel_loyalty_min_listeners', 5) %}

with per_listener as (

    select
        artist_name,
        source,
        user_id,
        count(*) as plays
    from {{ ref('unified_listen_events') }}
    group by artist_name, source, user_id

)

select
    artist_name,
    count(*)                                as distinct_listeners,
    count(*) filter (where plays >= 2)      as repeat_listeners,
    round(count(*) filter (where plays >= 2) * 1.0 / count(*), 4)
                                            as repeat_listener_ratio,
    sum(plays)                              as total_plays

from per_listener
group by artist_name

-- The floor is load-bearing. A one-listener artist scores exactly 0.0 or 1.0
-- by construction, and there are millions of them -- unfiltered they occupy
-- both ends of any ranking and bury every artist with a real signal. Same
-- reason radar_min_plays exists.
having count(*) >= {{ min_listeners }}
