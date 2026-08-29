-- Artists a user has never played, reached from the artists they play most.
--
-- Works for 'me' with no special case, because 'me' is an ordinary user_id in
-- unified_listen_events. That is the whole reason this is a better cross-scope
-- bridge than the genre join it replaces in the Copilot: genre could only
-- match on a shared attribute, this matches on shared listeners.
--
-- THE EXCLUSION READS EVERY ARTIST THE USER HAS PLAYED, not their capped top
-- 50. Excluding only the anchors would recommend the user their own artist
-- #51 -- which is exactly the sort of output that gets a recommender switched
-- off. It costs one distinct (user_id, artist_name) pass over the fact; no
-- existing model carries that grain.
--
-- Caveat this model cannot fix: for 'me', unified_listen_events holds only the
-- rows stg_personal_listens pulls from the hourly API pipeline. The Extended
-- Streaming History export lives in models/personal/ and never enters that
-- union, so the Slack bot keeps its own anti-join against fct_personal_plays.

{{ config(materialized='table') }}

{% set top_n = var('graph_top_recommendations', 20) %}

with played as (

    select distinct
        user_id,
        artist_name
    from {{ ref('unified_listen_events') }}
    where user_id is not null
      and artist_name is not null
      -- 'me' is the personal listener. A ListenBrainz account of the same
      -- name would merge into that history, and every consumer filters on
      -- user_id = 'me' with no way to tell. Keying on (source, user_id) --
      -- what fct_sessions and dim_users do -- is not available here: the
      -- personal history spans two sources and that key would split one
      -- person in two. So the stranger is dropped instead. One user out of
      -- 37k, and none exists today.
      and not (source = 'listenbrainz' and user_id = 'me')

),

candidates as (

    select
        a.user_id,
        s.similar_artist as artist_name,
        s.similarity,
        a.artist_name    as anchor

    from {{ ref('int_user_top_artists') }} a
    join {{ ref('rpt_similar_artists') }} s
      on s.artist_name = a.artist_name

),

unplayed as (

    select c.*
    from candidates c
    left join played p
      on p.user_id = c.user_id
     and p.artist_name = c.artist_name
    where p.artist_name is null

),

scored as (

    select
        user_id,
        artist_name,
        -- Sum, not max: an artist reached from five of your top artists is a
        -- better bet than one reached from a single strong link, and n_anchors
        -- is carried so a consumer can tell those two cases apart.
        sum(similarity)                                as score,
        cast(count(*) as integer)                      as n_anchors,
        first(anchor order by similarity desc, anchor) as top_anchor

    from unplayed
    group by user_id, artist_name

)

select
    user_id,
    artist_name,
    score,
    n_anchors,
    top_anchor,
    cast(row_number() over (
        partition by user_id
        order by score desc, artist_name
    ) as integer) as rec_rank

from scored

qualify rec_rank <= {{ top_n }}
