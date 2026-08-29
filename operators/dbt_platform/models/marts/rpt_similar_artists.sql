-- Top neighbours per artist, by cosine over co-listening.
--
--     similarity = pair_count / sqrt(users_a * users_b)
--
-- THE DENOMINATOR IS THE TOP-50 POPULATION, not lifetime plays. pair_count was
-- counted over users who had both artists in their capped top 50, so users_a
-- must be counted over that same population. Dividing a top-50 co-occurrence
-- by a global play count would leave every score wrong and every score
-- plausible -- ordering would even survive, which is why no sanity check
-- downstream would catch it.
--
-- Cosine rather than raw pair_count because raw counts rank by popularity:
-- everything's nearest neighbour would be whichever mega-artist has the most
-- listeners. The denominator is what makes "similar" mean similar.

{{ config(materialized='table') }}

{% set top_k = var('graph_top_neighbours', 20) %}

with artist_users as (

    select
        artist_name,
        count(*) as user_count
    from {{ ref('int_user_top_artists') }}
    group by artist_name

),

scored as (

    select
        p.artist_a,
        p.artist_b,
        p.pair_count,
        p.pair_count / sqrt(ua.user_count * ub.user_count) as similarity

    from {{ ref('fct_artist_pairs') }} p
    join artist_users ua on ua.artist_name = p.artist_a
    join artist_users ub on ub.artist_name = p.artist_b

),

both_directions as (

    -- fct_artist_pairs holds each unordered pair ONCE, oriented a < b. Every
    -- consumer of this model filters on artist_name and expects a complete
    -- neighbour list, so the pair has to be readable from either end.
    --
    -- The cost of this choice: the edge list is symmetric, so anything doing
    -- graph work over it (artist_communities.py) must treat it as undirected
    -- or every edge is weighted twice.
    select artist_a as artist_name, artist_b as similar_artist, similarity, pair_count from scored
    union all
    select artist_b as artist_name, artist_a as similar_artist, similarity, pair_count from scored

)

select
    artist_name,
    similar_artist,
    similarity,
    pair_count,
    cast(row_number() over (
        partition by artist_name
        -- similar_artist breaks ties, for the same reason int_user_top_artists
        -- breaks them by artist_name: an arbitrary order means the kept
        -- neighbour set changes between builds.
        order by similarity desc, similar_artist
    ) as integer) as neighbour_rank

from both_directions

qualify neighbour_rank <= {{ top_k }}
