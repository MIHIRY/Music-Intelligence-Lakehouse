-- Top N artists per user. This model IS the bound that makes Phase 4 possible.
--
-- fct_artist_daily cannot serve this: it has no user_id. Every user-grained
-- model in this project reads the full fact by necessity, and this is one of
-- them.
--
-- TWO CAPS, BOTH APPLIED BEFORE ANYTHING JOINS:
--   1. global -- an artist must be in the top graph_global_top_artists by
--      lifetime plays. Taken from fct_artist_daily, which is already
--      aggregated, so this costs no extra pass over the 141M-row fact.
--   2. per user -- at most graph_user_top_artists rows survive per user.
--
-- The per-user cap is the one that matters. fct_artist_pairs self-joins this
-- table on user_id, so a user contributes C(n,2) pairs: at 50 that is 1,225,
-- and uncapped a single heavy listener with 8,000 artists would emit 32
-- million pairs by themselves.

{{ config(materialized='table') }}

{% set top_n    = var('graph_user_top_artists', 50) %}
{% set global_n = var('graph_global_top_artists', 50000) %}
{% set sample_pct = var('graph_user_sample_pct', 100) %}
{% set excluded = var('graph_excluded_artists', []) %}

with global_top as (

    select artist_name
    from {{ ref('fct_artist_daily') }}
    group by artist_name
    order by sum(play_count) desc
    limit {{ global_n }}

),

user_artist as (

    -- unified_listen_events is already deduplicated on its grain, so count(*)
    -- is a play count and needs no distinct.
    select
        user_id,
        artist_name,
        count(*) as play_count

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
{%- if excluded %}
      -- Placeholder names are real rows with real play counts, so they clear
      -- the global top-N cap on popularity alone and then get recommended.
      -- Filtered here, not downstream: everything in Phase 4 reads this model,
      -- so one guard covers anchors and candidates both.
      and artist_name not in ({{ "'" ~ excluded | join("', '") ~ "'" }})
{%- endif %}
{%- if sample_pct < 100 %}
      -- PERFORMANCE GATE SAMPLE. Filters whole USERS, not rows: pair count is
      -- quadratic in a user's artists, so a row sample would shrink each
      -- user's artist list and under-report pair cardinality by far more than
      -- the sample fraction. hash() is deterministic, so the same 5% comes
      -- back on every run and two sampled builds are comparable.
      and hash(user_id) % 100 < {{ sample_pct }}
{%- endif %}
    group by user_id, artist_name

)

select
    ua.user_id,
    ua.artist_name,
    ua.play_count,
    cast(row_number() over (
        partition by ua.user_id
        -- artist_name breaks ties. Without it, ranks among equal play counts
        -- are whatever order DuckDB happened to produce, so the cap would
        -- admit a different set of artists on every build and the similarity
        -- graph would drift for no reason anyone could trace.
        order by ua.play_count desc, ua.artist_name
    ) as integer) as user_rank

from user_artist ua
join global_top g on g.artist_name = ua.artist_name

qualify user_rank <= {{ top_n }}
