-- The personal listening fact. Grain: one play.
--
-- Two sources, joined by a SPAN CUT-OVER rather than a dedup, because they
-- overlap in time but share no reliable key:
--
--   Extended Streaming History  2020-12-11 .. 2024-10-19   ms_played, skip,
--                                                          context, local time
--   pg.staging.stg_songs        2022-12-21 .. now          play events only
--
-- Inside the export's span the export wins outright: it is strictly richer,
-- and there is nothing to merge on (the export has no artist_id or album_id,
-- spotify_songs has no ms_played). Outside that span stg_songs is the only
-- witness, and it carries BOTH the pre-2020 'lastfm-api' historical backfill
-- and everything the hourly pipeline has captured since the export was cut.
-- Taking the union that way double-counts nothing, and the cut-over bounds are
-- derived from the data rather than hardcoded.
--
-- has_playback_detail marks which half a row came from. Anything that averages
-- a completion rate or sums minutes MUST filter on it, or it silently averages
-- over nulls contributed by the API half.

with history as (

    select * from {{ ref('stg_spotify_history') }}

),

-- Derived, not hardcoded: re-cutting the export moves the boundary and nothing
-- else has to change.
span as (

    select
        min(listened_at) as span_start,
        max(listened_at) as span_end
    from history

),

{#
  The personal Postgres pipeline is OPTIONAL, exactly as it is for
  stg_personal_listens: the hourly DAG may not be deployed, and this model must
  still build. The probe is duckdb_tables() rather than adapter.get_relation()
  because get_relation false-negatives against an attached DuckDB (which
  local_dev.py uses in place of Postgres) -- that would silently drop the API
  half instead of failing loudly.
#}
{% set probe %}
    select count(*) as n from duckdb_tables()
    where database_name = 'pg'
      and schema_name   = 'staging'
      and table_name    = 'stg_songs'
{% endset %}

{% set personal_exists = false %}
{% if execute %}
    {% set personal_exists = run_query(probe).columns[0][0] > 0 %}
{% endif %}

api as (

{% if not personal_exists %}

    {# During dbt's parse pass `execute` is false, so an unguarded log would
       claim the table is missing on every build, including ones that found
       it. #}
    {% if execute %}
        {{ log("stg_songs not found in the attached Postgres -- fct_personal_plays covers the Extended Streaming History span only. API-sourced rows outside that span appear automatically once the table exists.", info=True) }}
    {% endif %}

    -- Types pinned to the populated branch. A mismatch here would surface as a
    -- confusing union error rather than as a problem with this model.
    select
        cast(null as timestamp) as listened_at,
        cast(null as date)      as listened_date,
        cast(null as timestamp) as listened_at_local,
        cast(null as varchar)   as local_timezone,
        cast(null as varchar)   as track_id,
        cast(null as varchar)   as artist_name,
        cast(null as varchar)   as track_name,
        cast(null as varchar)   as album_name,
        cast(null as varchar)   as artist_id,
        cast(null as bigint)    as ms_played,
        cast(null as boolean)   as is_completed,
        cast(null as varchar)   as reason_start,
        cast(null as varchar)   as reason_end,
        cast(null as varchar)   as platform_family,
        cast(null as varchar)   as conn_country,
        cast(null as boolean)   as shuffle,
        cast(null as boolean)   as offline,
        cast(null as boolean)   as incognito_mode,
        cast(null as varchar)   as source
    where false

{% else %}

    select
        cast(played_at_utc as timestamp)                 as listened_at,
        cast(played_at_utc as date)                      as listened_date,
        -- The API rows carry no conn_country. They are all post-export, by
        -- which point conn_country is overwhelmingly US, so America/Chicago is
        -- the honest default -- and it matches what the hourly
        -- analytical/reporting models already do.
        cast(played_at_utc as timestamp)
            at time zone 'UTC' at time zone 'America/Chicago' as listened_at_local,
        'America/Chicago'                                as local_timezone,
        track_id,
        artist_name,
        song_name                                        as track_name,
        album_name,
        artist_id,
        -- NOT song_duration_ms. That is the track's LENGTH; substituting it
        -- here would fabricate a full listen for every play, which is exactly
        -- the overstatement this lane exists to fix.
        cast(null as bigint)                             as ms_played,
        cast(null as boolean)                            as is_completed,
        cast(null as varchar)                            as reason_start,
        cast(null as varchar)                            as reason_end,
        cast(null as varchar)                            as platform_family,
        cast(null as varchar)                            as conn_country,
        cast(null as boolean)                            as shuffle,
        cast(null as boolean)                            as offline,
        cast(null as boolean)                            as incognito_mode,
        -- Carried from the column, never hardcoded to 'spotify': the table
        -- already holds 'lastfm-api' historical rows.
        source

    -- stg_songs, never raw spotify_songs -- staging applies the
    -- spotify_excluded_plays anti-join.
    from {{ source('personal', 'stg_songs') }}

    where artist_name is not null

{% endif %}

),

combined as (

    select
        h.listened_at,
        h.listened_date,
        h.listened_at_local,
        h.local_timezone,
        h.track_id,
        h.artist_name,
        h.track_name,
        h.album_name,
        cast(null as varchar) as artist_id,   -- the export carries none
        h.ms_played,
        h.is_completed,
        h.reason_start,
        h.reason_end,
        h.platform_family,
        h.conn_country,
        h.shuffle,
        h.offline,
        h.incognito_mode,
        'extended_history'    as source,
        true                  as has_playback_detail
    from history h

    union all

    select
        a.listened_at,
        a.listened_date,
        a.listened_at_local,
        a.local_timezone,
        a.track_id,
        a.artist_name,
        a.track_name,
        a.album_name,
        a.artist_id,
        a.ms_played,
        a.is_completed,
        a.reason_start,
        a.reason_end,
        a.platform_family,
        a.conn_country,
        a.shuffle,
        a.offline,
        a.incognito_mode,
        a.source,
        false                 as has_playback_detail
    from api a
    cross join span s
    -- The cut-over. Strict inequalities on both sides: a play landing exactly
    -- on a span boundary is already represented by the export row it mirrors.
    -- span_start is NULL when the export is absent: min() over zero rows is
    -- NULL, and `x < NULL or x > NULL` is NULL, which the WHERE drops. Without
    -- this guard a missing export does not degrade the fact to "stg_songs
    -- only" as the header promises -- it empties the fact completely, and
    -- every personal mart and Copilot answer with it.
    where s.span_start is null
       or a.listened_at < s.span_start
       or a.listened_at > s.span_end

),

-- Genre by artist NAME, because the export has no artist_id. Primary is the
-- Last.fm dim the platform lane already backfilled (49,999 artists): measured
-- 736 of 1,236 personal artists but 11,898 of 15,867 plays -- 75% by play, the
-- power law doing its job. The unresolved tail is largely Telugu and Hindi
-- film artists that Last.fm covers poorly.
lastfm_genres as (

    select artist_name, artist_genre
    from {{ source('silver', 'artists_genre') }}
    where artist_genre is not null
    -- Collapsed to one row per artist, exactly as dim_artist_genre does.
    -- genre_backfill.write_dim enforces no uniqueness and APPENDS previously
    -- resolved artists to freshly fetched ones, so a top-up run is precisely
    -- when a duplicate would appear -- and a duplicate here fans out every
    -- play by that artist, inflating counts and minutes until someone
    -- notices the grain test going red.
    qualify row_number() over (partition by artist_name order by artist_genre) = 1

),

{% set genre_probe %}
    select count(*) as n from duckdb_tables()
    where database_name = 'pg'
      and schema_name   = 'staging'
      and table_name    = 'stg_genres'
{% endset %}

{% set genres_exist = false %}
{% if execute %}
    {% set genres_exist = run_query(genre_probe).columns[0][0] > 0 %}
{% endif %}

-- Fallback: the Spotify API's own genre. Keyed on artist_id upstream, joined
-- here by name for the same reason. One genre per artist -- main.py keeps only
-- genres[0].
spotify_genres as (

{% if genres_exist %}
    select artist_name, max(artist_genre) as artist_genre
    from {{ source('personal', 'stg_genres') }}
    where artist_genre is not null and artist_genre != ''
    group by artist_name
{% else %}
    select cast(null as varchar) as artist_name, cast(null as varchar) as artist_genre
    where false
{% endif %}

)

select
    c.*,
    coalesce(l.artist_genre, s.artist_genre) as artist_genre,
    -- Minutes are real only where playback detail exists. Materialised here so
    -- no downstream model has to remember the has_playback_detail guard to get
    -- this one right.
    case when c.has_playback_detail
         then c.ms_played / 60000.0
    end                                      as minutes_played

from combined c
left join lastfm_genres  l on c.artist_name = l.artist_name
left join spotify_genres s on c.artist_name = s.artist_name
