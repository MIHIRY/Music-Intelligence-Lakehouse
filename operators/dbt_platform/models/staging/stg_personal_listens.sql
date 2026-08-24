-- Personal Spotify side of the unified fact, read live from Postgres.
--
-- user_id is the constant 'me' so the personal history is one user among many
-- and Phase 4 recommendations fall out of the global graph with no
-- special-casing. `source` is carried from the column, NOT hardcoded: the
-- table already holds Last.fm historical backfill rows alongside Spotify ones.
--
-- OPTIONAL BY DESIGN. The Spotify Extended Streaming History export takes up
-- to 30 days to arrive, and the hourly pipeline may not be deployed yet, so
-- `staging.stg_songs` can legitimately be absent. If the platform hard-required
-- it, every ListenBrainz model would be blocked on a Spotify table that does
-- not exist. Instead this resolves the relation at run time and falls back to
-- a correctly-typed empty result, so the platform builds on ListenBrainz alone
-- and the personal rows appear automatically once the table shows up -- no
-- flag to remember to flip.

-- Detection uses duckdb_tables() rather than adapter.get_relation(): measured,
-- get_relation false-negatives against an attached DuckDB (as local_dev.py
-- uses in place of Postgres), which would silently drop the personal history
-- instead of failing loudly. pg.information_schema works for Postgres but does
-- not exist on an attached DuckDB. duckdb_tables() returns 1 for BOTH.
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

{% if not personal_exists %}

    {# Only log on the real run. During dbt's parse pass `execute` is false, so
       personal_exists is always false there and an unguarded log would claim
       the table is missing on every single build, including builds where it
       was found. #}
    {% if execute %}
        {{ log("stg_songs not found in the attached Postgres -- building personal listens as empty. Spotify-sourced rows will appear automatically once it exists.", info=True) }}
    {% endif %}

    -- Types are pinned to match the populated branch exactly; a mismatch here
    -- would surface as a confusing union error in unified_listen_events rather
    -- than as a problem with this model.
    select
        cast(null as timestamp) as listened_at,
        cast(null as varchar)   as user_id,
        cast(null as varchar)   as recording_msid,
        cast(null as varchar)   as artist_name,
        cast(null as varchar)   as track_name,
        cast(null as varchar)   as album_name,
        cast(null as bigint)    as duration_ms,
        cast(null as varchar)   as spotify_id,
        cast(null as varchar)   as artist_id,
        cast(null as varchar)   as source
    where false

{% else %}

    select
        cast(played_at_utc as timestamp)     as listened_at,
        'me'                                 as user_id,
        cast(null as varchar)                as recording_msid,
        artist_name,
        song_name                            as track_name,
        album_name,
        cast(song_duration_ms as bigint)     as duration_ms,
        track_id                             as spotify_id,
        artist_id,
        source

    from {{ source('personal', 'stg_songs') }}

    where artist_name is not null

{% endif %}
