-- The Spotify Extended Streaming History export, cleaned. Grain: one play.
--
-- Measured against the real export (2026-08-26): 15,891 raw records in,
-- 15,863 out -- 24 podcast rows dropped and 4 cross-file duplicates deduped.
-- 413.3 genuine listening hours, 1,236 artists, 3,626 tracks, spanning
-- 2020-12-11 to 2024-10-19.
--
-- WHY THIS EXISTS AT ALL: spotify_songs has song_duration_ms, which is how
-- long the TRACK is, not how long it was played. Nothing in the warehouse
-- could distinguish a skip from a full listen before this model.

{#
  THE EXPORT IS OPTIONAL, and read_json_auto is not. A glob that matches no
  files raises "IO Error: No files found that match the pattern" -- it does not
  return zero rows -- so on a deploy where nobody copied the export in, this
  model took the whole nightly build down with it, gold marts included, because
  export_marts_to_postgres sits downstream of dbt_run.

  Nothing provisions SPOTIFY_HISTORY_DIR: there is no ingest task for it (the
  export is static) and local_dev.py only warns. So absence is the DEFAULT
  state of a fresh deploy, not an edge case.

  glob() is the probe because it answers the question without reading anything
  and returns 0 rows rather than raising. Same shape as the duckdb_tables()
  probe in stg_personal_listens, for the same reason.
#}
{#
  personal_history_present forces the branch. It exists for dbt unit tests:
  they inject fixtures by substituting a CTE for the source reference, so in
  the empty branch -- which references no source at all -- there is nowhere to
  inject and every unit test on this model returns zero rows. Without this var
  a deployment with no export does not fail at dbt_run any more, it fails at
  dbt_test instead, which is the same outage wearing a different hat.

  Left unset in production, where the glob decides.
#}
{% set history_glob = env_var('SPOTIFY_HISTORY_DIR', '/opt/airflow/dags/spotify/history') ~ '/Streaming_History_Audio_*.json' %}
{% set history_files = var('personal_history_present', none) %}
{% if history_files is none %}
    {% set history_files = 0 %}
    {% if execute %}
        {% set history_files = run_query("select count(*) as n from glob('" ~ history_glob ~ "')").columns[0][0] %}
    {% endif %}
{% endif %}

with source as (

{%- if history_files > 0 %}

    select * from {{ source('personal_history', 'streaming_history') }}

{%- else %}

    {% if execute %}
        {{ log("no Streaming_History_Audio_*.json at " ~ history_glob ~ " -- the personal lane builds EMPTY. The models are not broken, they have no input.", info=True) }}
    {% endif %}

    -- Types pinned to the source's declared column types. A mismatch here
    -- surfaces as a confusing error in fct_personal_plays rather than as a
    -- problem with this model.
    select
        cast(null as timestamp) as ts,
        cast(null as bigint)    as ms_played,
        cast(null as varchar)   as conn_country,
        cast(null as varchar)   as platform,
        cast(null as varchar)   as spotify_track_uri,
        cast(null as varchar)   as master_metadata_track_name,
        cast(null as varchar)   as master_metadata_album_artist_name,
        cast(null as varchar)   as master_metadata_album_album_name,
        cast(null as varchar)   as episode_name,
        cast(null as varchar)   as reason_start,
        cast(null as varchar)   as reason_end,
        cast(null as boolean)   as shuffle,
        cast(null as boolean)   as skipped,
        cast(null as boolean)   as offline,
        cast(null as boolean)   as incognito_mode
    where false

{%- endif %}

),

typed as (

    select
        -- Naive UTC, matching listened_at everywhere else in this project.
        -- to_timestamp() would return TIMESTAMPTZ and silently reinterpret the
        -- personal rows it unions with; ts is already a naive TIMESTAMP here.
        ts                                       as listened_at,
        cast(ts as date)                         as listened_date,

        -- Local time is derived PER ROW, not from one fixed zone. 10,062 plays
        -- were made from India and 5,785 from the US, so a single offset is
        -- wrong for most of the history either way. Measured: the UTC hour
        -- histogram peaks at 18:00, which corresponds to nothing; the local
        -- one peaks at midnight and 23:00, which is a person who listens at
        -- night. Every hour-of-day and session-timing answer depends on this.
        {{ personal_local_timezone('conn_country') }} as local_timezone,
        ts at time zone 'UTC'
           at time zone {{ personal_local_timezone('conn_country') }}
                                                 as listened_at_local,

        -- The export gives a URI; everything else in the warehouse keys on the
        -- bare id. Anchored with $ so a malformed value yields '' not a
        -- partial match.
        regexp_extract(spotify_track_uri, 'spotify:track:(.+)$', 1) as track_id,

        master_metadata_album_artist_name        as artist_name,
        master_metadata_track_name               as track_name,
        master_metadata_album_album_name         as album_name,

        ms_played,
        conn_country,

        -- platform is a full user-agent-ish string ("Android OS 10 API 29
        -- (OnePlus, GM1901)"); only the family is analytically useful.
        lower(regexp_extract(platform, '^([A-Za-z]+)', 1)) as platform_family,

        reason_start,
        reason_end,

        -- COMPLETION IS DEFINED BY reason_end, NOT BY THE `skipped` FLAG.
        -- They disagree on 3,505 of 15,863 rows: `skipped` is true on 2,723
        -- rows whose reason_end is endplay/backbtn, and false on 782 rows that
        -- ended in fwdbtn. reason_end is also the only definition that needs
        -- no track-length join -- the export carries no track duration, and
        -- spotify_songs only knows the ~26% of tracks its API has seen.
        (reason_end = 'trackdone')               as is_completed,
        skipped                                  as spotify_skipped_flag,

        shuffle,
        offline,
        incognito_mode

    from source

    -- Audio only. 24 rows are podcast episodes with a null track uri; they
    -- would land as artist_name null and pollute every aggregate.
    where episode_name is null
      and spotify_track_uri is not null

)

select * from typed

-- The per-year files overlap at year boundaries -- the 2022 file starts
-- 2021-12-17, the 2024 file starts 2023-08-25 -- so the same play ships in two
-- files. Measured: 4 such rows, byte-identical, so which survives is
-- immaterial and the order clause only makes it deterministic.
--
-- ms_played IS PART OF THE KEY, and dropping it would destroy real data.
-- Measured: 6 rows share (listened_at, track_id) with another row. Every one
-- is a genuine pair -- a sub-second false start (0-1,399 ms, ending fwdbtn or
-- endplay) followed by a real play of the same track inside the same second,
-- with different reason_start/reason_end. Same shape as the (user_id,
-- listened_at) collisions unified_listen_events documents on the public side:
-- distinct listens submitted in one second, not duplicates.
qualify row_number() over (
    partition by listened_at, track_id, ms_played
    order by reason_end
) = 1
