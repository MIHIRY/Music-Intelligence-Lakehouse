-- Personal Spotify side of the unified fact, read live from Postgres.
--
-- user_id is the constant 'me' so the personal history is one user among many
-- and Phase 4 recommendations fall out of the global graph with no
-- special-casing. `source` is carried from the column, NOT hardcoded: the
-- table already holds Last.fm historical backfill rows alongside Spotify ones.

select
    cast(played_at_utc as timestamp)     as listened_at,
    'me'                                 as user_id,
    cast(null as varchar)                as recording_msid,
    artist_name,
    song_name                            as track_name,
    album_name,
    song_duration_ms                     as duration_ms,
    track_id                             as spotify_id,
    artist_id,
    source

from {{ source('personal', 'stg_songs') }}

where artist_name is not null
