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

with source as (

    select * from {{ source('personal_history', 'streaming_history') }}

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
