-- ListenBrainz side of the unified fact.
--
-- listened_at stays UTC. The personal project converts to America/Chicago for
-- its own dashboards; letting that leak in here would sit personal listens
-- 5-6 hours away from every ListenBrainz row on any hour-of-day analysis.

select
    listened_at,
    user_id,
    recording_msid,
    artist_name,
    track_name,
    release_name as album_name,
    duration_ms,
    spotify_id,
    cast(null as varchar) as artist_id,
    source

from {{ source('silver', 'listens') }}

-- Guards against a malformed dump poisoning every downstream aggregate.
-- Measured on dump 2638: 0 rows violate either condition.
where artist_name is not null
  and listened_at >= timestamp '2000-01-01'
