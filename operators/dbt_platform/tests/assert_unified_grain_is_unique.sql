-- The four-column grain must be unique. Measured on dump 2638: the
-- three-column key (source, user_id, listened_at) collides on 3.326% of rows,
-- so if this ever fires with recording_msid included, something upstream is
-- genuinely duplicating listens rather than the grain being too narrow.
--
-- recording_msid is null for every personal row, so those are keyed on the
-- three real columns; spotify_songs has played_at_utc as its primary key, so
-- they cannot collide.

select
    source,
    user_id,
    listened_at,
    recording_msid,
    count(*) as n

from {{ ref('unified_listen_events') }}

group by source, user_id, listened_at, recording_msid
having count(*) > 1
