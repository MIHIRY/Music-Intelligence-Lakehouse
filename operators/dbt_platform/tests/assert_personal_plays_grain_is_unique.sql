-- Grain: (listened_at, track_id, ms_played).
--
-- ms_played is in the key deliberately. Measured on the real export: 6 rows
-- share (listened_at, track_id) with another row, and every one is a genuine
-- pair -- a sub-second false start followed by a real play of the same track
-- inside the same second. Narrowing this key to two columns silently deletes
-- them, exactly as narrowing unified_listen_events' key would delete ~150k
-- real listens a day on the public side.
select listened_at, track_id, ms_played, count(*) as n
from {{ ref('fct_personal_plays') }}
group by listened_at, track_id, ms_played
having count(*) > 1
