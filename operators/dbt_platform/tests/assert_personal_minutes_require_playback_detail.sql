-- minutes_played must be populated exactly when the row came from the export,
-- and null otherwise.
--
-- A non-null minute figure on an API row would mean something substituted
-- song_duration_ms (the track's LENGTH) for ms_played (time actually
-- listened). That is the precise overstatement this whole lane exists to fix,
-- and it would look entirely plausible in a dashboard.
select listened_at, source, has_playback_detail, ms_played, minutes_played
from {{ ref('fct_personal_plays') }}
where has_playback_detail != (minutes_played is not null)
   or has_playback_detail != (is_completed is not null)
