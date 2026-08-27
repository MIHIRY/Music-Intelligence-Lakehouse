-- Completion and abandonment partition the plays: every play either reached
-- trackdone or did not. If these stop summing to 1, is_completed has picked up
-- a third state (most likely a null leaking in from the API half, which this
-- model is supposed to exclude).
select track_id, plays, completions, abandons,
       completion_rate, abandon_rate, skip_rate
from {{ ref('rpt_personal_track_quality') }}
where completion_rate not between 0 and 1
   or abandon_rate    not between 0 and 1
   or skip_rate       not between 0 and 1
   or abs(completion_rate + abandon_rate - 1) > 1e-9
   or completions + abandons != plays
