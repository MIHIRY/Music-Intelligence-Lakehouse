-- Percent change must never divide by zero and must never be infinite.
-- The dense series is FULL of zero-play days by construction, so this is the
-- default case here, not an edge case: a naive (today-yesterday)/yesterday
-- returns inf for every artist returning from any gap.
select artist_name, listened_date, day_over_day_pct_change
from {{ ref('rpt_artist_growth') }}
where day_over_day_pct_change is not null
  and not isfinite(day_over_day_pct_change)
