-- A discovery is always also a play on the same date, so discoveries can never
-- exceed plays. If it does, first_listen is being computed on a different
-- population than the plays denominator.
select listened_date, discoveries, plays, discovery_rate
from {{ ref('rpt_discovery') }}
where discovery_rate < 0 or discovery_rate > 1 or discoveries > plays
