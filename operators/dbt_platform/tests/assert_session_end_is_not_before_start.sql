-- min/max over the same column cannot invert, so a hit here means the grouping
-- key is wrong, not that the arithmetic is.
select session_id, session_start, session_end
from {{ ref('fct_sessions') }}
where session_end < session_start
