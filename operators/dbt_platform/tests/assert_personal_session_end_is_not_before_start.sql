select session_seq, session_start, session_end, span_minutes
from {{ ref('fct_personal_sessions') }}
where session_end < session_start or span_minutes < 0
