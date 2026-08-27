-- No two consecutive sessions may sit within the gap threshold of each other:
-- if they do, they were one session and the boundary logic split it.
--
-- The converse (a gap larger than the threshold hiding INSIDE a session) is
-- covered by the unit tests, which can construct the exact boundary case.
with bounds as (
    select
        session_seq,
        session_start,
        lag(session_end) over (order by session_start) as prev_end
    from {{ ref('fct_personal_sessions') }}
)
select session_seq, prev_end, session_start
from bounds
where prev_end is not null
  and session_start - prev_end <= interval {{ var('intel_session_gap_minutes') }} minute
