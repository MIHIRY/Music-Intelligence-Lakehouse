select session_seq, count(*) as n
from {{ ref('fct_personal_sessions') }}
group by session_seq
having count(*) > 1
