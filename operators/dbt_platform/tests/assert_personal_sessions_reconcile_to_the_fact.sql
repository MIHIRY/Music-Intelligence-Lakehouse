-- Sessionisation partitions the fact: every play belongs to exactly one
-- session, so the listen counts must add back up. A mismatch means the gap
-- window and the session-numbering window disagreed on row order and some
-- plays were assigned across a boundary or dropped entirely.
select
    (select sum(listen_count) from {{ ref('fct_personal_sessions') }}) as in_sessions,
    (select count(*)          from {{ ref('fct_personal_plays') }})    as in_fact
where (select sum(listen_count) from {{ ref('fct_personal_sessions') }})
   != (select count(*)          from {{ ref('fct_personal_plays') }})
