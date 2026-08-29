-- Sessionisation partitions the fact: every play belongs to exactly one
-- session, so the listen counts must add back up. A mismatch means the gap
-- window and the session-numbering window disagreed on row order and some
-- plays were assigned across a boundary or dropped entirely.
--
-- The fact side mirrors fct_personal_sessions' own `where listened_at is not
-- null`. Without it a single null-listened_at row -- reachable from the
-- stg_songs branch, which only filters artist_name -- fails this test against
-- a model behaving exactly as documented.
select
    (select sum(listen_count) from {{ ref('fct_personal_sessions') }}) as in_sessions,
    (select count(*)          from {{ ref('fct_personal_plays') }}
      where listened_at is not null)                                   as in_fact
where (select sum(listen_count) from {{ ref('fct_personal_sessions') }})
   != (select count(*)          from {{ ref('fct_personal_plays') }}
        where listened_at is not null)
