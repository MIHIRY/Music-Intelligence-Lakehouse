-- Mirrors operators/dbt/tests/assert_played_at_not_in_future.sql. A dump
-- carrying a bad clock would otherwise silently skew every trend in Phase 2.

select listened_at
from {{ ref('unified_listen_events') }}
where listened_at > current_timestamp + interval '1 day'
