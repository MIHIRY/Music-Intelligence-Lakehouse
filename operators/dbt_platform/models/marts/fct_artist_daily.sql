-- Artist x date rollup. THE PERFORMANCE KEYSTONE.
--
-- Every Radar (Phase 2) and Intelligence (Phase 3) model reads this, never
-- unified_listen_events directly. At ~135M rows the full fact is roughly
-- 300x this table; a report that scans it is a bug, not a slow query.
--
-- play_count not minutes: duration is ~26% filled on the public side.

select
    artist_name,
    listened_date,
    source,
    count(*)                     as play_count,
    count(distinct user_id)      as distinct_listeners,
    count(distinct track_name)   as distinct_tracks

from {{ ref('unified_listen_events') }}

group by artist_name, listened_date, source
