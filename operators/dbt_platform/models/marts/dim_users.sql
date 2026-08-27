-- One row per (source, user_id).
--
-- first_seen IS A LOWER BOUND, NOT A SIGNUP DATE. It is the earliest listen
-- THIS DATASET CARRIES, and incremental dumps carry a ~30-day submission window
-- plus whatever backfill users happened to upload. Measured: 81.4% of users
-- (30,598 / 37,569) have their earliest observed listen inside the dense
-- window, which is left-censoring, not a signup flood. Anything that treats
-- this column as a birth date -- cohorts above all -- will be measuring the
-- ingest boundary. rpt_retention_rolling deliberately avoids it.
--
-- GRAIN IS (source, user_id), NOT user_id. Same collision fct_sessions guards:
-- user_id is a ListenBrainz username on one side and the literal 'me' on the
-- other.

select
    source,
    user_id,
    min(listened_at)               as first_seen,
    max(listened_at)               as last_seen,
    count(*)                       as total_listens,
    count(distinct artist_name)    as distinct_artists,
    count(distinct listened_date)  as active_days

from {{ ref('unified_listen_events') }}
group by source, user_id
