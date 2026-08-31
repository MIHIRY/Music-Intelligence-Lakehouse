-- The unified fact. Grain: (source, user_id, listened_at, recording_msid).
--
-- recording_msid is in the grain because measurement of dump 2638 found
-- (user_id, listened_at) collides on 3.326% of rows -- 149,423 in one day --
-- while the four-column key is 100% unique with zero true duplicates. Those
-- collisions are genuine distinct listens submitted in the same second, so
-- deduping on the three-column key would destroy ~150k real listens per day.
--
-- Consecutive incremental dumps DO overlap: ingesting 2637 and 2638 together
-- produced 312 colliding keys / 624 rows, every one of them a byte-identical
-- payload, i.e. the same listen shipped in two dumps. Within a single dump
-- there are zero duplicates, so Silver stays a faithful 1:1 mirror of Bronze
-- (which keeps the Bronze==Silver reconciliation an exact equality) and the
-- cross-dump dedup happens here instead.
--
-- duration_ms is only ~26% filled on the ListenBrainz side, so any
-- global-scoped view must aggregate play COUNTS, never minutes. Minutes stay
-- accurate only where source = 'spotify'.

with listenbrainz as (
    select * from {{ ref('stg_lb_listens') }}
),

personal as (
    select * from {{ ref('stg_personal_listens') }}
),

combined as (
    select * from listenbrainz
    union all
    select * from personal
),

-- Genre applies to both sources: artist_name is the only key the public side
-- has, so the same Last.fm-backfilled dim serves personal rows too. ~50k rows,
-- so this is a trivial hash-join build side against the fact.
genres as (
    select artist_name, artist_genre
    from {{ source('silver', 'artists_genre') }}
    -- Deduped for the same reason dim_artist_genre and fct_personal_plays are:
    -- nothing tests artist_name for uniqueness in the parquet, and a single
    -- duplicate fans out EVERY listen by that artist across a 137M-row fact,
    -- silently inflating fct_artist_daily, the loyalty mart, the pair graph
    -- and every export downstream. A genre top-up backfill is exactly when the
    -- first duplicate would appear.
    qualify row_number() over (partition by artist_name order by artist_genre) = 1
)

select
    listened_at,
    cast(listened_at as date) as listened_date,
    user_id,
    source,
    recording_msid,
    artist_name,
    track_name,
    album_name,
    duration_ms,
    spotify_id,
    artist_id,
    genres.artist_genre

from combined
left join genres using (artist_name)

-- Deduplicate on the grain.
--
-- MEASURED ACROSS ALL 30 DUMPS, 2026-08-28: 141,663,241 Silver rows in,
-- 137,284,227 out -- 4,379,014 removed (3.091%) across 1,612,431 colliding
-- keys. The "~0.003% overlap" figure elsewhere is ONE ADJACENT PAIR; the
-- corpus figure is three orders of magnitude larger, and one listen was
-- re-shipped in as many as NINE dumps. Size Gold from this, not from Bronze.
--
-- 99.965% of those keys carry byte-identical payloads, so for them the
-- ordering below only makes the choice deterministic. 565 keys do NOT: their
-- rows differ on track_name/album_name/duration_ms/spotify_id, and there the
-- order by is genuinely picking a winner. That is 565 rows in 137M and needs
-- no resolution rule -- but an earlier version of this comment claimed
-- differing payloads were impossible, and they are not.
qualify row_number() over (
    partition by source, user_id, listened_at, recording_msid
    order by track_name, album_name
) = 1
