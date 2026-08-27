-- Which tracks do I actually finish, and which do I abandon? Grain: track_id.
--
-- Answers three of the nine products at once: skip analysis, completion
-- analysis, and -- via the Liked Songs join -- playlist quality. Without the
-- Extended Streaming History none of them were computable: spotify_songs
-- records that a play happened, never how it ended.
--
-- ONLY reads rows with playback detail. Including the API half would divide a
-- real completion count by a play count inflated with rows that can never
-- complete, dragging every rate toward zero as the hourly pipeline runs on.

with plays as (

    select *
    from {{ ref('fct_personal_plays') }}
    where has_playback_detail
      and track_id is not null
      and track_id != ''

),

{% set saved_probe %}
    select count(*) as n from duckdb_tables()
    where database_name = 'pg'
      and schema_name   = 'staging'
      and table_name    = 'stg_saved_tracks'
{% endset %}

{% set saved_exists = false %}
{% if execute %}
    {% set saved_exists = run_query(saved_probe).columns[0][0] > 0 %}
{% endif %}

-- Liked Songs. Full-refreshed hourly by the personal pipeline, and until this
-- model nothing read it. It is what turns a skip report into a keep/drop
-- recommendation: abandoning a track you never saved is just taste, but
-- abandoning one sitting in your library is a playlist defect.
saved as (

{% if saved_exists %}
    select distinct track_id, added_at_utc
    from {{ source('personal', 'stg_saved_tracks') }}
{% else %}
    select cast(null as varchar) as track_id, cast(null as timestamp) as added_at_utc
    where false
{% endif %}

),

aggregated as (

    select
        track_id,

        -- One track_id can carry slightly different names across plays
        -- (remasters, re-releases). Deterministic pick rather than a fan-out.
        max(track_name)                                     as track_name,
        max(artist_name)                                    as artist_name,
        max(album_name)                                     as album_name,
        max(artist_genre)                                   as artist_genre,

        count(*)                                            as plays,
        count(*) filter (where is_completed)                as completions,
        count(*) filter (where not is_completed)            as abandons,

        sum(minutes_played)                                 as total_minutes,
        avg(minutes_played)                                 as avg_minutes_per_play,

        min(listened_at)                                    as first_played,
        max(listened_at)                                    as last_played,
        count(distinct listened_date)                       as distinct_days,

        -- The specific abandon gestures, kept apart because they mean
        -- different things: fwdbtn is an active reject, endplay is walking
        -- away, logout is the app closing under you and is not a judgement of
        -- the track at all.
        count(*) filter (where reason_end = 'fwdbtn')       as skipped_forward,
        count(*) filter (where reason_end = 'endplay')      as ended_playback,
        count(*) filter (where reason_end = 'logout')       as ended_by_logout

    from plays
    group by track_id

),

scored as (

    select
        a.*,
        s.track_id is not null                              as is_saved,
        s.added_at_utc                                      as saved_at,

        -- plays is always >= 1 here (the row exists because a play grouped
        -- into it), so these need no zero guard.
        a.completions * 1.0 / a.plays                       as completion_rate,
        a.abandons    * 1.0 / a.plays                       as abandon_rate,

        -- Active rejection specifically, excluding logout. This is the
        -- honest "do I skip this" number.
        a.skipped_forward * 1.0 / a.plays                   as skip_rate

    from aggregated a
    left join saved s on a.track_id = s.track_id

)

select
    *,
    -- The playlist-quality verdict. Deliberately abstains below the play
    -- floor instead of guessing: at 1 play, completion_rate is 0.0 or 1.0 by
    -- construction and says nothing.
    --
    -- The thresholds sit against a measured baseline -- only 16.6% of ALL
    -- plays in this export reach 'trackdone' -- so 30% is genuinely good here
    -- and 10% is genuinely bad. They are vars, not literals, because that
    -- baseline will drift as the API half grows.
    case
        when plays < {{ var('personal_min_plays_for_verdict') }}
            then 'insufficient_data'
        when completion_rate >= {{ var('personal_keep_completion_rate') }}
            then 'keep'
        when completion_rate <  {{ var('personal_drop_completion_rate') }}
            then 'drop'
        else 'review'
    end as verdict

from scored
