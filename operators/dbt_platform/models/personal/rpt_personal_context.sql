-- Does how a track STARTS change whether it finishes?
-- Grain: (reason_start, platform_family, offline).
--
-- READ THIS BEFORE BUILDING A CHART ON IT. Three of the context columns the
-- export offers are effectively constant in this data and will produce
-- confident-looking nonsense:
--
--   shuffle          true on     31 of 15,863 plays
--   incognito_mode   true on     50
--   platform_family  99.7% android (48 windows plays in total)
--
-- They are carried as columns below because they cost nothing and may fill in
-- as the export is re-cut, but they are NOT in the grain and nothing should
-- segment by them yet.
--
-- reason_start is the axis that actually carries signal. Measured completion
-- rate by it: fwdbtn 6.6%, clickrow 17.3%, playbtn 23.9%, appload 26.6%,
-- backbtn 28.2%, trackdone 34.5%. That is a real behavioural finding -- a
-- track you skipped INTO is five times more likely to be abandoned than one
-- autoplay carried you into.

with plays as (

    select *
    from {{ ref('fct_personal_plays') }}
    -- The API half has no context columns at all; every row would collapse
    -- into a single all-null bucket and inflate the totals.
    where has_playback_detail

),

total as (

    select count(*) as all_plays from plays

)

select
    p.reason_start,
    p.platform_family,
    p.offline,

    count(*)                                    as plays,
    count(*) filter (where p.is_completed)      as completions,
    count(*) filter (where p.is_completed) * 1.0 / count(*)
                                                as completion_rate,
    count(*) filter (where not p.is_completed) * 1.0 / count(*)
                                                as abandon_rate,

    sum(p.minutes_played)                       as total_minutes,
    avg(p.minutes_played)                       as avg_minutes_per_play,

    -- Share of all detailed plays, so a 6.6% completion rate on 6,598 plays is
    -- visibly not the same story as one on 17 plays.
    count(*) * 1.0 / max(t.all_plays)           as share_of_plays,

    -- Near-constant in this export; see the header. Aggregated rather than
    -- grouped so they cannot silently shatter the grain.
    count(*) filter (where p.shuffle)           as shuffle_plays,
    count(*) filter (where p.incognito_mode)    as incognito_plays,

    count(distinct p.track_id)                  as distinct_tracks,
    count(distinct p.artist_name)               as distinct_artists

from plays p
cross join total t
group by p.reason_start, p.platform_family, p.offline
