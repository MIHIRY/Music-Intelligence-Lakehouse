-- How has my taste changed, and when do I discover?
-- Grain: (period_month, artist_name).
--
-- One model serves four of the nine products, because they are all the same
-- monthly artist rollup read along different axes:
--
--   Personal Wrapped      top artists/genres per period, by plays or minutes
--   Listening time        sum(minutes) by month
--   Taste evolution       artist_share / genre over successive months
--   Discovery timeline    is_first_month, counted per month
--
-- Wrapped and the minutes dashboard stay GROUP BYs over this rather than
-- becoming their own marts -- they add no logic, only a filter.
--
-- Months are bucketed on LOCAL time. On UTC, a play at 00:30 local on the 1st
-- lands in the previous month for the Indian half of the history.

with plays as (

    select * from {{ ref('fct_personal_plays') }}

),

-- First listen is computed over ALL history before any windowing, so an
-- artist first heard in 2021 is never re-flagged as a discovery in 2024. The
-- platform's rpt_discovery takes the same care for the same reason.
first_listen as (

    select
        artist_name,
        min(listened_at_local) as first_listened_at_local
    from plays
    where artist_name is not null
    group by artist_name

),

monthly as (

    select
        date_trunc('month', p.listened_at_local)  as period_month,
        p.artist_name,

        max(p.artist_genre)                       as artist_genre,

        count(*)                                  as plays,
        count(distinct p.track_id)                as distinct_tracks,
        count(distinct cast(p.listened_at_local as date)) as active_days,

        -- Null where the month predates the export or postdates its cut --
        -- deliberately not coalesced to 0, which would read as "listened for
        -- no time" instead of "not measurable".
        sum(p.minutes_played)                     as minutes_played,
        count(*) filter (where p.has_playback_detail) as detailed_plays,
        count(*) filter (where p.is_completed)    as completions,

        min(p.listened_at_local)                  as first_played_in_month,
        max(p.listened_at_local)                  as last_played_in_month

    from plays p
    where p.artist_name is not null
    group by 1, 2

),

period_totals as (

    select
        period_month,
        sum(plays)          as period_plays,
        sum(minutes_played) as period_minutes
    from monthly
    group by period_month

)

select
    m.period_month,
    m.artist_name,
    m.artist_genre,

    m.plays,
    m.distinct_tracks,
    m.active_days,
    m.minutes_played,
    m.detailed_plays,
    m.completions,

    -- Share of the month, which is what makes taste evolution readable: raw
    -- play counts move with how much was listened overall, shares do not.
    m.plays * 1.0 / t.period_plays                        as artist_share_of_plays,
    case when t.period_minutes > 0
         then m.minutes_played / t.period_minutes
    end                                                   as artist_share_of_minutes,

    t.period_plays,
    t.period_minutes,

    -- The discovery flag: this is the month the artist first appeared, ever.
    date_trunc('month', f.first_listened_at_local) = m.period_month
                                                          as is_first_month,
    f.first_listened_at_local,

    m.first_played_in_month,
    m.last_played_in_month

from monthly m
join period_totals t using (period_month)
join first_listen  f using (artist_name)
