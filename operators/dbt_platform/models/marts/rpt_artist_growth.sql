-- Artist growth: day-over-day, week-over-week, month-over-month, plus rolling
-- averages. Follows the shape of the existing personal-project model
-- operators/dbt/models/marts/analytical/fct_listening_activity_trends.sql.
--
-- Reads int_artist_daily_dense, NOT fct_artist_daily. Over the sparse rollup
-- lag(1) means "the previous day this artist had plays", which for 59% of
-- artists is not a day-over-day comparison at all.
--
-- WoW and MoM use 7 and 28 day offsets rather than calendar month arithmetic:
-- listening has a strong weekday cycle, so a 28-day (4 week) offset compares
-- like weekday with like. A 30-day offset would shift the comparison by two
-- weekdays and bake that cycle into the "trend".

{{ config(materialized='table') }}

with dense as (

    select * from {{ ref('int_artist_daily_dense') }}

),

offsets as (

    select
        artist_name,
        listened_date,
        play_count,

        lag(play_count, 1)  over w as prev_day_play_count,
        lag(play_count, 7)  over w as prev_week_play_count,
        lag(play_count, 28) over w as prev_month_play_count,

        -- NULL until the window is actually full. A partial window is biased
        -- upward -- the missing days are the pre-series days that would have
        -- been zeros -- and publishing it under a name that promises a 7- or
        -- 28-day mean invites exactly the wrong read of an artist's first
        -- fortnight. rpt_anomalies already refuses partial baselines; this
        -- makes the two consistent.
        case when count(*) over (
                 partition by artist_name order by listened_date
                 rows between 6 preceding and current row) = 7
             then avg(play_count) over (
                 partition by artist_name order by listened_date
                 rows between 6 preceding and current row)
        end as rolling_7day_avg,

        case when count(*) over (
                 partition by artist_name order by listened_date
                 rows between 27 preceding and current row) = 28
             then avg(play_count) over (
                 partition by artist_name order by listened_date
                 rows between 27 preceding and current row)
        end as rolling_28day_avg

    from dense
    window w as (partition by artist_name order by listened_date)

)

select
    artist_name,
    listened_date,
    play_count,

    prev_day_play_count,
    play_count - prev_day_play_count as day_over_day_change,
    prev_week_play_count,
    play_count - prev_week_play_count as week_over_week_change,
    prev_month_play_count,
    play_count - prev_month_play_count as month_over_month_change,

    -- Zero denominators are the COMMON case on a dense series, not an edge
    -- case: every day an artist returns from a gap has a zero baseline. Percent
    -- change is genuinely undefined there (not infinite, not 100%), so it is
    -- null and consumers must handle it. The absolute change columns above stay
    -- meaningful in exactly those rows.
    case when prev_day_play_count > 0
         then round((play_count - prev_day_play_count) * 100.0 / prev_day_play_count, 2)
    end as day_over_day_pct_change,

    case when prev_week_play_count > 0
         then round((play_count - prev_week_play_count) * 100.0 / prev_week_play_count, 2)
    end as week_over_week_pct_change,

    case when prev_month_play_count > 0
         then round((play_count - prev_month_play_count) * 100.0 / prev_month_play_count, 2)
    end as month_over_month_pct_change,

    round(rolling_7day_avg, 2)  as rolling_7day_avg,
    round(rolling_28day_avg, 2) as rolling_28day_avg

from offsets
