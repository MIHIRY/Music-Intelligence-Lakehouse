-- Where each artist sits in its own arc: emerging / peaking / declining /
-- dormant.
--
-- Reads fct_artist_daily over ALL HISTORY (2005-2026), not the 90-day dense
-- window: first_seen and peak are only meaningful against the whole record.
-- This is pure aggregation, so the sparsity that breaks the growth model is
-- harmless here -- min/max/sum do not care about gaps.
--
-- THIS IS WHY THE MODEL LIVES IN DUCKDB. The Postgres export is windowed to
-- 365 days, so first_seen derived from it would be wrong for every artist who
-- started earlier -- which, given listens reach back to 2005, is most of them.

{{ config(materialized='table') }}

-- Deliberately NOT radar_min_plays. That var means "plays inside the 90-day
-- dense window"; this one means "plays across all history since 2005". Sharing
-- one knob between them looks tidy and then quietly means two different things:
-- tuning it for the recent window would silently reshape a lifetime cohort.
{% set min_plays   = var('radar_lifecycle_min_plays', 10) %}
{% set recent_days = var('radar_recent_days', 28) %}
{% set new_days    = var('radar_new_artist_days', 90) %}

with bounds as (

    -- Anchored to the data, not current_date: see int_artist_daily_dense.
    select max(listened_date) as max_date from {{ ref('fct_artist_daily') }}

),

per_artist_day as (

    -- Collapse the per-source grain first. Without this an artist listened to
    -- on both Spotify and ListenBrainz on the same day would present two rows,
    -- and the "peak day" could be one source's half of a bigger day.
    select
        artist_name,
        listened_date,
        sum(play_count) as play_count
    from {{ ref('fct_artist_daily') }}
    group by artist_name, listened_date

),

aggregated as (

    select
        d.artist_name,
        min(d.listened_date) as first_seen,
        max(d.listened_date) as last_seen,
        sum(d.play_count)    as total_plays,
        count(*)             as active_days,
        max(d.play_count)    as peak_plays,

        sum(d.play_count) filter (
            where d.listened_date > b.max_date - {{ recent_days }}
        ) as recent_plays,

        sum(d.play_count) filter (
            where d.listened_date <= b.max_date - {{ recent_days }}
              and d.listened_date >  b.max_date - {{ recent_days * 2 }}
        ) as prior_plays

    from per_artist_day d
    cross join bounds b
    group by d.artist_name

),

rolling_windows as (

    -- Best-ever N-day volume, on the SAME basis as `recent_plays`.
    --
    -- RANGE ... INTERVAL, not ROWS: this reads the sparse per-day table, where
    -- consecutive rows can be months apart. A ROWS frame would sum the last 28
    -- rows-with-plays and call it 28 days. RANGE is date-aware, so absent days
    -- simply contribute nothing -- which is exactly what a calendar window
    -- means.
    select
        artist_name,
        listened_date,
        play_count,
        sum(play_count) over (
            partition by artist_name
            order by listened_date
            range between interval {{ recent_days - 1 }} days preceding
                      and current row
        ) as window_plays
    from per_artist_day

),

peaks as (

    select
        artist_name,
        max(window_plays) as peak_window_plays,
        max(play_count)   as peak_day_plays
    from rolling_windows
    group by artist_name

),

peak_day as (

    select artist_name, min(listened_date) as peak_date
    from (
        select artist_name, listened_date, play_count,
               max(play_count) over (partition by artist_name) as max_plays
        from per_artist_day
    )
    where play_count = max_plays
    group by artist_name

),

final as (

    select
        a.artist_name,
        a.first_seen,
        a.last_seen,
        pd.peak_date,
        p.peak_day_plays,
        p.peak_window_plays,
        a.total_plays,
        a.active_days,
        coalesce(a.recent_plays, 0) as recent_plays,
        coalesce(a.prior_plays, 0)  as prior_plays,
        date_diff('day', a.last_seen, b.max_date) as days_since_last_play,

        -- Recent {{ recent_days }}-day volume against the best {{ recent_days }}-day
        -- volume the artist has ever had. Both sides are sums over the same
        -- window length, so 1.0 genuinely means "matching its best ever run".
        --
        -- This used to divide a DAILY AVERAGE by the best SINGLE DAY, which
        -- compared a mean to a max: normal weekday variance puts the peak day
        -- ~1.3x above the mean, so even an artist holding steady at its
        -- all-time-high rate scored ~0.77 and was labelled 'declining'. Only a
        -- perfectly flat series at its exact daily maximum could reach 0.8, so
        -- 'peaking' was effectively unreachable and the four-state model
        -- silently degenerated to three.
        case when p.peak_window_plays > 0
             then round(coalesce(a.recent_plays, 0) * 1.0 / p.peak_window_plays, 4)
        end as current_vs_peak_ratio,

        -- Evaluated in order; the first match wins, so the branches are
        -- mutually exclusive by construction and cannot fall through to null.
        case
            -- Nothing at all recently: the artist has gone quiet.
            -- `>=` not `>`, so this agrees with the recent_plays window: a last
            -- play exactly {{ recent_days }} days ago falls OUTSIDE
            -- `listened_date > max_date - {{ recent_days }}`, giving
            -- recent_plays = 0. Under `>` such an artist was called 'declining'
            -- with a ratio of exactly 0, which is dormancy by any reading.
            when date_diff('day', a.last_seen, b.max_date) >= {{ recent_days }}
                then 'dormant'
            -- First appeared recently and still climbing.
            when a.first_seen > b.max_date - {{ new_days }}
                 and coalesce(a.recent_plays, 0) >= coalesce(a.prior_plays, 0)
                then 'emerging'
            -- Holding at or near its all-time best {{ recent_days }}-day run.
            when p.peak_window_plays > 0
                 and coalesce(a.recent_plays, 0) * 1.0 / p.peak_window_plays >= 0.8
                then 'peaking'
            -- Still active, but below where it has been.
            else 'declining'
        end as status

    from aggregated a
    join peaks    p  on p.artist_name  = a.artist_name
    join peak_day pd on pd.artist_name = a.artist_name
    cross join bounds b
    where a.total_plays >= {{ min_plays }}

)

select
    artist_name,
    first_seen,
    last_seen,
    peak_date,
    peak_day_plays,
    peak_window_plays,
    total_plays,
    active_days,
    recent_plays,
    prior_plays,
    days_since_last_play,
    current_vs_peak_ratio,
    status
from final
