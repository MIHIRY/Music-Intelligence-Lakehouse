-- The entire reason int_artist_daily_dense exists.
--
-- fct_artist_daily is sparse: 59% of artists appear on exactly one day, and
-- lag() over those rows returns "the last day with plays", not yesterday. Every
-- DoD/WoW/MoM figure and the 28-day z-score would silently compare across gaps.
--
-- After densification each artist's rows must cover a contiguous run of dates,
-- so row count == calendar span. Any artist where those differ still has a hole.

with per_artist as (

    select
        artist_name,
        count(*)                                            as n_rows,
        count(distinct listened_date)                       as n_dates,
        date_diff('day', min(listened_date), max(listened_date)) + 1 as span_days

    from {{ ref('int_artist_daily_dense') }}
    group by artist_name

)

select *
from per_artist
where n_rows <> span_days
   or n_dates <> span_days
