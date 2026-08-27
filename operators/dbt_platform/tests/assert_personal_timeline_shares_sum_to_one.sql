-- Every artist's share of a month must add to exactly that month. If it does
-- not, the denominator was computed over a different population than the
-- numerator -- typically an artist row surviving a join the totals CTE
-- dropped -- and every taste-evolution chart is then reading shares that
-- cannot be compared across months.
select period_month, round(sum(artist_share_of_plays), 9) as total_share
from {{ ref('rpt_personal_timeline') }}
group by period_month
having abs(sum(artist_share_of_plays) - 1) > 1e-9
