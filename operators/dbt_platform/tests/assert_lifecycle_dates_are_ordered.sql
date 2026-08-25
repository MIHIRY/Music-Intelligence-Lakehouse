-- first_seen <= peak_date <= last_seen must hold by construction. A violation
-- means the peak was picked from a different window than the min/max, which is
-- the failure mode when a correlated subquery loses its artist predicate.
select artist_name, first_seen, peak_date, last_seen
from {{ ref('rpt_artist_lifecycle') }}
where peak_date < first_seen
   or peak_date > last_seen
   or first_seen > last_seen
