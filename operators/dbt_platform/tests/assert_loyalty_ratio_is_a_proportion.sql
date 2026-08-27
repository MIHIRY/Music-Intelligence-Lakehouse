-- repeat_listeners is a subset of distinct_listeners, so the ratio is bounded
-- by 0 and 1. Outside that means the numerator and denominator are counting
-- different populations.
select artist_name, distinct_listeners, repeat_listeners, repeat_listener_ratio
from {{ ref('rpt_artist_loyalty') }}
where repeat_listener_ratio < 0
   or repeat_listener_ratio > 1
   or repeat_listeners > distinct_listeners
