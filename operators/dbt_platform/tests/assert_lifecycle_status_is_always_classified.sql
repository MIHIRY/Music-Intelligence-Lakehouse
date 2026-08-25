-- Every artist must land in exactly one of the four states the plan defines.
-- A null status means the CASE fell through -- a gap in the rules rather than
-- a genuinely unclassifiable artist, and it would silently drop artists from
-- every Radar view that filters on status.
select artist_name, status
from {{ ref('rpt_artist_lifecycle') }}
where status is null
   or status not in ('emerging', 'peaking', 'declining', 'dormant')
