-- The two halves of the personal fact must not overlap in time.
--
-- The export and the hourly API pipeline both recorded 2022-12 to 2024-10. If
-- an API row leaks inside the export's span, that window is double-counted --
-- every play total, minute total and artist rank in it silently inflates, and
-- nothing else in the build would go red.
with span as (
    select min(listened_at) as span_start, max(listened_at) as span_end
    from {{ ref('stg_spotify_history') }}
)
select p.listened_at, p.source, p.track_name
from {{ ref('fct_personal_plays') }} p
cross join span s
where not p.has_playback_detail
  and p.listened_at between s.span_start and s.span_end
