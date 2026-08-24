select
    artist_name,
    listened_date,
    source,
    count(*) as n

from {{ ref('fct_artist_daily') }}

group by artist_name, listened_date, source
having count(*) > 1
