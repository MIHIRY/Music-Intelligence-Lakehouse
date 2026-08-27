{#
  conn_country -> IANA timezone for the personal lane.

  Kept in a macro rather than inlined because stg_spotify_history uses it
  twice (once to record the zone, once to convert), and because a silent edit
  to the mapping would shift every hour-of-day answer without anything looking
  broken. unit_tests_stg_spotify_history.yml pins it.

  Countries present in the real export: IN (10,062 plays), US (5,785),
  AE (12), JP (4). Anything else falls back to UTC rather than guessing --
  a wrong zone is worse than an admitted one, and the fallback is asserted.

  Note these are region names, not offsets: 'America/Chicago' handles DST,
  '-06:00' would not. That requires the icu extension, pinned in profiles.yml.
#}
{% macro personal_local_timezone(country_column) %}
    case {{ country_column }}
        when 'IN' then 'Asia/Kolkata'
        when 'US' then 'America/Chicago'
        when 'AE' then 'Asia/Dubai'
        when 'JP' then 'Asia/Tokyo'
        else 'UTC'
    end
{% endmacro %}
