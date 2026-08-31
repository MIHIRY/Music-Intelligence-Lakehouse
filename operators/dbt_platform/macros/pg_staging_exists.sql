{#
  Does a table exist in the OPTIONAL personal Postgres pipeline?

  The hourly Spotify pipeline may not be deployed -- the platform lane must
  build without it -- so four models branch on whether one of its staging
  tables is reachable. This macro is that check, in one place.

  Two things it gets right that a bare probe does not:

  1. `var('personal_pg_tables_present')` overrides the probe. dbt unit tests
     inject fixtures by SUBSTITUTING A CTE for the source reference, so a
     branch that references no source has nowhere to inject and every unit
     test of that model quietly returns zero rows. Fixing an absent-table
     build failure at dbt_run therefore just moves it to dbt_test -- which in
     listenbrainz_dag blocks detect_artist_communities AND both mart exports,
     taking the whole nightly gold build down. The unit test ymls set this var
     to force the populated branch; production leaves it unset.

     Same trap, and same remedy, as `personal_history_present` in
     stg_spotify_history. That one guards the JSON export; this one guards the
     Postgres side.

  2. duckdb_tables(), not adapter.get_relation(). Measured: get_relation
     false-negatives against an ATTACHED DuckDB (which local_dev.py uses in
     place of Postgres), which would silently drop the personal half instead
     of failing loudly. pg.information_schema works for real Postgres but does
     not exist on an attached DuckDB. duckdb_tables() returns 1 for both.
#}
{% macro pg_staging_exists(table_name) %}

    {%- set override = var('personal_pg_tables_present', none) -%}
    {%- if override is not none -%}
        {{ return(override | int > 0) }}
    {%- endif -%}

    {#- During dbt's parse pass `execute` is false and no query may run. -#}
    {%- if not execute -%}
        {{ return(false) }}
    {%- endif -%}

    {%- set probe -%}
        select count(*) as n from duckdb_tables()
        where database_name = 'pg'
          and schema_name   = 'staging'
          and table_name    = '{{ table_name }}'
    {%- endset -%}

    {{ return(run_query(probe).columns[0][0] > 0) }}

{% endmacro %}
