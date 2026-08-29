-- Artist -> taste community. A thin pass-through over the Parquet that
-- operators/artist_communities.py writes, and it exists for exactly one
-- reason: NOTHING READS A PARQUET IN SILVER.
--
-- Superset and the Slack bot only ever see the Postgres marts, and
-- export_marts_to_postgres exports ref()s, not files. Without a model the
-- community partition was computed nightly by the DAG and then reachable by
-- nobody -- the same invisibility trap the Phase 3 marts have a warning about
-- in dbt_project.yml, one step worse because it was not even in DuckDB.
--
-- Louvain does not belong in dbt (it is a graph algorithm, not SQL) and that
-- has not changed. This model does no work; it just gives the result an
-- address.
--
-- ONE DAY STALE, BY DESIGN. detect_artist_communities runs AFTER dbt_test, so
-- this reads the previous run's partition. Community membership over a 30-day
-- listening window does not move overnight, and the alternative is a second
-- dbt invocation against a single-writer database.

{{ config(materialized='table') }}

{#
  The file does not exist until the DAG task has run once, and read_parquet
  raises on a missing file rather than returning zero rows -- the same trap
  stg_spotify_history hit with read_json_auto. Probe, do not assume.
#}
{% set communities_path = env_var('LB_SILVER_DIR', '/opt/airflow/dags/spotify/platform/silver') ~ '/artist_communities.parquet' %}
{% set have_communities = 0 %}
{% if execute %}
    {% set have_communities = run_query("select count(*) as n from glob('" ~ communities_path ~ "')").columns[0][0] %}
{% endif %}

{%- if have_communities > 0 %}

select
    artist_name,
    cast(community_id as integer)   as community_id,
    cast(community_size as integer) as community_size
from {{ source('silver', 'artist_communities') }}

{%- else %}

    {% if execute %}
        {{ log("no artist_communities.parquet at " ~ communities_path ~ " -- dim_artist_communities builds EMPTY. Expected until detect_artist_communities has run once.", info=True) }}
    {% endif %}

select
    cast(null as varchar) as artist_name,
    cast(null as integer) as community_id,
    cast(null as integer) as community_size
where false

{%- endif %}
