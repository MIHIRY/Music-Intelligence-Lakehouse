{#
  Copy the Gold marts into Postgres, where Superset and the Slack bot can
  reach them. Nothing outside Airflow ever opens the DuckDB file.

  This is a dbt run-operation rather than a separate operators/*.py module:
  the whole job is "loop over a list of names and CREATE TABLE AS", which does
  not need its own file, and living here means it inherits the same profile,
  the same attached Postgres connection, and the same target as the models.

  Invoke:
    dbt run-operation export_marts_to_postgres

  Idempotent (Verification step 6): each mart is dropped and recreated inside
  one transaction, so re-running a day replaces the marts rather than
  duplicating rows, and readers never observe a missing table.

  THE ABSENCE OF AN EXPLICIT ROLLBACK IS NOT A BUG, and it has been tested
  rather than assumed. DDL is transactional here, so when the CREATE fails the
  macro aborts with the transaction still open, the connection closes, and the
  DROP is rolled back with it -- the previous day's mart is still there.
  Reproduced 2026-08-31 against the adapter this project actually uses:
  BEGIN -> DROP -> a CREATE that raises -> close, and the table survives.
  Adding a rollback would not change the outcome.

  The real caveat is the one this loop does have: the transaction is PER MART,
  so a failure partway through leaves the earlier marts refreshed and the later
  ones from yesterday. That is a mixed-vintage export, never a missing table,
  and the next successful run corrects it.
#}
{% macro export_marts_to_postgres(schema='gold', marts_var='exported_marts') %}

    {#
      marts_var, not a hardcoded var name: the personal lane exports a
      different list into a different schema (spotify_analytics), and one
      run-operation cannot write two schemas. The DAG calls this twice.
    #}
    {% set marts = var(marts_var) %}

    {{ log("Exporting " ~ marts | length ~ " mart(s) to pg." ~ schema, info=True) }}

    {% do run_query("CREATE SCHEMA IF NOT EXISTS pg." ~ schema) %}

    {% for mart in marts %}
        {# Entries may be a bare name or {name, where}. #}
        {% set mart_name = mart.name if mart is mapping else mart %}
        {% set mart_where = mart.get('where') if mart is mapping else none %}
        {% set target_table = "pg." ~ schema ~ "." ~ mart_name %}
        {% set select_sql = "SELECT * FROM " ~ ref(mart_name)
                            ~ (" WHERE " ~ mart_where if mart_where else "") %}

        {% do run_query("BEGIN TRANSACTION") %}
        {% do run_query("DROP TABLE IF EXISTS " ~ target_table) %}
        {% do run_query("CREATE TABLE " ~ target_table ~ " AS " ~ select_sql) %}
        {% do run_query("COMMIT") %}

        {% set n = run_query("SELECT count(*) FROM " ~ target_table).columns[0][0] %}
        {{ log("  " ~ mart_name ~ " -> " ~ target_table ~ " (" ~ n ~ " rows"
               ~ (", windowed" if mart_where else "") ~ ")", info=True) }}
    {% endfor %}

{% endmacro %}
