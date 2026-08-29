# Deploy the ListenBrainz platform (Phase 1)

Everything here was verified against `apache/airflow:2.10.5` and a real
PostgreSQL 13 on 2026-08-24. It runs **independently of Spotify** — see the
last section.

## 1. dbt goes in its own virtualenv

Do not `pip install dbt-core` into the Airflow interpreter. Measured: it drags
`protobuf` from 4.25.6 to 6.33.6 and breaks eight `google-cloud-*` packages
Airflow ships (bigquery-datatransfer, dataflow-client, dataplex, vision,
texttospeech, audit-log, orchestration-airflow, api-core).

A separate venv avoids it entirely, and costs nothing because both dbt projects
shell out to a binary rather than importing dbt:

```bash
python -m venv /opt/dbt-venv
/opt/dbt-venv/bin/pip install \
    "dbt-core~=1.11.0" "dbt-duckdb~=1.11.0" "dbt-postgres~=1.11.0" duckdb==1.5.5
```

Verified: Airflow's `protobuf` stayed at 4.25.6, `import airflow` still worked,
and `dbt --version` reported core 1.11.14 with both adapters. Override the path
with the `LB_DBT_BIN` Airflow Variable if you put it elsewhere.

`dbt-postgres` is only needed by the existing `operators/dbt/` project.
`dbt_platform` reaches Postgres through DuckDB's `postgres` extension.

## 2. Airflow interpreter packages

The ingest and genre tasks *are* imported by the DAG, so these go in Airflow's
own environment:

```bash
pip install duckdb==1.5.5 zstandard==0.24.0 networkx==3.5
```

`networkx` is for `detect_artist_communities` (Louvain over the artist
similarity graph). Pure Python, no compiled extension and no protobuf, so it
does not reopen the dependency problem that put dbt in `/opt/dbt-venv`.

Miss it and the DAG still parses -- `dags/listenbrainz_dag.py` imports
`artist_communities` INSIDE the task callable precisely so a missing
dependency is one red task rather than a DAG-parse failure that takes ingest
down with it. You get an `ImportError` on `detect_artist_communities` only.

`apache-airflow-providers-postgres` is **pinned to 5.14.0** in
`requirements.txt`. `PostgresOperator` was removed in 6.x and
`dags/spotify_dag.py` imports it, so on 6.0.0 that DAG fails to parse entirely
and the hourly personal pipeline stops silently. Verified: 6.0.0 fails,
5.14.0 parses (15 tasks).

Do not relax this pin without first rewriting `spotify_dag`'s `PostgresOperator`
usage to `SQLExecuteQueryOperator` — which means touching the deliberately
protected personal pipeline.

## 3. Mounts

`operators/` must be at `/opt/airflow/operators` (the DAGs `sys.path.append` it)
and the project's data root at `/opt/airflow/dags/spotify`.

```yaml
  - ./operators:/opt/airflow/operators
  - ./dags:/opt/airflow/dags
```

## 4. Variables

| Variable | Default | Purpose |
|---|---|---|
| `LASTFM_API_KEY` | — | genre backfill. **Set `AIRFLOW__CORE__FERNET_KEY` before storing it**, or Airflow writes it to the metadata DB as plaintext (`is_encrypted = f`) |
| `LB_INGESTED_DUMP_IDS` | `[]` | JSON list of ingested dump ids. Set it to skip a backfill |
| `LB_GENRE_MAX_PER_RUN` | `2000` | caps genre resolution per run (~18 min) |
| `LB_DBT_BIN` | `/opt/dbt-venv/bin/dbt` | dbt binary |
| `LB_DUCKDB_MEMORY_LIMIT` | `6GB` | |
| `POSTGRES_HOST_PORT` | `5433` | must match your Postgres |

Airflow warns `empty cryptography key - values will not be stored encrypted`
if no `fernet_key` is configured. Set one before storing the Last.fm key.

## 5. First run

The initial run ingests every dump the server offers (~30, ~6.2GB Bronze,
~135M listens). To start smaller, pre-set `LB_INGESTED_DUMP_IDS` to all but the
newest id.

DuckDB is a single writer: only Airflow may open the file, and the DAG sets
`max_active_runs=1`. Superset and the Slack bot read the exported Postgres
marts.

## 6. It does not need Spotify

`stg_personal_listens` resolves `staging.stg_songs` at run time. If the table is
absent — the hourly pipeline is not deployed, or the Extended Streaming History
export has not arrived — it builds as an empty result and the platform runs on
ListenBrainz alone. Personal rows appear automatically once the table exists;
there is no flag to flip.

Verified both ways against real PostgreSQL: with no `staging.stg_songs`,
`dbt build` gave PASS=14/14 on 9,318,659 ListenBrainz rows. After creating the
table, the same build returned `listenbrainz 9318659, spotify 1, lastfm-api 1`
— note `lastfm-api` survives, because `source` is carried from the column and
never hardcoded.
