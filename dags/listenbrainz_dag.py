"""Daily ingest of ListenBrainz public dumps into the unified platform.

Bronze (immutable tarballs) -> Silver (Parquet) -> Gold (dbt-duckdb) ->
Postgres marts, which is all Superset and the Slack bot ever read.

Runs alongside, and completely independently of, the hourly `spotify_dag`.
Nothing here touches spotify_dag, copy_to_postgres, or operators/dbt/.
"""

import json
import os
import sys

sys.path.append("/opt/airflow/operators")
from datetime import datetime, timedelta

import genre_backfill as gb
import listenbrainz_ingest as lb
from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python import PythonOperator

try:
    from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
    SLACK_AVAILABLE = True
except ImportError:
    SLACK_AVAILABLE = False


# Deliberately duplicated from spotify_dag rather than imported or factored
# out: the plan keeps the entire working personal pipeline out of this phase's
# blast radius, and a shared helper would mean editing that file.
def task_fail_slack_alert(context):
    """Send Slack alert when a task fails. Uses Airflow connection id 'slack'."""
    if not SLACK_AVAILABLE:
        return None
    ti = context.get("task_instance")
    exec_date = context.get("logical_date") or context.get("execution_date")
    slack_msg = (
        ":x: Task Failed\n"
        "*Task*: {task}\n"
        "*Dag*: {dag}\n"
        "*Execution Time*: {exec_date}\n"
        "*Log URL*: {log_url}"
    ).format(task=ti.task_id, dag=ti.dag_id, exec_date=exec_date, log_url=ti.log_url)
    try:
        SlackWebhookHook(slack_webhook_conn_id="slack").send(text=slack_msg)
    except Exception as e:
        print(f"Slack alert failed: {e}")
    return None


args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 8, 24),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": task_fail_slack_alert,
}

# Set of dump ids already in Silver, as a JSON list. A set rather than a
# high-water mark because dump ids on the server are NOT contiguous -- 2614
# and 2629 are both absent from the live listing, and "last + 1" would stall
# on either gap forever.
INGESTED_DUMPS_VAR = "LB_INGESTED_DUMP_IDS"

PLATFORM_ROOT = "/opt/airflow/dags/spotify/platform"
DBT_DIR = "/opt/airflow/operators/dbt_platform/"

# dbt runs from its OWN virtualenv, not Airflow's interpreter. Measured in
# apache/airflow:2.10.5: installing dbt-core alongside Airflow drags protobuf
# from 4.25.6 to 6.33.6 and breaks eight google-cloud packages Airflow ships.
# A separate venv leaves Airflow's dependencies untouched (verified: protobuf
# stayed 4.25.6) and costs nothing, because both dbt projects already shell out
# to a binary rather than importing dbt.
#
# Create it once in the image:
#   python -m venv /opt/dbt-venv && /opt/dbt-venv/bin/pip install #       "dbt-core~=1.11.0" "dbt-duckdb~=1.11.0" "dbt-postgres~=1.11.0" duckdb
DBT_BIN = Variable.get("LB_DBT_BIN", default_var="/opt/dbt-venv/bin/dbt")


def _dbt_env():
    """Env shared by every dbt invocation in this DAG.

    Built once inside the DAG body, not per-operator: each Variable.get is a
    metadata-DB round trip and the scheduler re-parses this file every ~30s
    for a DAG that runs once a day.

    PATH is deliberately absent -- these run through BashOperator with
    append_env=True, so the worker's own PATH (which is where pip puts the
    `dbt` console script) is preserved and these are layered on top.
    """
    return {
        "LB_SILVER_DIR": f"{PLATFORM_ROOT}/silver",
        # The Spotify Extended Streaming History export, read straight from
        # JSON by models/personal/. Static history -- it never changes, so
        # there is no ingest task for it. If the directory is absent the
        # personal models build empty and the rest of the DAG is unaffected.
        "SPOTIFY_HISTORY_DIR": f"{PLATFORM_ROOT}/history",
        "LB_DUCKDB_PATH": f"{PLATFORM_ROOT}/platform.duckdb",
        "LB_DUCKDB_TEMP_DIR": f"{PLATFORM_ROOT}/tmp",
        "LB_DUCKDB_MEMORY_LIMIT": Variable.get("LB_DUCKDB_MEMORY_LIMIT", default_var="6GB"),
        "SPOTIFY_PG_HOST": Variable.get("SPOTIFY_PG_HOST", default_var="host.docker.internal"),
        # 5433 matches spotify_dag and operators/dbt_platform/profiles.yml.
        "POSTGRES_HOST_PORT": Variable.get("POSTGRES_HOST_PORT", default_var="5433"),
        "SPOTIFY_PG_USER": Variable.get("SPOTIFY_PG_USER", default_var="airflow"),
        "SPOTIFY_PG_PASSWORD": Variable.get("SPOTIFY_PG_PASSWORD", default_var="airflow"),
        "SPOTIFY_PG_DB": Variable.get("SPOTIFY_PG_DB", default_var="airflow"),
    }


def ingest_pending_dumps(**context):
    """Ingest every dump on the server that isn't in Silver yet.

    Backfill is not a separate pipeline: on the first run this loops over all
    ~30 dumps the server currently offers (~135M listens, ~6.2GB Bronze); on
    every later run there is exactly one new dump.

    State is committed after EACH dump rather than at the end, so a failure
    partway through a backfill resumes where it stopped instead of redoing the
    whole thing.

    Returns the number of rows ingested, for the task log. dbt runs
    unconditionally afterwards: gating it on this counter meant a cleared or
    retried task found nothing pending, returned 0, and permanently skipped
    the build for Silver already sitting on disk.
    """
    memory_limit = Variable.get("LB_DUCKDB_MEMORY_LIMIT", default_var="6GB")
    ingested = set(json.loads(Variable.get(INGESTED_DUMPS_VAR, default_var="[]")))
    available = lb.list_available_dumps()
    pending = lb.pending_dump_ids(available, ingested)

    print(f"{len(available)} dumps offered, {len(ingested)} already ingested, "
          f"{len(pending)} pending")

    total_rows = 0
    for dump_id, directory in pending:
        print(f"ingesting dump {dump_id} ({directory})")
        result = lb.ingest_dump(
            dump_id,
            directory,
            bronze_dir=f"{PLATFORM_ROOT}/bronze",
            silver_dir=f"{PLATFORM_ROOT}/silver",
            work_dir=f"{PLATFORM_ROOT}/work",
            memory_limit=memory_limit,
            # Without this DuckDB spills to .tmp relative to the worker's cwd,
            # which is neither the platform tmp dir nor reliably writable.
            temp_directory=f"{PLATFORM_ROOT}/tmp",
        )
        print(f"  {result['rows']} rows -> {result['silver_path']}")

        ingested.add(dump_id)
        Variable.set(INGESTED_DUMPS_VAR, json.dumps(sorted(ingested)))
        total_rows += result["rows"]

    print(f"ingested {total_rows} rows across {len(pending)} dump(s)")
    return total_rows


def backfill_artist_genres(**context):
    """Top up `dim_artists_genre` from Last.fm.

    Capped per run: the full ~50k-artist scope runs at a measured 1.87
    artists/sec (~7.4 hours), which is a manual one-off, not something a daily
    DAG should sit through. Each run resolves the next slice, most-played
    artists first, and skips everything already resolved -- including artists
    already recorded as unclassifiable, so the rate limit is never spent
    re-asking about them.

    Always leaves the Parquet file on disk, even with no API key, because dbt
    reads it as a source and a missing file fails the whole build.
    """
    out_path = f"{PLATFORM_ROOT}/silver/dim_artists_genre.parquet"
    api_key = Variable.get("LASTFM_API_KEY", default_var="") or os.environ.get(
        "LASTFM_API_KEY", ""
    )

    if not api_key:
        print("LASTFM_API_KEY not set -- skipping backfill.")
        if not os.path.exists(out_path):
            gb.write_dim([], out_path)
            print(f"wrote empty dim to {out_path} so dbt's source resolves")
        return 0

    stats = gb.backfill_genres(
        silver_glob=f"{PLATFORM_ROOT}/silver/listens-*.parquet",
        out_path=out_path,
        api_key=api_key,
        limit=int(Variable.get("LB_GENRE_SCOPE", default_var="50000")),
        max_new=int(Variable.get("LB_GENRE_MAX_PER_RUN", default_var="2000")),
        requests_per_second=float(
            Variable.get("LB_GENRE_REQUESTS_PER_SECOND", default_var="3.0")
        ),
    )
    return stats["matched"]


def detect_artist_communities(**context):
    """Partition the artist similarity graph into taste communities.

    A PythonOperator, not a BashOperator: this is the one Phase 4 component
    that is not a dbt model, so there is no dbt invocation to shell out to and
    none of the LB_*/SPOTIFY_PG_* env the dbt tasks need. It imports networkx
    from Airflow's own interpreter -- pure Python, no protobuf, so it does not
    reopen the dependency problem that put dbt in /opt/dbt-venv.

    WHERE IT SITS AND WHY. After dbt_test, so the graph it reads has been
    tested rather than merely built. Before export_marts_to_postgres, because
    both of those tasks open the DuckDB file and it is single-writer.

    Measured 2026-08-28: opening read-only while another process holds the
    file is REFUSED with a lock error -- it does not return a stale read. So
    if this ever ran beside a dbt task it would fail loudly, not corrupt
    anything, and read_only additionally forbids this task from writing at
    all. The sequential placement is what makes it succeed; read_only is what
    makes a future re-ordering fail safely instead of silently.
    IMPORTED INSIDE THE CALLABLE, not at module scope. This is the only module
    in the DAG that needs a third-party package Airflow's image does not
    already ship (networkx). A top-level import makes a missing dependency a
    DAG-PARSE failure -- the whole DAG vanishes from the UI and ingestion stops
    -- instead of a single red task. Same class of mistake as passing `env` to
    an airflow-dbt operator, and the same blast radius.
    """
    import artist_communities as ac

    return ac.build_artist_communities(
        duckdb_path=f"{PLATFORM_ROOT}/platform.duckdb",
        silver_dir=f"{PLATFORM_ROOT}/silver",
        top_artists=int(Variable.get("LB_COMMUNITY_TOP_ARTISTS", default_var="5000")),
        # NOT a Variable. Louvain visits nodes in random order, so the seed is
        # what makes community_id stable from one night to the next; exposing
        # it as a knob invites someone to change it and silently reshuffle
        # every id.
        seed=42,
    )["communities"]


with DAG(
    dag_id="listenbrainz_dag",
    schedule_interval="0 3 * * *",
    # REQUIRED. DuckDB is a single-writer embedded file; two overlapping runs
    # deadlock on its file lock. Nothing outside this DAG may open it either.
    max_active_runs=1,
    catchup=False,
    default_args=args,
) as dag:

    start_task = DummyOperator(task_id="start")

    dbt_env = _dbt_env()

    ingest = PythonOperator(
        task_id="ingest_listenbrainz_dumps",
        python_callable=ingest_pending_dumps,
    )

    genre_backfill = PythonOperator(
        task_id="backfill_artist_genres",
        python_callable=backfill_artist_genres,
    )

    # BashOperator rather than airflow-dbt's DbtRunOperator/DbtTestOperator:
    # airflow-dbt 0.4.0 accepts no `env` argument and its DbtCliHook.run_cli
    # calls subprocess.Popen without one, so there is no way to hand dbt the
    # LB_*/SPOTIFY_PG_* variables this project needs. Passing env= to those
    # operators reaches BaseOperator as an unexpected kwarg and raises at
    # DAG-parse time, which takes the whole DAG out of the UI.
    #
    # append_env=True is REQUIRED: BashOperator otherwise replaces the entire
    # environment, dropping HOME and the PATH entry (/home/airflow/.local/bin)
    # where pip installs the `dbt` console script.
    # --no-partial-parse on every invocation. dbt can silently skip a NEW
    # tests/*.sql when a stale target/ manifest is present, emitting only a
    # WARNING -- so the first run after a deploy that adds tests reports green
    # without ever having run them, and export_marts_to_postgres then ships
    # marts nothing validated. A few seconds of re-parse per daily run is a
    # trivial price for the test suite actually existing.
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} run --no-partial-parse --profiles-dir {DBT_DIR}",
        env=dbt_env,
        append_env=True,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && {DBT_BIN} test --no-partial-parse --profiles-dir {DBT_DIR}",
        env=dbt_env,
        append_env=True,
    )

    artist_communities = PythonOperator(
        task_id="detect_artist_communities",
        python_callable=detect_artist_communities,
    )

    export_marts = BashOperator(
        task_id="export_marts_to_postgres",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} run-operation "
            f"export_marts_to_postgres --profiles-dir {DBT_DIR}"
        ),
        env=dbt_env,
        append_env=True,
    )

    # A SECOND export, not an extension of the first: the personal marts land
    # in their own Postgres schema off their own var list, and one
    # run-operation writes one schema. Separated from export_marts so a
    # failure here cannot leave the gold marts half-written, and so the two
    # are independently retryable.
    #
    # DOWNSTREAM of export_marts rather than parallel with it, and that is not
    # stylistic: both are dbt invocations that open the DuckDB file, which is
    # single-writer. Running them side by side would put two connections on
    # the same file inside one DAG run and deadlock exactly as two overlapping
    # DAG runs would -- the reason max_active_runs is 1.
    export_personal_marts = BashOperator(
        task_id="export_personal_marts_to_postgres",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} run-operation export_marts_to_postgres "
            f"--args '{{schema: spotify_analytics, marts_var: personal_marts}}' "
            f"--profiles-dir {DBT_DIR}"
        ),
        env=dbt_env,
        append_env=True,
    )

    end_task = DummyOperator(
        task_id="end", trigger_rule="none_failed_min_one_success"
    )

    (
        start_task
        >> ingest
        >> genre_backfill
        >> dbt_run
        >> dbt_test
        >> artist_communities
        >> export_marts
        >> export_personal_marts
        >> end_task
    )
