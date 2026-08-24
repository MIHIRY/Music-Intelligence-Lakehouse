"""Daily ingest of ListenBrainz public dumps into the unified platform.

Bronze (immutable tarballs) -> Silver (Parquet) -> Gold (dbt-duckdb) ->
Postgres marts, which is all Superset and the Slack bot ever read.

Runs alongside, and completely independently of, the hourly `spotify_dag`.
Nothing here touches spotify_dag, copy_to_postgres, or operators/dbt/.
"""

import json
import sys

sys.path.append("/opt/airflow/operators")
from datetime import datetime, timedelta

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
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR}",
        env=dbt_env,
        append_env=True,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR}",
        env=dbt_env,
        append_env=True,
    )

    export_marts = BashOperator(
        task_id="export_marts_to_postgres",
        bash_command=(
            f"cd {DBT_DIR} && dbt run-operation export_marts_to_postgres "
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
        >> dbt_run
        >> dbt_test
        >> export_marts
        >> end_task
    )
