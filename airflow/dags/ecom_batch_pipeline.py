"""
ecom_batch_pipeline  (DAG 1)

Processes ONE business date from raw files to silver, gold and KPI tables.

start --+--> check_raw_files (sensor) --+
        |                               +--> raw_to_silver --> quality_check --> branch_on_quality
        +--> extract_api ---------------+                                          |
                                                                                   +--> silver_to_gold --> repair_hive_partitions --> build_kpis --> end
                                                                                   +--> quality_failed ------------------------------------------> end

Which business date?
  - Manual run: Trigger DAG -> business_date = 2017-03-08  -> that date
  - Scheduled daily run (no config)                        -> Airflow Variable ecom_business_date
  The Olist data is from 2016-2018, so the date is not the Airflow run date.

Requirements covered:
  AF-1  Spark jobs and scripts run on master through SSHOperator + Connection 'ssh_master'
  AF-2  daily schedule, catchup=False
  AF-6  retries, retry_delay and execution_timeout on the Spark tasks
  AF-7  Variables ecom_hdfs_root, ecom_project_dir, ecom_business_date used in the tasks
  AF-9  XCom only carries small values (the API file path, the QC result line)
  DQ-1  quality_check + branch
  HIV-2 new partitions registered by the pipeline (MSCK REPAIR)
"""
import base64
import json
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sensors.python import PythonSensor

SSH_CONN = "ssh_master"
HIVE_CONN = "hive_ecom"
HIVE_SQL_DIR = "/opt/airflow/hive"      # repo folder hive/ mounted into Airflow

# ---- Jinja templates (rendered by Airflow at run time) -----------------------
BUSINESS_DATE = (
    "{{ (dag_run.conf or {}).get('business_date') or var.value.ecom_business_date }}"
)
PROJECT = "{{ var.value.ecom_project_dir }}"
HDFS_ROOT = "{{ var.value.ecom_hdfs_root }}"

SPARK_SUBMIT = (
    "/opt/spark/bin/spark-submit --master yarn "
    "--executor-memory 1g --executor-cores 1 --num-executors 2 "
)

# Spark tasks: retries + timeout (AF-6). do_xcom_push=False keeps big logs out of XCom (AF-9)
SPARK_TASK_ARGS = dict(
    ssh_conn_id=SSH_CONN,
    retries=2,
    retry_delay=timedelta(minutes=2),
    execution_timeout=timedelta(minutes=20),
    cmd_timeout=None,
    do_xcom_push=False,
)


# ---- Python helpers ------------------------------------------------------------
def load_hive_sql(relative_path):
    """Read a .sql file from the repo hive/ folder and return its statements.

    HiveServer2 runs one statement per call and does not accept the final ';',
    so comments are removed and the file is split on ';'.
    """
    with open(os.path.join(HIVE_SQL_DIR, relative_path), encoding="utf-8") as f:
        lines = [l for l in f.read().splitlines() if not l.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def _business_date(context):
    conf = context["dag_run"].conf or {}
    return conf.get("business_date") or Variable.get("ecom_business_date")


def _raw_files_exist(**context):
    """Sensor: True when the 4 raw entity folders exist on HDFS."""
    root = Variable.get("ecom_hdfs_root").replace("hdfs://", "")
    entities = ["customers", "products", "orders", "order_items"]
    cmd = " && ".join(
        "hdfs dfs -test -e {}/raw/files/{}".format(root, e) for e in entities
    )
    hook = SSHHook(ssh_conn_id=SSH_CONN)
    with hook.get_conn() as client:
        exit_status, _, _ = hook.exec_ssh_client_command(
            client, cmd, get_pty=False, environment=None, timeout=60
        )
    print("raw files check for {} -> exit {}".format(_business_date(context), exit_status))
    return exit_status == 0


def _choose_branch(**context):
    """Read the QC_RESULT line pushed by quality_check and pick the next task."""
    raw = context["ti"].xcom_pull(task_ids="quality_check") or ""
    try:
        text = base64.b64decode(raw).decode("utf-8")
    except Exception:
        text = str(raw)

    result = {"passed": False}
    for line in text.splitlines():
        if line.startswith("QC_RESULT "):
            result = json.loads(line[len("QC_RESULT "):])

    print("quality result: {}".format(result))
    context["ti"].xcom_push(key="qc_row_count", value=result.get("row_count", 0))
    return "silver_to_gold" if result.get("passed") else "quality_failed"


def _report_failure(**context):
    print("Quality check FAILED for business date {} - gold and KPIs were not updated."
          .format(_business_date(context)))


# ---- DAG -------------------------------------------------------------------------
default_args = {
    "owner": "mona",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="ecom_batch_pipeline",
    description="Olist e-commerce: raw -> silver -> gold -> KPIs for one business date",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,          # one run at a time: the laptop has limited RAM
    default_args=default_args,
    # Trigger form field (Trigger DAG -> business_date). Empty = use the Variable.
    params={
        "business_date": Param(
            "",
            type="string",
            description="Olist business date YYYY-MM-DD. Leave empty to use Variable ecom_business_date.",
        )
    },
    tags=["ecom", "batch"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_raw_files = PythonSensor(
        task_id="check_raw_files",
        python_callable=_raw_files_exist,
        poke_interval=30,
        timeout=10 * 60,
        mode="reschedule",
    )

    extract_api = SSHOperator(
        task_id="extract_api",
        ssh_conn_id=SSH_CONN,
        command="python3 " + PROJECT + "/ingestion/api_extract.py --date " + BUSINESS_DATE,
        retries=3,
        retry_delay=timedelta(minutes=1),
        cmd_timeout=300,
        do_xcom_push=True,       # small value: the HDFS path of the API file
    )

    raw_to_silver = SSHOperator(
        task_id="raw_to_silver",
        command=SPARK_SUBMIT + PROJECT + "/spark/raw_to_silver.py"
                + " --date " + BUSINESS_DATE + " --hdfs-root " + HDFS_ROOT,
        **SPARK_TASK_ARGS,
    )

    quality_check = SSHOperator(
        task_id="quality_check",
        ssh_conn_id=SSH_CONN,
        command=SPARK_SUBMIT + PROJECT + "/spark/quality_check.py"
                + " --date " + BUSINESS_DATE + " --hdfs-root " + HDFS_ROOT
                + " 2>/dev/null | grep QC_RESULT",
        retries=2,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=10),
        cmd_timeout=None,
        do_xcom_push=True,       # small value: one QC_RESULT line
    )

    branch_on_quality = BranchPythonOperator(
        task_id="branch_on_quality",
        python_callable=_choose_branch,
    )

    silver_to_gold = SSHOperator(
        task_id="silver_to_gold",
        command=SPARK_SUBMIT + PROJECT + "/spark/silver_to_gold.py"
                + " --date " + BUSINESS_DATE + " --hdfs-root " + HDFS_ROOT,
        **SPARK_TASK_ARGS,
    )

    repair_hive_partitions = SQLExecuteQueryOperator(
        task_id="repair_hive_partitions",
        conn_id=HIVE_CONN,
        sql=load_hive_sql("pipeline/repair_hive_partitions.sql"),
        split_statements=False,
        do_xcom_push=False,
        retries=2,
        execution_timeout=timedelta(minutes=10),
    )

    build_kpis = SQLExecuteQueryOperator(
        task_id="build_kpis",
        conn_id=HIVE_CONN,
        sql=load_hive_sql("kpis/build_kpis.sql"),
        split_statements=False,
        do_xcom_push=False,
        retries=2,
        execution_timeout=timedelta(minutes=10),
    )

    quality_failed = PythonOperator(
        task_id="quality_failed",
        python_callable=_report_failure,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule="none_failed_min_one_success",   # runs after either branch
    )

    start >> [check_raw_files, extract_api] >> raw_to_silver
    raw_to_silver >> quality_check >> branch_on_quality
    branch_on_quality >> silver_to_gold >> repair_hive_partitions >> build_kpis >> end
    branch_on_quality >> quality_failed >> end
