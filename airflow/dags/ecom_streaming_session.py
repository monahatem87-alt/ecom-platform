"""
ecom_streaming_session  (DAG 2, manual trigger)

create_topic --> start_stream_job --> run_producer (N messages) --> wait --> repair_stream_table --> count_rows_in_hive

- create_topic        : ecom.orders, 3 partitions, RF 3 (safe if it already exists)
- start_stream_job    : starts spark/stream_orders.py on YARN in the background on master,
                        unless it is already running, and waits until it has started
- run_producer        : replays the next N live orders to Kafka (Trigger form: messages, rate)
- wait                : gives Spark time to write the micro-batches
- repair_stream_table : MSCK REPAIR on ecom_gold.stream_orders (new event_date partitions)
- count_rows_in_hive  : row count of the Hive stream table (small value in XCom, AF-9)

The streaming job keeps running after the DAG ends (it is a stream).
Stop it on master with:  pkill -f stream_orders.py
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.ssh.operators.ssh import SSHOperator

SSH_CONN = "ssh_master"
HIVE_CONN = "hive_ecom"
PROJECT = "{{ var.value.ecom_project_dir }}"

START_STREAM = (
    "if pgrep -f '[s]tream_orders.py' > /dev/null; then "
    "  echo 'stream_orders is already running'; "
    "else "
    "  setsid nohup /opt/spark/bin/spark-submit --master yarn "
    "    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.1 "
    "    --executor-memory 1g --executor-cores 1 --num-executors 1 "
    "    " + PROJECT + "/spark/stream_orders.py "
    "    > /tmp/stream_orders.log 2>&1 < /dev/null & "
    "  echo 'stream_orders submitted'; "
    "fi; "
    "for i in $(seq 1 36); do "
    "  if grep -qF '[stream_orders] started' /tmp/stream_orders.log; then echo 'stream_orders is running'; exit 0; fi; "
    "  if ! pgrep -f '[s]tream_orders.py' > /dev/null; then echo 'stream_orders stopped:'; tail -20 /tmp/stream_orders.log; exit 1; fi; "
    "  sleep 5; "
    "done; "
    "echo 'stream_orders did not start in 3 minutes'; exit 1"
)

with DAG(
    dag_id="ecom_streaming_session",
    description="Kafka -> Spark Structured Streaming -> HDFS -> Hive, on demand",
    start_date=datetime(2026, 12, 1),
    schedule=None,              # manual trigger only (AF-3)
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "mona", "retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "messages": Param(50, type="integer", minimum=1, description="How many orders the producer sends"),
        "rate": Param(2, type="number", minimum=0.5, description="Messages per second"),
        "wait_seconds": Param(45, type="integer", minimum=10, description="Wait after the producer ends"),
    },
    tags=["ecom", "streaming"],
) as dag:

    create_topic = SSHOperator(
        task_id="create_topic",
        ssh_conn_id=SSH_CONN,
        command="python3 " + PROJECT + "/streaming/create_topic.py",
        cmd_timeout=120,
    )

    start_stream_job = SSHOperator(
        task_id="start_stream_job",
        ssh_conn_id=SSH_CONN,
        command=START_STREAM,
        cmd_timeout=240,
        execution_timeout=timedelta(minutes=5),
        do_xcom_push=False,
    )

    run_producer = SSHOperator(
        task_id="run_producer",
        ssh_conn_id=SSH_CONN,
        command="python3 " + PROJECT + "/streaming/replay_producer.py"
                " --max-messages {{ params.messages }} --rate {{ params.rate }}",
        cmd_timeout=None,
        execution_timeout=timedelta(minutes=15),
        do_xcom_push=False,
    )

    wait = BashOperator(
        task_id="wait",
        bash_command="sleep {{ params.wait_seconds }}",
    )

    repair_stream_table = SQLExecuteQueryOperator(
        task_id="repair_stream_table",
        conn_id=HIVE_CONN,
        sql="MSCK REPAIR TABLE ecom_gold.stream_orders",
        do_xcom_push=False,
    )

    count_rows_in_hive = SQLExecuteQueryOperator(
        task_id="count_rows_in_hive",
        conn_id=HIVE_CONN,
        sql="SELECT COUNT(*) AS rows_in_hive, COUNT(DISTINCT order_id) AS unique_orders "
            "FROM ecom_gold.stream_orders",
        show_return_value_in_logs=True,
    )

    create_topic >> start_stream_job >> run_producer >> wait >> repair_stream_table >> count_rows_in_hive
