"""
test_ssh_master: a 1-task DAG that checks Airflow can reach master over SSH.
It uses the Airflow Connection 'ssh_master' (no password in this code, AF-1).
"""
from datetime import datetime

from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

with DAG(
    dag_id="test_ssh_master",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["test"],
) as dag:
    SSHOperator(
        task_id="hello_master",
        ssh_conn_id="ssh_master",
        command="hostname && /opt/spark/bin/spark-submit --version 2>&1 | grep version | head -1 && hdfs dfs -ls /data/ecom",
        cmd_timeout=120,
    )
