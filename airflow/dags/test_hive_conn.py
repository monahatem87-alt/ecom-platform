"""
test_hive_conn: checks Airflow can run SQL on HiveServer2 (connection 'hive_ecom').
The result of SHOW DATABASES is pushed to XCom.
"""
from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    dag_id="test_hive_conn",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["test"],
) as dag:
    SQLExecuteQueryOperator(
        task_id="show_databases",
        conn_id="hive_ecom",
        sql="SHOW DATABASES",
    )
