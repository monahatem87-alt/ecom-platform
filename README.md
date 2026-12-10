# E-Commerce Data Platform

Final project · Data Pill · Data Engineering NextGen Sprint

A small but complete data platform for an online store, running on one laptop with Docker.
It takes the real **Olist** Brazilian e-commerce data (about 100k orders, 2016-2018) from raw files
to cleaned tables, a star-schema warehouse and KPI tables in Hive, adds the daily **BRL -> USD rate**
from the **Frankfurter** API, and replays the newest orders live through **Kafka** and
**Spark Structured Streaming**. **Airflow** runs both paths.

## Architecture

![Architecture: raw -> silver -> gold -> KPIs, and Kafka streaming](docs/architecture.png)

```
SOURCES                 INGESTION              PROCESSING & STORAGE (HDFS + YARN)                         SERVING
Olist CSV (Kaggle) ──► download + hdfs put ─┐
                                            ├─► HDFS raw ──Spark──► HDFS silver ──Spark──► HDFS gold ──Hive SQL──► KPI tables
Frankfurter API ─────► api_extract.py ──────┘    (as-is)            (Parquet)              (ORC + Hive)            (Hive)

Olist orders after 2018-08-01 ──► replay_producer.py ──► Kafka ecom.orders ──► Spark Structured Streaming ──┬──► HDFS stream/ (Parquet) ──► Hive stream_orders
                                   (acks=all, key=customer_id)  (3 partitions, RF 3)    (on YARN, checkpoint)      └──► console: revenue per 5 minutes

ORCHESTRATION (Airflow 2.10.5, port 8090): ecom_batch_pipeline (daily) · ecom_streaming_session (manual)
```

| Tool | Role |
|---|---|
| HDFS + YARN | storage for every layer; runs every Spark job (1 master + 5 workers) |
| Spark 3.2.1 (batch) | raw -> silver -> gold, with explicit schemas and dynamic partition overwrite |
| Hive 4.0.1 | external tables over the Spark files, KPI tables and analytics SQL |
| Kafka (KRaft, 3 brokers) | carries the live order events |
| Spark Structured Streaming | Kafka -> Parquet on HDFS (+ console revenue), restartable from its checkpoint |
| Airflow 2.10.5 | decides when and in what order things run; runs jobs on master over SSH |

## The two DAGs

**`ecom_batch_pipeline`** (daily, catchup=False): one business date from raw to KPIs.
```
start ─┬─► check_raw_files (sensor) ─┐
       └─► extract_api ──────────────┴─► raw_to_silver ─► quality_check ─► branch ─┬─► silver_to_gold ─► repair_hive_partitions ─► build_kpis ─► end
                                                                                   └─► quality_failed ──────────────────────────────────────────► end
```
The date comes from the trigger form (`business_date`) or from the Variable `ecom_business_date`,
because the data is from 2016-2018. A rerun for the same date leaves the row count unchanged.

**`ecom_streaming_session`** (manual): `create_topic ─► start_stream_job ─► run_producer ─► wait ─► repair_stream_table ─► count_rows_in_hive`

## Repository

```
ecom-platform/
├── README.md
├── docs/
│   ├── data.md                 sources + licenses, column mapping, cleaning rules, cutoff
│   ├── runbook.md              setup from zero, start / stop, changes to the class setup, troubleshooting
│   └── architecture.png
├── infra/                      set_yarn_memory.sh, set_am_percent.sh, setup_master_ssh_key.sh,
│   └── airflow/                airflow-compose.yml, Dockerfile   (+ class files we changed, see runbook)
├── ingestion/                  download_dataset.py, api_extract.py
├── spark/                      raw_to_silver.py, quality_check.py, silver_to_gold.py, stream_orders.py
├── streaming/                  create_topic.py, replay_producer.py
├── hive/
│   ├── ddl/                    01_raw ... 05_stream (all IF NOT EXISTS)
│   ├── pipeline/               repair_hive_partitions.sql (MSCK REPAIR + load bucketed dim_customer)
│   ├── kpis/                   build_kpis.sql (3 KPI tables, INSERT OVERWRITE)
│   └── analytics/              business_questions.sql (5 questions), explain_partition_pruning.sql
└── airflow/dags/               ecom_batch_pipeline.py, ecom_streaming_session.py
                                (test_ssh_master.py, test_hive_conn.py: connection tests)
```

## How to run

Full steps are in [docs/runbook.md](docs/runbook.md). In short:

1. Start the Hadoop, Kafka and Airflow containers; start the Spark History Server and HiveServer2 (runbook section 4).
2. Airflow UI: http://localhost:8090.
3. Batch: trigger `ecom_batch_pipeline` with `business_date` = a date before 2018-08-01, e.g. `2017-03-09`.
4. Streaming: trigger `ecom_streaming_session` (default 50 messages at 2 per second).
5. Look at the results in Hive (`beeline -u jdbc:hive2://localhost:10000 -n hdfs`):
   `ecom_gold.kpi_daily_sales`, `kpi_top_products`, `kpi_sales_by_state`, `stream_orders`.

## Results (demo data)

- Batch dates 2017-03-01 to 2017-03-08 processed. 2017-03-01: 99 orders, 113 order lines.
- Rerun test: `fact_sales` for 2017-03-08 = 88 rows before and after.
- Streaming: 150 live orders sent; Hive `stream_orders` = 150 rows, 150 distinct orders,
  including a stop / restart with 40 messages sent while the job was stopped.

Not in the repository: the dataset, the Hadoop / Spark archives, `airflow-data/` (database, logs, SSH key) and any password.
