# Runbook: setup, start, stop and troubleshooting

Host: Windows laptop, 16 GB RAM, Docker Desktop on WSL2. All commands below run in **PowerShell** on the host.

## 1. What runs where

| Container | Role | UI / port on the host |
|---|---|---|
| master | NameNode, ResourceManager, Spark client, Spark History Server, sshd | NameNode 9870 · YARN 8088 · History 18080 |
| slave1 ... slave5 | DataNode + NodeManager (2048 MB, 2 vcores each) | - |
| hive-server | HiveServer2 4.0.1 (Tez) | 10000 (beeline) |
| kafka-controller, kafka-broker-1..3 | Kafka 7.8.3 in KRaft mode | 29092-29094 |
| airflow | Airflow 2.10.5 standalone | **8090** |

Project code lives on master in `/opt/ecom-platform` (same folders as this repo).
HDFS data lives in `/data/ecom` (raw, silver, gold, stream, checkpoints).

## 2. Changes to the class environment (ENV-1 ... ENV-5)

| ID | Change | Why |
|---|---|---|
| ENV-1 / ENV-2 | slave4 and slave5 added with the same `slave` image; `workers` lists slave1-slave5 | brief: 1 master + 5 workers. Checked: `hdfs dfsadmin -report` shows 5 live DataNodes |
| ENV-3 | Spark copied to slave4 and slave5 (`docker cp slave1:/opt/spark ...`) | they were added after Spark was installed on the class workers |
| ENV-3 | Spark History Server started on master; jobs use `/opt/spark/bin/spark-submit` (full path) | the short `spark-submit` on the PATH (`/usr/local/bin`) does not read `/opt/spark/conf/spark-defaults.conf`, so its jobs never reached the History Server |
| ENV-4 | NodeManager memory **4096 -> 2048 MB**, vcores 4 -> 2; scheduler min / max allocation 512 / 2048 MB (`infra/set_yarn_memory.sh`) | 5 x 4096 MB = 20 GB promised on a 16 GB laptop: the ResourceManager and HiveServer2 were killed when memory ran out |
| ENV-4 | CapacityScheduler `maximum-am-resource-percent` 0.1 -> **0.5** (`infra/set_am_percent.sh`) | with 10%, the running streaming job used all ApplicationMaster space and every Hive (Tez) query stayed ACCEPTED |
| ENV-4 | Docker/WSL2 memory = 10 GB, swap 8 GB (`%UserProfile%\.wslconfig`) | Docker's default limit was 7.6 GB; the brief asks for 10-12 GB |
| Airflow | UI port 8080 -> **8090**, joins `hadoop_cluster1_hadoop_network_2`, mounts repo `airflow/dags` and `hive/` (`infra/airflow/airflow-compose.yml`) | brief section 3.1 / 12 (port 8090); the real network name on this laptop; DAGs and SQL files come straight from the repo |
| SSH | Airflow logs in to master as root with an SSH key (`infra/setup_master_ssh_key.sh`), stored in the Connection `ssh_master` | AF-1: no password in DAG code |
| HDFS | `/data/ecom` owned by `root` (`hdfs dfs -chown -R root /data/ecom`) | Spark jobs run as root; a folder created by Hive (user hdfs) blocked the streaming sink |
| Note | slave4 / slave5 come from a second compose project and are also attached to `hadoopclusterdocker_hadoop_network_2` | they are reachable on the main network (5 live DataNodes / NodeManagers) |

Changed files kept in `infra/`. `.wslconfig`:
```ini
[wsl2]
memory=10GB
processors=6
swap=8GB
```

## 3. Setup from zero (first time only)

1. Start the class cluster (master, slave1-3, hive-server) and Kafka as in the course; add slave4/slave5 (ENV-1, ENV-2).
2. Write `.wslconfig` (above), then `wsl --shutdown` and reopen Docker Desktop.
3. YARN memory, on master and every slave:
   ```powershell
   $nodes = "master","slave1","slave2","slave3","slave4","slave5"
   foreach ($n in $nodes) {
     docker cp infra\set_yarn_memory.sh "${n}:/tmp/"
     docker exec $n sed -i 's/\r$//' /tmp/set_yarn_memory.sh
     docker exec $n bash /tmp/set_yarn_memory.sh
   }
   docker cp infra\set_am_percent.sh master:/tmp/; docker exec master sed -i 's/\r$//' /tmp/set_am_percent.sh; docker exec master bash /tmp/set_am_percent.sh
   ```
   Then restart the ResourceManager and every NodeManager (`yarn --daemon stop|start ...`).
4. Spark on slave4/slave5: `docker cp slave1:/opt/spark <tmp>` then `docker cp <tmp> slave4:/opt/spark` (and slave5).
5. HDFS folders: `docker exec -u hdfs master bash -c 'hdfs dfs -mkdir -p /spark-history /user/root /data/ecom && hdfs dfs -chmod 1777 /spark-history && hdfs dfs -chown root /user/root && hdfs dfs -chown -R root /data/ecom'`
6. Code to master: copy `ingestion/`, `spark/`, `streaming/` to `/opt/ecom-platform/` (`docker cp`). Python libraries on master: `pip3 install "confluent-kafka==2.3.0"`.
7. Raw data: `python3 /opt/ecom-platform/ingestion/download_dataset.py --zip <zip> --upload` (or with a Kaggle token).
8. Hive DDL, in order: `hive/ddl/01_raw_tables.sql` ... `05_stream_table.sql`
   (`docker cp` to hive-server, then `beeline -u jdbc:hive2://localhost:10000 -n hdfs -f <file>`).
9. Airflow: in `infra/airflow`: `docker compose -f airflow-compose.yml build airflow` then `up -d`.
   SSH key: run `infra/setup_master_ssh_key.sh` on master, copy `/root/.ssh/airflow_key` to `infra/airflow/airflow-data/ssh/`.
10. Airflow UI (localhost:8090), **Admin -> Connections**:
    `ssh_master` (SSH, host master, user root, port 22, extra `{"key_file": "/opt/airflow/ssh/airflow_key", "no_host_key_check": true}`) and
    `hive_ecom` (Hive Server 2 Thrift, host hive-server, port 10000, login hdfs, schema default).
    **Admin -> Variables**: `ecom_hdfs_root = hdfs:///data/ecom`, `ecom_project_dir = /opt/ecom-platform`, `ecom_business_date = 2017-03-08`.

## 4. Daily start (about 5 minutes)

1. Docker Desktop: start `hadoop_cluster1`, `hadoopclusterdocker` (slave4/5), `kafka`; wait 2 minutes.
2. Checks and services:
   ```powershell
   docker exec master jps                                   # NameNode, ResourceManager
   docker exec master yarn node -list                       # Total Nodes:5
   docker exec master /opt/spark/sbin/start-history-server.sh
   Remove-Item "<class folder>\hiveserver2.pid" -ErrorAction SilentlyContinue
   docker start hive-server                                 # ready after about 1 minute
   docker exec airflow bash -c 'rm -f /opt/airflow/airflow-webserver.pid /opt/airflow/airflow-webserver-monitor.pid'
   docker start airflow                                     # UI on localhost:8090 after about 2 minutes
   ```
3. If `yarn node -list` shows fewer than 5: `docker start slave4 slave5` and wait a minute.

## 5. Running the pipelines

- **Batch (DAG 1):** Airflow -> `ecom_batch_pipeline` -> Trigger -> `business_date` = `2017-03-09` (any date before 2018-08-01). About 5 minutes.
  Without Airflow, one date by hand:
  ```powershell
  docker exec master python3 /opt/ecom-platform/ingestion/api_extract.py --date 2017-03-09
  docker exec master /opt/spark/bin/spark-submit --master yarn --executor-memory 1g --executor-cores 1 --num-executors 2 /opt/ecom-platform/spark/raw_to_silver.py --date 2017-03-09
  docker exec master /opt/spark/bin/spark-submit --master yarn --executor-memory 1g --executor-cores 1 --num-executors 2 /opt/ecom-platform/spark/silver_to_gold.py --date 2017-03-09
  ```
- **Streaming (DAG 2):** Airflow -> `ecom_streaming_session` -> Trigger (messages, rate, wait_seconds). About 2 minutes.
  The streaming job keeps running after the DAG; its console output is in `/tmp/stream_orders.log` on master.

## 6. Stop

```powershell
docker exec master pkill -f stream_orders.py     # stop the streaming job (its checkpoint is kept)
docker stop airflow
```
Then **Stop** the groups in Docker Desktop. Never use the delete (bin) button or `docker compose down`:
they delete the containers and the HDFS data inside them.

## 7. Demo checks

| Check | Command / place | Expected |
|---|---|---|
| Rerun (DQ-2) | `SELECT COUNT(*) FROM ecom_gold.fact_sales WHERE order_date='2017-03-08'` before and after a rerun | same number (88) |
| Stop/restart (KFK-6) | `pkill -f stream_orders.py`, run the producer, start the job again, count `ecom_gold.stream_orders` | `COUNT(*) = COUNT(DISTINCT order_id)`, nothing lost |
| Partition pruning (HIV-5) | `hive/analytics/explain_partition_pruning.sql` | 1 input partition with the filter, all without |
| Broadcast join (SPK-4) | History Server -> silver_to_gold -> SQL tab, or the job's printed plan | `BroadcastHashJoin` |
| Topic (KFK-1) | `python3 /opt/ecom-platform/streaming/create_topic.py` on master | 3 partitions, 3 replicas each |

## 8. Troubleshooting (problems met during the project)

| Symptom | Cause | Fix |
|---|---|---|
| `report: Access denied for user root. Superuser privilege is required` | HDFS admin commands need the user that started the NameNode | `docker exec -u hdfs master hdfs dfsadmin -report` |
| Spark job missing from the History Server | short `spark-submit` ignores `spark-defaults.conf` | always `/opt/spark/bin/spark-submit` |
| Job loops on `Retrying connect to server: master:8032` | ResourceManager died (out of memory) | `pkill -f SparkSubmit`, `yarn --daemon start resourcemanager`; memory fixes in section 2 |
| Job ends with no error and no output; hive-server gone from `docker stats` | Docker out of memory (7.6 GB limit) | `.wslconfig` 10 GB; keep Kafka stopped while doing batch work if memory is short |
| `Total Nodes` shows 7 after restarting NodeManagers | old NodeManager entries still registered | restart the ResourceManager |
| Airflow Hive task: `cannot recognize input near ';'` | HiveServer2 over Thrift refuses the final `;` | the DAG splits the .sql files and removes `;` (`load_hive_sql`) |
| Trigger button runs at once, no config form | a DAG without params shows no form | DAG 1 has a `business_date` param, DAG 2 has messages / rate / wait_seconds |
| Streaming: `Uri without authority: hdfs:/data/...` | the streaming file sink needs the host in the URI | `hdfs://master:9000/data/ecom` (default in `stream_orders.py`) |
| Streaming: `Permission denied: user=root ... stream/orders: hdfs` | the Hive DDL created the folder as user hdfs | `hdfs dfs -chown -R root /data/ecom` |
| Hive query stays ACCEPTED while streaming runs | ApplicationMaster limit 10% | `infra/set_am_percent.sh` (0.5) |
| localhost:8090 does not open, logs show no `webserver` lines | old `airflow-webserver.pid` after a restart | remove the pid files, `docker restart airflow` |
| HiveServer2 does not start | old `hiveserver2.pid` | delete `hiveserver2.pid` in the class folder before `docker start hive-server` |
| PowerShell breaks commands with `"` inside `bash -c '...'` | Windows PowerShell 5 removes inner double quotes | avoid inner `"`, or copy the file to Windows and use `Select-String` |
