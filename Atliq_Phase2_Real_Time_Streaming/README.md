# AtliQ Commerce — Phase 2 Real-Time Streaming

## Actual implementation environment

This submission uses **Databricks Free Edition (serverless)** for Phase 2. The implementation uses the `workspace.default` catalog/schema and the `availableNow=True` streaming execution pattern, with separate checkpoints for Bronze, Silver and Gold.

The Azure Databricks configuration described later in this README is an alternative implementation route and was not used for the Free Edition execution evidence submitted here.

The observed Gold revenue window and execution timing are documented in `docs/phase2_writeup.md`.

This implementation is based on the supplied `Implementation_Guide_Phase2.docx` and starter assets. It builds the separate Phase 2 speed lane alongside Phase 1. It does **not** modify Phase 1's ADF batch pipeline or its `silver`/`gold` schemas.

## Target architecture

Python producer → Confluent Cloud Kafka topic `atliq.orders.events` → Azure Databricks Structured Streaming → Unity Catalog tables in `atliq.streaming` → Airflow hourly SQL operations.

## 0. Prerequisites and project choice

Main route in this repo: **Azure Databricks**, reusing workspace `adb-atliq-commerce` and catalog `atliq`.

- A Confluent Cloud account and a Basic Kafka cluster. Review the displayed costs/credits before launching; delete the cluster after the lab if you do not need it.
- Access to create a topic and cluster-scoped API key in Confluent Cloud.
- Azure Databricks workspace with Unity Catalog, permission to create schema, Volume and managed tables, and permission to create/use a small classic cluster.
- A Databricks SQL warehouse for the Airflow SQL tasks (the Phase 1 warehouse `WH_Atliq_DBT` can be reused).
- Docker Desktop with Docker Compose v2.14+ and at least 4 GB RAM allocated; 8 GB is more comfortable.

**Do not choose Databricks Free Edition instructions for the Azure implementation below.** Free Edition serverless uses `availableNow=True`, waits for each query to terminate, and requires rerunning the notebook periodically. Azure Databricks uses `processingTime="30 seconds"` and leaves queries active in the background. The guide grades both options equally, but do not mix their trigger patterns.

## 1. Start Confluent Cloud and create the topic

1. Sign up/sign in at https://confluent.cloud.
2. Create an environment if the account does not already have one.
3. Select **Add cluster** and create a **Basic** Kafka cluster. Choose a provider/region close to the Databricks workspace where available. Review the cost estimate and available trial credits before launching.
4. Open the cluster and copy **Cluster settings → Endpoints → Bootstrap server**. Store the value without the leading `SASL_SSL://`; expected form is `pkc-....:9092`.
5. Open **Topics → Create topic**. Use `atliq.orders.events`; accept the default topic settings for this exercise.
6. Create a Kafka cluster-scoped API key (not a Cloud management API key). Save both key and secret at creation time; Confluent does not show the secret again after the creation flow. The key's principal must be allowed to produce to the topic.
7. Open the topic's **Messages** view. It will be empty until the Python producer sends events.

References: [Confluent Cloud quick start](https://docs.confluent.io/cloud/current/get-started/index.html), [create topics](https://docs.confluent.io/cloud/current/topics/overview.html), [manage API keys](https://docs.confluent.io/cloud/current/security/authenticate/workload-identities/service-accounts/api-keys/manage-api-keys.html).

## 2. Configure the producer on Windows

Open PowerShell in the `producer` folder:

```powershell
cd C:\AtliqCommerce\atliq_gold\phase2\producer
Copy-Item .env.example .env
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r ..\requirements.txt
```

Edit `producer/.env` with the actual bootstrap server, cluster API key and secret:

```dotenv
KAFKA_BOOTSTRAP=pkc-....:9092
KAFKA_API_KEY=your_cluster_api_key
KAFKA_API_SECRET=your_cluster_api_secret
KAFKA_TOPIC=atliq.orders.events
```

Run a clean smoke test first:

```powershell
python order_event_producer.py --rate 2 --duration 60 --clean
```

Then run the realistic-mess test:

```powershell
python order_event_producer.py --rate 2 --duration 300
```

Success criteria: delivery callbacks print `[DELIVERED]`; the Confluent topic Messages view shows JSON event values. The `.last_order_id` file makes new runs continue with new order IDs. It is local state and must not be committed.

The producer uses `order_id` as the Kafka message key. Equal keys are routed to the same partition, so events for one order can retain order within that partition. A random key could scatter lifecycle events for the same order across partitions.

## 3. Store the Kafka credentials in a Databricks secret scope

The supplied guide recommends an Azure Key Vault-backed scope. Use a dedicated vault rather than storing the credentials in the notebook.

### 3A. Create/configure Key Vault (if you do not already have a suitable vault)

1. Azure Portal → **Create a resource → Key Vault**.
2. Create a Standard vault in the same subscription/tenant as Databricks. Name example: `kv-atliq-streaming-<unique-suffix>`.
3. Open **Access configuration**. For a Key Vault-backed Databricks scope, set the permission model to **Vault access policy** (Key Vault-backed scopes do not support the RBAC permission model).
4. In **Networking**, allow trusted Microsoft services to bypass the firewall. Follow your organisation's network policy; do not broadly expose the vault if you can avoid it.
5. Create two secrets under **Objects → Secrets → Generate/Import**:
   - `kafka-api-key` = Confluent cluster API key
   - `kafka-api-secret` = Confluent cluster API secret
6. Confirm you have Key Vault Contributor, Contributor or Owner permission on the vault for the scope-creation step.

### 3B. Create the Key Vault-backed scope in Databricks

1. Copy your actual Azure Databricks workspace URL from the browser address bar (not the friendly workspace name).
2. Open this URL, preserving the case of `createScope`:
   `https://<your-databricks-workspace-url>#secrets/createScope`
3. Scope name: `atliq-confluent`.
4. Select **Creator** as the manage principal if offered; otherwise follow your workspace's approved setting.
5. DNS Name: copy the vault URI from Key Vault Properties, e.g. `https://<vault-name>.vault.azure.net/`.
6. Resource ID: copy the Key Vault Resource ID from Properties.
7. Create the scope.

The notebook reads the values with:

```python
KAFKA_API_KEY = dbutils.secrets.get(scope="atliq-confluent", key="kafka-api-key")
KAFKA_API_SECRET = dbutils.secrets.get(scope="atliq-confluent", key="kafka-api-secret")
```

If Key Vault setup is not possible, a Databricks-backed secret scope is a practical lab fallback; it is not the Key Vault-backed route specified by the guide. Do not place secrets directly in the notebook or Git.

Reference: [Azure Databricks workspace secret scopes](https://learn.microsoft.com/en-us/azure/databricks/security/secrets/workspace-secret-scopes).

## 4. Create the Phase 2 compute and Unity Catalog objects

Use existing workspace `adb-atliq-commerce`.

1. Databricks workspace → **Compute → Create compute**.
2. Select the latest available **LTS** Databricks Runtime.
3. Select **Single node** (or the equivalent 1-node configuration).
4. Use the smallest suitable general-purpose VM.
5. Access mode: **Dedicated** (called Single user in older UI), assigned to your user.
6. Set auto-termination to 30 minutes.
7. Create/start the cluster and attach a Python notebook.
8. Ensure the cluster is Unity Catalog compatible and your user has permission to create a schema, Volume and managed tables in catalog `atliq`.

The notebook creates only:

- schema `atliq.streaming`
- Volume `atliq.streaming.checkpoints`
- table `atliq.streaming.bronze_order_events`
- table `atliq.streaming.silver_order_events`
- table `atliq.streaming.gold_revenue_5min`

It does not read from or write to Phase 1's `atliq.silver` or `atliq.gold` tables.

## 5. Import and configure the streaming notebook

1. Databricks workspace → **Workspace** → your user folder → **Import**.
2. Import `databricks/01_kafka_stream_processing.py`.
3. Open the notebook and attach the small cluster created above.
4. Replace `KAFKA_BOOTSTRAP` with the endpoint copied from Confluent (without `SASL_SSL://`). Keep `TOPIC` as `atliq.orders.events` and secret scope/key names as created above.
5. Review the setup cell and execute it. It creates `atliq.streaming` and the checkpoints Volume.
6. Execute the Bronze cell, then Silver, then Gold. The three queries start and continue running. Do not call `awaitTermination()` on the Azure route.
7. Monitor query status in the notebook's Streams tab or by executing the monitor cell.

Each stream has its own checkpoint:

- `/Volumes/atliq/streaming/checkpoints/bronze`
- `/Volumes/atliq/streaming/checkpoints/silver`
- `/Volumes/atliq/streaming/checkpoints/gold`

Never share a checkpoint between streams and do not delete checkpoints to restart a query casually. Spark uses them to remember offsets and state across restarts.

The code uses the Kafka Spark source. If the notebook reports `Failed to find data source: kafka`, inspect the selected Databricks Runtime and the Kafka connector availability before installing a Spark Kafka package; any connector package version must match the runtime's Spark/Scala versions.

## 6. Run and verify end-to-end streaming

1. Start the producer in clean mode for 2–5 minutes.
2. In Databricks, verify Bronze rows are increasing:

```sql
SELECT COUNT(*) FROM atliq.streaming.bronze_order_events;
```

3. Verify Silver events by type:

```sql
SELECT event_type, COUNT(*) AS events
FROM atliq.streaming.silver_order_events
GROUP BY event_type;
```

4. Verify the Gold revenue windows:

```sql
SELECT *
FROM atliq.streaming.gold_revenue_5min
ORDER BY window_start DESC;
```

5. Stop the producer and run again without `--clean` to inject duplicates, malformed and late events. Wait for streaming processing, then run `sql/phase2_verification.sql`.
6. Check that Silver has no duplicate `(event_id, event_ts)` pairs and no null event_id/event_ts/order_amount values.

Gold output is intentionally delayed. The query groups payments in 5-minute tumbling windows and has a 10-minute watermark. Append-mode windows are emitted only after the watermark passes their end. Expect roughly 10–15 minutes of delay; this is the late-event trade-off, not a failure.

## 7. Stop the streams and control Azure costs

Run this in a separate notebook cell when finished:

```python
for query in spark.streams.active:
    query.stop()
```

Confirm no active streams remain, then terminate the cluster. A continuous streaming query can keep the cluster active, so do not rely on auto-termination alone. Retain checkpoints for the next session.

## 8. Configure the Databricks SQL warehouse for Airflow

Use `WH_Atliq_DBT` if it is still available.

1. Databricks → **SQL Warehouses** → open `WH_Atliq_DBT`.
2. Set the smallest suitable size.
3. Set **Auto stop** to 10 minutes.
4. Start it and open **Connection details**.
5. Copy the **HTTP Path**, of form `/sql/1.0/warehouses/<warehouse-id>`.

Airflow will use this warehouse to run freshness checks, OPTIMIZE and the daily summary. It is separate from the cluster running the continuously active Spark streams.

## 9. Start Airflow locally in Docker Desktop on Windows

1. Install/start Docker Desktop; use the WSL2 backend if prompted. Allocate at least 4 GB RAM to Docker; 8 GB is more comfortable.
2. Create a local folder, e.g. `C:\AtliqAirflow`.
3. Download the official Airflow Docker Compose file from the versioned official guide:

```powershell
cd C:\AtliqAirflow
Invoke-WebRequest -Uri "https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml" -OutFile "docker-compose.yaml"
```

4. In the `x-airflow-common` section of `docker-compose.yaml`, add this under the common `environment:` mapping:

```yaml
_PIP_ADDITIONAL_REQUIREMENTS: apache-airflow-providers-databricks
```

The common environment anchor should be shared by scheduler, worker, dag processor and web/api service. Do not put the provider installation only in one container.

5. Create the local folders:

```powershell
New-Item -ItemType Directory -Force dags, logs, config, plugins | Out-Null
```

6. Initialize the Airflow metadata database and start services:

```powershell
docker compose up airflow-init
docker compose up -d

docker compose ps
```

Do not run `docker compose down --volumes` unless you intentionally want to delete the local Airflow metadata volume.

7. Open http://localhost:8080. The official quick-start compose file creates the local quick-start account `airflow` / `airflow`; change credentials for anything beyond a local demo.

Reference: [Apache Airflow Docker Compose quick start](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/). This compose setup is for learning/demo only, not production.

## 10. Configure Airflow's Databricks connection

1. Copy `airflow/dags/atliq_streaming_ops_dag.py` to `C:\AtliqAirflow\dags\atliq_streaming_ops_dag.py`.
2. Edit `SQL_WAREHOUSE_HTTP_PATH` in the DAG and paste the HTTP path from `WH_Atliq_DBT`.
3. Airflow UI → **Admin → Connections → Add connection**.
4. Connection ID: `databricks_default`.
5. Connection type: `Databricks`.
6. Host: the full Azure Databricks workspace URL, e.g. `https://adb-<workspace-id>.<n>.azuredatabricks.net` (copy your actual URL; do not use the friendly name `adb-atliq-commerce`).
7. Login: leave blank for Bearer PAT authentication (or use `token` if your provider setup requires Basic token auth).
8. Password: your Databricks personal access token. Never commit this token.
9. Save and use **Test** if the connection test option is shown.

The Airflow worker identity must be allowed to access the workspace and use the SQL warehouse, with SELECT/OPTIMIZE/CREATE OR REPLACE privileges on the three streaming tables/schema. For a production deployment, use a service principal/OAuth method rather than a personal token.

Reference: [Airflow Databricks connection](https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/connections/databricks.html).

## 11. Run and test the Airflow DAG

1. Refresh Airflow's DAG list and wait until `atliq_streaming_ops` appears.
2. Unpause it.
3. Trigger a manual run while producer and Databricks streams are active.
4. Confirm the graph has three tasks in order and all tasks are green:
   - `check_fresh_events`
   - `optimize_tables`
   - `refresh_daily_summary`
5. The DQ gate checks that Silver has at least one event in the last 2 hours. The OPTIMIZE task compacts both Silver and Gold Delta tables. The final task rebuilds `gold_daily_summary` by event date.

### Required failure demonstration

The guide explicitly requires proving that the freshness gate can fail.

1. Stop the Python producer.
2. Stop the Databricks streams after confirming no new events are expected.
3. For a faster demonstration, temporarily edit the DQ SQL in the DAG from `INTERVAL 2 HOURS` to `INTERVAL 5 MINUTES`.
4. Wait at least 5 minutes after the last event and trigger the DAG.
5. Confirm `check_fresh_events` fails with the message `DQ FAILED: no valid Silver order events arrived ...`—not with a connection, permission or warehouse error.
6. Capture the Airflow screenshot showing that task failure.
7. Restore the SQL to **2 HOURS** and refresh the DAG.

Capture a separate screenshot of a full green run with all three tasks successful. Pause the hourly DAG after obtaining the evidence so it does not keep waking the SQL warehouse when you are not running the lab.

## 12. Submit to GitHub

Recommended repository location for your existing `atliq-commerce-dbt` repository:

```text
phase2/
  README.md
  requirements.txt
  .gitignore
  producer/
    order_event_producer.py
    .env.example
  databricks/
    01_kafka_stream_processing.py
  airflow/
    dags/
      atliq_streaming_ops_dag.py
  sql/
    phase2_verification.sql
  docs/
    writeup_template.md
    evidence/
      confluent_messages.png
      databricks_streams.png
      airflow_green_run.png
      airflow_dq_failure.png
```

Copy this folder as `phase2` into your existing repo root. Keep Phase 1 directories and dbt project at their current locations. Add Phase 2 code but never the producer `.env`, `.last_order_id`, Airflow `airflow.cfg`, PATs, API keys or secrets.

Before commit:

```powershell
cd C:\AtliqCommerce\atliq_gold
git status
git add phase2
git diff --cached --stat
git diff --cached
```

Then:

```powershell
git commit -m "Add Phase 2 Kafka streaming pipeline"
git push
```

Use the correct local path to your existing repository. Keep the repo private until you have reviewed all files for secrets.

## 13. Evidence and grading checklist

| Area | Weight | Required evidence |
|---|---:|---|
| Kafka producer | 15% | SASL_SSL config via environment; key=`order_id`; callback and flush; messages visible in Confluent |
| Bronze + Silver | 25% | Raw Kafka metadata; explicit JSON schema; 10-minute watermark; malformed data filtered/quarantined; dedupe by event_id + event_ts; distinct checkpoints |
| Gold revenue | 20% | `payment_received` only; 5-minute tumbling windows; re-declared watermark; flattened window_start/window_end |
| Airflow | 25% | Hourly three-task chain; OPTIMIZE both tables; daily summary; freshness gate shown failing when producer stopped |
| Write-up/repo hygiene | 15% | Own observations, actual Gold window row/time, keying rationale, data-quality results; no secrets in Git |

See `docs/writeup_template.md`. Replace prompts with evidence from your own run; do not invent a Gold row or timings.
