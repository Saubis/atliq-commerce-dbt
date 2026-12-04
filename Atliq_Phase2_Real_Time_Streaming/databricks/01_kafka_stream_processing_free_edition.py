# Databricks notebook source
# MAGIC %md
# MAGIC # AtliQ Commerce — Phase 2 Real-Time Streaming (Databricks Free Edition)
# MAGIC
# MAGIC **Target environment:** Databricks Free Edition with Serverless compute.
# MAGIC
# MAGIC **Flow:** Confluent Cloud Kafka → Bronze Delta → Silver Delta → Gold five-minute payment-revenue windows.
# MAGIC
# MAGIC ## Important execution model change
# MAGIC
# MAGIC The original notebook used three continuously running queries with a 30-second `processingTime` trigger. Serverless notebook/job compute does not support `processingTime` or continuous triggers. This version uses `Trigger.AvailableNow()` for each stage. Each stage processes the data available when that query starts, commits offsets/state to its checkpoint, and then terminates. Run the stages in order: Setup → Bronze → Silver → Gold. Run the notebook again to process later Kafka messages.
# MAGIC
# MAGIC This is **incremental micro-batch processing**, not an always-on, 30-second continuous stream. For an always-on stream, Databricks documents Lakeflow Pipelines in continuous mode; that is a different implementation from this notebook.
# MAGIC
# MAGIC ## Free Edition network limitation
# MAGIC
# MAGIC Free Edition restricts outbound internet access to a limited set of trusted domains. Your Confluent Kafka bootstrap endpoint may therefore be unreachable from Serverless compute even when the hostname and credentials are correct. This notebook includes a basic DNS/TCP preflight. A successful preflight is not a guarantee that Spark workers can reach/authenticate to Kafka; the Kafka read is the definitive test. If the connection is blocked by the Free Edition network policy, there is no notebook setting that can override that restriction. Use the documented fallback described in the troubleshooting section.
# MAGIC
# MAGIC ## Before running
# MAGIC
# MAGIC 1. Use a Databricks Free Edition workspace and attach this notebook to its Serverless compute.
# MAGIC 2. Use the existing Confluent Cloud cluster/topic: `atliq.orders.events`.
# MAGIC 3. Create a **Databricks-backed** secret scope named `atliq-confluent` (not an Azure Key Vault-backed scope).
# MAGIC 4. Add the keys `kafka-api-key` and `kafka-api-secret` to that scope.
# MAGIC 5. Update the `KAFKA_BOOTSTRAP` placeholder in the configuration cell below.
# MAGIC 6. Run all cells in order. Do not delete checkpoints to force a rerun unless you intentionally want the query to read from the beginning again.
# MAGIC
# MAGIC To create the scope, open `https://<your-workspace-host>#secrets/createScope` and choose the Databricks-backed scope option. Store the two existing Confluent API credentials as secrets; do not paste them into the notebook.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuration and imports
# MAGIC
# MAGIC Only edit `KAFKA_BOOTSTRAP` and, if needed, `CATALOG_OVERRIDE`. Do not paste credentials into this notebook.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DecimalType,
)
import socket

# -----------------------------------------------------------------------------
# Workspace catalog and schema
# -----------------------------------------------------------------------------
# Free Edition provisions a workspace catalog. Use the current catalog by
# default, rather than assuming the old Azure workspace catalogs still exist.
# If current_catalog() is not the catalog you intend to use, set the override.
CATALOG_OVERRIDE = None  # Example: "workspace"; leave None to auto-detect.
CATALOG = CATALOG_OVERRIDE or spark.sql(
    "SELECT current_catalog()"
).first()[0]
SCHEMA = "default"

# -----------------------------------------------------------------------------
# Confluent Cloud configuration
# -----------------------------------------------------------------------------
KAFKA_BOOTSTRAP = "pkc-921jm.us-east-2.aws.confluent.cloud:9092"  # Replace with existing Bootstrap server; host:port only.
TOPIC = "atliq.orders.events"

# Databricks-backed secret scope and key names.
SECRET_SCOPE = "atliq-confluent"
KAFKA_API_KEY_SECRET_NAME = "kafka-api-key"
KAFKA_API_SECRET_SECRET_NAME = "kafka-api-secret"

# -----------------------------------------------------------------------------
# Streaming configuration
# -----------------------------------------------------------------------------
WATERMARK_DELAY = "10 minutes"
GOLD_WINDOW = "5 minutes"
# Maximum Kafka records read per micro-batch. Increase only if needed and if
# the Free Edition compute allowance and memory comfortably support it.
MAX_OFFSETS_PER_TRIGGER = "10000"

# -----------------------------------------------------------------------------
# Target Delta tables
# -----------------------------------------------------------------------------
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_order_events"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_order_events"
GOLD_TABLE = f"{CATALOG}.{SCHEMA}.gold_revenue_5min"

# -----------------------------------------------------------------------------
# Unity Catalog managed Volume for independent checkpoints
# -----------------------------------------------------------------------------
CHECKPOINT_VOLUME = f"{CATALOG}.{SCHEMA}.checkpoints"
CHECKPOINT_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"

spark.conf.set("spark.sql.session.timeZone", "UTC")

# Normalize the endpoint if the protocol prefix was accidentally copied.
KAFKA_BOOTSTRAP = KAFKA_BOOTSTRAP.strip().removeprefix("SASL_SSL://")
if (
    not KAFKA_BOOTSTRAP
    or "xxxxx" in KAFKA_BOOTSTRAP.lower()
    or "<" in KAFKA_BOOTSTRAP
):
    raise ValueError(
        "Update KAFKA_BOOTSTRAP with your actual Confluent Bootstrap server "
        "in host:port format, without SASL_SSL://."
    )

if ":" not in KAFKA_BOOTSTRAP:
    raise ValueError("KAFKA_BOOTSTRAP must include the broker port, normally :9092.")

print(f"Current catalog: {CATALOG}")
print(f"Target schema: {SCHEMA}")
print(f"Kafka topic: {TOPIC}")
print(f"Target tables: {BRONZE_TABLE}, {SILVER_TABLE}, {GOLD_TABLE}")
print(f"Checkpoint root: {CHECKPOINT_ROOT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Retrieve Confluent credentials securely
# MAGIC
# MAGIC The original notebook referenced a Key Vault-backed scope in the old Azure workspace. This notebook expects a Databricks-backed scope in the new Free Edition workspace.

# COMMAND ----------

try:
    KAFKA_API_KEY = dbutils.secrets.get(
        scope=SECRET_SCOPE,
        key=KAFKA_API_KEY_SECRET_NAME,
    )
    KAFKA_API_SECRET = dbutils.secrets.get(
        scope=SECRET_SCOPE,
        key=KAFKA_API_SECRET_SECRET_NAME,
    )
except Exception as exc:
    raise RuntimeError(
        "Could not retrieve Confluent credentials. In this Free Edition "
        "workspace, create a Databricks-backed secret scope named "
        "'atliq-confluent' and add 'kafka-api-key' and 'kafka-api-secret'. "
        "Do not use the old Azure Key Vault-backed scope."
    ) from exc

if not KAFKA_API_KEY or not KAFKA_API_SECRET:
    raise RuntimeError("The Confluent API key or secret is empty.")

print("Confluent credentials retrieved successfully (values not displayed).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create the schema, managed Volume, and three checkpoints
# MAGIC
# MAGIC All three tables and checkpoint directories are placed under the same workspace catalog and `default` schema. This avoids dependencies on the old Azure catalogs `atliq` and `atliq_streaming`.

# COMMAND ----------

existing_catalogs = {
    row[0] for row in spark.sql("SHOW CATALOGS").collect()
}
if CATALOG not in existing_catalogs:
    raise RuntimeError(
        f"Catalog '{CATALOG}' is not visible in this workspace. "
        "Check the catalog name shown in Catalog Explorer, then set "
        "CATALOG_OVERRIDE in the configuration cell."
    )

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`checkpoints`")

for stage in ("bronze", "silver", "gold"):
    path = f"{CHECKPOINT_ROOT}/{stage}"
    dbutils.fs.mkdirs(path)
    print(f"Checkpoint directory ready: {path}")

print("Workspace catalog, schema, Volume, and checkpoint folders are ready.")
spark.sql(f"SHOW VOLUMES IN `{CATALOG}`.`{SCHEMA}`").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Test the Confluent endpoint before starting Spark streaming
# MAGIC
# MAGIC This test checks DNS and a TCP connection from the notebook driver. Free Edition outbound internet access is restricted, so a timeout or blocked connection can indicate a network-policy limitation. The actual Spark Kafka source test in the Bronze section is definitive because Spark workers also need to reach the broker.

# COMMAND ----------

kafka_host, kafka_port_text = KAFKA_BOOTSTRAP.rsplit(":", 1)
kafka_port = int(kafka_port_text)

try:
    resolved = socket.getaddrinfo(
        kafka_host,
        kafka_port,
        type=socket.SOCK_STREAM,
    )
    print(f"DNS resolution succeeded for {kafka_host}.")
    print(f"Resolved address count: {len(resolved)}")

    with socket.create_connection(
        (kafka_host, kafka_port),
        timeout=10,
    ):
        print(f"TCP connection to {kafka_host}:{kafka_port} succeeded.")

except Exception as exc:
    print("WARNING: DNS/TCP preflight did not succeed.")
    print(f"Exception: {type(exc).__name__}: {exc}")
    print(
        "Do not change the Kafka credentials yet. Free Edition restricts "
        "outbound internet access to trusted domains. Continue to the Bronze "
        "test only if you want to confirm whether the Spark Kafka source has "
        "a different network path; otherwise use the fallback notes at the end."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Configure Confluent SASL/SSL Kafka options
# MAGIC
# MAGIC Confluent Cloud uses SASL/SSL with the PLAIN mechanism. Credentials are held only in notebook variables and are never printed.

# COMMAND ----------

def _jaas_escape(value: str) -> str:
    """Escape credentials for a JAAS quoted string."""
    return value.replace("\\", "\\\\").replace('"', '\\"')


jaas_config = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="{_jaas_escape(KAFKA_API_KEY)}" '
    f'password="{_jaas_escape(KAFKA_API_SECRET)}";'
)

kafka_source_options = {
    "kafka.bootstrap.servers": KAFKA_BOOTSTRAP,
    "subscribe": TOPIC,
    # Applied only when the Bronze checkpoint is first created. Existing
    # checkpoints control offsets on subsequent runs.
    "startingOffsets": "earliest",
    "maxOffsetsPerTrigger": MAX_OFFSETS_PER_TRIGGER,
    "failOnDataLoss": "true",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": jaas_config,
}

print("Kafka source options configured.")

# COMMAND ----------

import socket

host, port = KAFKA_BOOTSTRAP.rsplit(":", 1)
port = int(port)

print("Kafka host:", host)
print("Kafka port:", port)

# Test DNS resolution
try:
    addresses = socket.getaddrinfo(
        host,
        port,
        type=socket.SOCK_STREAM
    )

    print("DNS resolution successful")

    for address in addresses:
        print("Resolved IP:", address[4][0])

except Exception as e:
    print("DNS resolution failed:")
    print(type(e).__name__, str(e))


# Test TCP connectivity
try:
    with socket.create_connection(
        (host, port),
        timeout=10
    ):
        print("TCP connection successful")

except Exception as e:
    print("TCP connection failed:")
    print(type(e).__name__, str(e))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. TASK 1 — BRONZE: land raw Kafka events
# MAGIC
# MAGIC Bronze preserves the original Kafka message value and Kafka metadata. JSON parsing and business validation remain in Silver.
# MAGIC
# MAGIC **Free Edition change:** `Trigger.AvailableNow()` processes Kafka offsets available when this query starts, then terminates. The checkpoint preserves committed offsets for the next notebook run.

# COMMAND ----------

kafka_raw = (
    spark.readStream
        .format("kafka")
        .options(**kafka_source_options)
        .load()
)

bronze_events = kafka_raw.select(
    F.col("key").cast("string").alias("kafka_key"),
    F.col("value").cast("string").alias("value"),
    F.col("topic").alias("kafka_topic"),
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.col("timestampType").alias("kafka_timestamp_type"),
    F.current_timestamp().alias("bronze_ingest_ts"),
)

q_bronze = (
    bronze_events.writeStream
        .queryName("atliq_bronze_order_events")
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/bronze")
        .trigger(availableNow=True)
        .toTable(BRONZE_TABLE)
)

q_bronze.awaitTermination()
print("Bronze AvailableNow query completed.")
spark.sql(f"SELECT COUNT(*) AS bronze_rows FROM `{BRONZE_TABLE.replace('.', '`.`')}`").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. TASK 2 — SILVER: parse, validate, and deduplicate
# MAGIC
# MAGIC Parse JSON using an explicit schema. Rows missing `event_id`, a parseable `event_ts`, or `order_amount` are excluded. Deduplication uses `(event_id, event_ts)` with a ten-minute watermark.
# MAGIC
# MAGIC Run Bronze successfully before running this cell.

# COMMAND ----------

if not spark.catalog.tableExists(BRONZE_TABLE):
    raise RuntimeError(
        f"Bronze table {BRONZE_TABLE} does not exist. Run the Bronze cell first."
    )

event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("order_id", LongType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("city", StringType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("order_amount", DecimalType(18, 2), True),
    StructField("payment_method", StringType(), True),
])

bronze_stream = spark.readStream.table(BRONZE_TABLE)

parsed_events = (
    bronze_stream
        .select(
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "bronze_ingest_ts",
            F.from_json(F.col("value"), event_schema).alias("event"),
        )
        .select(
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "bronze_ingest_ts",
            "event.*",
        )
        .withColumn("event_ts", F.to_timestamp(F.col("event_ts")))
)

valid_events = parsed_events.filter(
    F.col("event_id").isNotNull()
    & F.col("event_ts").isNotNull()
    & F.col("order_amount").isNotNull()
)

silver_events = (
    valid_events
        .withWatermark("event_ts", WATERMARK_DELAY)
        .dropDuplicates(["event_id", "event_ts"])
)

q_silver = (
    silver_events.writeStream
        .queryName("atliq_silver_order_events")
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver")
        .trigger(availableNow=True)
        .toTable(SILVER_TABLE)
)

q_silver.awaitTermination()
print("Silver AvailableNow query completed.")
spark.sql(
    f"SELECT COUNT(*) AS silver_rows FROM `{SILVER_TABLE.replace('.', '`.`')}`"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. TASK 3 — GOLD: five-minute payment revenue windows
# MAGIC
# MAGIC Gold includes only `payment_received` events and aggregates the count of payment events and total `order_amount` into five-minute tumbling event-time windows. The ten-minute watermark is declared again because a new streaming read from the Silver Delta table does not inherit Silver's upstream watermark.
# MAGIC
# MAGIC Run Silver successfully before running this cell.
# MAGIC
# MAGIC **Watermark behavior:** In append mode, a window is emitted only after the watermark passes the window end. If the available event timestamps span less than the ten-minute watermark delay, Gold can legitimately contain no finalized rows on the first run. Run the producer for a longer event-time range or process later events, then rerun the notebook. Do not shorten the watermark just to force output unless you intentionally change the project's late-event policy.

# COMMAND ----------

if not spark.catalog.tableExists(SILVER_TABLE):
    raise RuntimeError(
        f"Silver table {SILVER_TABLE} does not exist. Run the Silver cell first."
    )

silver_stream_for_gold = (
    spark.readStream.table(SILVER_TABLE)
        .filter(F.col("event_type") == "payment_received")
        .withWatermark("event_ts", WATERMARK_DELAY)
)

revenue_windows = (
    silver_stream_for_gold
        .groupBy(F.window(F.col("event_ts"), GOLD_WINDOW).alias("event_window"))
        .agg(
            F.count(F.lit(1)).alias("orders_paid"),
            F.sum(F.col("order_amount")).alias("revenue"),
        )
        .select(
            F.col("event_window.start").alias("window_start"),
            F.col("event_window.end").alias("window_end"),
            F.col("orders_paid"),
            F.col("revenue"),
        )
)

q_gold = (
    revenue_windows.writeStream
        .queryName("atliq_gold_revenue_5min")
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/gold")
        .trigger(availableNow=True)
        .toTable(GOLD_TABLE)
)

q_gold.awaitTermination()
print("Gold AvailableNow query completed.")
spark.sql(
    f"SELECT COUNT(*) AS gold_windows FROM `{GOLD_TABLE.replace('.', '`.`')}`"
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Validate Bronze, Silver, and Gold
# MAGIC
# MAGIC Run after all three stages have completed.

# COMMAND ----------

print("BRONZE ROW COUNT")
spark.sql(
    f"SELECT COUNT(*) AS bronze_rows FROM `{BRONZE_TABLE.replace('.', '`.`')}`"
).show()

print("SILVER COUNTS BY EVENT TYPE")
spark.sql(
    f"""
    SELECT event_type, COUNT(*) AS events
    FROM `{SILVER_TABLE.replace('.', '`.`')}`
    GROUP BY event_type
    ORDER BY event_type
    """
).show(truncate=False)

print("LATEST GOLD WINDOWS")
spark.sql(
    f"""
    SELECT *
    FROM `{GOLD_TABLE.replace('.', '`.`')}`
    ORDER BY window_start DESC
    LIMIT 20
    """
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Re-run behavior and checkpoint safety
# MAGIC
# MAGIC - Run the notebook cells in order to process messages that arrived after the previous run.
# MAGIC - The Kafka Bronze checkpoint stores offsets. Existing checkpoints take precedence over `startingOffsets = earliest`.
# MAGIC - Silver and Gold have separate checkpoints and must not share checkpoint directories.
# MAGIC - Do not delete or manually edit checkpoint contents to troubleshoot normal reruns. Deleting a checkpoint makes the corresponding query a fresh query and can cause Kafka data to be replayed from the beginning. Because the Delta sinks use append mode, replay can create duplicate output rows.
# MAGIC - `AvailableNow` is finite. A producer can continue publishing while a query runs, but the query processes the available range identified for that run. Run the notebook again to pick up later events.
# MAGIC - This notebook is no longer an always-on continuous stream. For repeatable incremental processing, schedule the notebook as a Databricks job or trigger it through Airflow at the cadence you need, subject to Free Edition limits.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Troubleshooting
# MAGIC
# MAGIC ### `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`
# MAGIC
# MAGIC A query still uses `processingTime`, `continuous`, or has no explicit trigger. Every query in this notebook must use `.trigger(availableNow=True)`.
# MAGIC
# MAGIC ### `Scope atliq-confluent does not exist` or secret retrieval fails
# MAGIC
# MAGIC Create the scope in this Free Edition workspace as a Databricks-backed scope. Add `kafka-api-key` and `kafka-api-secret`. The Key Vault-backed scope from the old Azure workspace does not transfer to this workspace.
# MAGIC
# MAGIC ### `UnknownHostException`, DNS failure, connection timeout, or connection refused
# MAGIC
# MAGIC Confirm the bootstrap hostname and port from Confluent Cloud. If those are correct, the issue may be the Free Edition outbound network restriction. Free Edition only allows outbound access to a limited set of trusted domains; notebook code cannot override this policy. In that case, direct Spark-to-Confluent ingestion cannot be completed in this workspace unless Databricks grants the required network access to the account.
# MAGIC
# MAGIC **Fallback if direct Kafka egress is blocked:** Use your existing local Kafka consumer/producer environment to consume the Confluent topic and write JSON event files locally, upload those files into a Unity Catalog Volume, and run a separate file-source ingestion variant. That preserves the Bronze → Silver → Gold transformations, but it is a file handoff rather than a direct Kafka source. Do not describe it as direct Spark-to-Kafka streaming in your final project evidence.
# MAGIC
# MAGIC ### Kafka authentication failure
# MAGIC
# MAGIC Verify that the API key belongs to the correct Confluent cluster, the secret is correct, the key is enabled, and the cluster ACL allows read access to `atliq.orders.events`.
# MAGIC
# MAGIC ### `Catalog not found` or `SCHEMA_NOT_FOUND`
# MAGIC
# MAGIC Run `SELECT current_catalog()` and `SHOW CATALOGS`. Set `CATALOG_OVERRIDE` to the workspace catalog shown in Catalog Explorer and rerun the setup cell.
# MAGIC
# MAGIC ### `PERMISSION_DENIED` on the Volume or tables
# MAGIC
# MAGIC Use the workspace catalog and schema where you have create privileges. Confirm permission to use the catalog/schema, create tables, create volumes, and read/write the checkpoint Volume.
# MAGIC
# MAGIC ### `Failed to find data source: kafka`
# MAGIC
# MAGIC Do not install an arbitrary Kafka JAR. Serverless compute has restrictions on JAR libraries and custom compute-scoped libraries. Check the workspace environment and current Databricks serverless Kafka source support.
# MAGIC
# MAGIC ### Gold table is empty after the first run
# MAGIC
# MAGIC The ten-minute watermark and append output mode intentionally delay finalizing recent five-minute windows. Check that valid `payment_received` events exist and that event timestamps span enough time for the watermark to advance.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Official references
# MAGIC
# MAGIC - [Databricks Free Edition limitations](https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-edition-limitations)
# MAGIC - [Serverless compute limitations](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations)
# MAGIC - [Streaming on serverless compute](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/streaming)
# MAGIC - [Connect to Apache Kafka](https://learn.microsoft.com/en-us/azure/databricks/connect/streaming/kafka/)
# MAGIC - [Databricks secret scopes](https://learn.microsoft.com/en-us/azure/databricks/security/secrets/secret-scopes)

# COMMAND ----------

# Identify the current Unity Catalog catalog and schema

catalog_info = spark.sql("""
    SELECT
        current_catalog() AS catalog,
        current_schema() AS schema
""").first()

print("Current Catalog:", catalog_info["catalog"])
print("Current Schema:", catalog_info["schema"])

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_silver_rows,
# MAGIC     MAX(event_ts) AS latest_event_ts,
# MAGIC     CURRENT_TIMESTAMP() AS checked_at,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         event_ts >= CURRENT_TIMESTAMP() - INTERVAL 2 HOURS
# MAGIC     ) AS recent_events
# MAGIC
# MAGIC FROM workspace.default.silver_order_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_type,
# MAGIC     COUNT(*) AS event_count,
# MAGIC     MAX(event_ts) AS latest_event_ts
# MAGIC
# MAGIC FROM workspace.default.silver_order_events
# MAGIC
# MAGIC GROUP BY event_type
# MAGIC
# MAGIC ORDER BY event_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS bronze_rows,
# MAGIC     MAX(kafka_timestamp) AS latest_kafka_timestamp,
# MAGIC     MAX(bronze_ingest_ts) AS latest_ingest_timestamp
# MAGIC FROM workspace.default.bronze_order_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     window_start,
# MAGIC     window_end,
# MAGIC     orders_paid,
# MAGIC     revenue
# MAGIC FROM workspace.default.gold_revenue_5min
# MAGIC ORDER BY window_start DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_revenue_5min
# MAGIC ORDER BY window_start DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Bronze' AS layer,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM workspace.default.bronze_order_events
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver' AS layer,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM workspace.default.silver_order_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS bronze_total,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN get_json_object(value, '$.event_id') IS NULL
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS missing_event_id,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN try_cast(
# MAGIC             get_json_object(value, '$.event_ts') AS TIMESTAMP
# MAGIC         ) IS NULL
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS missing_or_invalid_event_ts,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN try_cast(
# MAGIC             get_json_object(value, '$.order_amount') AS DECIMAL(18,2)
# MAGIC         ) IS NULL
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS missing_or_invalid_order_amount
# MAGIC
# MAGIC FROM workspace.default.bronze_order_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH bronze_parsed AS (
# MAGIC     SELECT
# MAGIC         get_json_object(value, '$.event_id') AS event_id,
# MAGIC         try_cast(
# MAGIC             get_json_object(value, '$.event_ts') AS TIMESTAMP
# MAGIC         ) AS event_ts
# MAGIC     FROM workspace.default.bronze_order_events
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     event_id,
# MAGIC     event_ts,
# MAGIC     COUNT(*) AS raw_occurrences
# MAGIC
# MAGIC FROM bronze_parsed
# MAGIC
# MAGIC WHERE event_id IS NOT NULL
# MAGIC   AND event_ts IS NOT NULL
# MAGIC
# MAGIC GROUP BY event_id, event_ts
# MAGIC
# MAGIC HAVING COUNT(*) > 1
# MAGIC
# MAGIC ORDER BY raw_occurrences DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_id,
# MAGIC     event_ts,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC
# MAGIC FROM workspace.default.silver_order_events
# MAGIC
# MAGIC GROUP BY event_id, event_ts
# MAGIC
# MAGIC HAVING COUNT(*) > 1;