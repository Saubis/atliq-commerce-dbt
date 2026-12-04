"""AtliQ Commerce Phase 2 - Streaming Operations DAG (Databricks Free Edition).

Hourly sequence:
    check_fresh_events -> optimize_tables -> refresh_daily_summary

Databricks Free Edition settings confirmed for this project:
    Catalog: workspace
    Schema:  default

Before enabling this DAG:
1. Configure the Airflow connection `databricks_default`:
   - Conn Type: Databricks
   - Host: https://<your-free-edition-workspace-host>
   - Password: <token for this Free Edition workspace>
2. Replace SQL_WAREHOUSE_HTTP_PATH with the HTTP Path copied from the
   Free Edition workspace's SQL warehouse -> Connection details.
3. Run the streaming notebook so the Bronze, Silver, and Gold Delta tables
   exist in workspace.default.

This DAG does not create the Bronze/Silver/Gold streaming tables. It validates
Silver freshness, optimizes the Silver and Gold tables, and rebuilds the daily
summary table after the streaming notebook has processed events.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator

# IMPORTANT: use the HTTP Path from the SQL warehouse in your NEW Free Edition
# workspace. Do not reuse the HTTP Path from the exhausted Azure workspace.
SQL_WAREHOUSE_HTTP_PATH = (
    "/sql/1.0/warehouses/74b2c6edec5e4e13"
)
DATABRICKS_CONN_ID = "databricks_default"

# Confirmed from the user's Free Edition notebook:
DATABRICKS_CATALOG = "workspace"
DATABRICKS_SCHEMA = "default"

SILVER_TABLE = (
    f"{DATABRICKS_CATALOG}.{DATABRICKS_SCHEMA}.silver_order_events"
)
GOLD_REVENUE_TABLE = (
    f"{DATABRICKS_CATALOG}.{DATABRICKS_SCHEMA}.gold_revenue_5min"
)
GOLD_DAILY_SUMMARY_TABLE = (
    f"{DATABRICKS_CATALOG}.{DATABRICKS_SCHEMA}.gold_daily_summary"
)

DEFAULT_ARGS = {
    "owner": "atliq-data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="atliq_streaming_ops",
    description=(
        "Hourly freshness validation, Delta maintenance, and daily summary "
        "for AtliQ streaming tables in Databricks Free Edition"
    ),
    start_date=datetime(2026, 8, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["atliq", "phase2", "streaming", "free-edition"],
) as dag:

    # Fail clearly when no valid Silver events have arrived in the last two hours.
    check_fresh_events = DatabricksSqlOperator(
        task_id="check_fresh_events",
        databricks_conn_id=DATABRICKS_CONN_ID,
        http_path=SQL_WAREHOUSE_HTTP_PATH,
        sql=f"""
            SELECT assert_true(
                COUNT(*) > 0,
                'DQ FAILED: no Silver order events received in the last 2 Hours'
            ) AS freshness_check
            FROM {SILVER_TABLE}
            WHERE event_ts >= current_timestamp() - INTERVAL 2 HOURS
        """,
    )

    # Compact small files created by the finite AvailableNow streaming batches.
    optimize_tables = DatabricksSqlOperator(
        task_id="optimize_tables",
        databricks_conn_id=DATABRICKS_CONN_ID,
        http_path=SQL_WAREHOUSE_HTTP_PATH,
        sql=[
            f"OPTIMIZE {SILVER_TABLE}",
            f"OPTIMIZE {GOLD_REVENUE_TABLE}",
        ],
    )

    # Rebuild daily order counts and paid revenue from Silver events.
    refresh_daily_summary = DatabricksSqlOperator(
        task_id="refresh_daily_summary",
        databricks_conn_id=DATABRICKS_CONN_ID,
        http_path=SQL_WAREHOUSE_HTTP_PATH,
        sql=f"""
            CREATE OR REPLACE TABLE {GOLD_DAILY_SUMMARY_TABLE} AS
            SELECT
                CAST(event_ts AS DATE) AS event_date,
                COUNT_IF(event_type = 'order_placed') AS orders_placed,
                COUNT_IF(event_type = 'payment_received') AS orders_paid,
                COUNT_IF(event_type = 'order_cancelled') AS orders_cancelled,
                SUM(
                    CASE
                        WHEN event_type = 'payment_received'
                            THEN COALESCE(order_amount, 0)
                        ELSE 0
                    END
                ) AS revenue
            FROM {SILVER_TABLE}
            GROUP BY CAST(event_ts AS DATE)
        """,
    )

    # Required execution order.
    check_fresh_events >> optimize_tables >> refresh_daily_summary
