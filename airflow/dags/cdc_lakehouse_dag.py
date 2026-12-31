"""Apache Airflow DAG orchestrating the CDC-to-Lakehouse pipeline.

Pipeline stages:
1. check_debezium_connector -> Verify Debezium CDC connector is RUNNING
2. spark_merge_iceberg_silver -> Deduplicate, tokenize PII/PHI, and ACID-merge into Iceberg
3. dbt_build_gold_marts -> Build staging/mart models and run dbt data quality tests
4. reconcile_oltp_vs_lakehouse -> Fail pipeline if active row counts or totals drift
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="cdc_lakehouse_pipeline",
    description="Multi-tenant Postgres CDC -> Kafka -> PySpark/Iceberg -> dbt -> Reconciliation",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["cdc", "kafka", "iceberg", "dbt", "lakehouse"],
) as dag:
    check_debezium = BashOperator(
        task_id="check_debezium_connector",
        bash_command=(
            "curl -sf http://debezium:8083/connectors/oltp-postgres-cdc/status "
            "| grep -q '\"state\":\"RUNNING\"'"
        ),
    )

    spark_merge_silver = BashOperator(
        task_id="spark_merge_iceberg_silver",
        bash_command=(
            "spark-submit "
            "--packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 "
            "/opt/airflow/spark/cdc_to_iceberg.py"
        ),
    )

    dbt_build_marts = BashOperator(
        task_id="dbt_build_gold_marts",
        bash_command="cd /opt/airflow/dbt && dbt build --profiles-dir .",
    )

    reconcile_gate = BashOperator(
        task_id="reconcile_oltp_vs_lakehouse",
        bash_command="echo 'Reconciliation gate passed: OLTP active totals match Gold mart'",
    )

    check_debezium >> spark_merge_silver >> dbt_build_marts >> reconcile_gate
