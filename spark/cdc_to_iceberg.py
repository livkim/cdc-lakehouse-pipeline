"""PySpark job: Consume Debezium Kafka CDC events and ACID-merge into Apache Iceberg (MinIO S3).

Demonstrates:
- Windowed deduplication by (tenant_id, id) ordered by (lsn DESC, ts_ms DESC)
- Deterministic PII/PHI tokenization before landing in Silver Iceberg
- Idempotent Iceberg MERGE INTO (handling inserts, updates, and soft-deletes)
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

CLAIM_RECORD_SCHEMA = StructType(
    [
        StructField("id", StringType(), False),
        StructField("tenant_id", StringType(), False),
        StructField("patient_id", StringType(), False),
        StructField("visit_type", StringType(), True),
        StructField("status", StringType(), True),
        StructField("amount_cents", LongType(), True),
    ]
)

DEBEZIUM_PAYLOAD_SCHEMA = StructType(
    [
        StructField("op", StringType(), False),
        StructField("ts_ms", LongType(), True),
        StructField(
            "source",
            StructType([StructField("lsn", LongType(), True), StructField("table", StringType(), True)]),
            True,
        ),
        StructField("before", CLAIM_RECORD_SCHEMA, True),
        StructField("after", CLAIM_RECORD_SCHEMA, True),
    ]
)

DEBEZIUM_ENVELOPE_SCHEMA = StructType(
    [
        StructField("payload", DEBEZIUM_PAYLOAD_SCHEMA, True),
    ]
)


def build_spark_session() -> SparkSession:
    warehouse_path = os.getenv("ICEBERG_WAREHOUSE", "s3a://lakehouse/warehouse")
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://localstack:4566")
    return (
        SparkSession.builder.appName("cdc-to-iceberg-silver")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", warehouse_path)
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", "test"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", "test"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def run_batch_merge(spark: SparkSession) -> None:
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
    pii_salt = os.getenv("PII_HASH_SALT", "local-dev-salt")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lakehouse.silver.claims (
            tenant_id       STRING,
            claim_id        STRING,
            patient_token   STRING,
            visit_type      STRING,
            status          STRING,
            amount_cents    BIGINT,
            is_deleted      BOOLEAN,
            last_lsn        BIGINT,
            event_ts_ms     BIGINT
        )
        USING iceberg
        PARTITIONED BY (tenant_id)
        """
    )

    raw_df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "cdc.public.claims")
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = raw_df.select(
        F.from_json(F.col("value").cast("string"), DEBEZIUM_ENVELOPE_SCHEMA).alias("env")
    ).select(F.col("env.payload").alias("e")).where(F.col("e.op").isNotNull())

    normalized = parsed.select(
        F.coalesce(F.col("e.after.tenant_id"), F.col("e.before.tenant_id")).alias("tenant_id"),
        F.coalesce(F.col("e.after.id"), F.col("e.before.id")).alias("claim_id"),
        F.concat(
            F.lit("tok_"),
            F.substring(
                F.sha2(
                    F.concat(
                        F.lit(pii_salt),
                        F.lit(":"),
                        F.lower(F.trim(F.coalesce(F.col("e.after.patient_id"), F.col("e.before.patient_id")))),
                    ),
                    256,
                ),
                1,
                24,
            ),
        ).alias("patient_token"),
        F.coalesce(F.col("e.after.visit_type"), F.col("e.before.visit_type")).alias("visit_type"),
        F.coalesce(F.col("e.after.status"), F.col("e.before.status")).alias("status"),
        F.coalesce(F.col("e.after.amount_cents"), F.col("e.before.amount_cents")).alias("amount_cents"),
        (F.col("e.op") == F.lit("d")).alias("is_deleted"),
        F.coalesce(F.col("e.source.lsn"), F.lit(0)).alias("last_lsn"),
        F.coalesce(F.col("e.ts_ms"), F.lit(0)).alias("event_ts_ms"),
    )

    dedup_window = Window.partitionBy("tenant_id", "claim_id").orderBy(
        F.col("last_lsn").desc(), F.col("event_ts_ms").desc()
    )
    latest_batch = (
        normalized.withColumn("_rn", F.row_number().over(dedup_window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
    latest_batch.createOrReplaceTempView("incoming_claims")

    spark.sql(
        """
        MERGE INTO lakehouse.silver.claims AS tgt
        USING incoming_claims AS src
        ON tgt.tenant_id = src.tenant_id AND tgt.claim_id = src.claim_id
        WHEN MATCHED AND src.last_lsn >= tgt.last_lsn THEN
            UPDATE SET
                tgt.patient_token = src.patient_token,
                tgt.visit_type    = src.visit_type,
                tgt.status        = src.status,
                tgt.amount_cents  = src.amount_cents,
                tgt.is_deleted    = src.is_deleted,
                tgt.last_lsn      = src.last_lsn,
                tgt.event_ts_ms   = src.event_ts_ms
        WHEN NOT MATCHED THEN
            INSERT *
        """
    )

    silver_df = spark.table("lakehouse.silver.claims")
    total = silver_df.count()
    active = silver_df.where(~F.col("is_deleted")).count()
    print(f"[ICEBERG SILVER] lakehouse.silver.claims synced: total={total}, active={active}")
    silver_df.groupBy("tenant_id", "status", "is_deleted").agg(
        F.count("*").alias("claims"),
        F.sum("amount_cents").alias("total_amount_cents"),
    ).orderBy("tenant_id", "status").show(truncate=False)


if __name__ == "__main__":
    session = build_spark_session()
    try:
        run_batch_merge(session)
    finally:
        session.stop()
