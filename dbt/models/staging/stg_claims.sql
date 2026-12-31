{{ config(materialized='view') }}

-- Staging view over Silver Iceberg claims Parquet data in LocalStack S3
WITH source_claims AS (
    SELECT
        tenant_id,
        claim_id,
        patient_token,
        visit_type,
        status,
        amount_cents,
        is_deleted,
        last_lsn,
        event_ts_ms
    FROM read_parquet('s3://lakehouse/warehouse/silver/claims/data/**/*.parquet', hive_partitioning=true)
)

SELECT
    tenant_id,
    claim_id,
    patient_token,
    visit_type,
    status,
    CAST(amount_cents AS BIGINT) AS amount_cents,
    ROUND(CAST(amount_cents AS DOUBLE) / 100.0, 2) AS amount_dollars,
    last_lsn,
    event_ts_ms
FROM source_claims
WHERE COALESCE(is_deleted, FALSE) = FALSE
