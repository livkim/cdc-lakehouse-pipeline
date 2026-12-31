{{ config(materialized='table') }}

-- Gold mart: multi-tenant daily claim volume & financial reconciliation summary
SELECT
    tenant_id,
    status,
    visit_type,
    COUNT(DISTINCT claim_id) AS claim_count,
    COUNT(DISTINCT patient_token) AS unique_patients,
    SUM(amount_cents) AS total_amount_cents,
    ROUND(SUM(amount_cents) / 100.0, 2) AS total_amount_dollars,
    MAX(last_lsn) AS max_processed_lsn
FROM {{ ref('stg_claims') }}
GROUP BY 1, 2, 3
