-- Multi-tenant clinical encounters & claims OLTP schema (logical replication enabled)

CREATE TABLE IF NOT EXISTS patients (
    id                  TEXT PRIMARY KEY,
    tenant_id           TEXT NOT NULL,
    full_name           TEXT NOT NULL,
    email               TEXT,
    health_card_number  TEXT NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS claims (
    id                  TEXT PRIMARY KEY,
    tenant_id           TEXT NOT NULL,
    patient_id          TEXT NOT NULL REFERENCES patients(id),
    visit_type          TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('submitted', 'adjudicated', 'paid', 'denied')),
    amount_cents        INTEGER NOT NULL CHECK (amount_cents >= 0),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Emit full before/after row images on UPDATE/DELETE for Debezium CDC
ALTER TABLE patients REPLICA IDENTITY FULL;
ALTER TABLE claims   REPLICA IDENTITY FULL;

CREATE INDEX IF NOT EXISTS idx_claims_tenant_updated ON claims (tenant_id, updated_at);

-- Seed synthetic rows (zero real PHI)
INSERT INTO patients (id, tenant_id, full_name, email, health_card_number) VALUES
    ('pat_0001', 'clinic_west',    'Alex Rivera', 'alex.rivera@example.test', 'HC-100001'),
    ('pat_0002', 'clinic_central', 'Samira Patel', 'samira.patel@example.test', 'HC-100002'),
    ('pat_0003', 'clinic_east',    'Jordan Chen',  'jordan.chen@example.test',  'HC-100003')
ON CONFLICT (id) DO NOTHING;

INSERT INTO claims (id, tenant_id, patient_id, visit_type, status, amount_cents) VALUES
    ('clm_00001', 'clinic_west',    'pat_0001', 'telehealth', 'paid',        12000),
    ('clm_00002', 'clinic_central', 'pat_0002', 'in_person',  'adjudicated', 18500),
    ('clm_00003', 'clinic_east',    'pat_0003', 'lab_review', 'submitted',    7500)
ON CONFLICT (id) DO NOTHING;
