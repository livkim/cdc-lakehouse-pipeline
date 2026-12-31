"""Unit and local end-to-end tests for the CDC-to-Lakehouse pipeline (zero-Docker)."""

from __future__ import annotations

import ast
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from cdc_lakehouse.generator import generate_synthetic_cdc_events  # noqa: E402
from cdc_lakehouse.transforms import (  # noqa: E402
    deduplicate_cdc_events,
    mask_pii_record,
    parse_debezium_envelope,
    reconcile_totals,
    tokenize_identifier,
)


class TestCDCPipeline(unittest.TestCase):
    def test_tokenize_identifier_is_deterministic_and_normalized(self) -> None:
        t1 = tokenize_identifier("  Alex.Rivera@Example.Test ", salt="secret-salt")
        t2 = tokenize_identifier("alex.rivera@example.test", salt="secret-salt")
        t3 = tokenize_identifier("alex.rivera@example.test", salt="other-salt")
        self.assertEqual(t1, t2)
        self.assertNotEqual(t1, t3)
        self.assertTrue(t1 is not None and t1.startswith("tok_"))
        self.assertIsNone(tokenize_identifier(None, salt="secret-salt"))

    def test_mask_pii_record_removes_raw_phi_and_preserves_non_pii(self) -> None:
        raw = {
            "id": "clm_001",
            "tenant_id": "clinic_west",
            "full_name": "Alex Rivera",
            "email": "alex@example.test",
            "health_card_number": "HC-123456",
            "amount_cents": 12000,
        }
        masked = mask_pii_record(raw, salt="test-salt")
        self.assertNotIn("full_name", masked)
        self.assertNotIn("email", masked)
        self.assertNotIn("health_card_number", masked)
        self.assertIn("full_name_token", masked)
        self.assertIn("email_token", masked)
        self.assertIn("health_card_number_token", masked)
        self.assertEqual(masked["amount_cents"], 12000)
        self.assertEqual(masked["tenant_id"], "clinic_west")

    def test_out_of_order_deduplication_and_multi_tenant_isolation(self) -> None:
        envelopes = [
            {
                "op": "u",
                "ts_ms": 2000,
                "after": {"id": "clm_1", "tenant_id": "t_a", "status": "paid", "amount_cents": 5000},
                "source": {"table": "claims", "lsn": 200},
            },
            # Late-arriving older event for the same (tenant_id, id)
            {
                "op": "c",
                "ts_ms": 1000,
                "after": {"id": "clm_1", "tenant_id": "t_a", "status": "submitted", "amount_cents": 5000},
                "source": {"table": "claims", "lsn": 100},
            },
            # Same claim id in a DIFFERENT tenant must NOT collide
            {
                "op": "c",
                "ts_ms": 1500,
                "after": {"id": "clm_1", "tenant_id": "t_b", "status": "submitted", "amount_cents": 9000},
                "source": {"table": "claims", "lsn": 150},
            },
        ]
        events = [parse_debezium_envelope(e) for e in envelopes]
        deduped = deduplicate_cdc_events(events)

        self.assertEqual(len(deduped), 2)
        by_tenant = {e.tenant_id: e for e in deduped}
        self.assertEqual(by_tenant["t_a"].payload["status"], "paid")
        self.assertEqual(by_tenant["t_a"].lsn, 200)
        self.assertEqual(by_tenant["t_b"].payload["status"], "submitted")
        self.assertEqual(by_tenant["t_b"].payload["amount_cents"], 9000)

    def test_delete_event_marks_soft_deleted(self) -> None:
        envelopes = [
            {
                "op": "c",
                "ts_ms": 1000,
                "after": {"id": "clm_9", "tenant_id": "t_a", "amount_cents": 4000},
                "source": {"table": "claims", "lsn": 10},
            },
            {
                "op": "d",
                "ts_ms": 2000,
                "before": {"id": "clm_9", "tenant_id": "t_a", "amount_cents": 4000},
                "after": None,
                "source": {"table": "claims", "lsn": 20},
            },
        ]
        deduped = deduplicate_cdc_events(parse_debezium_envelope(e) for e in envelopes)
        self.assertEqual(len(deduped), 1)
        self.assertTrue(deduped[0].is_deleted)

    def test_end_to_end_synthetic_stream_reconciliation(self) -> None:
        envelopes = generate_synthetic_cdc_events(num_events=60, seed=7)
        # Shuffle replay order to simulate Kafka partition rebalance / out-of-order delivery
        replayed = list(reversed(envelopes)) + envelopes[:10]

        parsed = [parse_debezium_envelope(e) for e in replayed]
        silver_events = deduplicate_cdc_events(parsed)
        silver_rows = [
            {**mask_pii_record(e.payload, salt="e2e-salt"), "is_deleted": e.is_deleted}
            for e in silver_events
        ]

        # Ground-truth final OLTP state computed in strict LSN order
        oltp_state: dict[tuple[str, str], dict] = {}
        for env in envelopes:
            ev = parse_debezium_envelope(env)
            key = (ev.tenant_id, ev.entity_id)
            if ev.is_deleted:
                oltp_state.pop(key, None)
            else:
                oltp_state[key] = ev.payload

        result = reconcile_totals(oltp_state.values(), silver_rows)
        self.assertTrue(result.is_valid, f"Reconciliation drift detected: {result}")
        self.assertGreater(result.source_count, 0)

    def test_pipeline_artifacts_are_valid_syntax(self) -> None:
        # Validate Debezium JSON config
        connector_cfg = json.loads((ROOT / "debezium" / "register-connector.json").read_text(encoding="utf-8"))
        self.assertEqual(connector_cfg["name"], "oltp-postgres-cdc")

        # Validate Python syntax for Airflow DAG and PySpark job without requiring runtime deps
        for rel_path in ("airflow/dags/cdc_lakehouse_dag.py", "spark/cdc_to_iceberg.py"):
            source = (ROOT / rel_path).read_text(encoding="utf-8")
            ast.parse(source, filename=rel_path)


if __name__ == "__main__":
    unittest.main()
