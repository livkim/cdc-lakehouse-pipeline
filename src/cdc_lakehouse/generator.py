"""Synthetic multi-tenant clinical encounters & claims CDC event generator.

Supports two modes:
- `jsonl`: Emits realistic Debezium CDC envelopes to a local JSONL file (zero-Docker mode).
- `postgres`: Executes live INSERT/UPDATE/DELETE transactions against the Docker PostgreSQL OLTP DB.
"""

from __future__ import annotations

import argparse
import json
import random
import shutil
import subprocess
from pathlib import Path
from typing import Any

TENANTS = ("clinic_west", "clinic_central", "clinic_east")
STATUSES = ("submitted", "adjudicated", "paid", "denied")
VISIT_TYPES = ("telehealth", "in_person", "lab_review", "follow_up")


def generate_synthetic_cdc_events(
    num_events: int = 30,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """Generate deterministic synthetic Debezium CDC envelopes with inserts, updates, and deletes."""
    rng = random.Random(seed)
    events: list[dict[str, Any]] = []
    lsn = 10_000
    base_ts = 1_767_225_600_000  # 2026-01-01T00:00:00Z in ms

    active_claims: list[dict[str, Any]] = []

    for idx in range(1, num_events + 1):
        lsn += 128
        ts_ms = base_ts + idx * 1_000
        tenant_id = rng.choice(TENANTS)

        # 60% creates, 30% updates, 10% deletes (once we have active claims)
        roll = rng.random()
        if not active_claims or roll < 0.60:
            claim = {
                "id": f"clm_{idx:05d}",
                "tenant_id": tenant_id,
                "patient_id": f"pat_{rng.randint(1, 15):04d}",
                "full_name": f"Patient {idx}",
                "email": f"patient{idx}@example.test",
                "health_card_number": f"HC-{rng.randint(100000, 999999)}",
                "visit_type": rng.choice(VISIT_TYPES),
                "status": "submitted",
                "amount_cents": rng.choice([4500, 7500, 12000, 18500, 25000]),
            }
            active_claims.append(claim)
            envelope = {
                "op": "c",
                "ts_ms": ts_ms,
                "before": None,
                "after": dict(claim),
                "source": {"db": "oltp", "schema": "public", "table": "claims", "lsn": lsn},
            }
        elif roll < 0.90:
            target = rng.choice(active_claims)
            before = dict(target)
            target["status"] = rng.choice(STATUSES[1:])
            if target["status"] == "paid":
                target["amount_cents"] = before["amount_cents"]
            envelope = {
                "op": "u",
                "ts_ms": ts_ms,
                "before": before,
                "after": dict(target),
                "source": {"db": "oltp", "schema": "public", "table": "claims", "lsn": lsn},
            }
        else:
            removed = active_claims.pop(rng.randrange(len(active_claims)))
            envelope = {
                "op": "d",
                "ts_ms": ts_ms,
                "before": dict(removed),
                "after": None,
                "source": {"db": "oltp", "schema": "public", "table": "claims", "lsn": lsn},
            }

        events.append(envelope)

    return events


def write_jsonl(events: list[dict[str, Any]], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        for evt in events:
            f.write(json.dumps(evt) + "\n")


def _build_postgres_sql_batch(num_events: int, seed: int) -> str:
    """Generate a synthetic SQL batch of INSERT/UPDATE/DELETE statements for live CDC."""
    rng = random.Random(seed)
    patient_ids = ("pat_0001", "pat_0002", "pat_0003")
    statements: list[str] = ["BEGIN;"]
    active_ids: list[str] = []

    for idx in range(1, num_events + 1):
        roll = rng.random()
        if not active_ids or roll < 0.65:
            cid = f"clm_live_{seed}_{idx:04d}"
            tenant = rng.choice(TENANTS)
            pid = rng.choice(patient_ids)
            visit = rng.choice(VISIT_TYPES)
            amount = rng.choice([4500, 7500, 12000, 18500, 25000])
            active_ids.append(cid)
            statements.append(
                f"INSERT INTO claims (id, tenant_id, patient_id, visit_type, status, amount_cents) "
                f"VALUES ('{cid}', '{tenant}', '{pid}', '{visit}', 'submitted', {amount}) "
                f"ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, updated_at = NOW();"
            )
        elif roll < 0.90:
            cid = rng.choice(active_ids)
            new_status = rng.choice(STATUSES[1:])
            statements.append(
                f"UPDATE claims SET status = '{new_status}', updated_at = NOW() WHERE id = '{cid}';"
            )
        else:
            cid = active_ids.pop(rng.randrange(len(active_ids)))
            statements.append(f"DELETE FROM claims WHERE id = '{cid}';")

    statements.append("COMMIT;")
    return "\n".join(statements)


def stream_to_postgres(num_events: int, seed: int, container_name: str = "cdc-postgres") -> None:
    """Execute synthetic OLTP transactions against the Docker PostgreSQL database."""
    sql_batch = _build_postgres_sql_batch(num_events=num_events, seed=seed)
    docker_bin = shutil.which("docker")
    if not docker_bin:
        raise RuntimeError("Docker CLI not found on PATH; cannot stream to Postgres container.")
    result = subprocess.run(
        [docker_bin, "exec", "-i", container_name, "psql", "-v", "ON_ERROR_STOP=1", "-U", "cdc_user", "-d", "oltp"],
        input=sql_batch,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Postgres transaction batch failed:\n{result.stderr}")
    print(f"Executed {num_events} synthetic OLTP CDC operations against {container_name} (oltp.public.claims).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic multi-tenant CDC events")
    parser.add_argument("--mode", choices=["jsonl", "postgres"], default="jsonl")
    parser.add_argument("--events", type=int, default=50)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path, default=Path("data/sample_cdc.jsonl"))
    args = parser.parse_args()

    if args.mode == "jsonl":
        events = generate_synthetic_cdc_events(num_events=args.events, seed=args.seed)
        write_jsonl(events, args.out)
        print(f"Wrote {len(events)} synthetic Debezium CDC events to {args.out}")
    else:
        stream_to_postgres(num_events=args.events, seed=args.seed)


if __name__ == "__main__":
    main()
