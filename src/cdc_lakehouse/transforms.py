"""Pure-Python CDC event parsing, PII/PHI tokenization, deduplication, and reconciliation.

Designed to be shared between local unit tests, streaming consumers, and PySpark UDFs/jobs.
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

PII_FIELDS = frozenset({"full_name", "email", "phone", "health_card_number", "date_of_birth"})


@dataclass(frozen=True)
class CDCEvent:
    """Normalized Debezium CDC event."""

    table: str
    op: str  # 'c' (create), 'u' (update), 'd' (delete), 'r' (snapshot read)
    tenant_id: str
    entity_id: str
    lsn: int
    ts_ms: int
    payload: dict[str, Any]
    is_deleted: bool


@dataclass(frozen=True)
class ReconciliationResult:
    """Result of comparing source OLTP aggregates against Silver/Gold lakehouse aggregates."""

    source_count: int
    target_count: int
    source_amount_cents: int
    target_amount_cents: int

    @property
    def is_valid(self) -> bool:
        return (
            self.source_count == self.target_count
            and self.source_amount_cents == self.target_amount_cents
        )

    @property
    def count_diff(self) -> int:
        return self.target_count - self.source_count

    @property
    def amount_diff_cents(self) -> int:
        return self.target_amount_cents - self.source_amount_cents


def tokenize_identifier(value: str | None, salt: str) -> str | None:
    """Deterministically tokenize a sensitive identifier using keyed HMAC-SHA256.

    Preserves referential joinability across tables without exposing raw PII/PHI.
    """
    if value is None:
        return None
    normalized = value.strip().lower().encode("utf-8")
    digest = hmac.new(salt.encode("utf-8"), normalized, hashlib.sha256).hexdigest()
    return f"tok_{digest[:24]}"


def mask_pii_record(record: Mapping[str, Any], salt: str) -> dict[str, Any]:
    """Return a copy of a record with known PII/PHI fields deterministically tokenized."""
    sanitized: dict[str, Any] = {}
    for key, val in record.items():
        if key in PII_FIELDS:
            sanitized[f"{key}_token"] = tokenize_identifier(
                str(val) if val is not None else None, salt=salt
            )
        else:
            sanitized[key] = val
    return sanitized


def parse_debezium_envelope(
    envelope: Mapping[str, Any],
    id_field: str = "id",
) -> CDCEvent:
    """Parse a Debezium JSON envelope into a normalized CDCEvent.

    Supports both unwrapped envelopes (`{"op": ..., "before": ..., "after": ..., "source": ...}`)
    and schema-wrapped envelopes (`{"schema": ..., "payload": {...}}`).
    """
    body = envelope.get("payload", envelope)
    if not isinstance(body, Mapping):
        raise TypeError("Invalid Debezium envelope: payload must be a mapping")

    op = body.get("op")
    if op not in {"c", "u", "d", "r"}:
        raise ValueError(f"Unsupported Debezium op: {op!r}")

    source = body.get("source") or {}
    table = str(source.get("table", "unknown"))
    lsn = int(source.get("lsn", 0))
    ts_ms = int(body.get("ts_ms") or source.get("ts_ms") or 0)

    is_deleted = op == "d"
    raw_record = body.get("before") if is_deleted else body.get("after")
    if not isinstance(raw_record, Mapping):
        raise TypeError(f"Missing {'before' if is_deleted else 'after'} record for op={op!r}")

    if "tenant_id" not in raw_record or id_field not in raw_record:
        raise ValueError(f"Record must include 'tenant_id' and {id_field!r}")

    return CDCEvent(
        table=table,
        op=op,
        tenant_id=str(raw_record["tenant_id"]),
        entity_id=str(raw_record[id_field]),
        lsn=lsn,
        ts_ms=ts_ms,
        payload=dict(raw_record),
        is_deleted=is_deleted,
    )


def deduplicate_cdc_events(events: Iterable[CDCEvent]) -> list[CDCEvent]:
    """Resolve out-of-order and duplicate CDC events by keeping the latest (lsn, ts_ms).

    Keys on (table, tenant_id, entity_id) so multi-tenant IDs never collide across tenants.
    """
    latest_by_key: dict[tuple[str, str, str], CDCEvent] = {}
    for event in events:
        key = (event.table, event.tenant_id, event.entity_id)
        existing = latest_by_key.get(key)
        if existing is None or (event.lsn, event.ts_ms) >= (existing.lsn, existing.ts_ms):
            latest_by_key[key] = event
    return sorted(latest_by_key.values(), key=lambda e: (e.table, e.tenant_id, e.entity_id))


def reconcile_totals(
    source_rows: Iterable[Mapping[str, Any]],
    target_rows: Iterable[Mapping[str, Any]],
    amount_field: str = "amount_cents",
) -> ReconciliationResult:
    """Compare active (non-deleted) record counts and monetary totals between source and target."""
    src_active = [r for r in source_rows if not r.get("is_deleted", False)]
    tgt_active = [r for r in target_rows if not r.get("is_deleted", False)]

    return ReconciliationResult(
        source_count=len(src_active),
        target_count=len(tgt_active),
        source_amount_cents=sum(int(r.get(amount_field, 0)) for r in src_active),
        target_amount_cents=sum(int(r.get(amount_field, 0)) for r in tgt_active),
    )
