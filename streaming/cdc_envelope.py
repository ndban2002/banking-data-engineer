"""Debezium PostgreSQL CDC envelope parser and invariant version calculation.

Kept strictly compatible with Python 3.8 so Spark 3.5.6 Structured Streaming
jobs and host-side Python 3.12+/3.14+ tests share the exact same rules.

Version formula (37-digit base-10 integer, fits Spark Decimal(38, 0) and ClickHouse UInt128):
    cdc_version = source_lsn * 10**19 + seq_event_lsn * 10 + stream_phase

- source_lsn    : integer WAL LSN from envelope `source.lsn` (0 <= lsn < 10**18).
- seq_event_lsn : integer intra-stream LSN from `source.sequence[1]` when present,
                  falling back to `source_lsn` (0 <= seq_lsn < 10**18).
- stream_phase  : 0 for snapshot reads (`op == 'r'` or `source.snapshot != 'false'`),
                  1 for live WAL events (`op in ('c', 'u', 'd')` with `snapshot == 'false'`).

Because every component comes solely from PostgreSQL WAL metadata (never Kafka offset
or ingestion wall-clock), replaying events from Kafka or from the Iceberg raw CDC
archive produces the exact same `cdc_version`.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Dict, List, Optional, Sequence, Tuple


MAX_LSN = 10**18 - 1
LSN_MULTIPLIER = 10**19
SEQ_MULTIPLIER = 10
VALID_OPS = ("r", "c", "u", "d")


class MalformedCdcError(ValueError):
    """Raised when a Kafka CDC record violates expected Debezium JSON structure."""


@dataclass(frozen=True)
class ParsedCdcEvent:
    entity_id: str
    schema_name: Optional[str]
    table_name: Optional[str]
    op: str  # 'r', 'c', 'u', 'd', or 't' (Kafka compaction tombstone where value is None)
    is_tombstone: bool
    is_deleted: bool
    is_snapshot: bool
    source_lsn: Optional[int]
    seq_event_lsn: Optional[int]
    tx_id: Optional[int]
    source_ts_ms: Optional[int]
    cdc_version: Optional[int]
    row: Optional[Dict[str, Any]]  # `after` for r/c/u; `before` for d; None for tombstone 't'


def _parse_non_negative_int(value: Any, field_name: str, *, max_value: Optional[int] = None) -> int:
    if isinstance(value, bool) or value is None:
        raise MalformedCdcError(f"{field_name} must be a non-negative integer, got {value!r}")
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and value.strip().isdigit():
        parsed = int(value.strip())
    else:
        raise MalformedCdcError(f"{field_name} must be a non-negative integer, got {value!r}")
    if parsed < 0:
        raise MalformedCdcError(f"{field_name} must be >= 0, got {parsed}")
    if max_value is not None and parsed > max_value:
        raise MalformedCdcError(f"{field_name} exceeds maximum supported bound {max_value}: {parsed}")
    return parsed


def parse_debezium_sequence(raw_sequence: Any) -> Tuple[Optional[int], Optional[int]]:
    """Parse Debezium PostgreSQL `source.sequence` JSON string `["prev_commit_lsn", "event_lsn"]`."""
    if raw_sequence is None:
        return None, None
    if isinstance(raw_sequence, str):
        try:
            decoded = json.loads(raw_sequence)
        except json.JSONDecodeError as exc:
            raise MalformedCdcError(f"source.sequence is not valid JSON: {raw_sequence!r}") from exc
    elif isinstance(raw_sequence, list):
        decoded = raw_sequence
    else:
        raise MalformedCdcError(f"source.sequence must be a JSON list or None, got {type(raw_sequence).__name__}")

    if not isinstance(decoded, list) or len(decoded) != 2:
        raise MalformedCdcError(f"source.sequence must contain exactly 2 elements, got {decoded!r}")

    first = None if decoded[0] is None else _parse_non_negative_int(decoded[0], "source.sequence[0]", max_value=MAX_LSN)
    second = None if decoded[1] is None else _parse_non_negative_int(decoded[1], "source.sequence[1]", max_value=MAX_LSN)
    return first, second


def is_snapshot_marker(op: str, snapshot_field: Any) -> bool:
    if op == "r":
        return True
    if snapshot_field is None or snapshot_field is False:
        return False
    if snapshot_field is True:
        return True
    if isinstance(snapshot_field, str):
        normalized = snapshot_field.strip().lower()
        return normalized not in ("false", "")
    raise MalformedCdcError(f"Unsupported source.snapshot value: {snapshot_field!r}")


def compute_cdc_version(
    source_lsn: int,
    *,
    seq_event_lsn: Optional[int] = None,
    is_snapshot: bool = False,
) -> int:
    """Compute the deterministic 37-digit monotonic version for ClickHouse ReplacingMergeTree."""
    lsn = _parse_non_negative_int(source_lsn, "source_lsn", max_value=MAX_LSN)
    effective_seq = lsn if seq_event_lsn is None else _parse_non_negative_int(
        seq_event_lsn, "seq_event_lsn", max_value=MAX_LSN
    )
    stream_phase = 0 if is_snapshot else 1
    return lsn * LSN_MULTIPLIER + effective_seq * SEQ_MULTIPLIER + stream_phase


def decode_cdc_version(version: int) -> Tuple[int, int, int]:
    """Inverse of `compute_cdc_version`: returns `(source_lsn, seq_event_lsn, stream_phase)`."""
    checked = _parse_non_negative_int(version, "cdc_version")
    upper, stream_phase = divmod(checked, SEQ_MULTIPLIER)
    if stream_phase not in (0, 1):
        raise ValueError(f"Invalid stream_phase digit {stream_phase} in cdc_version {version}")
    source_lsn, seq_event_lsn = divmod(upper, LSN_MULTIPLIER // SEQ_MULTIPLIER)
    if source_lsn > MAX_LSN or seq_event_lsn > MAX_LSN:
        raise ValueError(f"Decoded LSN out of bounds in cdc_version {version}")
    return source_lsn, seq_event_lsn, stream_phase


def extract_key_id(raw_key: Optional[str]) -> str:
    if raw_key is None or not raw_key.strip():
        raise MalformedCdcError("CDC record key must not be null or empty")
    try:
        key_obj = json.loads(raw_key)
    except json.JSONDecodeError as exc:
        raise MalformedCdcError("CDC record key is not valid JSON") from exc
    if not isinstance(key_obj, dict):
        raise MalformedCdcError("CDC record key must be a JSON object")
    # Support standard `{"id": "..."}` or wrapped `{"payload": {"id": "..."}}`
    if "payload" in key_obj and isinstance(key_obj["payload"], dict) and "id" not in key_obj:
        key_obj = key_obj["payload"]
    entity_id = key_obj.get("id")
    if not isinstance(entity_id, str) or not entity_id.strip():
        raise MalformedCdcError("CDC record key is missing a non-empty string 'id'")
    return entity_id


def parse_cdc_record(raw_key: Optional[str], raw_value: Optional[str]) -> ParsedCdcEvent:
    """Parse a Debezium PostgreSQL Kafka message `(key_json, value_json_or_none)`."""
    entity_id = extract_key_id(raw_key)

    if raw_value is None:
        return ParsedCdcEvent(
            entity_id=entity_id,
            schema_name=None,
            table_name=None,
            op="t",
            is_tombstone=True,
            is_deleted=True,
            is_snapshot=False,
            source_lsn=None,
            seq_event_lsn=None,
            tx_id=None,
            source_ts_ms=None,
            cdc_version=None,
            row=None,
        )

    if not isinstance(raw_value, str) or not raw_value.strip():
        raise MalformedCdcError("Non-null CDC value must be a non-empty JSON string")

    try:
        envelope = json.loads(raw_value)
    except json.JSONDecodeError as exc:
        raise MalformedCdcError("CDC value is not valid JSON") from exc

    if not isinstance(envelope, dict):
        raise MalformedCdcError("CDC envelope must be a JSON object")
    if "payload" in envelope and isinstance(envelope["payload"], dict) and "op" not in envelope:
        envelope = envelope["payload"]

    op = envelope.get("op")
    if op not in VALID_OPS:
        raise MalformedCdcError(f"Unsupported or missing Debezium op: {op!r}")

    source = envelope.get("source")
    if not isinstance(source, dict):
        raise MalformedCdcError("CDC envelope is missing 'source' metadata object")

    schema_name = source.get("schema")
    table_name = source.get("table")
    if not isinstance(schema_name, str) or not schema_name or not isinstance(table_name, str) or not table_name:
        raise MalformedCdcError("CDC source metadata must include non-empty 'schema' and 'table'")

    source_lsn = _parse_non_negative_int(source.get("lsn"), "source.lsn", max_value=MAX_LSN)
    _, seq_lsn = parse_debezium_sequence(source.get("sequence"))
    effective_seq_lsn = source_lsn if seq_lsn is None else seq_lsn
    snapshot = is_snapshot_marker(op, source.get("snapshot"))
    version = compute_cdc_version(source_lsn, seq_event_lsn=effective_seq_lsn, is_snapshot=snapshot)

    tx_raw = source.get("txId")
    tx_id = None if tx_raw is None else _parse_non_negative_int(tx_raw, "source.txId")
    ts_raw = source.get("ts_ms")
    source_ts_ms = None if ts_raw is None else _parse_non_negative_int(ts_raw, "source.ts_ms")

    if op == "d":
        before = envelope.get("before")
        if before is not None and not isinstance(before, dict):
            raise MalformedCdcError("Delete envelope 'before' must be an object or null")
        if isinstance(before, dict) and "id" in before and before["id"] != entity_id:
            raise MalformedCdcError(
                f"Key id {entity_id!r} disagrees with delete before.id {before['id']!r}"
            )
        row = before
        deleted = True
    else:
        after = envelope.get("after")
        if not isinstance(after, dict):
            raise MalformedCdcError(f"Op {op!r} requires a non-null 'after' row object")
        row_id = after.get("id")
        if row_id != entity_id:
            raise MalformedCdcError(f"Key id {entity_id!r} disagrees with after.id {row_id!r}")
        row = after
        deleted = False

    return ParsedCdcEvent(
        entity_id=entity_id,
        schema_name=schema_name,
        table_name=table_name,
        op=op,
        is_tombstone=False,
        is_deleted=deleted,
        is_snapshot=snapshot,
        source_lsn=source_lsn,
        seq_event_lsn=effective_seq_lsn,
        tx_id=tx_id,
        source_ts_ms=source_ts_ms,
        cdc_version=version,
        row=row,
    )


def detect_version_conflicts(events: Sequence[ParsedCdcEvent]) -> List[Tuple[str, int]]:
    """Detect if two non-tombstone events share `(entity_id, cdc_version)` with different payloads.

    Pure duplicate deliveries (identical `(is_deleted, row)`) are valid under at-least-once
    replay and do NOT trigger a conflict.
    """
    seen: Dict[Tuple[str, int], str] = {}
    conflicts: List[Tuple[str, int]] = []
    for event in events:
        if event.is_tombstone or event.cdc_version is None:
            continue
        fingerprint = json.dumps(
            {"is_deleted": event.is_deleted, "row": event.row},
            sort_keys=True,
            separators=(",", ":"),
        )
        version_key = (event.entity_id, event.cdc_version)
        previous = seen.get(version_key)
        if previous is None:
            seen[version_key] = fingerprint
        elif previous != fingerprint and version_key not in conflicts:
            conflicts.append(version_key)
    return conflicts
