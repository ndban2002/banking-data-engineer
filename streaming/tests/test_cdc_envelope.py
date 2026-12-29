"""Unit tests for Debezium PostgreSQL CDC envelope parsing and invariant cdc_version."""
from __future__ import annotations

import json
from pathlib import Path
import sys

import pytest

STREAMING_DIR = Path(__file__).resolve().parents[1]
if str(STREAMING_DIR) not in sys.path:
    sys.path.insert(0, str(STREAMING_DIR))

from cdc_envelope import (  # noqa: E402
    MalformedCdcError,
    compute_cdc_version,
    decode_cdc_version,
    detect_version_conflicts,
    parse_cdc_record,
)


# Real captured envelopes from PostgreSQL 18.7 + Debezium 3.1.1.Final over SSH tunnel.
SNAPSHOT_TX_KEY = '{"id":"7c72c971-b3dc-5337-bb4b-d4c354f3a3a3"}'
SNAPSHOT_TX_VAL = (
    '{"before":null,"after":{"id":"7c72c971-b3dc-5337-bb4b-d4c354f3a3a3",'
    '"request_id":"377b8849-06f8-5cf5-ba1e-80b00677e35a","kind":"PAYMENT",'
    '"source_account_id":"05ec8baf-2759-5b81-a892-f744aa26e583",'
    '"destination_account_id":"f3f6d17f-042a-55f7-9dfe-10723cffdd7d","amount":226000,'
    '"currency":"VND","channel":"QR","status":"SUCCEEDED","error_code":null,'
    '"original_transaction_id":null,"requested_decline":false,'
    '"occurred_at":"2026-11-04T17:00:39.256134Z","created_at":"2026-11-12T04:17:08.945696Z",'
    '"updated_at":"2026-11-12T04:17:09.501654Z"},"source":{"version":"3.1.1.Final",'
    '"connector":"postgresql","name":"banking","ts_ms":1797416271721,'
    '"snapshot":"first_in_data_collection","db":"bank","sequence":"[null,\\"426656288\\"]",'
    '"ts_us":1797416271721475,"ts_ns":1797416271721475000,"schema":"core_sim",'
    '"table":"transactions","txId":100276,"lsn":426656288,"xmin":null},'
    '"transaction":null,"op":"r","ts_ms":1797416275450}'
)

LIVE_TX_KEY = '{"id":"00c99779-6dd7-5df2-8682-91340956ca39"}'
LIVE_TX_PENDING = (
    '{"before":null,"after":{"id":"00c99779-6dd7-5df2-8682-91340956ca39",'
    '"request_id":"58cc8342-584f-52ec-9f50-f6220a9f7897","kind":"PAYMENT",'
    '"source_account_id":"0f9db1b7-2794-5d0c-af58-1753ddc628cf",'
    '"destination_account_id":"2209644f-71e8-5009-88d5-484cbf61711d","amount":170000,'
    '"currency":"VND","channel":"QR","status":"PENDING","error_code":null,'
    '"original_transaction_id":null,"requested_decline":false,'
    '"occurred_at":"2026-12-16T10:23:21.377508Z","created_at":"2026-12-16T10:23:21.441363Z",'
    '"updated_at":"2026-12-16T10:23:21.441363Z"},"source":{"version":"3.1.1.Final",'
    '"connector":"postgresql","name":"banking","ts_ms":1797416601526,"snapshot":"false",'
    '"db":"bank","sequence":"[\\"426922248\\",\\"426922248\\"]","ts_us":1797416601526112,'
    '"ts_ns":1797416601526112000,"schema":"core_sim","table":"transactions",'
    '"txId":100279,"lsn":426922248,"xmin":null},"transaction":null,"op":"c","ts_ms":1797416602002}'
)
LIVE_TX_SUCCEEDED = (
    '{"before":null,"after":{"id":"00c99779-6dd7-5df2-8682-91340956ca39",'
    '"request_id":"58cc8342-584f-52ec-9f50-f6220a9f7897","kind":"PAYMENT",'
    '"source_account_id":"0f9db1b7-2794-5d0c-af58-1753ddc628cf",'
    '"destination_account_id":"2209644f-71e8-5009-88d5-484cbf61711d","amount":170000,'
    '"currency":"VND","channel":"QR","status":"SUCCEEDED","error_code":null,'
    '"original_transaction_id":null,"requested_decline":false,'
    '"occurred_at":"2026-12-16T10:23:21.377508Z","created_at":"2026-12-16T10:23:21.441363Z",'
    '"updated_at":"2026-12-16T10:23:21.810188Z"},"source":{"version":"3.1.1.Final",'
    '"connector":"postgresql","name":"banking","ts_ms":1797416601853,"snapshot":"false",'
    '"db":"bank","sequence":"[\\"426934816\\",\\"426935272\\"]","ts_us":1797416601853504,'
    '"ts_ns":1797416601853504000,"schema":"core_sim","table":"transactions",'
    '"txId":100280,"lsn":426935272,"xmin":null},"transaction":null,"op":"u","ts_ms":1797416602127}'
)

PROBE_CUSTOMER_KEY = '{"id":"00000000-0000-4000-8000-00000000cdce"}'
PROBE_INTRA_TX_1 = (
    '{"before":null,"after":{"id":"00000000-0000-4000-8000-00000000cdce",'
    '"name":"CDC Probe v1","region":"NORTH","created_at":"2026-12-16T10:25:51.420345Z"},'
    '"source":{"ts_ms":1797416751540,"snapshot":"false","sequence":"[\\"427107728\\",\\"427150424\\"]",'
    '"ts_ns":1797416751540297000,"schema":"core_sim","table":"customers","txId":100296,"lsn":427150424},'
    '"op":"c"}'
)
PROBE_INTRA_TX_2 = (
    '{"before":null,"after":{"id":"00000000-0000-4000-8000-00000000cdce",'
    '"name":"CDC Probe v2","region":"NORTH","created_at":"2026-12-16T10:25:51.420345Z"},'
    '"source":{"ts_ms":1797416751540,"snapshot":"false","sequence":"[\\"427107728\\",\\"427153648\\"]",'
    '"ts_ns":1797416751540297000,"schema":"core_sim","table":"customers","txId":100296,"lsn":427153648},'
    '"op":"u"}'
)
PROBE_INTRA_TX_3 = (
    '{"before":null,"after":{"id":"00000000-0000-4000-8000-00000000cdce",'
    '"name":"CDC Probe v2","region":"SOUTH","created_at":"2026-12-16T10:25:51.420345Z"},'
    '"source":{"ts_ms":1797416751540,"snapshot":"false","sequence":"[\\"427107728\\",\\"427153768\\"]",'
    '"ts_ns":1797416751540297000,"schema":"core_sim","table":"customers","txId":100296,"lsn":427153768},'
    '"op":"u"}'
)
PROBE_DELETE = (
    '{"before":{"id":"00000000-0000-4000-8000-00000000cdce","name":"","region":"",'
    '"created_at":"1970-01-01T00:00:00.000000Z"},"after":null,'
    '"source":{"ts_ms":1797416751662,"snapshot":"false","sequence":"[\\"427153936\\",\\"427161800\\"]",'
    '"ts_ns":1797416751662482000,"schema":"core_sim","table":"customers","txId":100297,"lsn":427161800},'
    '"op":"d"}'
)


def test_snapshot_envelope_roundtrip_and_stream_handoff_ordering() -> None:
    snap = parse_cdc_record(SNAPSHOT_TX_KEY, SNAPSHOT_TX_VAL)
    assert snap.is_snapshot is True
    assert snap.is_deleted is False
    assert snap.op == "r"
    assert snap.row is not None and snap.row["amount"] == 226000
    assert snap.cdc_version is not None
    assert decode_cdc_version(snap.cdc_version) == (426656288, 426656288, 0)

    # A WAL stream event at the exact same LSN must strictly supersede the snapshot read.
    stream_same_lsn = compute_cdc_version(426656288, seq_event_lsn=426656288, is_snapshot=False)
    assert stream_same_lsn > snap.cdc_version


def test_pending_to_succeeded_and_out_of_order_replay_preserve_succeeded() -> None:
    pending = parse_cdc_record(LIVE_TX_KEY, LIVE_TX_PENDING)
    succeeded = parse_cdc_record(LIVE_TX_KEY, LIVE_TX_SUCCEEDED)
    assert pending.cdc_version is not None and succeeded.cdc_version is not None
    assert succeeded.cdc_version > pending.cdc_version

    # Simulating ClickHouse argMax(status, cdc_version) when PENDING is replayed AFTER SUCCEEDED:
    replayed_order = [pending, succeeded, pending]
    latest = max(replayed_order, key=lambda e: e.cdc_version or -1)
    assert latest.row is not None and latest.row["status"] == "SUCCEEDED"


def test_same_transaction_identical_timestamp_and_delete_tombstone_ordering() -> None:
    c1 = parse_cdc_record(PROBE_CUSTOMER_KEY, PROBE_INTRA_TX_1)
    u2 = parse_cdc_record(PROBE_CUSTOMER_KEY, PROBE_INTRA_TX_2)
    u3 = parse_cdc_record(PROBE_CUSTOMER_KEY, PROBE_INTRA_TX_3)
    d4 = parse_cdc_record(PROBE_CUSTOMER_KEY, PROBE_DELETE)
    t5 = parse_cdc_record(PROBE_CUSTOMER_KEY, None)

    assert c1.source_ts_ms == u2.source_ts_ms == u3.source_ts_ms
    assert c1.cdc_version < u2.cdc_version < u3.cdc_version < d4.cdc_version  # type: ignore[operator]
    assert d4.is_deleted is True
    assert t5.is_tombstone is True and t5.op == "t" and t5.cdc_version is None

    # Replaying an older UPDATE (u3) after DELETE (d4) must keep the entity deleted.
    non_tombstone = [c1, u2, d4, u3]
    latest = max(non_tombstone, key=lambda e: e.cdc_version or -1)
    assert latest.is_deleted is True


def test_sequence_tiebreaker_distinguishes_shared_source_lsn() -> None:
    def make_event(seq_second: str, status: str) -> str:
        return json.dumps(
            {
                "before": None,
                "after": {"id": "tx-shared-lsn", "status": status},
                "source": {
                    "schema": "core_sim",
                    "table": "transactions",
                    "snapshot": "false",
                    "lsn": 500000,
                    "sequence": json.dumps(["500000", seq_second]),
                },
                "op": "u",
            }
        )

    e1 = parse_cdc_record('{"id":"tx-shared-lsn"}', make_event("500010", "PENDING"))
    e2 = parse_cdc_record('{"id":"tx-shared-lsn"}', make_event("500020", "SUCCEEDED"))
    assert e1.cdc_version is not None and e2.cdc_version is not None
    assert e2.cdc_version > e1.cdc_version
    assert decode_cdc_version(e2.cdc_version) == (500000, 500020, 1)


def test_version_fits_decimal_38_0_and_uint128_bounds() -> None:
    max_v = compute_cdc_version(10**18 - 1, seq_event_lsn=10**18 - 1, is_snapshot=False)
    assert len(str(max_v)) <= 38
    assert max_v < 2**128
    assert decode_cdc_version(max_v) == (10**18 - 1, 10**18 - 1, 1)


def test_duplicate_delivery_is_allowed_but_conflicting_payload_same_version_is_flagged() -> None:
    e1 = parse_cdc_record(LIVE_TX_KEY, LIVE_TX_SUCCEEDED)
    e1_dup = parse_cdc_record(LIVE_TX_KEY, LIVE_TX_SUCCEEDED)
    assert detect_version_conflicts([e1, e1_dup]) == []

    tampered_payload = json.loads(LIVE_TX_SUCCEEDED)
    tampered_payload["after"]["amount"] = 999999
    e_conflict = parse_cdc_record(LIVE_TX_KEY, json.dumps(tampered_payload))
    assert detect_version_conflicts([e1, e_conflict]) == [(e1.entity_id, e1.cdc_version)]


@pytest.mark.parametrize(
    ("bad_key", "bad_value"),
    [
        (None, LIVE_TX_PENDING),
        ("not-json", LIVE_TX_PENDING),
        ('{"wrong_pk":"123"}', LIVE_TX_PENDING),
        (LIVE_TX_KEY, "{broken-json"),
        (LIVE_TX_KEY, '{"op":"x","source":{"schema":"core_sim","table":"transactions","lsn":1},"after":{"id":"00c99779-6dd7-5df2-8682-91340956ca39"}}'),
        (LIVE_TX_KEY, '{"op":"c","source":{"schema":"core_sim","table":"transactions"},"after":{"id":"00c99779-6dd7-5df2-8682-91340956ca39"}}'),
        ('{"id":"different-id"}', LIVE_TX_PENDING),
    ],
)
def test_malformed_records_raise_malformed_cdc_error(bad_key: str | None, bad_value: str | None) -> None:
    with pytest.raises(MalformedCdcError):
        parse_cdc_record(bad_key, bad_value)
