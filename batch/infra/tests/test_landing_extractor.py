from datetime import datetime, timedelta, timezone
import io
import json
from typing import Any, Dict, List, Optional
import uuid

import pyarrow.parquet as pq
import pytest

from bronze_loader import TABLES
import landing_extractor as extractor


UTC = timezone.utc


class FakeLandingStore:
    def __init__(self, *, fail_on: Optional[str] = None) -> None:
        self.bucket_ensured = False
        self.events: List[str] = []
        self.objects: Dict[str, bytes] = {}
        self.json_docs: Dict[str, Dict[str, Any]] = {}
        self.fail_on = fail_on

    def ensure_bucket(self) -> None:
        self.bucket_ensured = True
        self.events.append("ensure_bucket")

    def get_json(self, key: str) -> Optional[Dict[str, Any]]:
        self.events.append(f"get_json:{key}")
        doc = self.json_docs.get(key)
        return None if doc is None else json.loads(json.dumps(doc))

    def put_bytes(self, key: str, payload: bytes, content_type: str) -> None:
        if self.fail_on == "data" and key.endswith("data.parquet"):
            self.events.append("fail_data")
            raise RuntimeError("injected S3 data upload failure")
        self.events.append(f"put_bytes:{key}")
        self.objects[key] = payload

    def put_json(self, key: str, document: Dict[str, Any]) -> None:
        if self.fail_on == "manifest" and key.endswith("_manifest.json"):
            self.events.append("fail_manifest")
            raise RuntimeError("injected S3 manifest upload failure")
        if self.fail_on == "state" and key.endswith("_state.json"):
            self.events.append("fail_state")
            raise RuntimeError("injected S3 state upload failure")
        self.events.append(f"put_json:{key}")
        self.json_docs[key] = json.loads(json.dumps(document))


def sample_settings(**overrides) -> extractor.LandingSettings:
    base = dict(
        pg_host="127.0.0.1",
        pg_port=15432,
        pg_database="bank",
        pg_schema="core_sim",
        pg_user="sim_reader",
        pg_password="super_secret_password",
        s3_endpoint="http://127.0.0.1:9000",
        s3_region="us-east-1",
        s3_access_key="minioadmin",
        s3_secret_key="minioadmin123",
        bucket="landing",
    )
    base.update(overrides)
    return extractor.LandingSettings(**base)


def test_settings_resolve_host_vs_container_and_hide_credentials():
    env = {
        "SOURCE_PG_HOST": "host.docker.internal",
        "SOURCE_PG_PORT": "15432",
        "SOURCE_PG_DATABASE": "bank",
        "SOURCE_PG_SCHEMA": "core_sim",
        "SOURCE_PG_USER": "pg_secret_user",
        "SOURCE_PG_PASSWORD": "pg_secret_password",
        "MINIO_API_PORT": "9000",
        "MINIO_ROOT_USER": "s3_secret_user",
        "MINIO_ROOT_PASSWORD": "s3_secret_password",
    }
    host_cfg = extractor.LandingSettings.from_mapping(env, in_container=False)
    assert host_cfg.pg_host == "127.0.0.1"
    assert host_cfg.s3_endpoint == "http://127.0.0.1:9000"
    assert "pg_secret_user" not in repr(host_cfg)
    assert "pg_secret_password" not in repr(host_cfg)
    assert "s3_secret_user" not in repr(host_cfg)
    assert "s3_secret_password" not in repr(host_cfg)

    container_cfg = extractor.LandingSettings.from_mapping(env, in_container=True)
    assert container_cfg.pg_host == "host.docker.internal"
    assert container_cfg.s3_endpoint == "http://minio:9000"


def test_cli_validation_enforces_dimension_full_mode_and_safe_identifiers():
    assert extractor.parse_args(["--table", "customers"]).mode == "full"
    assert extractor.parse_args(["--table", "transactions"]).mode == "incremental"
    assert extractor.parse_args(["--table", "all"]).table == "all"
    with pytest.raises(SystemExit):
        extractor.parse_args(["--table", "merchants", "--mode", "incremental"])
    with pytest.raises(SystemExit):
        extractor.parse_args(["--table", "accounts", "--landing-prefix", "bad;prefix"])
    with pytest.raises(SystemExit):
        extractor.parse_args(["--table", "accounts", "--landing-bucket", "BAD_BUCKET!"])


def test_extract_query_uses_parameterized_utc_overlap_for_incremental_slices():
    query_full, params_full = extractor.build_extract_query("core_sim", TABLES["customers"], None, 5)
    assert '"core_sim"."customers"' in query_full
    assert "WHERE" not in query_full
    assert params_full == ()

    wm = datetime(2026, 11, 10, 19, 0, 0, 123456, tzinfo=timezone(timedelta(hours=7)))
    query_inc, params_inc = extractor.build_extract_query("core_sim", TABLES["transactions"], wm, 5)
    assert 'WHERE "updated_at" >= %s' in query_inc
    assert 'ORDER BY "updated_at", "id"' in query_inc
    assert params_inc == (datetime(2026, 11, 10, 11, 55, 0, 123456, tzinfo=UTC),)


def test_parquet_serialization_preserves_exact_types_microseconds_and_empty_schema():
    tx_id = uuid.UUID("11111111-2222-4333-8444-555555555555")
    occurred = datetime(2026, 11, 15, 8, 30, 15, 987654, tzinfo=UTC)
    rows = [{
        "id": tx_id,
        "request_id": uuid.uuid4(),
        "kind": "PAYMENT",
        "source_account_id": uuid.uuid4(),
        "destination_account_id": uuid.uuid4(),
        "amount": 15_000_000_000,
        "currency": "VND",
        "channel": "QR",
        "status": "SUCCEEDED",
        "error_code": None,
        "original_transaction_id": None,
        "requested_decline": False,
        "occurred_at": occurred,
        "created_at": occurred,
        "updated_at": occurred + timedelta(microseconds=5),
    }]
    payload, count, wm = extractor.serialize_rows_to_parquet(rows, TABLES["transactions"])
    assert count == 1
    assert wm == occurred + timedelta(microseconds=5)

    parsed = pq.read_table(io.BytesIO(payload))
    assert parsed.num_rows == 1
    assert str(parsed.schema.field("amount").type) == "int64"
    assert str(parsed.schema.field("requested_decline").type) == "bool"
    assert str(parsed.schema.field("occurred_at").type) == "timestamp[us, tz=UTC]"
    assert parsed.column("id").to_pylist() == [str(tx_id)]
    assert parsed.column("amount").to_pylist() == [15_000_000_000]

    empty_payload, empty_count, empty_wm = extractor.serialize_rows_to_parquet([], TABLES["transactions"])
    assert empty_count == 0
    assert empty_wm is None
    empty_table = pq.read_table(io.BytesIO(empty_payload))
    assert empty_table.num_rows == 0
    assert empty_table.schema == parsed.schema


def test_atomic_commit_order_and_monotonic_watermark_advancement():
    store = FakeLandingStore()
    cfg = sample_settings()
    t1 = datetime(2026, 11, 15, 10, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 11, 15, 10, 10, 0, tzinfo=UTC)

    first_rows = [{
        "id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "customer_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "merchant_id": None,
        "currency": "VND",
        "opening_balance": 1000,
        "balance": 900,
        "created_at": t1,
        "updated_at": t1,
    }]
    m1 = extractor.extract_table_to_landing(
        cfg,
        TABLES["accounts"],
        mode="incremental",
        landing_prefix="landing_test",
        store=store,
        row_fetcher=lambda *_: first_rows,
    )
    assert m1["mode"] == "full"  # bootstraps full when _state.json is absent
    assert m1["row_count"] == 1
    assert m1["watermark"] == "2026-11-15T10:00:00.000000+00:00"

    # Verify ordering: data.parquet BEFORE _manifest.json BEFORE _state.json
    put_events = [e for e in store.events if e.startswith("put_")]
    assert put_events[0].endswith("data.parquet")
    assert put_events[1].endswith("_manifest.json")
    assert put_events[2].endswith("_state.json")

    # Second run sees existing watermark -> runs incremental and advances watermark to t2
    second_rows = [{**first_rows[0], "balance": 800, "updated_at": t2}]
    captured_queries = []

    def fetch_inc(_settings, query, params):
        captured_queries.append((query, params))
        return second_rows

    m2 = extractor.extract_table_to_landing(
        cfg,
        TABLES["accounts"],
        mode="incremental",
        overlap_minutes=5,
        landing_prefix="landing_test",
        store=store,
        row_fetcher=fetch_inc,
    )
    assert m2["mode"] == "incremental"
    assert captured_queries[0][1] == (t1 - timedelta(minutes=5),)
    assert store.json_docs["landing_test/accounts/_state.json"]["watermark"] == "2026-11-15T10:10:00.000000+00:00"

    # Empty incremental batch must NOT wipe out existing watermark
    m3 = extractor.extract_table_to_landing(
        cfg,
        TABLES["accounts"],
        mode="incremental",
        landing_prefix="landing_test",
        store=store,
        row_fetcher=lambda *_: [],
    )
    assert m3["row_count"] == 0
    assert m3["watermark"] is None
    assert store.json_docs["landing_test/accounts/_state.json"]["watermark"] == "2026-11-15T10:10:00.000000+00:00"


@pytest.mark.parametrize("fail_stage", ["data", "manifest"])
def test_upload_failures_never_advance_extraction_state(fail_stage):
    store = FakeLandingStore(fail_on=fail_stage)
    cfg = sample_settings()
    t1 = datetime(2026, 11, 15, 10, 0, 0, tzinfo=UTC)
    rows = [{"id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "name": "Alice", "region": "HCM", "created_at": t1}]

    with pytest.raises(RuntimeError, match="injected S3"):
        extractor.extract_table_to_landing(
            cfg,
            TABLES["customers"],
            mode="full",
            landing_prefix="landing_test",
            store=store,
            row_fetcher=lambda *_: rows,
        )

    assert "landing_test/customers/_state.json" not in store.json_docs
    if fail_stage == "data":
        assert not any(k.endswith("_manifest.json") for k in store.json_docs)


def test_source_identity_mismatch_stops_before_querying_postgres():
    store = FakeLandingStore()
    other_cfg = sample_settings(pg_database="other_bank")
    store.json_docs["landing_test/customers/_state.json"] = {
        "source_key": other_cfg.source_key("customers"),
        "table": "customers",
        "watermark": None,
    }
    queried = []
    with pytest.raises(ValueError, match="another source"):
        extractor.extract_table_to_landing(
            sample_settings(),
            TABLES["customers"],
            mode="full",
            landing_prefix="landing_test",
            store=store,
            row_fetcher=lambda *_: queried.append(True) or [],
        )
    assert queried == []
