"""Independent Python PostgreSQL -> Raw S3 Landing extractor (Airbyte-style EL).

Extracts full snapshots or overlap-guarded incremental slices directly from
PostgreSQL without Spark or an Iceberg catalog, writing immutable typed Parquet
objects and commit manifests to `s3://<bucket>/<landing_prefix>/<table>/`:

1. Upload `batches/dt=YYYY-MM-DD/<ts>_<batch_id>/data.parquet`
2. Upload `batches/dt=YYYY-MM-DD/<ts>_<batch_id>/_manifest.json` (commit marker)
3. Advance `_state.json` monotonically after both batch objects are durable

If Spark or the Iceberg catalog is down, extraction still succeeds and lands
durable files on S3; `bronze_loader.py --source-type landing` later consumes all
unloaded `_manifest.json` batches without re-querying PostgreSQL.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
import uuid

from bronze_loader import (
    SOURCE_SYSTEM,
    TABLES,
    TableSpec,
    identifier,
    parse_utc_timestamp,
)
from job_reporting import add_report_argument, emit_report


LANDING_FORMAT_VERSION = 1
BUCKET_PATTERN = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
HOST_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+|\[[A-Fa-f0-9:]+\]$")
MONEY_COLUMNS = frozenset(("opening_balance", "balance", "amount"))
INFRA_ENV_PATH = Path(__file__).resolve().parents[1] / ".env"


def bucket_identifier(value: str) -> str:
    if not BUCKET_PATTERN.fullmatch(value):
        raise ValueError(f"Invalid S3 landing bucket name: {value!r}")
    return value


def parse_dotenv(path: Path) -> Dict[str, str]:
    values: Dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        values[key] = val
    return values


def merged_env(dotenv_path: Path = INFRA_ENV_PATH) -> Dict[str, str]:
    combined = parse_dotenv(dotenv_path)
    for key, value in os.environ.items():
        combined[key] = value
    return combined


def _running_in_container() -> bool:
    return Path("/.dockerenv").exists()


@dataclass(frozen=True)
class LandingSettings:
    pg_host: str
    pg_port: int
    pg_database: str
    pg_schema: str
    pg_user: str = field(repr=False)
    pg_password: str = field(repr=False)
    s3_endpoint: str
    s3_region: str
    s3_access_key: str = field(repr=False)
    s3_secret_key: str = field(repr=False)
    bucket: str = "landing"

    def __post_init__(self) -> None:
        identifier(self.pg_schema)
        bucket_identifier(self.bucket)
        if not HOST_PATTERN.fullmatch(self.pg_host):
            raise ValueError("PostgreSQL host must be a valid hostname, IPv4, or bracketed IPv6 address")
        if not isinstance(self.pg_port, int) or not (1 <= self.pg_port <= 65535):
            raise ValueError("SOURCE_PG_PORT must be an integer between 1 and 65535")
        if not self.pg_database:
            raise ValueError("SOURCE_PG_DATABASE must not be empty")
        if not self.s3_endpoint.startswith(("http://", "https://")):
            raise ValueError("LANDING_S3_ENDPOINT must start with http:// or https://")

    @classmethod
    def from_mapping(
        cls,
        env: Mapping[str, str],
        *,
        in_container: Optional[bool] = None,
        bucket_override: Optional[str] = None,
    ) -> "LandingSettings":
        def require(name: str) -> str:
            val = env.get(name, "").strip()
            if not val or val == "replace_me":
                raise ValueError(f"Set {name} in batch/infra/.env or environment before running landing_extractor.py")
            return val

        container = _running_in_container() if in_container is None else in_container
        raw_pg_host = env.get("SOURCE_PG_HOST", "host.docker.internal").strip() or "host.docker.internal"
        default_pg_host = raw_pg_host if (container or raw_pg_host != "host.docker.internal") else "127.0.0.1"
        pg_host = env.get("HOST_PG_HOST", "").strip() or default_pg_host

        raw_port = require("SOURCE_PG_PORT")
        if not raw_port.isdigit():
            raise ValueError("SOURCE_PG_PORT must be between 1 and 65535")

        minio_port = env.get("MINIO_API_PORT", "9000").strip() or "9000"
        if not minio_port.isdigit():
            raise ValueError("MINIO_API_PORT must be numeric")
        default_s3 = "http://minio:9000" if container else f"http://127.0.0.1:{minio_port}"
        s3_endpoint = (env.get("LANDING_S3_ENDPOINT", "").strip() or default_s3).rstrip("/")

        access_key = (
            env.get("LANDING_S3_ACCESS_KEY", "").strip()
            or env.get("MINIO_ROOT_USER", "minioadmin").strip()
            or "minioadmin"
        )
        secret_key = (
            env.get("LANDING_S3_SECRET_KEY", "").strip()
            or env.get("MINIO_ROOT_PASSWORD", "minioadmin123").strip()
            or "minioadmin123"
        )
        if access_key == "replace_me" or secret_key == "replace_me":
            raise ValueError("Set valid S3 credentials before running landing_extractor.py")

        bucket = (bucket_override or env.get("LANDING_S3_BUCKET", "landing")).strip() or "landing"
        region = env.get("AWS_REGION", "us-east-1").strip() or "us-east-1"

        return cls(
            pg_host=pg_host,
            pg_port=int(raw_port),
            pg_database=require("SOURCE_PG_DATABASE"),
            pg_schema=require("SOURCE_PG_SCHEMA"),
            pg_user=require("SOURCE_PG_USER"),
            pg_password=require("SOURCE_PG_PASSWORD"),
            s3_endpoint=s3_endpoint,
            s3_region=region,
            s3_access_key=access_key,
            s3_secret_key=secret_key,
            bucket=bucket,
        )

    @classmethod
    def from_env(cls, *, bucket_override: Optional[str] = None) -> "LandingSettings":
        return cls.from_mapping(merged_env(), bucket_override=bucket_override)

    def source_key(self, table: str) -> str:
        return json.dumps([SOURCE_SYSTEM, self.pg_database, self.pg_schema, table], separators=(",", ":"))


def format_utc_iso(value: Optional[datetime]) -> Optional[str]:
    if value is None:
        return None
    normalized = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return normalized.isoformat(timespec="microseconds")


def build_extract_query(
    schema: str,
    spec: TableSpec,
    previous_watermark: Optional[datetime],
    overlap_minutes: int,
) -> Tuple[str, Tuple[Any, ...]]:
    identifier(schema)
    if not (0 <= overlap_minutes <= 525600):
        raise ValueError("overlap_minutes must be between 0 and 525600")
    projection = ", ".join(f'"{col}"' for col in spec.columns)
    qualified = f'"{schema}"."{spec.name}"'
    if previous_watermark is None:
        order_cols = f'"{spec.watermark_column}", "id"' if spec.watermark_column else '"id"'
        return f"SELECT {projection} FROM {qualified} ORDER BY {order_cols}", ()
    if spec.watermark_column is None:
        raise ValueError("snapshot-only sources cannot use a watermark")
    wm = (
        previous_watermark.replace(tzinfo=timezone.utc)
        if previous_watermark.tzinfo is None
        else previous_watermark.astimezone(timezone.utc)
    )
    min_utc = datetime.min.replace(tzinfo=timezone.utc)
    overlap = min(timedelta(minutes=overlap_minutes), wm - min_utc)
    lower_bound = wm - overlap
    query = (
        f'SELECT {projection} FROM {qualified} '
        f'WHERE "{spec.watermark_column}" >= %s '
        f'ORDER BY "{spec.watermark_column}", "id"'
    )
    return query, (lower_bound,)


def arrow_schema_for_table(spec: TableSpec):
    import pyarrow as pa

    fields = []
    for name in spec.columns:
        if name in MONEY_COLUMNS:
            dtype = pa.int64()
        elif name == "requested_decline":
            dtype = pa.bool_()
        elif name.endswith("_at"):
            # `tz="UTC"` writes Parquet TIMESTAMP(MICROS, isAdjustedToUTC=true),
            # which Spark reads as TimestampType (`timestamp`) rather than `timestamp_ntz`.
            dtype = pa.timestamp("us", tz="UTC")
        else:
            dtype = pa.string()
        fields.append(pa.field(name, dtype, nullable=True))
    return pa.schema(fields)


def serialize_rows_to_parquet(
    rows: Iterable[Mapping[str, Any]],
    spec: TableSpec,
) -> Tuple[bytes, int, Optional[datetime]]:
    """Validate extracted rows and serialize to Snappy Parquet bytes with explicit types."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = arrow_schema_for_table(spec)
    columns: Dict[str, List[Any]] = {name: [] for name in spec.columns}
    row_count = 0
    max_watermark: Optional[datetime] = None

    for raw_row in rows:
        row_count += 1
        if raw_row.get("id") is None:
            raise ValueError("source contains null IDs; batch cannot be accepted")
        if spec.watermark_column and raw_row.get(spec.watermark_column) is None:
            raise ValueError(f"source contains null {spec.watermark_column}; batch cannot be checkpointed")

        for col_name in spec.columns:
            val = raw_row.get(col_name)
            if val is None:
                columns[col_name].append(None)
            elif col_name in MONEY_COLUMNS:
                if isinstance(val, bool) or not isinstance(val, int):
                    raise ValueError(f"column {col_name} must be an integer, got {type(val).__name__}")
                columns[col_name].append(val)
            elif col_name == "requested_decline":
                if not isinstance(val, bool):
                    raise ValueError(f"column {col_name} must be a boolean, got {type(val).__name__}")
                columns[col_name].append(val)
            elif col_name.endswith("_at"):
                if isinstance(val, str):
                    dt = parse_utc_timestamp(val)
                elif isinstance(val, datetime):
                    dt = val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val.astimezone(timezone.utc)
                else:
                    raise ValueError(f"column {col_name} must be a datetime, got {type(val).__name__}")
                columns[col_name].append(dt)
                if col_name == spec.watermark_column and dt is not None:
                    if max_watermark is None or dt > max_watermark:
                        max_watermark = dt
            else:
                columns[col_name].append(str(val))

    arrays = [pa.array(columns[name], type=schema.field(name).type) for name in spec.columns]
    table = pa.Table.from_arrays(arrays, schema=schema)
    buffer = io.BytesIO()
    pq.write_table(
        table,
        buffer,
        compression="snappy",
        coerce_timestamps="us",
        allow_truncated_timestamps=False,
    )
    return buffer.getvalue(), row_count, max_watermark


class BotoS3LandingStore:
    """Thin S3 object-store adapter for Raw S3 Landing."""

    def __init__(self, settings: LandingSettings) -> None:
        import boto3
        from botocore.config import Config

        self.bucket = settings.bucket
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint,
            region_name=settings.s3_region,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            config=Config(s3={"addressing_style": "path"}),
        )

    def ensure_bucket(self) -> None:
        from botocore.exceptions import ClientError

        try:
            self._client.head_bucket(Bucket=self.bucket)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in ("404", "NoSuchBucket", "NotFound"):
                self._client.create_bucket(Bucket=self.bucket)
            else:
                raise

    def get_json(self, key: str) -> Optional[Dict[str, Any]]:
        from botocore.exceptions import ClientError

        try:
            response = self._client.get_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in ("404", "NoSuchKey", "NotFound"):
                return None
            raise
        raw = response["Body"].read().decode("utf-8")
        return json.loads(raw)

    def put_bytes(self, key: str, payload: bytes, content_type: str) -> None:
        self._client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=payload,
            ContentType=content_type,
        )

    def put_json(self, key: str, document: Mapping[str, Any]) -> None:
        encoded = (json.dumps(document, sort_keys=True, indent=2) + "\n").encode("utf-8")
        self.put_bytes(key, encoded, "application/json")


def fetch_postgres_rows(
    settings: LandingSettings,
    query: str,
    params: Sequence[Any],
) -> List[Dict[str, Any]]:
    import psycopg
    from psycopg.rows import dict_row

    conn = psycopg.connect(
        host=settings.pg_host,
        port=settings.pg_port,
        dbname=settings.pg_database,
        user=settings.pg_user,
        password=settings.pg_password,
        autocommit=True,
    )
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute(query, params)
            return list(cur.fetchall())
    finally:
        conn.close()


def state_object_key(landing_prefix: str, table: str) -> str:
    return f"{landing_prefix}/{table}/_state.json"


def batch_object_keys(
    landing_prefix: str,
    table: str,
    observed_at: datetime,
    batch_id: str,
) -> Tuple[str, str]:
    utc_obs = observed_at.astimezone(timezone.utc)
    day_partition = utc_obs.strftime("%Y-%m-%d")
    compact_ts = utc_obs.strftime("%Y%m%dT%H%M%S%fZ")
    base = f"{landing_prefix}/{table}/batches/dt={day_partition}/{compact_ts}_{batch_id}"
    return f"{base}/data.parquet", f"{base}/_manifest.json"


def extract_table_to_landing(
    settings: LandingSettings,
    spec: TableSpec,
    *,
    mode: str,
    overlap_minutes: int = 5,
    landing_prefix: str = "landing",
    store: Optional[Any] = None,
    row_fetcher=fetch_postgres_rows,
) -> Dict[str, Any]:
    identifier(landing_prefix)
    if mode not in ("full", "incremental") or (mode == "incremental" and not spec.watermark_column):
        raise ValueError(f"{spec.name} requires --mode full")
    if not (0 <= overlap_minutes <= 525600):
        raise ValueError("overlap_minutes must be between 0 and 525600")

    s3_store = BotoS3LandingStore(settings) if store is None else store
    s3_store.ensure_bucket()

    source_key = settings.source_key(spec.name)
    state_key = state_object_key(landing_prefix, spec.name)
    existing_state = s3_store.get_json(state_key)
    existing_watermark: Optional[datetime] = None
    if existing_state is not None:
        if existing_state.get("source_key") != source_key:
            raise ValueError("landing prefix belongs to another source; use a separate --landing-prefix")
        existing_watermark = parse_utc_timestamp(existing_state.get("watermark"))

    previous_watermark = existing_watermark if mode == "incremental" else None
    effective_mode = "incremental" if previous_watermark is not None else "full"
    query, params = build_extract_query(settings.pg_schema, spec, previous_watermark, overlap_minutes)

    observed_at = datetime.now(timezone.utc)
    batch_id = str(uuid.uuid4())
    rows = row_fetcher(settings, query, params)
    parquet_bytes, row_count, batch_watermark = serialize_rows_to_parquet(rows, spec)
    extracted_at = datetime.now(timezone.utc)

    data_key, manifest_key = batch_object_keys(landing_prefix, spec.name, observed_at, batch_id)
    data_sha256 = hashlib.sha256(parquet_bytes).hexdigest()

    # Step 1: Write immutable Parquet payload first.
    s3_store.put_bytes(data_key, parquet_bytes, "application/vnd.apache.parquet")

    # Step 2: Commit the batch by writing `_manifest.json` after `data.parquet` is durable.
    manifest = {
        "format_version": LANDING_FORMAT_VERSION,
        "batch_id": batch_id,
        "source_key": source_key,
        "source_system": SOURCE_SYSTEM,
        "source_database": settings.pg_database,
        "source_schema": settings.pg_schema,
        "source_table": spec.name,
        "mode": effective_mode,
        "row_count": row_count,
        "watermark": format_utc_iso(batch_watermark),
        "previous_watermark": format_utc_iso(previous_watermark),
        "overlap_minutes": overlap_minutes if effective_mode == "incremental" else 0,
        "observed_at": format_utc_iso(observed_at),
        "extracted_at": format_utc_iso(extracted_at),
        "bucket": settings.bucket,
        "landing_prefix": landing_prefix,
        "data_key": data_key,
        "manifest_key": manifest_key,
        "data_sha256": data_sha256,
        "data_size_bytes": len(parquet_bytes),
    }
    s3_store.put_json(manifest_key, manifest)

    # Step 3: Advance `_state.json` monotonically only after the manifest is committed.
    next_watermark = existing_watermark
    if spec.watermark_column and batch_watermark is not None:
        if existing_watermark is None or batch_watermark > existing_watermark:
            next_watermark = batch_watermark

    state_doc = {
        "format_version": LANDING_FORMAT_VERSION,
        "source_key": source_key,
        "table": spec.name,
        "watermark": format_utc_iso(next_watermark),
        "last_batch_id": batch_id,
        "last_manifest_key": manifest_key,
        "updated_at": format_utc_iso(datetime.now(timezone.utc)),
    }
    s3_store.put_json(state_key, state_doc)
    return manifest


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Extract PostgreSQL tables directly to Raw S3 Landing as immutable Parquet + manifest."
    )
    parser.add_argument(
        "--table",
        choices=(*TABLES.keys(), "all"),
        required=True,
        help="Source table to extract, or 'all' to extract all four tables sequentially.",
    )
    parser.add_argument(
        "--mode",
        choices=("full", "incremental"),
        default=None,
        help="Extraction mode (defaults to 'full' for dimensions and 'incremental' for mutable tables).",
    )
    parser.add_argument("--overlap-minutes", type=int, default=5)
    parser.add_argument("--landing-bucket", default=None, help="S3 bucket for raw landing (default: landing)")
    parser.add_argument(
        "--landing-prefix",
        default="landing",
        help="Dataset prefix inside the landing bucket (default: landing)",
    )
    add_report_argument(parser)
    args = parser.parse_args(argv)

    if args.overlap_minutes < 0 or args.overlap_minutes > 525600:
        parser.error("--overlap-minutes must be between 0 and 525600")
    try:
        identifier(args.landing_prefix)
        if args.landing_bucket is not None:
            bucket_identifier(args.landing_bucket)
    except ValueError as exc:
        parser.error(str(exc))

    if args.table != "all":
        spec = TABLES[args.table]
        if args.mode is None:
            args.mode = "incremental" if spec.watermark_column else "full"
        elif args.mode == "incremental" and spec.watermark_column is None:
            parser.error(f"{args.table} has no updated_at; use --mode full on every run")
    return args


def main(argv: Optional[Sequence[str]] = None) -> None:
    args = parse_args(argv)
    settings = LandingSettings.from_env(bucket_override=args.landing_bucket)
    store = BotoS3LandingStore(settings)

    if args.table == "all":
        tables_report: Dict[str, Dict[str, Any]] = {}
        for table_name, spec in TABLES.items():
            table_mode = "full" if spec.watermark_column is None else (args.mode or "incremental")
            tables_report[table_name] = extract_table_to_landing(
                settings,
                spec,
                mode=table_mode,
                overlap_minutes=args.overlap_minutes,
                landing_prefix=args.landing_prefix,
                store=store,
            )
        emit_report(
            {
                "bucket": settings.bucket,
                "landing_prefix": args.landing_prefix,
                "tables": tables_report,
            },
            orchestration=args.orchestration_report,
        )
    else:
        spec = TABLES[args.table]
        report = extract_table_to_landing(
            settings,
            spec,
            mode=args.mode,
            overlap_minutes=args.overlap_minutes,
            landing_prefix=args.landing_prefix,
            store=store,
        )
        emit_report(report, orchestration=args.orchestration_report)


if __name__ == "__main__":
    main()
