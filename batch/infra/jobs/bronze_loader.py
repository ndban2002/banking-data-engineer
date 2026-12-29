"""Shared PostgreSQL / Raw S3 Landing -> Iceberg Bronze ingestion (one writer per namespace).

Supports two ingestion sources:
- `--source-type landing`: Decoupled mode consuming immutable Parquet + `_manifest.json`
  batches written by `landing_extractor.py` from `s3://<bucket>/<landing_prefix>/<table>/`
  with zero live PostgreSQL dependency.
- `--source-type jdbc`: Direct PostgreSQL JDBC extraction into Iceberg Bronze.

YAML mappings are design specifications. TABLES implements the Bronze source
inventory; business transformations and snapshot comparison belong to Silver.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import os
import re
from urllib.parse import quote
import uuid

from job_reporting import add_report_argument, emit_report

SOURCE_SYSTEM = "banking-simulator"
SOURCE_PROPERTY = "bank_sim.source_key"
BUCKET_PATTERN = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")


@dataclass(frozen=True)
class TableSpec:
    name: str
    columns: tuple[str, ...]
    watermark_column: str | None = None


TABLES = {
    "customers": TableSpec("customers", ("id", "name", "region", "created_at")),
    "merchants": TableSpec("merchants", ("id", "name", "mcc", "region", "channel", "created_at")),
    "accounts": TableSpec("accounts", (
        "id", "customer_id", "merchant_id", "currency", "opening_balance", "balance",
        "created_at", "updated_at",
    ), "updated_at"),
    "transactions": TableSpec("transactions", (
        "id", "request_id", "kind", "source_account_id", "destination_account_id",
        "amount", "currency", "channel", "status", "error_code", "original_transaction_id",
        "requested_decline", "occurred_at", "created_at", "updated_at",
    ), "updated_at"),
}


def identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", value):
        raise ValueError("schema/namespace must be a simple SQL identifier (at most 63 characters)")
    return value


def bucket_identifier(value: str) -> str:
    if not BUCKET_PATTERN.fullmatch(value):
        raise ValueError("landing bucket must be a valid S3 bucket name")
    return value


def required_env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value.strip() or value == "replace_me":
        raise ValueError(f"Set {name} in batch/infra/.env before running the loader")
    return value


@dataclass(frozen=True)
class SourceSettings:
    host: str
    port: str
    database: str
    schema: str
    user: str = field(repr=False)
    password: str = field(repr=False)

    def __post_init__(self):
        identifier(self.schema)
        if not re.fullmatch(r"[A-Za-z0-9_.-]+|\[[A-Fa-f0-9:]+\]", self.host):
            raise ValueError("SOURCE_PG_HOST must be a hostname, IPv4 address or bracketed IPv6 address")
        if not str(self.port).isdigit() or not 1 <= int(self.port) <= 65535:
            raise ValueError("SOURCE_PG_PORT must be between 1 and 65535")
        if not self.database:
            raise ValueError("SOURCE_PG_DATABASE must not be empty")

    @classmethod
    def from_env(cls):
        return cls(**{key: required_env(f"SOURCE_PG_{key.upper()}")
                      for key in ("host", "port", "database", "schema", "user", "password")})

    @property
    def jdbc_url(self):
        return f"jdbc:postgresql://{self.host}:{self.port}/{quote(self.database, safe='')}"

    def source_key(self, table: str) -> str:
        # Host/port identify transport (including changing SSH tunnels), not source identity.
        return json.dumps([SOURCE_SYSTEM, self.database, self.schema, table], separators=(",", ":"))


def parse_args(table: str, argv=None):
    spec = TABLES[table]
    parser = argparse.ArgumentParser(description=f"Append {table} observations to Iceberg Bronze")
    parser.add_argument(
        "--source-type",
        choices=("jdbc", "landing"),
        default="jdbc",
        help="Read directly from PostgreSQL ('jdbc') or from Raw S3 Landing ('landing').",
    )
    parser.add_argument("--mode", choices=("full", "incremental"),
                        default="incremental" if spec.watermark_column else "full")
    parser.add_argument("--overlap-minutes", type=int, default=5)
    parser.add_argument("--namespace", default="bronze", help="Iceberg namespace in lakehouse (default: bronze)")
    parser.add_argument("--landing-bucket", default="landing", help="S3 bucket for --source-type landing")
    parser.add_argument("--landing-prefix", default="landing", help="Dataset prefix inside --landing-bucket")
    add_report_argument(parser)
    args = parser.parse_args(argv)
    if args.overlap_minutes < 0 or args.overlap_minutes > 525600:
        parser.error("--overlap-minutes must be between 0 and 525600")
    if args.source_type == "jdbc" and args.mode == "incremental" and spec.watermark_column is None:
        parser.error(f"{table} has no updated_at; use --mode full on every run")
    try:
        identifier(args.namespace)
        if args.source_type == "landing":
            bucket_identifier(args.landing_bucket)
            identifier(args.landing_prefix)
    except ValueError as exc:
        parser.error(str(exc))
    return args


def parse_utc_timestamp(value: str | None) -> datetime | None:
    if value is None:
        return None
    # Spark trims trailing fractional zeros. Python 3.8's fromisoformat
    # accepts only three or six fractional digits.
    value = re.sub(r"^(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}\.)(\d{1,5})(?!\d)",
                   lambda match: match[1] + match[2].ljust(6, "0"), value)
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def build_dbtable(settings: SourceSettings, spec: TableSpec,
                  previous_watermark: datetime | None, overlap_minutes: int) -> str:
    table = f'"{settings.schema}"."{spec.name}"'
    if previous_watermark is None:
        return table
    if spec.watermark_column is None:
        raise ValueError("snapshot-only sources cannot use a watermark")
    watermark = previous_watermark
    if watermark.tzinfo is None:
        watermark = watermark.replace(tzinfo=timezone.utc)
    watermark = watermark.astimezone(timezone.utc)
    overlap = min(timedelta(minutes=overlap_minutes), watermark - datetime.min.replace(tzinfo=timezone.utc))
    lower = (watermark - overlap).isoformat(sep=" ", timespec="microseconds")
    return (f'(SELECT * FROM {table} WHERE "{spec.watermark_column}" >= '
            f"TIMESTAMPTZ '{lower}' ORDER BY \"{spec.watermark_column}\", \"id\") AS changed_source")


def read_watermark(spark, state_table: str, source_key: str) -> datetime | None:
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(state_table):
        return None
    rows = (spark.table(state_table).where(F.col("source_table") == source_key)
            .select(F.col("watermark").cast("string").alias("watermark")).limit(2).collect())
    if len(rows) > 1:
        raise RuntimeError("duplicate ingestion state; serialize loaders before continuing")
    # Cast in Spark's UTC session; collecting TimestampType directly uses Python host TZ.
    return parse_utc_timestamp(rows[0]["watermark"]) if rows else None


def write_watermark(spark, state_table: str, source_key: str, watermark: datetime) -> None:
    state = spark.createDataFrame([(source_key, watermark, datetime.now(timezone.utc))],
                                  "source_table STRING, watermark TIMESTAMP, updated_at TIMESTAMP")
    state.createOrReplaceTempView("next_ingestion_state")
    spark.sql(f"""MERGE INTO {state_table} target USING next_ingestion_state source
        ON target.source_table = source.source_table
        WHEN MATCHED AND (target.watermark IS NULL OR source.watermark > target.watermark) THEN
            UPDATE SET watermark = source.watermark, updated_at = source.updated_at
        WHEN NOT MATCHED THEN INSERT (source_table, watermark, updated_at)
            VALUES (source.source_table, source.watermark, source.updated_at)""")


def validate_target_source_key(
    spark, target: str, expected_source_key: str, source_schema: str, spec: TableSpec,
) -> None:
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(target):
        return
    properties = {row["key"]: row["value"] for row in spark.sql(f"SHOW TBLPROPERTIES {target}").collect()}
    bound = properties.get(SOURCE_PROPERTY)
    if bound is not None:
        if bound != expected_source_key:
            raise ValueError("target belongs to another source; use a separate --namespace")
        return
    # Legacy transactions recorded schema/system/table but no database. Adopting
    # one assumes the same database in .env; unknown database history cannot be inferred.
    existing = spark.table(target)
    required = {"_source_system", "_source_schema", "_source_table"}
    if not required.issubset(existing.columns):
        raise ValueError("existing target has no source provenance; use a separate --namespace")
    same_source = (F.col("_source_system").eqNullSafe(SOURCE_SYSTEM)
                   & F.col("_source_schema").eqNullSafe(source_schema)
                   & F.col("_source_table").eqNullSafe(spec.name))
    if existing.where(~same_source).limit(1).count():
        raise ValueError("existing target contains another source; use a separate --namespace")
    escaped = expected_source_key.replace("\\", "\\\\").replace("'", "\\'")
    spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('{SOURCE_PROPERTY}' = '{escaped}')")


def validate_target_source(spark, target: str, settings: SourceSettings, spec: TableSpec) -> None:
    validate_target_source_key(spark, target, settings.source_key(spec.name), settings.schema, spec)


def read_source(spark, settings: SourceSettings, dbtable: str):
    return (spark.read.format("jdbc").option("url", settings.jdbc_url).option("dbtable", dbtable)
            .option("driver", "org.postgresql.Driver").option("user", settings.user)
            .option("password", settings.password).option("fetchsize", "10000")
            .option("numPartitions", "1").load())


def read_landing_parquet(spark, parquet_uri: str):
    return spark.read.parquet(parquet_uri)


def list_landing_manifests(spark, landing_bucket: str, landing_prefix: str, table: str) -> list[dict]:
    """List all committed `_manifest.json` files for a table on S3 Landing via Hadoop S3A."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    batches_uri = f"s3a://{landing_bucket}/{landing_prefix}/{table}/batches"
    batches_path = jvm.org.apache.hadoop.fs.Path(batches_uri)
    fs = batches_path.getFileSystem(hconf)
    if not fs.exists(batches_path):
        return []
    iterator = fs.listFiles(batches_path, True)
    manifests = []
    while iterator.hasNext():
        status = iterator.next()
        file_path = status.getPath()
        if file_path.getName() == "_manifest.json":
            stream = fs.open(file_path)
            try:
                raw_json = jvm.org.apache.commons.io.IOUtils.toString(
                    stream, jvm.java.nio.charset.StandardCharsets.UTF_8,
                )
            finally:
                stream.close()
            manifests.append(json.loads(raw_json))
    return manifests


def validate_landing_manifest(manifest: dict, spec: TableSpec, expected_bucket: str) -> list[str]:
    if not isinstance(manifest, dict):
        raise ValueError("landing manifest must be a JSON object")
    batch_id = manifest.get("batch_id")
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("landing manifest requires a non-empty batch_id")
    raw_source_key = manifest.get("source_key")
    try:
        source_identity = json.loads(raw_source_key) if isinstance(raw_source_key, str) else None
    except ValueError as exc:
        raise ValueError("landing manifest has invalid source_key JSON") from exc
    if (not isinstance(source_identity, list) or len(source_identity) != 4
            or not all(isinstance(part, str) and part for part in source_identity)
            or source_identity[0] != SOURCE_SYSTEM or source_identity[3] != spec.name):
        raise ValueError("landing manifest source_key does not match target table")
    identifier(source_identity[2])
    if manifest.get("source_table") != spec.name:
        raise ValueError("landing manifest source_table does not match requested table")
    mode = manifest.get("mode")
    if mode not in ("full", "incremental"):
        raise ValueError("landing manifest has invalid extraction mode")
    if spec.watermark_column is None and mode != "full":
        raise ValueError(f"{spec.name} requires full-snapshot landing manifests")
    row_count = manifest.get("row_count")
    if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count < 0:
        raise ValueError("landing manifest has invalid row_count")
    if parse_utc_timestamp(manifest.get("observed_at")) is None:
        raise ValueError("landing manifest requires a valid UTC observed_at timestamp")
    wm_raw = manifest.get("watermark")
    if spec.watermark_column is None:
        if wm_raw is not None:
            raise ValueError("dimension landing manifest must not carry a watermark")
    elif row_count > 0 and parse_utc_timestamp(wm_raw) is None:
        raise ValueError("nonempty mutable landing manifest requires a valid watermark")
    elif row_count == 0 and wm_raw is not None:
        raise ValueError("empty landing manifest must have null watermark")
    if manifest.get("bucket") != expected_bucket:
        raise ValueError("landing manifest bucket does not match --landing-bucket")
    data_key = manifest.get("data_key")
    if (not isinstance(data_key, str) or not data_key.endswith(".parquet")
            or data_key.startswith("/") or ".." in data_key.split("/")):
        raise ValueError("landing manifest has an invalid data_key")
    return source_identity


def read_accepted_batches(spark, manifest_table: str, target_table: str) -> dict[str, dict]:
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(manifest_table):
        return {}
    rows = (
        spark.table(manifest_table)
        .where(F.col("target_table") == target_table)
        .select("batch_id", "source_key", "row_count", "snapshot_id")
        .collect()
    )
    accepted: dict[str, dict] = {}
    for row in rows:
        accepted[row["batch_id"]] = {
            "source_key": row["source_key"],
            "row_count": row["row_count"],
            "snapshot_id": row["snapshot_id"],
        }
    return accepted


def add_ingestion_metadata_for_schema(
    source, source_schema: str, spec: TableSpec, batch_id: str, observed_at: datetime,
):
    from pyspark.sql import functions as F

    return (source.withColumn("_source_system", F.lit(SOURCE_SYSTEM))
            .withColumn("_source_schema", F.lit(source_schema))
            .withColumn("_source_table", F.lit(spec.name))
            .withColumn("_ingested_at", F.lit(observed_at))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingestion_date", F.to_date(F.col("_ingested_at"))))


def add_ingestion_metadata(source, settings, spec, batch_id, observed_at):
    return add_ingestion_metadata_for_schema(source, settings.schema, spec, batch_id, observed_at)


def append_bronze(bronze, target: str, source_key: str) -> None:
    if bronze.sparkSession.catalog.tableExists(target):
        bronze.writeTo(target).append()
    else:
        (bronze.writeTo(target).using("iceberg").partitionedBy("_ingestion_date")
         .tableProperty(SOURCE_PROPERTY, source_key).create())


def current_snapshot_id(spark, target: str) -> int | None:
    from pyspark.sql import functions as F

    row = spark.table(f"{target}.refs").where(F.col("name") == "main").select("snapshot_id").first()
    return row["snapshot_id"] if row else None


def summarize(frame, spec: TableSpec) -> dict:
    from pyspark.sql import functions as F

    aggregates = [F.count(F.lit(1)).alias("row_count"), F.count("id").alias("id_count")]
    if spec.watermark_column:
        aggregates.extend([F.max(spec.watermark_column).cast("string").alias("watermark"),
                           F.count(spec.watermark_column).alias("watermark_count")])
    row = frame.agg(*aggregates).first()
    if row["id_count"] != row["row_count"]:
        raise ValueError("source contains null IDs; batch cannot be accepted")
    if spec.watermark_column and row["watermark_count"] != row["row_count"]:
        raise ValueError("source contains null updated_at; batch cannot be checkpointed")
    return {"row_count": row["row_count"],
            "watermark": parse_utc_timestamp(row["watermark"]) if spec.watermark_column else None}


def write_manifest(spark, manifest_table: str, record: dict) -> None:
    schema = ("batch_id STRING, source_key STRING, target_table STRING, mode STRING, row_count LONG, "
              "observed_at TIMESTAMP, completed_at TIMESTAMP, snapshot_id LONG, watermark TIMESTAMP")
    fields = ("batch_id", "source_key", "target_table", "mode", "row_count", "observed_at",
              "completed_at", "snapshot_id", "watermark")
    spark.createDataFrame([tuple(record[key] for key in fields)], schema).writeTo(manifest_table).append()


def ensure_control_tables(spark, base: str, state_table: str, manifest_table: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {base}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {state_table}
        (source_table STRING, watermark TIMESTAMP, updated_at TIMESTAMP) USING iceberg""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {manifest_table}
        (batch_id STRING, source_key STRING, target_table STRING, mode STRING, row_count BIGINT,
         observed_at TIMESTAMP, completed_at TIMESTAMP, snapshot_id BIGINT, watermark TIMESTAMP)
        USING iceberg""")


def load_table_from_landing(
    spark,
    spec: TableSpec,
    *,
    landing_bucket: str = "landing",
    landing_prefix: str = "landing",
    namespace: str = "bronze",
) -> dict:
    """Load all unconsumed Raw S3 Landing batches for `spec` into Iceberg Bronze in order."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    identifier(namespace)
    bucket_identifier(landing_bucket)
    identifier(landing_prefix)
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    raw_manifests = list_landing_manifests(spark, landing_bucket, landing_prefix, spec.name)
    if not raw_manifests:
        raise ValueError(
            f"no landed batches found in s3://{landing_bucket}/{landing_prefix}/{spec.name}; "
            f"run landing_extractor.py first"
        )

    identities = [validate_landing_manifest(m, spec, landing_bucket) for m in raw_manifests]
    source_keys = {m["source_key"] for m in raw_manifests}
    if len(source_keys) != 1:
        raise ValueError("landing prefix contains manifests from multiple different sources")
    source_key = raw_manifests[0]["source_key"]
    source_schema = identities[0][2]

    ordered = sorted(
        raw_manifests,
        key=lambda m: (parse_utc_timestamp(m["observed_at"]), m["batch_id"]),
    )

    base = f"lakehouse.{namespace}"
    target, state_table, manifest_table = (
        f"{base}.{name}" for name in (spec.name, "_ingestion_state", "_ingestion_batches")
    )
    ensure_control_tables(spark, base, state_table, manifest_table)
    validate_target_source_key(spark, target, source_key, source_schema, spec)

    accepted = read_accepted_batches(spark, manifest_table, target)
    if accepted and not spark.catalog.tableExists(target):
        raise ValueError(
            "target is missing but accepted manifests exist; restore the table or use a new --namespace"
        )

    for m in ordered:
        existing = accepted.get(m["batch_id"])
        if existing is not None:
            if existing["source_key"] != m["source_key"] or existing["row_count"] != m["row_count"]:
                raise ValueError(
                    f"accepted batch_id {m['batch_id']} collides with a different landing manifest"
                )

    pending = [m for m in ordered if m["batch_id"] not in accepted]
    if not pending:
        latest = ordered[-1]
        snap = current_snapshot_id(spark, target) if spark.catalog.tableExists(target) else None
        wm = read_watermark(spark, state_table, source_key) if spec.watermark_column else None
        return {
            "status": "no_new_batches",
            "source_type": "landing",
            "batches_loaded": 0,
            "loaded_batch_ids": [],
            "batch_id": latest["batch_id"],
            "source_key": source_key,
            "target_table": target,
            "mode": latest["mode"],
            "row_count": 0,
            "observed_at": parse_utc_timestamp(latest["observed_at"]),
            "completed_at": datetime.now(timezone.utc),
            "snapshot_id": snap,
            "watermark": wm,
        }

    loaded_records = []
    for m in pending:
        batch_id = m["batch_id"]
        observed_at = parse_utc_timestamp(m["observed_at"])
        expected_wm = parse_utc_timestamp(m.get("watermark"))
        parquet_uri = f"s3a://{m['bucket']}/{m['data_key']}"
        source = None
        try:
            source = read_landing_parquet(spark, parquet_uri)
            if not set(spec.columns).issubset(source.columns) or any(c.startswith("_") for c in source.columns):
                raise ValueError("landing Parquet schema is missing required columns or has reserved metadata names")
            source = source.persist(StorageLevel.MEMORY_AND_DISK)
            extracted = summarize(source, spec)
            if extracted["row_count"] != m["row_count"]:
                raise RuntimeError("landing Parquet row count differs from _manifest.json")
            if spec.watermark_column and extracted["watermark"] != expected_wm:
                raise RuntimeError("landing Parquet watermark differs from _manifest.json")

            bronze = add_ingestion_metadata_for_schema(source, source_schema, spec, batch_id, observed_at)
            append_bronze(bronze, target, source_key)
            snapshot_id = current_snapshot_id(spark, target)
            written = extracted
            if snapshot_id is not None:
                accepted_df = (
                    spark.read.option("snapshot-id", str(snapshot_id))
                    .table(target)
                    .where(F.col("_batch_id") == batch_id)
                )
                written = summarize(accepted_df, spec)
                if written["row_count"] != m["row_count"]:
                    raise RuntimeError("written batch count differs from landing manifest; manifest not accepted")
            elif m["row_count"] > 0:
                raise RuntimeError("nonempty write has no Iceberg snapshot; manifest not accepted")

            record = dict(
                batch_id=batch_id,
                source_key=source_key,
                target_table=target,
                mode=m["mode"],
                row_count=written["row_count"],
                observed_at=observed_at,
                completed_at=datetime.now(timezone.utc),
                snapshot_id=snapshot_id,
                watermark=written["watermark"],
            )
            write_manifest(spark, manifest_table, record)
            if written["watermark"] is not None:
                write_watermark(spark, state_table, source_key, written["watermark"])
            loaded_records.append(record)
        finally:
            if source is not None:
                source.unpersist()

    last = loaded_records[-1]
    return {
        "status": "loaded",
        "source_type": "landing",
        "batches_loaded": len(loaded_records),
        "loaded_batch_ids": [r["batch_id"] for r in loaded_records],
        "batch_id": last["batch_id"],
        "source_key": source_key,
        "target_table": target,
        "mode": last["mode"],
        "row_count": sum(r["row_count"] for r in loaded_records),
        "observed_at": last["observed_at"],
        "completed_at": last["completed_at"],
        "snapshot_id": last["snapshot_id"],
        "watermark": last["watermark"],
    }


def load_table(spark, settings: SourceSettings, spec: TableSpec, *, mode: str,
               overlap_minutes: int = 5, namespace: str = "bronze") -> dict:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    identifier(namespace)
    if mode not in ("full", "incremental") or (mode == "incremental" and not spec.watermark_column):
        raise ValueError("this table requires full snapshots")
    if not 0 <= overlap_minutes <= 525600:
        raise ValueError("overlap_minutes must be between 0 and 525600")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    base = f"lakehouse.{namespace}"
    target, state_table, manifest_table = (f"{base}.{name}" for name in
                                         (spec.name, "_ingestion_state", "_ingestion_batches"))
    source_key = settings.source_key(spec.name)
    ensure_control_tables(spark, base, state_table, manifest_table)
    validate_target_source(spark, target, settings, spec)
    previous = read_watermark(spark, state_table, source_key) if mode == "incremental" else None
    if previous is not None and not spark.catalog.tableExists(target):
        raise ValueError("target is missing but its watermark exists; reload with --mode full or use a new --namespace")
    effective_mode = "incremental" if previous is not None else "full"
    dbtable = build_dbtable(settings, spec, previous, overlap_minutes)
    batch_id = str(uuid.uuid4())
    observed_at = datetime.now(timezone.utc)
    source = None
    try:
        source = read_source(spark, settings, dbtable)
        if not set(spec.columns).issubset(source.columns) or any(c.startswith("_") for c in source.columns):
            raise ValueError("source schema is missing required columns or has reserved metadata names")
        source = source.persist(StorageLevel.MEMORY_AND_DISK)
        extracted = summarize(source, spec)
        bronze = add_ingestion_metadata(source, settings, spec, batch_id, observed_at)
        append_bronze(bronze, target, source_key)
        snapshot_id = current_snapshot_id(spark, target)
        # Verify durable rows, not a second live JDBC query. If lost cache blocks
        # re-read the source, the watermark must still describe the written batch.
        written = extracted
        if snapshot_id is not None:
            accepted = (spark.read.option("snapshot-id", str(snapshot_id)).table(target)
                        .where(F.col("_batch_id") == batch_id))
            written = summarize(accepted, spec)
            if written["row_count"] != extracted["row_count"]:
                raise RuntimeError("written batch count differs from extraction; watermark was not advanced")
        elif extracted["row_count"]:
            raise RuntimeError("nonempty write has no Iceberg snapshot; watermark was not advanced")
        record = dict(batch_id=batch_id, source_key=source_key, target_table=target,
                      mode=effective_mode, row_count=written["row_count"], observed_at=observed_at,
                      completed_at=datetime.now(timezone.utc), snapshot_id=snapshot_id,
                      watermark=written["watermark"])
        write_manifest(spark, manifest_table, record)
        # Separate Iceberg commits: failure may replay observations. Consumers
        # must select only batch_ids recorded in the accepted manifest table.
        if written["watermark"] is not None:
            write_watermark(spark, state_table, source_key, written["watermark"])
        return record
    finally:
        if source is not None:
            source.unpersist()


def main(table: str, argv=None) -> None:
    args = parse_args(table, argv)
    settings = None if args.source_type == "landing" else SourceSettings.from_env()
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(f"bank-sim-{table}-to-bronze").getOrCreate()
    try:
        if args.source_type == "landing":
            result = load_table_from_landing(
                spark,
                TABLES[table],
                landing_bucket=args.landing_bucket,
                landing_prefix=args.landing_prefix,
                namespace=args.namespace,
            )
        else:
            result = load_table(
                spark, settings, TABLES[table], mode=args.mode,
                overlap_minutes=args.overlap_minutes, namespace=args.namespace,
            )
        emit_report(result, orchestration=args.orchestration_report)
    finally:
        spark.stop()
