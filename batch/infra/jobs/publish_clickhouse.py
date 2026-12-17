"""Publish one completed daily Gold snapshot to a native ClickHouse table.

Run one publisher per ClickHouse target. Spark reads the exact Iceberg snapshot recorded in
the Gold ledger and writes it over JDBC into a new staging table. Staging is checked against
the ledger, then a durable manifest row records the staging table UUID before
EXCHANGE TABLES swaps staging and live on one Atomic database. Each retry first reconciles an
unfinished manifest with the live UUID, so a swap is never repeated and an older copy never
returns. This is atomic within one ClickHouse node, not across Iceberg and ClickHouse.
"""
from __future__ import annotations

import argparse
import json
import os
import uuid
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from bronze_loader import identifier
from gold_daily_merchant import AMOUNTS, COUNTS, KEYS, MART, METRICS
from gold_rollups import completed_daily_run, total_metrics
from job_reporting import add_report_argument, emit_report


MANIFEST = "_publications"
DEFAULT_STORAGE_POLICY = "s3_cached"
LINEAGE = ["_input_id", "_source_snapshots"]
COLUMNS = KEYS + METRICS + LINEAGE
# ClickHouse types of the published mart. Lineage strings are kept on every row.
COLUMN_TYPES = {"business_date": "Date", "merchant_id": "String",
                **{name: "Int64" for name in COUNTS},
                **{name: "Decimal(38, 0)" for name in AMOUNTS},
                "_input_id": "String", "_source_snapshots": "String"}
STATUS_ORDER = "multiIf(status = 'published', 3, status = 'abandoned', 2, 1)"


class ClickHouse:
    """Minimal HTTP client for control statements; row data goes through Spark JDBC."""

    def __init__(self, host: str, port: int, user: str, password: str, database: str):
        self.base = f"http://{host}:{port}/"
        self.headers = {"X-ClickHouse-User": user, "X-ClickHouse-Key": password}
        self.database = identifier(database)
        self.jdbc_url = f"jdbc:clickhouse://{host}:{port}/{self.database}"
        self.user, self.password = user, password

    @classmethod
    def from_env(cls, database: str) -> "ClickHouse":
        values = {key: os.environ.get(f"CLICKHOUSE_{key.upper()}", "") for key in ("host", "user", "password")}
        missing = [f"CLICKHOUSE_{key.upper()}" for key, value in values.items() if not value]
        if missing:
            raise ValueError(f"Set {', '.join(missing)} for the Spark driver")
        return cls(values["host"], int(os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")),
                   values["user"], values["password"], database)

    def execute(self, query: str, params: dict | None = None, *, database: bool = True) -> str:
        options = {f"param_{key}": value for key, value in (params or {}).items()}
        if database:
            options["database"] = self.database
        request = Request(self.base + "?" + urlencode(options), data=query.encode(), headers=self.headers)
        try:
            with urlopen(request, timeout=120) as response:
                return response.read().decode()
        except HTTPError as exc:
            detail = exc.read().decode(errors="replace").strip()[:500]
            raise RuntimeError(f"ClickHouse rejected a statement: {detail}") from None
        except URLError as exc:
            raise RuntimeError(f"ClickHouse is unreachable at {self.base}: {exc.reason}") from None

    def rows(self, query: str, params: dict | None = None) -> list[dict]:
        return json.loads(self.execute(query + " FORMAT JSON", params))["data"]


def mart_ddl(database: str, table: str, storage_policy: str = "default") -> str:
    policy = identifier(storage_policy)
    columns = ",\n  ".join(f"`{name}` {COLUMN_TYPES[name]}" for name in COLUMNS)
    # The sorting key is a starting hypothesis to measure; it does not enforce uniqueness.
    ddl = (f"CREATE TABLE `{database}`.`{table}` (\n  {columns}\n) ENGINE = MergeTree\n"
           f"ORDER BY (business_date, merchant_id)")
    return ddl if policy == "default" else f"{ddl}\nSETTINGS storage_policy = '{policy}'"


def ensure_storage_policy(ch: ClickHouse, storage_policy: str) -> str:
    policy = identifier(storage_policy)
    rows = ch.rows("SELECT 1 AS ok FROM system.storage_policies WHERE policy_name = {p:String} LIMIT 1",
                   {"p": policy})
    if not rows:
        raise ValueError(f"ClickHouse storage policy '{policy}' is not configured")
    return policy


def table_storage_policy(ch: ClickHouse, table: str) -> str | None:
    rows = ch.rows("SELECT storage_policy FROM system.tables WHERE database = {db:String} "
                   "AND name = {t:String}", {"db": ch.database, "t": table})
    return rows[0]["storage_policy"] if rows else None


def ensure_serving(ch: ClickHouse) -> None:
    ch.execute(f"CREATE DATABASE IF NOT EXISTS `{ch.database}` ENGINE = Atomic", database=False)
    [row] = ch.rows("SELECT engine FROM system.databases WHERE name = {db:String}", {"db": ch.database})
    if row["engine"] != "Atomic":
        raise ValueError("EXCHANGE TABLES needs an Atomic ClickHouse database")
    ch.execute(f"""CREATE TABLE IF NOT EXISTS `{ch.database}`.`{MANIFEST}` (
        publish_id String, target_table String, gold_table String, source_run_id String,
        source_snapshot_id Nullable(Int64), staging_table String, staging_uuid UUID,
        status LowCardinality(String), row_count UInt64, totals String,
        created_at DateTime64(6, 'UTC') DEFAULT now64(6)
    ) ENGINE = MergeTree ORDER BY (target_table, created_at)""")


def table_uuid(ch: ClickHouse, table: str) -> str | None:
    rows = ch.rows("SELECT toString(uuid) AS uuid FROM system.tables WHERE database = {db:String} "
                   "AND name = {t:String}", {"db": ch.database, "t": table})
    return rows[0]["uuid"] if rows else None


def table_columns(ch: ClickHouse, table: str) -> dict[str, str]:
    rows = ch.rows("SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {t:String} "
                   "ORDER BY position", {"db": ch.database, "t": table})
    return {row["name"]: row["type"] for row in rows}


def expected_columns(ch: ClickHouse) -> dict[str, str]:
    """Normalise the declared types through ClickHouse itself, e.g. Decimal(38, 0)."""
    probe = f"__type_probe_{uuid.uuid4().hex[:12]}"
    ch.execute(mart_ddl(ch.database, probe))
    try:
        return table_columns(ch, probe)
    finally:
        ch.execute(f"DROP TABLE IF EXISTS `{ch.database}`.`{probe}` SYNC")


def drop_if_uuid(ch: ClickHouse, table: str, expected_uuid: str) -> bool:
    """Drop only the exact table instance; a reused name with another UUID is left alone."""
    if table_uuid(ch, table) != expected_uuid:
        return False
    ch.execute(f"DROP TABLE IF EXISTS `{ch.database}`.`{table}` SYNC")
    return True


def latest_manifest(ch: ClickHouse, target: str, status: str | None = None) -> dict | None:
    condition = "" if status is None else " AND status = {status:String}"
    rows = ch.rows(
        "SELECT publish_id, target_table, gold_table, source_run_id, toString(source_snapshot_id) AS source_snapshot_id, "
        "staging_table, toString(staging_uuid) AS staging_uuid, status, toString(row_count) AS row_count, totals "
        f"FROM `{ch.database}`.`{MANIFEST}` WHERE target_table = {{target:String}}{condition} "
        f"ORDER BY created_at DESC, {STATUS_ORDER} DESC LIMIT 1",
        {"target": target, **({} if status is None else {"status": status})})
    return rows[0] if rows else None


def record(ch: ClickHouse, entry: dict, status: str) -> None:
    ch.execute(
        f"INSERT INTO `{ch.database}`.`{MANIFEST}` (publish_id, target_table, gold_table, source_run_id, "
        "source_snapshot_id, staging_table, staging_uuid, status, row_count, totals) VALUES "
        "({publish_id:String}, {target:String}, {gold:String}, {run:String}, {snapshot:Nullable(Int64)}, "
        "{staging:String}, {uuid:UUID}, {status:String}, {rows:UInt64}, {totals:String})",
        {"publish_id": entry["publish_id"], "target": entry["target_table"], "gold": entry["gold_table"],
         "run": entry["source_run_id"],
         "snapshot": "\\N" if entry["source_snapshot_id"] in (None, "") else str(entry["source_snapshot_id"]),
         "staging": entry["staging_table"], "uuid": entry["staging_uuid"], "status": status,
         "rows": str(entry["row_count"]), "totals": entry["totals"]})


def recover(ch: ClickHouse, target: str) -> str | None:
    """Finish or abandon the latest unfinished attempt before starting another one."""
    pending = latest_manifest(ch, target)
    if pending is None or pending["status"] != "prepared":
        return None
    live = table_uuid(ch, target)
    if live == pending["staging_uuid"]:
        # The swap committed but the checkpoint did not. The staging name now holds the old live copy.
        record(ch, pending, "published")
        leftover = table_uuid(ch, pending["staging_table"])
        if leftover is not None and leftover != live:
            drop_if_uuid(ch, pending["staging_table"], leftover)
        return "completed_previous_exchange"
    # Live never received this staging table. Discard it; it was not visible to readers.
    drop_if_uuid(ch, pending["staging_table"], pending["staging_uuid"])
    record(ch, pending, "abandoned")
    return "abandoned_previous_attempt"


def check_staging(ch: ClickHouse, staging: str, expected_rows: int, totals: dict) -> None:
    sums = ", ".join(f"toString(sum(`{name}`)) AS `{name}`" for name in METRICS)
    [row] = ch.rows(f"SELECT toString(count()) AS row_count, toString(uniqExact(business_date, merchant_id)) AS keys, "
                    f"toString(countIf(merchant_id = '')) AS blank_keys, {sums} FROM `{ch.database}`.`{staging}`")
    if int(row["row_count"]) != expected_rows or int(row["keys"]) != expected_rows or int(row["blank_keys"]):
        raise ValueError("ClickHouse staging violates the merchant/date grain or row count")
    actual = {name: row[name] if name in AMOUNTS else int(row[name]) for name in METRICS}
    if actual != totals:
        raise ValueError("ClickHouse staging totals differ from the Gold ledger")


def write_staging(spark, frame, ch: ClickHouse, staging: str, partitions: int) -> None:
    (frame.coalesce(partitions).write.format("jdbc")
     .option("url", ch.jdbc_url).option("dbtable", f"`{ch.database}`.`{staging}`")
     .option("driver", "com.clickhouse.jdbc.Driver")
     .option("user", ch.user).option("password", ch.password)
     # ClickHouse has no JDBC transactions; Spark must not request an isolation level.
     .option("isolationLevel", "NONE").option("batchsize", "10000")
     .mode("append").save())


def compare_rows(spark, frame, ch: ClickHouse, staging: str) -> None:
    """Row-level check of what ClickHouse stored against the pinned Iceberg rows."""
    from pyspark.sql import functions as F

    stored = (spark.read.format("jdbc").option("url", ch.jdbc_url)
              .option("dbtable", f"`{ch.database}`.`{staging}`")
              .option("driver", "com.clickhouse.jdbc.Driver")
              .option("user", ch.user).option("password", ch.password).load())
    stored = stored.select(*[F.col(name).cast(frame.schema[name].dataType).alias(name) for name in COLUMNS])
    if stored.exceptAll(frame).limit(1).count() or frame.exceptAll(stored).limit(1).count():
        raise ValueError("ClickHouse staging rows differ from the pinned Gold snapshot")


def exchange(ch: ClickHouse, staging: str, target: str) -> None:
    ch.execute(f"EXCHANGE TABLES `{ch.database}`.`{staging}` AND `{ch.database}`.`{target}`")


def publish(spark, *, gold_namespace: str = "gold", clickhouse_database: str = "serving",
            storage_policy: str = DEFAULT_STORAGE_POLICY, write_partitions: int = 1,
            ch: ClickHouse | None = None) -> dict:
    from pyspark import StorageLevel

    namespace = identifier(gold_namespace)
    policy = identifier(storage_policy)
    if write_partitions < 1:
        raise ValueError("write_partitions must be positive")
    ch = ch or ClickHouse.from_env(clickhouse_database)
    gold_table = f"lakehouse.{namespace}.{MART}"
    target = MART
    run = completed_daily_run(spark, gold_table, f"lakehouse.{namespace}._materializations")
    snapshot = run["output_snapshot_id"]
    ledger = json.loads(run["reconciliation"])

    ensure_serving(ch)
    ensure_storage_policy(ch, policy)
    recovery = recover(ch, target)
    live = table_uuid(ch, target)
    current = latest_manifest(ch, target, "published")
    if current is not None and current["gold_table"] != gold_table:
        raise ValueError("ClickHouse target belongs to another Gold dataset; use another ClickHouse database")
    if live is not None:
        if current is None or current["staging_uuid"] != live:
            raise ValueError("live ClickHouse table changed outside the publisher; inspect it before retrying")
        if table_columns(ch, target) != expected_columns(ch):
            raise ValueError("live ClickHouse table schema differs from the publisher schema")
        if (current["source_snapshot_id"] == (None if snapshot is None else str(snapshot))
                and table_storage_policy(ch, target) == policy):
            return {"status": "already_published", "recovery": recovery, "publish_id": current["publish_id"],
                    "target_table": f"{ch.database}.{target}", "storage_policy": policy,
                    "source_run_id": current["source_run_id"], "source_snapshot_id": snapshot,
                    "live_uuid": live, "row_count": int(current["row_count"])}

    daily = None
    try:
        daily = (spark.read.option("snapshot-id", str(snapshot)).table(gold_table)
                 if snapshot is not None else spark.table(gold_table).limit(0))
        daily = daily.select(*COLUMNS).persist(StorageLevel.MEMORY_AND_DISK)
        row_count = daily.count()
        totals = total_metrics(daily)
        if row_count != run["row_count"] or not ledger.get("ok") or ledger.get("totals") != totals:
            raise ValueError("Gold snapshot does not match its completed ledger run")

        publish_id = uuid.uuid4().hex
        staging = f"{target}__staging_{publish_id[:12]}"
        ch.execute(mart_ddl(ch.database, staging, policy))
        write_staging(spark, daily, ch, staging, write_partitions)
        check_staging(ch, staging, row_count, totals)
        compare_rows(spark, daily, ch, staging)
        entry = {"publish_id": publish_id, "target_table": target, "gold_table": gold_table,
                 "source_run_id": run["run_id"], "source_snapshot_id": snapshot, "staging_table": staging,
                 "staging_uuid": table_uuid(ch, staging), "row_count": row_count,
                 "totals": json.dumps(totals, sort_keys=True)}
        # Durable intent first: a crash after the swap is then recognised by the live UUID.
        record(ch, entry, "prepared")
        if live is None:
            ch.execute(mart_ddl(ch.database, target, policy).replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1))
        exchange(ch, staging, target)
        if table_uuid(ch, target) != entry["staging_uuid"]:
            raise ValueError("EXCHANGE TABLES did not install the verified staging table")
        record(ch, entry, "published")
        previous = table_uuid(ch, staging)
        if previous is not None:
            drop_if_uuid(ch, staging, previous)
        return {"status": "published", "recovery": recovery, "publish_id": publish_id,
                "target_table": f"{ch.database}.{target}", "storage_policy": policy,
                "source_run_id": run["run_id"], "source_snapshot_id": snapshot,
                "live_uuid": entry["staging_uuid"], "row_count": row_count, "totals": totals}
    finally:
        if daily is not None:
            daily.unpersist()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-namespace", default="gold")
    parser.add_argument("--clickhouse-database", default=os.environ.get("CLICKHOUSE_DB", "serving"))
    parser.add_argument("--storage-policy", default=os.environ.get("CLICKHOUSE_STORAGE_POLICY", DEFAULT_STORAGE_POLICY),
                        help="ClickHouse MergeTree storage_policy (e.g. s3_cached or default)")
    parser.add_argument("--write-partitions", type=int, default=1,
                        help="Spark partitions writing staging; each one sends separate inserts")
    add_report_argument(parser)
    args = parser.parse_args(argv)
    try:
        identifier(args.gold_namespace)
        identifier(args.clickhouse_database)
        identifier(args.storage_policy)
    except ValueError as exc:
        parser.error(str(exc))
    if args.write_partitions < 1:
        parser.error("--write-partitions must be positive")
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("bank-sim-clickhouse-publish").getOrCreate()
    try:
        report = publish(spark, gold_namespace=args.gold_namespace, clickhouse_database=args.clickhouse_database,
                         storage_policy=args.storage_policy, write_partitions=args.write_partitions)
        emit_report(report, orchestration=args.orchestration_report)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
