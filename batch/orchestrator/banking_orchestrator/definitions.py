import json
import os
from typing import Optional

import dagster as dg

from .spark import SparkJobs, silver_batches, snapshot_id, snapshot_map

BRONZE_TABLES = ("customers", "merchants", "accounts", "transactions")
SILVER_TABLES = ("dim_customers", "dim_merchants", "dim_accounts", "fact_transactions")
LANDING_ASSETS = [dg.AssetKey(["landing", table]) for table in BRONZE_TABLES]
BRONZE_ASSETS = [dg.AssetKey(["bronze", table]) for table in BRONZE_TABLES]
SILVER_ASSETS = [dg.AssetKey(["silver", table]) for table in SILVER_TABLES]
DAILY_MERCHANT = dg.AssetKey(["gold", "daily_merchant_performance"])
ROLLUP_ASSETS = [dg.AssetKey(["gold", table])
                 for table in ("daily_platform_performance", "monthly_merchant_performance")]
MONTHLY_TOP = dg.AssetKey(["gold", "monthly_top_transactions"])
SERVING_DAILY_MERCHANT = dg.AssetKey(["serving", "daily_merchant_performance"])
BUSINESS_TIMEZONE = "Asia/Ho_Chi_Minh"
# Dagster partitions are only an orchestration index. The Spark job owns the Iceberg
# overwrite predicate and the Vietnam business-date derivation from occurred_at.
DAILY_PARTITIONS = dg.DailyPartitionsDefinition(
    start_date=os.environ.get("BANKING_PARTITIONS_START", "2026-11-01"), timezone=BUSINESS_TIMEZONE,
)


@dg.multi_asset(
    specs=[
        dg.AssetSpec(key, group_name="landing", kinds={"python", "postgres", "s3"})
        for key in LANDING_ASSETS
    ],
    can_subset=True,
    description="Extract PostgreSQL tables directly to Raw S3 Landing as immutable Parquet + manifest without Spark.",
)
def extract_landing(context: dg.AssetExecutionContext, spark: SparkJobs):
    selected = set(context.selected_asset_keys)
    for key in LANDING_ASSETS:
        if key not in selected:
            continue
        table = key.path[-1]
        mode = "full" if table in ("customers", "merchants") else spark.load_mode
        report = spark.extract_landing(
            context, table, mode=mode, overlap_minutes=spark.overlap_minutes,
        )
        yield dg.MaterializeResult(asset_key=key, metadata={
            "s3_data_uri": f"s3://{report['bucket']}/{report['data_key']}",
            "s3_manifest_uri": f"s3://{report['bucket']}/{report['manifest_key']}",
            "batch_id": report["batch_id"],
            "mode": report["mode"],
            "row_count": report["row_count"],
            "watermark": report["watermark"],
            "data_sha256": report["data_sha256"],
        })


@dg.multi_asset(
    specs=[
        dg.AssetSpec(bronze, deps=[landing], group_name="bronze", kinds={"spark", "s3", "iceberg"})
        for landing, bronze in zip(LANDING_ASSETS, BRONZE_ASSETS, strict=True)
    ],
    can_subset=True,
    description="Consume unloaded Raw S3 Landing batches into Iceberg Bronze without querying PostgreSQL.",
)
def load_bronze(context: dg.AssetExecutionContext, spark: SparkJobs):
    selected = set(context.selected_asset_keys)
    for key in BRONZE_ASSETS:
        if key not in selected:
            continue
        table = key.path[-1]
        report = spark.submit(
            context,
            f"load_{table}_bronze.py",
            "--source-type", "landing",
            "--landing-bucket", spark.landing_bucket,
            "--landing-prefix", spark.namespace("landing"),
            "--namespace", spark.namespace("bronze"),
        )
        yield dg.MaterializeResult(asset_key=key, metadata={
            "table": spark.table("bronze", table),
            "status": report.get("status", "loaded"),
            "batches_loaded": report.get("batches_loaded", 1),
            "batch_id": report["batch_id"],
            "mode": report["mode"],
            "row_count": report["row_count"],
            "snapshot_id": snapshot_id(report["snapshot_id"]),
            "watermark": report["watermark"],
        })


@dg.multi_asset(
    specs=[
        dg.AssetSpec(silver, deps=[bronze], group_name="silver", kinds={"spark", "iceberg"})
        for bronze, silver in zip(BRONZE_ASSETS, SILVER_ASSETS, strict=True)
    ],
    description="Process accepted Bronze batches in one Spark job with a shared Silver checkpoint.",
)
def load_silver(context: dg.AssetExecutionContext, spark: SparkJobs):
    report = spark.submit(
        context, "silver_loader.py", "--table", "all", "--bronze-namespace", spark.namespace("bronze"),
        "--silver-namespace", spark.namespace("silver"),
    )
    batches = silver_batches(report["batches"])
    for key in SILVER_ASSETS:
        target = spark.table("silver", key.path[-1])
        table_batches = [batch for batch in batches if batch["silver_table"] == target]
        processed = [batch for batch in table_batches if not batch["skipped"]]
        yield dg.MaterializeResult(asset_key=key, metadata={
            "table": target,
            "snapshot_id": snapshot_id(report["tables"][target]["snapshot_id"]),
            "input_rows": sum(batch["input_rows"] for batch in processed),
            "upsert_rows": sum(batch["upsert_rows"] for batch in processed),
            "quarantined_rows": sum(batch["quarantined_rows"] for batch in table_batches),
            "skipped_batches": len(table_batches) - len(processed),
            "processed_batches": dg.MetadataValue.json(processed),
        })


@dg.asset_check(
    asset=SILVER_ASSETS[-1], additional_deps=SILVER_ASSETS[:-1], blocking=True,
    description="Check the four Silver snapshots, quarantine, and batch checkpoints before Gold.",
)
def silver_quality(context: dg.AssetCheckExecutionContext, spark: SparkJobs) -> dg.AssetCheckResult:
    report = spark.submit(
        context, "silver_quality.py", "--namespace", spark.namespace("silver"),
        "--require-processed", allow_quality_failure=True,
    )
    processing = report["processing_violations"]
    violations = report["violations"]
    snapshots = report["snapshots"]
    if (report["namespace"] != spark.namespace("silver")
            or set(snapshots) != {spark.table("silver", table) for table in SILVER_TABLES}
            or len(violations) != 16
            or set(processing) != {"quarantined_rows", "uncheckpointed_batches"}):
        raise dg.Failure("Silver quality returned an incomplete report or a different namespace.")
    return dg.AssetCheckResult(
        passed=report["ok"] is True and not any(violations.values()) and not any(processing.values()),
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "snapshots": dg.MetadataValue.json(snapshot_map(snapshots)),
            "violations": dg.MetadataValue.json(violations),
            "pending_transactions": report["pending_transactions"],
            **processing,
        },
    )


def gold_metadata(record: dict) -> dict:
    sources = json.loads(record["source_snapshots"])
    return {
        "table": record["target_table"],
        "run_id": record["run_id"],
        "input_id": record["input_id"],
        "source_snapshots": dg.MetadataValue.json(snapshot_map(sources)),
        "snapshot_id": snapshot_id(record["output_snapshot_id"]),
        "row_count": record["row_count"],
        "reconciliation": dg.MetadataValue.json(record["reconciliation"]),
    }


def serving_metadata(report: dict) -> dict:
    metadata = {
        "table": report["target_table"],
        "status": report["status"],
        "storage_policy": report.get("storage_policy", "default"),
        "publish_id": report["publish_id"],
        "source_run_id": report["source_run_id"],
        "source_snapshot_id": snapshot_id(report["source_snapshot_id"]),
        "live_uuid": report["live_uuid"],
        "row_count": report["row_count"],
        "recovery": report["recovery"],
    }
    if "totals" in report:
        metadata["totals"] = dg.MetadataValue.json(report["totals"])
    return metadata


def checked_snapshot_args(context: dg.AssetExecutionContext) -> list[str]:
    # A from-failure retry or a direct asset run may have no evaluation in this run.
    # Spark always pins and validates its own inputs before committing Gold.
    events = context.instance.get_records_for_run(
        context.run.run_id, of_type=dg.DagsterEventType.ASSET_CHECK_EVALUATION,
    )
    for event in events.records:
        check = event.event_log_entry.asset_check_evaluation
        if check.asset_key == SILVER_ASSETS[-1] and check.check_name == "silver_quality":
            snapshots = {table: None if value is None else int(value)
                         for table, value in check.metadata["snapshots"].value.items()}
            return ["--source-snapshots", json.dumps(snapshots, sort_keys=True)]
    return []


class DailyGoldConfig(dg.Config):
    # Optional. Snapshot IDs are strings because Iceberg IDs exceed JavaScript's safe integers.
    pinned_snapshots: Optional[dict[str, Optional[str]]] = None


def partition_range(context: dg.AssetExecutionContext) -> tuple[str, str] | None:
    """Return the inclusive business-date range, or None for a full-table run."""
    if context.has_partition_key_range:
        selected = context.partition_key_range
        return selected.start, selected.end
    if context.has_partition_key:
        return context.partition_key, context.partition_key
    return None


def pinned_snapshot_args(spark: SparkJobs, pinned: dict[str, Optional[str]]) -> list[str]:
    expected = {spark.table("silver", table) for table in SILVER_TABLES}
    if set(pinned) != expected:
        raise dg.Failure("pinned_snapshots must name exactly the four Silver tables of this dataset.")
    snapshots = {}
    for table, value in pinned.items():
        if value is not None and not (value.isascii() and value.isdigit()):
            raise dg.Failure(f"Pinned snapshot for {table} must be a numeric Iceberg snapshot ID or null.")
        snapshots[table] = None if value is None else int(value)
    return ["--pinned-snapshots", json.dumps(snapshots, sort_keys=True)]


@dg.asset(
    key=DAILY_MERCHANT, deps=SILVER_ASSETS, group_name="gold", kinds={"spark", "iceberg"},
    partitions_def=DAILY_PARTITIONS, backfill_policy=dg.BackfillPolicy.single_run(),
)
def daily_merchant_performance(
    context: dg.AssetExecutionContext, spark: SparkJobs, config: DailyGoldConfig,
) -> dg.MaterializeResult:
    """Reconcile and publish the merchant × Vietnam business day mart on Iceberg.

    Without a partition selection the whole table is rebuilt. A selected partition range is one
    Spark run that replaces only those business dates, from current Silver snapshots after the
    quality gate, or from saved snapshots when `pinned_snapshots` is configured.
    """
    selected = partition_range(context)
    scope = [] if selected is None else ["--start-date", selected[0], "--end-date", selected[1]]
    inputs = (pinned_snapshot_args(spark, config.pinned_snapshots) if config.pinned_snapshots is not None
              else checked_snapshot_args(context))
    record = spark.submit(
        context, "gold_daily_merchant.py", "--silver-namespace", spark.namespace("silver"),
        "--gold-namespace", spark.namespace("gold"), *scope, *inputs,
    )
    metadata = gold_metadata(record)
    reconciliation = record["reconciliation"]
    if isinstance(reconciliation, dict) and reconciliation.get("mode") == "date_range":
        metadata.update({
            "mode": "date_range",
            "start_date": reconciliation["start_date"],
            "end_date": reconciliation["end_date"],
            "slice_row_count": reconciliation["slice_row_count"],
            "pinned_snapshots": reconciliation["pinned_snapshots"],
        })
    else:
        metadata["mode"] = "full"
    return dg.MaterializeResult(metadata=metadata)


@dg.multi_asset(
    specs=[dg.AssetSpec(key, deps=[DAILY_MERCHANT], group_name="gold", kinds={"spark", "iceberg"})
           for key in ROLLUP_ASSETS],
    description="Publish two rollups from one completed daily merchant snapshot.",
)
def gold_rollups(context: dg.AssetExecutionContext, spark: SparkJobs):
    report = spark.submit(context, "gold_rollups.py", "--gold-namespace", spark.namespace("gold"))
    for key in ROLLUP_ASSETS:
        yield dg.MaterializeResult(asset_key=key, metadata=gold_metadata(report["tables"][key.path[-1]]))


@dg.asset(key=MONTHLY_TOP, deps=[DAILY_MERCHANT, *SILVER_ASSETS[-2:]],
          group_name="gold", kinds={"spark", "iceberg"})
def monthly_top_transactions(context: dg.AssetExecutionContext, spark: SparkJobs) -> dg.MaterializeResult:
    """Rank transactions from the Silver snapshots recorded by daily Gold."""
    record = spark.submit(context, "gold_monthly_top_transactions.py", "--gold-namespace", spark.namespace("gold"))
    return dg.MaterializeResult(metadata=gold_metadata(record))


@dg.asset(key=SERVING_DAILY_MERCHANT, deps=[DAILY_MERCHANT],
          group_name="serving", kinds={"spark", "clickhouse"})
def serving_daily_merchant_performance(context: dg.AssetExecutionContext, spark: SparkJobs) -> dg.MaterializeResult:
    """Publish the latest completed daily Gold snapshot from Iceberg to native ClickHouse."""
    report = spark.submit(
        context, "publish_clickhouse.py", "--gold-namespace", spark.namespace("gold"),
        "--clickhouse-database", spark.serving_database(),
        "--storage-policy", spark.clickhouse_storage_policy,
    )
    return dg.MaterializeResult(metadata=serving_metadata(report))


banking_extract_landing = dg.define_asset_job(
    "banking_extract_landing",
    selection=dg.AssetSelection.assets(extract_landing),
    description="Extract PostgreSQL tables directly to Raw S3 Landing without Spark or Iceberg.",
)
banking_load_from_landing = dg.define_asset_job(
    "banking_load_from_landing",
    selection=dg.AssetSelection.assets(load_bronze, load_silver, daily_merchant_performance),
    description="Resume from Raw S3 Landing into Bronze, Silver, quality gate, and daily Gold without touching PostgreSQL.",
)
banking_daily = dg.define_asset_job(
    "banking_daily",
    selection=dg.AssetSelection.assets(extract_landing, load_bronze, load_silver, daily_merchant_performance),
    description="Extract PostgreSQL to S3 Landing, load Bronze and Silver, validate Silver, and publish daily Gold.",
)
banking_rebuild = dg.define_asset_job(
    "banking_rebuild", selection=dg.AssetSelection.assets(load_silver, daily_merchant_performance),
    description="Resume using accepted Bronze batches already in Iceberg.",
)
banking_refresh_gold = dg.define_asset_job(
    "banking_refresh_gold",
    selection=dg.AssetSelection.assets(daily_merchant_performance) | dg.AssetSelection.checks(silver_quality),
    description="Validate current Silver snapshots and rebuild daily Gold using the same saved inputs.",
)
banking_gold_marts = dg.define_asset_job(
    "banking_gold_marts", selection=dg.AssetSelection.assets(gold_rollups, monthly_top_transactions),
    description="Build the remaining Gold marts using the latest completed daily Gold ledger entry.",
)
banking_gold_backfill = dg.define_asset_job(
    "banking_gold_backfill", selection=dg.AssetSelection.assets(daily_merchant_performance),
    description="Replace selected Vietnam business dates in daily Gold from Silver; select one or more partitions.",
)
banking_publish_serving = dg.define_asset_job(
    "banking_publish_serving", selection=dg.AssetSelection.assets(serving_daily_merchant_performance),
    description="Publish the latest completed daily Gold snapshot from Iceberg to native ClickHouse.",
)
banking_batch = dg.define_asset_job(
    "banking_batch", selection=dg.AssetSelection.all(),
    description="Run S3 Landing extraction, Bronze/Silver load, quality gate, all four Gold marts, and ClickHouse publication.",
)
banking_schedule = dg.ScheduleDefinition(
    name="banking_batch_daily", job=banking_batch, cron_schedule="0 2 * * *",
    execution_timezone="Asia/Ho_Chi_Minh", default_status=dg.DefaultScheduleStatus.STOPPED,
)

defs = dg.Definitions(
    assets=[extract_landing, load_bronze, load_silver, daily_merchant_performance,
            gold_rollups, monthly_top_transactions, serving_daily_merchant_performance],
    asset_checks=[silver_quality],
    jobs=[banking_extract_landing, banking_load_from_landing, banking_daily,
          banking_rebuild, banking_refresh_gold, banking_gold_marts,
          banking_gold_backfill, banking_publish_serving, banking_batch],
    schedules=[banking_schedule],
    resources={"spark": SparkJobs(
        namespace_suffix=os.environ.get("BANKING_NAMESPACE_SUFFIX", "m4"),
        load_mode=os.environ.get("BANKING_LOAD_MODE", "full"),
        overlap_minutes=int(os.environ.get("BANKING_OVERLAP_MINUTES", "5")),
        landing_bucket=os.environ.get("BANKING_LANDING_BUCKET", "landing"),
        clickhouse_database=os.environ.get("BANKING_CLICKHOUSE_DATABASE") or None,
        clickhouse_storage_policy=os.environ.get("BANKING_CLICKHOUSE_STORAGE_POLICY", "s3_cached"),
    )},
    executor=dg.in_process_executor,
)
