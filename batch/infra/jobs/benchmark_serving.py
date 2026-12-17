"""Benchmark identical analytical queries on Gold Iceberg (Spark SQL) vs ClickHouse.

Verifies first that both engines read the exact same completed Gold snapshot and return
identical row-for-row results (0 VND discrepancy), then records cold/warm client latency,
ClickHouse server-side read_rows/read_bytes from system.query_log, storage footprint, and
optional batch publication latency so serving trade-offs are grounded in measurements.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from bronze_loader import identifier
from gold_daily_merchant import MART, parse_business_date, resolve_date_range
from gold_rollups import completed_daily_run
from job_reporting import add_report_argument, emit_report
from publish_clickhouse import ClickHouse, latest_manifest, publish, table_storage_policy, table_uuid


def normalize_rows(rows: list[dict]) -> list[dict]:
    normalized = []
    for row in rows:
        item = {}
        for key, value in row.items():
            if value is None:
                item[key] = None
            elif key.endswith("_vnd"):
                item[key] = str(value)
            elif key in ("business_date", "merchant_id"):
                item[key] = str(value)
            else:
                item[key] = int(value)
        normalized.append(item)
    return normalized


def summarize_timings(samples_ms: list[float]) -> dict:
    if not samples_ms:
        raise ValueError("samples_ms must not be empty")
    cold = round(samples_ms[0], 2)
    warm = samples_ms[1:] if len(samples_ms) > 1 else samples_ms
    return {
        "cold_ms": cold,
        "warm_median_ms": round(statistics.median(warm), 2),
        "warm_min_ms": round(min(warm), 2),
        "warm_max_ms": round(max(warm), 2),
        "samples_ms": [round(val, 2) for val in samples_ms],
    }


def query_specs(spark_view: str, ch_table: str, start_date: str, end_date: str) -> list[dict]:
    return [
        {
            "name": "count_sum",
            "description": "Full-table row count, transaction counts, and VND payment/refund/net sums",
            "spark_sql": f"""
                SELECT COUNT(*) AS row_count,
                       COALESCE(SUM(transaction_count), 0) AS transaction_count,
                       COALESCE(SUM(payment_count), 0) AS payment_count,
                       COALESCE(SUM(refund_count), 0) AS refund_count,
                       COALESCE(SUM(payment_amount_vnd), CAST(0 AS DECIMAL(38, 0))) AS payment_amount_vnd,
                       COALESCE(SUM(refund_amount_vnd), CAST(0 AS DECIMAL(38, 0))) AS refund_amount_vnd,
                       COALESCE(SUM(net_amount_vnd), CAST(0 AS DECIMAL(38, 0))) AS net_amount_vnd
                FROM {spark_view}
            """,
            "clickhouse_sql": f"""
                SELECT toInt64(count()) AS row_count,
                       toInt64(sum(t.transaction_count)) AS transaction_count,
                       toInt64(sum(t.payment_count)) AS payment_count,
                       toInt64(sum(t.refund_count)) AS refund_count,
                       toString(sum(t.payment_amount_vnd)) AS payment_amount_vnd,
                       toString(sum(t.refund_amount_vnd)) AS refund_amount_vnd,
                       toString(sum(t.net_amount_vnd)) AS net_amount_vnd
                FROM {ch_table} AS t
            """,
        },
        {
            "name": "top_merchants",
            "description": "Top 10 attributed merchants ranked by net VND revenue",
            "spark_sql": f"""
                SELECT merchant_id,
                       SUM(CASE WHEN payment_count > 0 THEN 1 ELSE 0 END) AS active_days,
                       SUM(payment_count) AS payment_count,
                       SUM(refund_count) AS refund_count,
                       SUM(payment_amount_vnd) AS payment_amount_vnd,
                       SUM(refund_amount_vnd) AS refund_amount_vnd,
                       SUM(net_amount_vnd) AS net_amount_vnd
                FROM {spark_view}
                WHERE merchant_id <> '__unattributed__'
                GROUP BY merchant_id
                ORDER BY net_amount_vnd DESC, merchant_id ASC
                LIMIT 10
            """,
            "clickhouse_sql": f"""
                SELECT t.merchant_id AS merchant_id,
                       toInt64(countIf(t.payment_count > 0)) AS active_days,
                       toInt64(sum(t.payment_count)) AS payment_count,
                       toInt64(sum(t.refund_count)) AS refund_count,
                       toString(sum(t.payment_amount_vnd)) AS payment_amount_vnd,
                       toString(sum(t.refund_amount_vnd)) AS refund_amount_vnd,
                       toString(sum(t.net_amount_vnd)) AS net_amount_vnd
                FROM {ch_table} AS t
                WHERE t.merchant_id != '__unattributed__'
                GROUP BY t.merchant_id
                ORDER BY sum(t.net_amount_vnd) DESC, t.merchant_id ASC
                LIMIT 10
            """,
        },
        {
            "name": "date_range",
            "description": f"Daily platform revenue & active merchants in [{start_date}, {end_date}]",
            "spark_sql": f"""
                SELECT CAST(business_date AS STRING) AS business_date,
                       SUM(CASE WHEN merchant_id <> '__unattributed__' AND payment_count > 0 THEN 1 ELSE 0 END)
                         AS active_merchants,
                       SUM(transaction_count) AS transaction_count,
                       SUM(payment_amount_vnd) AS payment_amount_vnd,
                       SUM(refund_amount_vnd) AS refund_amount_vnd,
                       SUM(net_amount_vnd) AS net_amount_vnd
                FROM {spark_view}
                WHERE business_date BETWEEN DATE '{start_date}' AND DATE '{end_date}'
                GROUP BY business_date
                ORDER BY business_date ASC
            """,
            "clickhouse_sql": f"""
                SELECT toString(t.business_date) AS business_date,
                       toInt64(countIf(t.merchant_id != '__unattributed__' AND t.payment_count > 0)) AS active_merchants,
                       toInt64(sum(t.transaction_count)) AS transaction_count,
                       toString(sum(t.payment_amount_vnd)) AS payment_amount_vnd,
                       toString(sum(t.refund_amount_vnd)) AS refund_amount_vnd,
                       toString(sum(t.net_amount_vnd)) AS net_amount_vnd
                FROM {ch_table} AS t
                WHERE t.business_date BETWEEN toDate('{start_date}') AND toDate('{end_date}')
                GROUP BY t.business_date
                ORDER BY t.business_date ASC
            """,
        },
    ]


def ch_query_with_id(ch: ClickHouse, sql: str, query_id: str) -> list[dict]:
    params = urlencode({"database": ch.database, "query_id": query_id})
    req = Request(ch.base + "?" + params, data=(sql + " FORMAT JSON").encode(), headers=ch.headers)
    try:
        with urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode())["data"]
    except HTTPError as exc:
        detail = exc.read().decode(errors="replace").strip()[:500]
        raise RuntimeError(f"ClickHouse benchmark query failed: {detail}") from None
    except URLError as exc:
        raise RuntimeError(f"ClickHouse is unreachable at {ch.base}: {exc.reason}") from None


def read_query_logs(ch: ClickHouse, query_ids: list[str]) -> dict:
    ch.execute("SYSTEM FLUSH LOGS")
    quoted = ", ".join(f"'{qid}'" for qid in query_ids)
    rows = ch.rows(
        "SELECT query_id, toInt64(query_duration_ms) AS duration_ms, "
        "toInt64(read_rows) AS read_rows, toInt64(read_bytes) AS read_bytes, "
        "toInt64(memory_usage) AS memory_bytes, "
        "toInt64(ProfileEvents['S3GetObject']) AS s3_get_requests, "
        "toInt64(ProfileEvents['CachedReadBufferReadFromSourceBytes']) AS s3_source_bytes, "
        "toInt64(ProfileEvents['CachedReadBufferReadFromCacheBytes']) AS ssd_cache_bytes "
        f"FROM system.query_log WHERE type = 'QueryFinish' AND query_id IN ({quoted})"
    )
    if not rows:
        return {}
    by_id = {row["query_id"]: row for row in rows}
    ordered = [by_id[qid] for qid in query_ids if qid in by_id]
    if not ordered:
        return {}
    cold_row = ordered[0]
    warm_rows = ordered[1:] if len(ordered) > 1 else ordered
    warm_durations = [int(r["duration_ms"]) for r in warm_rows]
    return {
        "server_cold_ms": int(cold_row["duration_ms"]),
        "server_median_ms": round(statistics.median(warm_durations), 2),
        "read_rows": int(ordered[-1]["read_rows"]),
        "read_bytes": int(ordered[-1]["read_bytes"]),
        "peak_memory_bytes": max(int(r["memory_bytes"]) for r in ordered),
        "cold_s3_get_requests": int(cold_row["s3_get_requests"]),
        "cold_s3_source_bytes": int(cold_row["s3_source_bytes"]),
        "cold_ssd_cache_bytes": int(cold_row["ssd_cache_bytes"]),
        "warm_s3_get_requests": int(warm_rows[-1]["s3_get_requests"]),
        "warm_s3_source_bytes": int(warm_rows[-1]["s3_source_bytes"]),
        "warm_ssd_cache_bytes": int(warm_rows[-1]["ssd_cache_bytes"]),
    }


def storage_profile(spark, gold_table: str, snapshot: int | None, ch: ClickHouse) -> dict:
    from pyspark.sql import functions as F

    iceberg_files = {"file_count": 0, "file_size_bytes": 0, "record_count": 0}
    if snapshot is not None:
        stats = (spark.read.option("snapshot-id", str(snapshot)).table(f"{gold_table}.files")
                 .agg(F.count("*").alias("files"),
                      F.coalesce(F.sum("file_size_in_bytes"), F.lit(0)).alias("bytes"),
                      F.coalesce(F.sum("record_count"), F.lit(0)).alias("records"))
                 .first())
        iceberg_files = {
            "file_count": int(stats["files"]),
            "file_size_bytes": int(stats["bytes"]),
            "record_count": int(stats["records"]),
        }
    [ch_parts] = ch.rows(
        "SELECT toInt64(count()) AS active_parts, toInt64(coalesce(sum(rows), 0)) AS rows, "
        "toInt64(coalesce(sum(marks), 0)) AS marks, "
        "toInt64(coalesce(sum(bytes_on_disk), 0)) AS bytes_on_disk, "
        "toInt64(coalesce(sum(data_uncompressed_bytes), 0)) AS uncompressed_bytes "
        "FROM system.parts WHERE database = {db:String} AND table = {t:String} AND active = 1",
        {"db": ch.database, "t": MART},
    )
    disks = [row["disk_name"] for row in ch.rows(
        "SELECT DISTINCT disk_name FROM system.parts WHERE database = {db:String} AND table = {t:String} "
        "AND active = 1 ORDER BY disk_name",
        {"db": ch.database, "t": MART},
    )]
    [cache_stats] = ch.rows(
        "SELECT toInt64(count()) AS cached_segments, toInt64(coalesce(sum(size), 0)) AS cached_bytes "
        "FROM system.filesystem_cache"
    )
    return {
        "iceberg": iceberg_files,
        "clickhouse": {
            "storage_policy": table_storage_policy(ch, MART),
            "disks": disks,
            **{key: int(value) for key, value in ch_parts.items()},
            "filesystem_cache": {key: int(value) for key, value in cache_stats.items()},
        },
    }


def measure_publish_cost(spark, gold_namespace: str, base_ch: ClickHouse, storage_policy: str) -> dict:
    scratch_db = f"serving_bench_{uuid.uuid4().hex[:16]}"
    scratch_ch = ClickHouse(base_ch.base.split("://")[1].split(":")[0],
                            int(base_ch.base.rsplit(":", 1)[1].rstrip("/")),
                            base_ch.user, base_ch.password, scratch_db)
    try:
        started = time.perf_counter()
        first = publish(spark, gold_namespace=gold_namespace, storage_policy=storage_policy, ch=scratch_ch)
        cold_publish_ms = round((time.perf_counter() - started) * 1000.0, 2)

        started = time.perf_counter()
        noop = publish(spark, gold_namespace=gold_namespace, storage_policy=storage_policy, ch=scratch_ch)
        idempotent_check_ms = round((time.perf_counter() - started) * 1000.0, 2)
        return {
            "storage_policy": storage_policy,
            "full_publish_ms": cold_publish_ms,
            "noop_recheck_ms": idempotent_check_ms,
            "published_rows": first["row_count"],
            "noop_status": noop["status"],
        }
    finally:
        scratch_ch.execute(f"DROP DATABASE IF EXISTS `{scratch_db}` SYNC", database=False)


def run_benchmark(spark, *, gold_namespace: str = "gold", clickhouse_database: str = "serving",
                  start_date: str = "2026-11-05", end_date: str = "2026-11-11",
                  iterations: int = 5, measure_publish: bool = False,
                  ch: ClickHouse | None = None) -> dict:
    namespace = identifier(gold_namespace)
    if iterations < 2:
        raise ValueError("iterations must be at least 2 (1 cold + >=1 warm)")
    resolve_date_range(start_date=start_date, end_date=end_date)
    parse_business_date(start_date)
    parse_business_date(end_date)

    ch = ch or ClickHouse.from_env(clickhouse_database)
    gold_table = f"lakehouse.{namespace}.{MART}"
    ledger = f"lakehouse.{namespace}._materializations"
    run = completed_daily_run(spark, gold_table, ledger)
    snapshot = run["output_snapshot_id"]

    published = latest_manifest(ch, MART, "published")
    live = table_uuid(ch, MART)
    if (published is None or live is None or published["staging_uuid"] != live
            or published["gold_table"] != gold_table
            or published["source_snapshot_id"] != (None if snapshot is None else str(snapshot))):
        raise ValueError("ClickHouse live table does not match the latest completed Gold snapshot; "
                         "run publish_clickhouse.py first")

    view = f"bench_daily_gold_{uuid.uuid4().hex[:12]}"
    frame = (spark.read.option("snapshot-id", str(snapshot)).table(gold_table)
             if snapshot is not None else spark.table(gold_table).limit(0))
    frame.createOrReplaceTempView(view)
    ch_table = f"`{ch.database}`.`{MART}`"
    try:
        distinct_stats = spark.sql(
            f"SELECT COUNT(*) AS rows, COUNT(DISTINCT business_date) AS days, "
            f"COUNT(DISTINCT CASE WHEN merchant_id <> '__unattributed__' THEN merchant_id END) AS merchants "
            f"FROM {view}"
        ).first()
        storage = storage_profile(spark, gold_table, snapshot, ch)
        queries_report = {}

        for spec in query_specs(view, ch_table, start_date, end_date):
            spark_times = []
            spark_rows = None
            for _ in range(iterations):
                t0 = time.perf_counter()
                collected = [row.asDict() for row in spark.sql(spec["spark_sql"]).collect()]
                spark_times.append((time.perf_counter() - t0) * 1000.0)
                if spark_rows is None:
                    spark_rows = normalize_rows(collected)

            ch_times = []
            ch_qids = []
            ch_rows = None
            live_policy = storage["clickhouse"]["storage_policy"]
            if live_policy and live_policy != "default":
                # Force iteration 0 to fetch directly from ClickHouse S3 (true cold miss),
                # while iterations 1..N-1 read through the local SSD filesystem cache.
                ch.execute("SYSTEM DROP FILESYSTEM CACHE")
            for _ in range(iterations):
                qid = f"bench_{spec['name']}_{uuid.uuid4().hex}"
                ch_qids.append(qid)
                t0 = time.perf_counter()
                fetched = ch_query_with_id(ch, spec["clickhouse_sql"], qid)
                ch_times.append((time.perf_counter() - t0) * 1000.0)
                if ch_rows is None:
                    ch_rows = normalize_rows(fetched)

            if spark_rows != ch_rows:
                raise ValueError(f"Benchmark query '{spec['name']}' results differ between Spark SQL and ClickHouse")

            spark_summary = summarize_timings(spark_times)
            ch_summary = summarize_timings(ch_times)
            ch_server = read_query_logs(ch, ch_qids)
            queries_report[spec["name"]] = {
                "description": spec["description"],
                "result_rows": len(spark_rows),
                "results_match": True,
                "spark_sql": spark_summary,
                "clickhouse": {**ch_summary, **ch_server},
                "warm_speedup_x": round(
                    spark_summary["warm_median_ms"] / max(ch_summary["warm_median_ms"], 0.01), 1
                ),
            }

        # Refresh storage profile after queries so filesystem_cache reflects warm cached bytes.
        report_storage = storage_profile(spark, gold_table, snapshot, ch)
        report = {
            "gold_table": gold_table,
            "clickhouse_table": f"{ch.database}.{MART}",
            "source_snapshot_id": snapshot,
            "publish_id": published["publish_id"],
            "iterations": iterations,
            "date_window": {"start_date": start_date, "end_date": end_date},
            "environment": {
                "spark_version": spark.version,
                "spark_master": spark.sparkContext.master,
                "spark_default_parallelism": spark.sparkContext.defaultParallelism,
                "driver_cpu_count": os.cpu_count(),
                "clickhouse_version": ch.rows("SELECT version() AS v")[0]["v"],
            },
            "fixture": {
                "rows": int(distinct_stats["rows"]),
                "business_days": int(distinct_stats["days"]),
                "attributed_merchants": int(distinct_stats["merchants"]),
                "storage": report_storage,
            },
            "queries": queries_report,
        }
        if measure_publish:
            pub_cost = measure_publish_cost(
                spark, namespace, ch, report_storage["clickhouse"]["storage_policy"] or "default"
            )
            avg_saved_per_11_panel_load = sum(
                q["spark_sql"]["warm_median_ms"] - q["clickhouse"]["warm_median_ms"]
                for q in queries_report.values()
            ) / len(queries_report) * 11.0
            if avg_saved_per_11_panel_load > 0:
                pub_cost["approx_11_panel_dashboard_loads_to_break_even"] = round(
                    pub_cost["full_publish_ms"] / avg_saved_per_11_panel_load, 1
                )
            report["publish_cost"] = pub_cost
        return report
    finally:
        spark.catalog.dropTempView(view)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-namespace", default="gold")
    parser.add_argument("--clickhouse-database", default=os.environ.get("CLICKHOUSE_DB", "serving"))
    parser.add_argument("--start-date", default="2026-11-05")
    parser.add_argument("--end-date", default="2026-11-11")
    parser.add_argument("--iterations", type=int, default=5,
                        help="Runs per query (1 cold + N-1 warm, minimum 2)")
    parser.add_argument("--measure-publish", action="store_true",
                        help="Also time a full publish and an idempotent re-check in a disposable ClickHouse DB")
    add_report_argument(parser)
    args = parser.parse_args(argv)
    try:
        identifier(args.gold_namespace)
        identifier(args.clickhouse_database)
        resolve_date_range(start_date=args.start_date, end_date=args.end_date)
    except ValueError as exc:
        parser.error(str(exc))
    if args.iterations < 2:
        parser.error("--iterations must be at least 2")
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("bank-sim-serving-benchmark").getOrCreate()
    try:
        report = run_benchmark(
            spark, gold_namespace=args.gold_namespace, clickhouse_database=args.clickhouse_database,
            start_date=args.start_date, end_date=args.end_date, iterations=args.iterations,
            measure_publish=args.measure_publish,
        )
        emit_report(report, orchestration=args.orchestration_report)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
