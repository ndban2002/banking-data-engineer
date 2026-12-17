"""Publish daily Gold to a real ClickHouse server, including injected crashes.

Run with spark-submit inside the Spark container, which has the CLICKHOUSE_* settings.
Regular pytest skips these cases unless RUN_CLICKHOUSE_RUNTIME=1.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
import uuid

for path in (Path(__file__).resolve().parents[1] / "jobs", Path("/opt/spark/work-dir/jobs")):
    if path.is_dir():
        sys.path.insert(0, str(path))

import gold_daily_merchant as daily

RUN_RUNTIME = __name__ == "__main__" or os.environ.get("RUN_CLICKHOUSE_RUNTIME") == "1"
DAY_1, DAY_2 = date(2026, 11, 5), date(2026, 11, 6)
MERCHANT_A = "10000000-0000-4000-8000-000000000001"
MERCHANT_B = "10000000-0000-4000-8000-000000000002"


def merchant_day(day, merchant, payments=0, refunds=0, payment_amount=0, refund_amount=0):
    row = {"business_date": day, "merchant_id": merchant, "payment_count": payments, "refund_count": refunds,
           "failed_payment_count": 0, "failed_refund_count": 0, "pending_payment_count": 0,
           "pending_refund_count": 0, "transaction_count": payments + refunds,
           "payment_amount_vnd": Decimal(payment_amount), "refund_amount_vnd": Decimal(refund_amount),
           "net_amount_vnd": Decimal(payment_amount - refund_amount)}
    return row


@unittest.skipUnless(RUN_RUNTIME, "requires Spark, Iceberg and ClickHouse; execute with spark-submit")
class ClickHousePublishRuntimeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        import publish_clickhouse

        cls.pub = publish_clickhouse
        cls.spark = (SparkSession.builder.master("local[2]").appName("clickhouse-publish-runtime-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        from silver_loader import ensure_table

        suffix = uuid.uuid4().hex
        self.gold_ns = f"gold_ch_test_{suffix}"
        self.ch = self.pub.ClickHouse.from_env(f"serving_test_{suffix}")
        self.source = f"lakehouse.{self.gold_ns}.{daily.MART}"
        self.ledger = f"lakehouse.{self.gold_ns}._materializations"
        self.properties = {"gold.source_namespace": "silver_fixture",
                           "gold.source_dataset": json.dumps(["banking-simulator", "fixture", "core_sim"]),
                           "gold.pipeline_version": daily.VERSION}
        self.completed_at = datetime(2026, 12, 1, tzinfo=timezone.utc)
        self.addCleanup(self.cleanup)
        self.spark.sql(f"CREATE NAMESPACE lakehouse.{self.gold_ns}")
        ensure_table(self.spark, self.ledger, daily.RUN_SCHEMA, self.properties)

    def cleanup(self):
        self.assertRegex(self.gold_ns, r"^gold_ch_test_[a-f0-9]{32}$")
        for name in (daily.MART, "_materializations"):
            self.spark.sql(f"DROP TABLE IF EXISTS lakehouse.{self.gold_ns}.{name} PURGE")
        self.spark.sql(f"DROP NAMESPACE IF EXISTS lakehouse.{self.gold_ns}")
        self.assertRegex(self.ch.database, r"^serving_test_[a-f0-9]{32}$")
        self.ch.execute(f"DROP DATABASE IF EXISTS `{self.ch.database}` SYNC", database=False)

    def complete_daily(self, rows):
        """Overwrite daily Gold and record a completed ledger run, like the daily job."""
        from pyspark.sql import functions as F
        from bronze_loader import current_snapshot_id

        self.completed_at += timedelta(seconds=1)
        lineage = {f"lakehouse.silver_fixture.{name}": int(self.completed_at.timestamp()) + index
                   for index, (name, _) in enumerate(daily.TABLES.values())}
        input_id = daily.input_id(lineage)
        schema = ", ".join(["business_date DATE", "merchant_id STRING"]
                           + [f"{name} LONG" for name in daily.COUNTS]
                           + [f"{name} DECIMAL(38,0)" for name in daily.AMOUNTS])
        frame = (self.spark.createDataFrame(rows, schema).withColumn("_input_id", F.lit(input_id))
                 .withColumn("_source_snapshots", F.lit(json.dumps(lineage, sort_keys=True))))
        if self.spark.catalog.tableExists(self.source):
            frame.writeTo(self.source).overwrite(F.lit(True))
        else:
            writer = frame.writeTo(self.source).using("iceberg").partitionedBy("business_date")
            for key, value in self.properties.items():
                writer = writer.tableProperty(key, value)
            writer.create()
        totals = {name: sum(row[name] for row in rows) for name in daily.METRICS}
        report = {"ok": True, "totals": {k: str(v) if k in daily.AMOUNTS else v for k, v in totals.items()}}
        record = dict(run_id=str(uuid.uuid4()), target_table=self.source, input_id=input_id,
                      source_snapshots=json.dumps(lineage, sort_keys=True),
                      output_snapshot_id=current_snapshot_id(self.spark, self.source), row_count=len(rows),
                      reconciliation=json.dumps(report), completed_at=self.completed_at,
                      pipeline_version=daily.VERSION)
        daily.write_run(self.spark, self.ledger, record)
        return record

    def publish(self, **kwargs):
        return self.pub.publish(self.spark, gold_namespace=self.gold_ns, ch=self.ch, **kwargs)

    def live(self):
        rows = self.ch.rows(f"SELECT toString(business_date) AS d, merchant_id, toString(net_amount_vnd) AS net "
                            f"FROM `{self.ch.database}`.`{daily.MART}` ORDER BY d, merchant_id")
        return [(row["d"], row["merchant_id"], row["net"]) for row in rows]

    def statuses(self):
        rows = self.ch.rows(f"SELECT status FROM `{self.ch.database}`.`_publications` ORDER BY created_at")
        return [row["status"] for row in rows]

    def tables(self):
        rows = self.ch.rows("SELECT name FROM system.tables WHERE database = {db:String} ORDER BY name",
                            {"db": self.ch.database})
        return [row["name"] for row in rows]

    def test_publish_retry_new_snapshot_and_empty_snapshot(self):
        first = self.complete_daily([merchant_day(DAY_1, MERCHANT_A, payments=2, payment_amount=MAX),
                                     merchant_day(DAY_1, MERCHANT_B, payments=1, payment_amount=MAX),
                                     merchant_day(DAY_2, MERCHANT_A, refunds=1, refund_amount=40)])
        report = self.publish()
        self.assertEqual(report["status"], "published")
        self.assertEqual(report["storage_policy"], "s3_cached")
        self.assertEqual(self.pub.table_storage_policy(self.ch, daily.MART), "s3_cached")
        self.assertEqual(report["source_snapshot_id"], first["output_snapshot_id"])
        # Decimal(38,0) keeps the exact sum of two maximum BIGINT payments.
        self.assertEqual(report["totals"]["payment_amount_vnd"], str(MAX * 2))
        self.assertEqual(self.live(), [("2026-11-05", MERCHANT_A, str(MAX)),
                                       ("2026-11-05", MERCHANT_B, str(MAX)), ("2026-11-06", MERCHANT_A, "-40")])
        live_uuid = report["live_uuid"]

        again = self.publish()
        self.assertEqual(again["status"], "already_published")
        self.assertEqual(again["storage_policy"], "s3_cached")
        self.assertEqual(again["live_uuid"], live_uuid)
        self.assertEqual(self.statuses(), ["prepared", "published"])

        # Switching storage_policy atomically migrates the live table without changing snapshot data.
        migrated = self.publish(storage_policy="default")
        self.assertEqual((migrated["status"], migrated["storage_policy"]), ("published", "default"))
        self.assertEqual(self.pub.table_storage_policy(self.ch, daily.MART), "default")
        with self.assertRaisesRegex(ValueError, "not configured"):
            self.publish(storage_policy="nonexistent_policy")

        self.complete_daily([merchant_day(DAY_2, MERCHANT_B, payments=1, payment_amount=70)])
        second = self.publish()
        self.assertEqual(second["status"], "published")
        self.assertNotEqual(second["live_uuid"], live_uuid)
        self.assertEqual(self.live(), [("2026-11-06", MERCHANT_B, "70")])
        self.assertEqual(self.tables(), ["_publications", daily.MART])

        self.complete_daily([])
        empty = self.publish()
        self.assertEqual((empty["status"], empty["row_count"]), ("published", 0))
        self.assertEqual(self.live(), [])

    def test_crash_before_exchange_keeps_live_and_retry_abandons_staging(self):
        self.complete_daily([merchant_day(DAY_1, MERCHANT_A, payments=1, payment_amount=100)])
        self.publish()
        before = self.live()
        self.complete_daily([merchant_day(DAY_1, MERCHANT_A, payments=1, payment_amount=250)])
        with patch.object(self.pub, "exchange", side_effect=RuntimeError("injected crash before exchange")):
            with self.assertRaisesRegex(RuntimeError, "before exchange"):
                self.publish()
        self.assertEqual(self.live(), before)
        self.assertEqual(len([t for t in self.tables() if "__staging_" in t]), 1)

        retried = self.publish()
        self.assertEqual(retried["recovery"], "abandoned_previous_attempt")
        self.assertEqual(self.live(), [("2026-11-05", MERCHANT_A, "250")])
        self.assertEqual(self.tables(), ["_publications", daily.MART])
        self.assertEqual(self.statuses(), ["prepared", "published", "prepared", "abandoned", "prepared", "published"])

    def test_crash_after_exchange_is_completed_not_swapped_back(self):
        self.complete_daily([merchant_day(DAY_1, MERCHANT_A, payments=1, payment_amount=100)])
        self.publish()
        latest = self.complete_daily([merchant_day(DAY_1, MERCHANT_A, payments=1, payment_amount=300)])
        real_record = self.pub.record

        def fail_on_published(ch, entry, status):
            if status == "published":
                raise RuntimeError("injected crash after exchange")
            return real_record(ch, entry, status)

        with patch.object(self.pub, "record", side_effect=fail_on_published):
            with self.assertRaisesRegex(RuntimeError, "after exchange"):
                self.publish()
        self.assertEqual(self.live(), [("2026-11-05", MERCHANT_A, "300")])

        retried = self.publish()
        self.assertEqual(retried["recovery"], "completed_previous_exchange")
        self.assertEqual(retried["status"], "already_published")
        self.assertEqual(retried["source_snapshot_id"], latest["output_snapshot_id"])
        self.assertEqual(self.live(), [("2026-11-05", MERCHANT_A, "300")])
        self.assertEqual(self.tables(), ["_publications", daily.MART])

    def test_bad_ledger_and_foreign_live_table_block_publication(self):
        record = self.complete_daily([merchant_day(DAY_1, MERCHANT_A, payments=1, payment_amount=100)])
        report = json.loads(record["reconciliation"])
        report["totals"]["payment_amount_vnd"] = "101"
        daily.write_run(self.spark, self.ledger, {**record, "run_id": str(uuid.uuid4()),
                                                  "reconciliation": json.dumps(report),
                                                  "completed_at": record["completed_at"] + timedelta(milliseconds=500)})
        with self.assertRaisesRegex(ValueError, "does not match its completed ledger"):
            self.publish()
        self.assertNotIn(daily.MART, self.tables())

        self.complete_daily([merchant_day(DAY_1, MERCHANT_A, payments=1, payment_amount=100)])
        self.publish()
        self.ch.execute(f"DROP TABLE `{self.ch.database}`.`{daily.MART}` SYNC")
        self.ch.execute(self.pub.mart_ddl(self.ch.database, daily.MART))
        self.complete_daily([merchant_day(DAY_1, MERCHANT_A, payments=1, payment_amount=200)])
        with self.assertRaisesRegex(ValueError, "changed outside the publisher"):
            self.publish()


MAX = 9223372036854775807

if __name__ == "__main__":
    unittest.main(verbosity=2)
