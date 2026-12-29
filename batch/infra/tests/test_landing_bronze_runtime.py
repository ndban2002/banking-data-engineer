"""Runtime integration tests for Raw S3 Landing -> Iceberg Bronze -> Silver -> Gold.

Skipped during regular host pytest runs; executed inside the Spark container via
spark-submit (or when RUN_LANDING_RUNTIME=1 is set). Writes Parquet + `_manifest.json`
objects directly into MinIO `s3a://landing/<fresh_prefix>/...` via Hadoop S3A, then
exercises `bronze_loader.load_table_from_landing` across multi-batch catch-up,
idempotent reruns, 0-row batches, Silver 16-check quality validation, and Gold 0-VND
reconciliation.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
import unittest
import uuid


for jobs_dir in (Path(__file__).resolve().parents[1] / "jobs",
                 Path("/opt/spark/work-dir/jobs")):
    if jobs_dir.is_dir():
        sys.path.insert(0, str(jobs_dir))

RUN_RUNTIME = __name__ == "__main__" or os.environ.get("RUN_LANDING_RUNTIME") == "1"
UTC = timezone.utc
BASE = datetime(2026, 11, 15, 4, 0, 0, 123456, tzinfo=UTC)

SCHEMAS = {
    "customers": "id STRING, name STRING, region STRING, created_at TIMESTAMP",
    "merchants": "id STRING, name STRING, mcc STRING, region STRING, channel STRING, created_at TIMESTAMP",
    "accounts": (
        "id STRING, customer_id STRING, merchant_id STRING, currency STRING, "
        "opening_balance LONG, balance LONG, created_at TIMESTAMP, updated_at TIMESTAMP"
    ),
    "transactions": (
        "id STRING, request_id STRING, kind STRING, source_account_id STRING, "
        "destination_account_id STRING, amount LONG, currency STRING, channel STRING, "
        "status STRING, error_code STRING, original_transaction_id STRING, "
        "requested_decline BOOLEAN, occurred_at TIMESTAMP, created_at TIMESTAMP, updated_at TIMESTAMP"
    ),
}


def uid(label: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, "landing-runtime-test/" + label))


@unittest.skipUnless(RUN_RUNTIME, "requires configured Spark/MinIO/Iceberg runtime; execute with spark-submit")
class LandingBronzeRuntimeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        import bronze_loader
        import gold_daily_merchant
        import silver_loader
        import silver_quality

        cls.spark = SparkSession.builder.appName("test-landing-bronze-runtime").getOrCreate()
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")
        cls.bronze = bronze_loader
        cls.silver = silver_loader
        cls.quality = silver_quality
        cls.gold = gold_daily_merchant
        cls.bucket = os.environ.get("LANDING_S3_BUCKET", "landing")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _fresh_suffix(self) -> str:
        return uuid.uuid4().hex[:10]

    def _write_landed_batch(
        self,
        landing_prefix: str,
        table: str,
        rows: list,
        *,
        mode: str,
        observed_at: datetime,
        watermark: datetime | None,
    ) -> dict:
        batch_id = str(uuid.uuid4())
        day = observed_at.strftime("%Y-%m-%d")
        compact = observed_at.strftime("%Y%m%dT%H%M%S%fZ")
        base_key = f"{landing_prefix}/{table}/batches/dt={day}/{compact}_{batch_id}"
        data_dir_key = f"{base_key}/data.parquet"
        manifest_key = f"{base_key}/_manifest.json"

        df = self.spark.createDataFrame(rows, SCHEMAS[table])
        df.coalesce(1).write.mode("overwrite").parquet(f"s3a://{self.bucket}/{data_dir_key}")

        source_key = json.dumps(["banking-simulator", "bank", "core_sim", table], separators=(",", ":"))
        manifest = {
            "format_version": 1,
            "batch_id": batch_id,
            "source_key": source_key,
            "source_system": "banking-simulator",
            "source_database": "bank",
            "source_schema": "core_sim",
            "source_table": table,
            "mode": mode,
            "row_count": len(rows),
            "watermark": None if watermark is None else watermark.isoformat(timespec="microseconds"),
            "observed_at": observed_at.isoformat(timespec="microseconds"),
            "bucket": self.bucket,
            "landing_prefix": landing_prefix,
            "data_key": data_dir_key,
            "manifest_key": manifest_key,
        }

        jvm = self.spark._jvm
        hconf = self.spark._jsc.hadoopConfiguration()
        m_path = jvm.org.apache.hadoop.fs.Path(f"s3a://{self.bucket}/{manifest_key}")
        fs = m_path.getFileSystem(hconf)
        out = fs.create(m_path, True)
        try:
            jvm.org.apache.commons.io.IOUtils.write(
                json.dumps(manifest, sort_keys=True),
                out,
                jvm.java.nio.charset.StandardCharsets.UTF_8,
            )
        finally:
            out.close()
        return manifest

    def _cleanup(self, landing_prefix: str, namespaces: list) -> None:
        jvm = self.spark._jvm
        hconf = self.spark._jsc.hadoopConfiguration()
        p = jvm.org.apache.hadoop.fs.Path(f"s3a://{self.bucket}/{landing_prefix}")
        fs = p.getFileSystem(hconf)
        if fs.exists(p):
            fs.delete(p, True)
        for ns in namespaces:
            if self.spark.sql(f"SHOW NAMESPACES IN lakehouse LIKE '{ns}'").count():
                for row in self.spark.sql(f"SHOW TABLES IN lakehouse.{ns}").collect():
                    self.spark.sql(f"DROP TABLE IF EXISTS lakehouse.{ns}.{row['tableName']}")
                self.spark.sql(f"DROP NAMESPACE IF EXISTS lakehouse.{ns}")

    def test_multi_batch_backlog_idempotent_rerun_and_end_to_end_zero_vnd_gold(self):
        suffix = self._fresh_suffix()
        landing_prefix = f"landing_rt_{suffix}"
        bronze_ns = f"bronze_rt_{suffix}"
        silver_ns = f"silver_rt_{suffix}"
        gold_ns = f"gold_rt_{suffix}"
        try:
            t1 = BASE + timedelta(minutes=1)
            t2 = BASE + timedelta(minutes=10)

            cust_id = uid("cust-1")
            merch_id = uid("merch-1")
            cust_acc = uid("acc-cust")
            merch_acc = uid("acc-merch")
            tx_1 = uid("tx-1")
            tx_2 = uid("tx-2")

            self._write_landed_batch(
                landing_prefix, "customers",
                [(cust_id, "Nguyen Van A", "HCM", BASE)],
                mode="full", observed_at=t1, watermark=None,
            )
            self._write_landed_batch(
                landing_prefix, "merchants",
                [(merch_id, "Ca Phe Sai Gon", "5814", "HCM", "QR", BASE)],
                mode="full", observed_at=t1, watermark=None,
            )
            # Simulate Spark being DOWN while 2 sequential batches of accounts & transactions land on S3!
            self._write_landed_batch(
                landing_prefix, "accounts",
                [
                    (cust_acc, cust_id, None, "VND", 1_000_000, 800_000, BASE, t1),
                    (merch_acc, None, merch_id, "VND", 0, 200_000, BASE, t1),
                ],
                mode="full", observed_at=t1, watermark=t1,
            )
            self._write_landed_batch(
                landing_prefix, "accounts",
                [
                    (cust_acc, cust_id, None, "VND", 1_000_000, 500_000, BASE, t2),
                    (merch_acc, None, merch_id, "VND", 0, 500_000, BASE, t2),
                ],
                mode="incremental", observed_at=t2, watermark=t2,
            )

            self._write_landed_batch(
                landing_prefix, "transactions",
                [(
                    tx_1, uid("req-1"), "PAYMENT", cust_acc, merch_acc,
                    200_000, "VND", "QR", "PENDING", None, None, False,
                    BASE, BASE, t1,
                )],
                mode="full", observed_at=t1, watermark=t1,
            )
            self._write_landed_batch(
                landing_prefix, "transactions",
                [
                    (
                        tx_1, uid("req-1"), "PAYMENT", cust_acc, merch_acc,
                        200_000, "VND", "QR", "SUCCEEDED", None, None, False,
                        BASE, BASE, t2,
                    ),
                    (
                        tx_2, uid("req-2"), "PAYMENT", cust_acc, merch_acc,
                        300_000, "VND", "QR", "SUCCEEDED", None, None, False,
                        BASE, BASE, t2,
                    ),
                ],
                mode="incremental", observed_at=t2, watermark=t2,
            )
            # Also land an empty incremental batch (0 rows) to verify empty Parquet schema safety
            self._write_landed_batch(
                landing_prefix, "transactions",
                [],
                mode="incremental", observed_at=t2 + timedelta(minutes=5), watermark=None,
            )

            # Now Spark "recovers" and consumes all pending batches from s3://landing in one pass!
            tx_report = None
            for table_name, spec in self.bronze.TABLES.items():
                rep = self.bronze.load_table_from_landing(
                    self.spark,
                    spec,
                    landing_bucket=self.bucket,
                    landing_prefix=landing_prefix,
                    namespace=bronze_ns,
                )
                self.assertEqual(rep["status"], "loaded")
                if table_name == "transactions":
                    tx_report = rep

            self.assertEqual(tx_report["batches_loaded"], 3)
            self.assertEqual(tx_report["row_count"], 3)

            # Immediate rerun without new landing files must be a strict no-op
            rerun = self.bronze.load_table_from_landing(
                self.spark,
                self.bronze.TABLES["transactions"],
                landing_bucket=self.bucket,
                landing_prefix=landing_prefix,
                namespace=bronze_ns,
            )
            self.assertEqual(rerun["status"], "no_new_batches")
            self.assertEqual(rerun["batches_loaded"], 0)
            self.assertEqual(self.spark.table(f"lakehouse.{bronze_ns}.transactions").count(), 3)

            # Run Silver + 16 financial/relational quality checks + Daily Gold 0-VND reconciliation!
            for table_name in self.silver.SILVER_SPECS:
                self.silver.process_table(
                    self.spark, table_name, bronze_namespace=bronze_ns, silver_namespace=silver_ns,
                )
            self.assertEqual(self.spark.table(f"lakehouse.{silver_ns}.fact_transactions").count(), 2)

            quality_rep = self.quality.check_silver(
                self.spark, silver_ns, require_processed=True,
            )
            self.assertTrue(quality_rep["ok"], msg=json.dumps(quality_rep, default=str))

            gold_rep = self.gold.materialize(
                self.spark, silver_namespace=silver_ns, gold_namespace=gold_ns,
            )
            self.assertTrue(gold_rep["reconciliation"]["ok"])
            self.assertEqual(gold_rep["reconciliation"]["totals"]["net_amount_vnd"], "500000")
        finally:
            self._cleanup(landing_prefix, [bronze_ns, silver_ns, gold_ns])


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(LandingBronzeRuntimeTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
