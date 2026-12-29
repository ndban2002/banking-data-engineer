import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Literal, Optional

import dagster as dg
from pydantic import Field, field_validator

INFRA_DIRECTORY = Path(__file__).resolve().parents[2] / "infra"
REPORT_PREFIX = "BANKING_SPARK_REPORT="
# Opt-in only: stderr can contain environment details, so it stays discarded by default.
ERROR_DETAILS_ENV = "BANKING_SPARK_ERROR_DETAILS"
EXCEPTION_LINE = re.compile(r"^\s*(?:[\w.]+\.)?\w*(?:Error|Exception)\b.*$")
BUCKET_PATTERN = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")


def exception_lines(stderr: str, limit: int = 5) -> list[str]:
    lines = [line.strip()[:400] for line in stderr.splitlines() if EXCEPTION_LINE.match(line)]
    return lines[-limit:]


def snapshot_id(value):
    # Dagster UI uses JavaScript numbers, which cannot represent all Iceberg IDs.
    return None if value is None else str(value)


def snapshot_map(snapshots: dict) -> dict:
    return {table: snapshot_id(value) for table, value in snapshots.items()}


def silver_batches(batches: list[dict]) -> list[dict]:
    return [
        {
            "bronze_table": row["bronze_table"],
            "batch_id": row["batch_id"],
            "bronze_snapshot_id": snapshot_id(row["bronze_snapshot_id"]),
            "silver_table": row["silver_table"],
            "input_rows": row["input_rows"],
            "upsert_rows": row["upsert_rows"],
            "quarantined_rows": row["quarantined_rows"],
            "skipped": row["skipped"],
        }
        for row in batches
    ]


class SparkJobs(dg.ConfigurableResource):
    namespace_suffix: str = "m4"
    load_mode: Literal["full", "incremental"] = "full"
    overlap_minutes: int = Field(default=5, ge=0, le=525600)
    landing_bucket: str = "landing"
    clickhouse_database: Optional[str] = None
    clickhouse_storage_policy: str = "s3_cached"
    compose_directory: str = str(INFRA_DIRECTORY)

    @field_validator("namespace_suffix")
    @classmethod
    def validate_suffix(cls, suffix: str) -> str:
        if not re.fullmatch(r"[a-z0-9_]{1,55}", suffix):
            raise ValueError("Namespace suffix must be 1–55 lowercase letters, digits, or underscores.")
        return suffix

    @field_validator("landing_bucket")
    @classmethod
    def validate_landing_bucket(cls, bucket: str) -> str:
        if not BUCKET_PATTERN.fullmatch(bucket):
            raise ValueError("Landing bucket must be a valid S3 bucket name (3–63 lowercase chars, digits, '.', '-').")
        return bucket

    @field_validator("clickhouse_database")
    @classmethod
    def validate_clickhouse_database(cls, database: Optional[str]) -> Optional[str]:
        if database is not None and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", database):
            raise ValueError("ClickHouse database must be a simple SQL identifier (at most 63 characters).")
        return database

    @field_validator("clickhouse_storage_policy")
    @classmethod
    def validate_clickhouse_storage_policy(cls, policy: str) -> str:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", policy):
            raise ValueError("ClickHouse storage policy must be a simple SQL identifier (at most 63 characters).")
        return policy

    def namespace(self, layer: str) -> str:
        return f"{layer}_{self.namespace_suffix}"

    def serving_database(self) -> str:
        return self.clickhouse_database or self.namespace("serving")

    def table(self, layer: str, table: str) -> str:
        return f"lakehouse.{self.namespace(layer)}.{table}"

    def _parse_process_report(
        self,
        completed: subprocess.CompletedProcess,
        script: str,
        *,
        allow_quality_failure: bool = False,
        show_errors: bool = False,
        failure_hint: str,
    ) -> dict:
        lines = [line.removeprefix(REPORT_PREFIX) for line in completed.stdout.splitlines()
                 if line.startswith(REPORT_PREFIX)]
        try:
            report = json.loads(lines[0]) if len(lines) == 1 else None
        except ValueError:
            report = None

        status = completed.returncode
        if isinstance(report, dict):
            if status == 0 or (allow_quality_failure and status == 1 and report.get("ok") is False):
                return report
            if script == "silver_loader.py" and status == 1:
                rejected = [batch for batch in silver_batches(report["batches"])
                            if batch["quarantined_rows"] and not batch["skipped"]]
                if rejected:
                    raise dg.Failure("Silver recorded rejected rows in quarantine.", metadata={
                        "quarantined_rows": sum(batch["quarantined_rows"] for batch in rejected),
                        "rejected_batches": dg.MetadataValue.json(rejected),
                    })

        cause = "did not return a valid report" if status == 0 else f"exited with status {status}"
        metadata = {"exit_code": status, "namespace_suffix": self.namespace_suffix}
        if show_errors and completed.stderr:
            metadata["error_lines"] = dg.MetadataValue.json(exception_lines(completed.stderr))
        raise dg.Failure(f"{script} {cause}. {failure_hint}", metadata=metadata)

    def extract_landing(
        self,
        context,
        table: str,
        *,
        mode: str,
        overlap_minutes: Optional[int] = None,
    ) -> dict:
        """Run independent Python EL extraction to Raw S3 Landing without Spark or Docker."""
        script = "landing_extractor.py"
        script_path = Path(self.compose_directory) / "jobs" / script
        effective_overlap = self.overlap_minutes if overlap_minutes is None else overlap_minutes
        command = [
            sys.executable,
            str(script_path),
            "--table", table,
            "--mode", mode,
            "--overlap-minutes", str(effective_overlap),
            "--landing-bucket", self.landing_bucket,
            "--landing-prefix", self.namespace("landing"),
            "--orchestration-report",
        ]
        context.log.info(
            f"Extracting PostgreSQL {table} to s3://{self.landing_bucket}/{self.namespace('landing')}."
        )
        show_errors = os.environ.get(ERROR_DETAILS_ENV) == "1"
        try:
            completed = subprocess.run(
                command,
                cwd=self.compose_directory,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE if show_errors else subprocess.DEVNULL,
                encoding="utf-8",
                errors="replace",
                check=False,
            )
        except OSError:
            raise dg.Failure(
                f"Could not launch Python extractor {script}. Check the Python environment and jobs directory."
            ) from None

        return self._parse_process_report(
            completed,
            script,
            show_errors=show_errors,
            failure_hint="Check PostgreSQL connectivity, MinIO S3 availability, and batch/infra/.env.",
        )

    def submit(self, context, script: str, *args: str, allow_quality_failure: bool = False) -> dict:
        command = [
            "docker", "compose", "exec", "-T", "spark-master",
            "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
            f"/opt/spark/work-dir/jobs/{script}", *args, "--orchestration-report",
        ]
        context.log.info(f"Running {script} in dataset {self.namespace_suffix}.")
        show_errors = os.environ.get(ERROR_DETAILS_ENV) == "1"
        try:
            completed = subprocess.run(
                command, cwd=self.compose_directory, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE if show_errors else subprocess.DEVNULL,
                encoding="utf-8", errors="replace", check=False,
            )
        except OSError:
            raise dg.Failure(
                f"Could not start Docker Compose for {script}. Check Docker and the Compose directory."
            ) from None

        return self._parse_process_report(
            completed,
            script,
            allow_quality_failure=allow_quality_failure,
            show_errors=show_errors,
            failure_hint="Check the Spark application and Docker Compose service status.",
        )
