from subprocess import CompletedProcess, DEVNULL, PIPE

import dagster as dg
import pytest

from banking_orchestrator import spark


def stub_process(monkeypatch, stdout, status):
    def run(command, **kwargs):
        assert command[:6] == ["docker", "compose", "exec", "-T", "spark-master",
                               "/opt/spark/bin/spark-submit"]
        assert command[-1] == "--orchestration-report"
        assert kwargs["stdout"] == PIPE
        assert kwargs["stderr"] == DEVNULL
        return CompletedProcess(command, status, stdout)

    monkeypatch.setattr(spark.subprocess, "run", run)


def test_report_parser_ignores_unmarked_output(monkeypatch, caplog):
    stub_process(monkeypatch, 'fixture-secret\n{"ok": false}\nBANKING_SPARK_REPORT={"ok": true}\n', 0)

    with dg.build_op_context() as context:
        result = spark.SparkJobs().submit(context, "silver_quality.py")

    assert result == {"ok": True}
    assert "fixture-secret" not in caplog.text


@pytest.mark.parametrize(("stdout", "status"), [
    ('unmarked {"ok": true}\n', 0),
    ('BANKING_SPARK_REPORT={"ok": true}\nBANKING_SPARK_REPORT={"ok": true}\n', 0),
    ('BANKING_SPARK_REPORT=fixture-secret\n', 0),
    ('BANKING_SPARK_REPORT={"ok": true}\n', 1),
    ('BANKING_SPARK_REPORT={"ok": false}\n', 2),
])
def test_report_parser_rejects_invalid_output_and_unexpected_status(monkeypatch, stdout, status):
    stub_process(monkeypatch, stdout, status)

    with dg.build_op_context() as context, pytest.raises(dg.Failure) as failure:
        spark.SparkJobs().submit(context, "silver_quality.py", allow_quality_failure=True)

    assert failure.value.metadata["exit_code"].value == status
    assert "fixture-secret" not in str(failure.value)


def test_spark_quality_failure_requires_opt_in(monkeypatch):
    stub_process(monkeypatch, 'BANKING_SPARK_REPORT={"ok": false}\n', 1)

    with dg.build_op_context() as context:
        resource = spark.SparkJobs()
        assert resource.submit(context, "silver_quality.py", allow_quality_failure=True) == {"ok": False}
        with pytest.raises(dg.Failure):
            resource.submit(context, "silver_quality.py")


def test_error_details_are_opt_in_and_limited_to_exception_lines(monkeypatch):
    stderr = "INFO secret-token\nTraceback (most recent call last):\n  File x\nValueError: Gold quality gate failed\n"

    def run(command, **kwargs):
        return CompletedProcess(command, 1, "", stderr if kwargs["stderr"] == PIPE else None)

    monkeypatch.setattr(spark.subprocess, "run", run)
    with dg.build_op_context() as context:
        with pytest.raises(dg.Failure) as hidden:
            spark.SparkJobs().submit(context, "gold_daily_merchant.py")
        assert "error_lines" not in hidden.value.metadata

        monkeypatch.setenv(spark.ERROR_DETAILS_ENV, "1")
        with pytest.raises(dg.Failure) as shown:
            spark.SparkJobs().submit(context, "gold_daily_merchant.py")

    assert shown.value.metadata["error_lines"].value == ["ValueError: Gold quality gate failed"]


def test_serving_database_defaults_to_suffix_and_validates_override():
    assert spark.SparkJobs(namespace_suffix="lab_1").serving_database() == "serving_lab_1"
    assert spark.SparkJobs(namespace_suffix="lab_1").landing_bucket == "landing"
    assert spark.SparkJobs(namespace_suffix="lab_1").namespace("landing") == "landing_lab_1"
    assert spark.SparkJobs(namespace_suffix="lab_1").clickhouse_storage_policy == "s3_cached"
    assert spark.SparkJobs(namespace_suffix="lab_1", clickhouse_database="serving_live").serving_database() == "serving_live"
    with pytest.raises(Exception):
        spark.SparkJobs(clickhouse_database="bad-db;")
    with pytest.raises(Exception):
        spark.SparkJobs(clickhouse_storage_policy="bad-policy;")
    with pytest.raises(Exception):
        spark.SparkJobs(landing_bucket="BAD_BUCKET!")


def test_extract_landing_runs_python_extractor_without_docker(monkeypatch):
    captured = {}

    def run(command, **kwargs):
        captured["command"] = command
        assert command[0] == spark.sys.executable
        assert command[1].endswith("landing_extractor.py")
        assert command[-1] == "--orchestration-report"
        return CompletedProcess(command, 0, 'BANKING_SPARK_REPORT={"batch_id": "b-1", "row_count": 5}\n')

    monkeypatch.setattr(spark.subprocess, "run", run)
    with dg.build_op_context() as context:
        res = spark.SparkJobs(namespace_suffix="lab_2", landing_bucket="landing-raw").extract_landing(
            context, "transactions", mode="incremental", overlap_minutes=10,
        )
    assert res == {"batch_id": "b-1", "row_count": 5}
    cmd = captured["command"]
    assert cmd[cmd.index("--landing-bucket") + 1] == "landing-raw"
    assert cmd[cmd.index("--landing-prefix") + 1] == "landing_lab_2"
    assert cmd[cmd.index("--overlap-minutes") + 1] == "10"
