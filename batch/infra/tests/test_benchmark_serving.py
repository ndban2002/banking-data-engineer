from datetime import date
from decimal import Decimal

import pytest

import benchmark_serving as bench


def test_normalize_rows_aligns_spark_decimals_and_clickhouse_strings():
    spark_rows = [{
        "business_date": date(2026, 11, 5),
        "merchant_id": "m-1",
        "payment_count": 12,
        "payment_amount_vnd": Decimal("4046349000"),
        "net_amount_vnd": Decimal("3941119000"),
    }]
    ch_rows = [{
        "business_date": "2026-11-05",
        "merchant_id": "m-1",
        "payment_count": "12",
        "payment_amount_vnd": "4046349000",
        "net_amount_vnd": "3941119000",
    }]
    assert bench.normalize_rows(spark_rows) == bench.normalize_rows(ch_rows)


def test_summarize_timings_separates_cold_and_warm_median():
    summary = bench.summarize_timings([820.5, 180.0, 160.0, 200.0, 170.0])
    assert summary["cold_ms"] == 820.5
    assert summary["warm_median_ms"] == 175.0
    assert summary["warm_min_ms"] == 160.0
    assert summary["warm_max_ms"] == 200.0
    with pytest.raises(ValueError):
        bench.summarize_timings([])


def test_query_specs_and_cli_validation():
    specs = bench.query_specs("v_gold", "`serving`.`daily_merchant_performance`", "2026-11-05", "2026-11-11")
    assert [spec["name"] for spec in specs] == ["count_sum", "top_merchants", "date_range"]

    for bad_argv in (
        ["--gold-namespace", "bad;ns"],
        ["--clickhouse-database", "bad db"],
        ["--start-date", "2026-11-12", "--end-date", "2026-11-05"],
        ["--iterations", "1"],
    ):
        with pytest.raises(SystemExit):
            bench.main(bad_argv)
