import pytest

import publish_clickhouse as pub


def test_mart_ddl_matches_gold_columns_and_sorting_key():
    ddl = pub.mart_ddl("serving", "daily_merchant_performance")
    assert ddl.startswith("CREATE TABLE `serving`.`daily_merchant_performance`")
    assert "ORDER BY (business_date, merchant_id)" in ddl
    assert "`payment_amount_vnd` Decimal(38, 0)" in ddl
    assert "`payment_count` Int64" in ddl
    assert "SETTINGS storage_policy" not in ddl
    assert list(pub.COLUMN_TYPES) == pub.COLUMNS

    s3_ddl = pub.mart_ddl("serving", "daily_merchant_performance", "s3_cached")
    assert s3_ddl.endswith("SETTINGS storage_policy = 's3_cached'")


def test_clickhouse_settings_come_from_environment(monkeypatch):
    for name in ("CLICKHOUSE_HOST", "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(ValueError, match="CLICKHOUSE_HOST"):
        pub.ClickHouse.from_env("serving")

    monkeypatch.setenv("CLICKHOUSE_HOST", "clickhouse")
    monkeypatch.setenv("CLICKHOUSE_USER", "banking")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "secret")
    client = pub.ClickHouse.from_env("serving_lab")
    assert client.jdbc_url == "jdbc:clickhouse://clickhouse:8123/serving_lab"
    with pytest.raises(ValueError):
        pub.ClickHouse.from_env("bad-name;")


def test_cli_rejects_unsafe_names_and_partitions():
    for argv in (["--gold-namespace", "gold;drop"], ["--clickhouse-database", "a b"],
                 ["--storage-policy", "bad-policy;"], ["--write-partitions", "0"]):
        with pytest.raises(SystemExit):
            pub.main(argv)
