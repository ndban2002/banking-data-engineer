from datetime import date, datetime, timezone

import pytest

from gold_daily_merchant import input_id, main, parse_business_date, resolve_date_range, validate_snapshot_map


def test_gold_input_fingerprint_tracks_snapshots_and_is_order_independent():
    assert input_id({"a": 1, "b": 2}) == input_id({"b": 2, "a": 1})
    assert input_id({"a": 1, "b": 2}) != input_id({"a": 1, "b": 3})


def test_business_date_and_range_validation():
    assert resolve_date_range() is None
    assert resolve_date_range(business_date="2026-11-16") == (date(2026, 11, 16), date(2026, 11, 16))
    assert resolve_date_range(start_date="2026-11-10", end_date="2026-11-16") == (
        date(2026, 11, 10), date(2026, 11, 16),
    )
    assert parse_business_date(date(2026, 11, 16)) == date(2026, 11, 16)

    for invalid in ("2026/11/16", "2026-11-6", "not-a-date", datetime(2026, 11, 16, tzinfo=timezone.utc)):
        with pytest.raises(ValueError):
            parse_business_date(invalid)

    with pytest.raises(ValueError, match="not both"):
        resolve_date_range(business_date="2026-11-16", start_date="2026-11-16", end_date="2026-11-16")
    with pytest.raises(ValueError, match="supplied together"):
        resolve_date_range(start_date="2026-11-16")
    with pytest.raises(ValueError, match="must not exceed"):
        resolve_date_range(start_date="2026-11-17", end_date="2026-11-16")


def test_snapshot_map_and_cli_argument_guards():
    expected = {"t1", "t2", "t3", "t4"}
    validate_snapshot_map({"t1": 1, "t2": 2, "t3": None, "t4": 4}, expected)
    with pytest.raises(ValueError):
        validate_snapshot_map({"t1": True, "t2": 2, "t3": 3, "t4": 4}, expected)
    with pytest.raises(ValueError):
        validate_snapshot_map({"t1": 1}, expected)

    with pytest.raises(SystemExit):
        main(["--source-snapshots", "{}", "--pinned-snapshots", "{}"])
    with pytest.raises(SystemExit):
        main(["--business-date", "2026-11-16", "--start-date", "2026-11-16", "--end-date", "2026-11-16"])
    with pytest.raises(SystemExit):
        main(["--start-date", "2026-11-18", "--end-date", "2026-11-16"])
