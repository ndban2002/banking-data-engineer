"""Unit tests for streaming/cdc_admin.py (fast, no Docker or network required)."""
from __future__ import annotations

from pathlib import Path
import sys

import pytest

STREAMING_DIR = Path(__file__).resolve().parents[1]
if str(STREAMING_DIR) not in sys.path:
    sys.path.insert(0, str(STREAMING_DIR))

from cdc_admin import (  # noqa: E402
    CDC_TABLES,
    CdcSettings,
    build_connector_config,
    parse_dotenv,
    redact_connector_config,
    sql_identifier,
)


def sample_env(**overrides: str) -> dict[str, str]:
    base = {
        "SOURCE_PG_HOST": "host.docker.internal",
        "SOURCE_PG_PORT": "15432",
        "SOURCE_PG_DATABASE": "bank",
        "SOURCE_PG_SCHEMA": "core_sim",
        "SOURCE_PG_USER": "sim_user",
        "SOURCE_PG_PASSWORD": "super_secret_password",
        "CDC_TOPIC_PREFIX": "banking",
        "CDC_CONNECTOR_NAME": "banking-postgres-cdc",
        "CDC_PUBLICATION_NAME": "banking_core_sim_pub",
        "CDC_SLOT_NAME": "banking_core_sim_slot",
    }
    base.update(overrides)
    return base


def test_host_endpoint_maps_docker_internal_to_loopback() -> None:
    settings = CdcSettings.from_mapping(sample_env())
    assert settings.pg_container_host == "host.docker.internal"
    assert settings.pg_host_endpoint == "127.0.0.1"
    assert settings.expected_topics == (
        "banking.core_sim.customers",
        "banking.core_sim.merchants",
        "banking.core_sim.accounts",
        "banking.core_sim.transactions",
    )


def test_connector_config_uses_pgoutput_and_disabled_autocreate() -> None:
    settings = CdcSettings.from_mapping(sample_env())
    cfg = build_connector_config(settings)
    assert cfg["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert cfg["plugin.name"] == "pgoutput"
    assert cfg["publication.autocreate.mode"] == "disabled"
    assert cfg["publication.name"] == "banking_core_sim_pub"
    assert cfg["slot.name"] == "banking_core_sim_slot"
    assert cfg["tombstones.on.delete"] == "true"
    assert cfg["decimal.handling.mode"] == "string"
    assert cfg["key.converter.schemas.enable"] == "false"
    assert cfg["value.converter.schemas.enable"] == "false"
    assert cfg["table.include.list"] == ",".join(f"core_sim.{t}" for t in CDC_TABLES)


def test_redaction_strips_credentials_and_repr_hides_password() -> None:
    settings = CdcSettings.from_mapping(sample_env())
    assert "super_secret_password" not in repr(settings)
    assert "sim_user" not in repr(settings)

    redacted = redact_connector_config(build_connector_config(settings))
    assert redacted["database.password"] == "***REDACTED***"
    assert redacted["database.user"] == "***REDACTED***"


def test_invalid_identifiers_and_placeholder_passwords_are_rejected() -> None:
    with pytest.raises(ValueError):
        sql_identifier("core_sim; DROP TABLE accounts", "schema")
    with pytest.raises(ValueError):
        CdcSettings.from_mapping(sample_env(SOURCE_PG_PASSWORD="replace_me"))
    with pytest.raises(ValueError):
        CdcSettings.from_mapping(sample_env(SOURCE_PG_PORT="70000"))


def test_parse_dotenv_strips_quotes_and_ignores_comments(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "# comment\nSOURCE_PG_DATABASE='bank'\nSOURCE_PG_SCHEMA=\"core_sim\"\nEMPTY=\n",
        encoding="utf-8",
    )
    parsed = parse_dotenv(env_file)
    assert parsed == {"SOURCE_PG_DATABASE": "bank", "SOURCE_PG_SCHEMA": "core_sim", "EMPTY": ""}


def test_register_connector_retries_transient_404_before_running(monkeypatch: pytest.MonkeyPatch) -> None:
    import cdc_admin

    settings = CdcSettings.from_mapping(sample_env())
    calls: list[tuple[str, str]] = []

    monkeypatch.setattr(
        cdc_admin,
        "prepare_source",
        lambda _s: {"ready_for_debezium": True, "blockers": []},
    )
    monkeypatch.setattr(cdc_admin, "inspect_source", lambda _s: {"ready_for_debezium": True})
    monkeypatch.setattr(cdc_admin.time, "sleep", lambda _sec: None)

    def fake_connect(_s: CdcSettings, method: str, path: str, payload: dict | None = None) -> object:
        calls.append((method, path))
        if method == "PUT":
            return {}
        if len(calls) == 2:
            raise RuntimeError("Debezium Connect HTTP 404 on GET /connectors/banking-postgres-cdc/status")
        return {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": "RUNNING"}]}

    monkeypatch.setattr(cdc_admin, "connect_request", fake_connect)
    result = cdc_admin.register_connector(settings, wait_seconds=5)
    assert result["connector_status"]["connector"]["state"] == "RUNNING"
    assert len(calls) == 3

