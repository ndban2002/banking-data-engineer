"""Manage PostgreSQL logical replication setup and Debezium Connect registration.

Reads configuration from environment variables, falling back to streaming/.env and
batch/infra/.env so credentials never need to be duplicated or stored in connector JSON files.
Secrets and full connection strings are never printed.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


CDC_TABLES = ("customers", "merchants", "accounts", "transactions")
ROOT_DIR = Path(__file__).resolve().parents[1]


def sql_identifier(value: str, label: str = "identifier") -> str:
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", value):
        raise ValueError(f"{label} must be a lowercase SQL identifier (1..63 chars): {value!r}")
    return value


def topic_prefix_identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,62}", value):
        raise ValueError(f"CDC_TOPIC_PREFIX must contain only ASCII letters, digits, '_' or '-': {value!r}")
    return value


def parse_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        values[key] = val
    return values


def merged_env(root: Path = ROOT_DIR) -> dict[str, str]:
    combined: dict[str, str] = {}
    for candidate in (root / "batch" / "infra" / ".env", root / "streaming" / ".env"):
        combined.update(parse_dotenv(candidate))
    for key, value in os.environ.items():
        combined[key] = value
    return combined


@dataclass(frozen=True)
class CdcSettings:
    pg_container_host: str
    pg_host_endpoint: str
    pg_port: int
    pg_database: str
    pg_schema: str
    pg_user: str = field(repr=False)
    pg_password: str = field(repr=False)
    connect_url: str
    connector_name: str
    topic_prefix: str
    publication_name: str
    slot_name: str

    @classmethod
    def from_mapping(cls, env: dict[str, str]) -> "CdcSettings":
        def require(name: str) -> str:
            val = env.get(name, "").strip()
            if not val or val == "replace_me":
                raise ValueError(f"Missing required configuration variable: {name}")
            return val

        container_host = env.get("SOURCE_PG_HOST", "host.docker.internal").strip() or "host.docker.internal"
        if not re.fullmatch(r"[A-Za-z0-9_.-]+|\[[A-Fa-f0-9:]+\]", container_host):
            raise ValueError("SOURCE_PG_HOST must be a valid hostname or IP address")
        default_host_ep = "127.0.0.1" if container_host == "host.docker.internal" else container_host
        host_endpoint = env.get("HOST_PG_HOST", default_host_ep).strip() or default_host_ep

        port_raw = env.get("SOURCE_PG_PORT", "15432").strip()
        if not port_raw.isdigit() or not (1 <= int(port_raw) <= 65535):
            raise ValueError("SOURCE_PG_PORT must be an integer between 1 and 65535")

        connect_port = env.get("DEBEZIUM_CONNECT_PORT", "8083").strip()
        connect_url = env.get("DEBEZIUM_CONNECT_URL", f"http://127.0.0.1:{connect_port}").rstrip("/")
        connector_name = env.get("CDC_CONNECTOR_NAME", "banking-postgres-cdc").strip()
        if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,79}", connector_name):
            raise ValueError("CDC_CONNECTOR_NAME contains unsupported characters")

        return cls(
            pg_container_host=container_host,
            pg_host_endpoint=host_endpoint,
            pg_port=int(port_raw),
            pg_database=require("SOURCE_PG_DATABASE"),
            pg_schema=sql_identifier(env.get("SOURCE_PG_SCHEMA", "core_sim").strip(), "SOURCE_PG_SCHEMA"),
            pg_user=require("SOURCE_PG_USER"),
            pg_password=require("SOURCE_PG_PASSWORD"),
            connect_url=connect_url,
            connector_name=connector_name,
            topic_prefix=topic_prefix_identifier(env.get("CDC_TOPIC_PREFIX", "banking").strip()),
            publication_name=sql_identifier(
                env.get("CDC_PUBLICATION_NAME", "banking_core_sim_pub").strip(),
                "CDC_PUBLICATION_NAME",
            ),
            slot_name=sql_identifier(
                env.get("CDC_SLOT_NAME", "banking_core_sim_slot").strip(),
                "CDC_SLOT_NAME",
            ),
        )

    @property
    def qualified_tables(self) -> tuple[str, ...]:
        return tuple(f"{self.pg_schema}.{table}" for table in CDC_TABLES)

    @property
    def expected_topics(self) -> tuple[str, ...]:
        return tuple(f"{self.topic_prefix}.{self.pg_schema}.{table}" for table in CDC_TABLES)


def build_connector_config(settings: CdcSettings, *, snapshot_mode: str = "initial") -> dict[str, str]:
    if snapshot_mode not in ("initial", "never", "no_data", "always"):
        raise ValueError(f"Unsupported snapshot_mode: {snapshot_mode!r}")
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "plugin.name": "pgoutput",
        "database.hostname": settings.pg_container_host,
        "database.port": str(settings.pg_port),
        "database.user": settings.pg_user,
        "database.password": settings.pg_password,
        "database.dbname": settings.pg_database,
        "topic.prefix": settings.topic_prefix,
        "schema.include.list": settings.pg_schema,
        "table.include.list": ",".join(settings.qualified_tables),
        "publication.name": settings.publication_name,
        "publication.autocreate.mode": "disabled",
        "slot.name": settings.slot_name,
        "snapshot.mode": snapshot_mode,
        "tombstones.on.delete": "true",
        "decimal.handling.mode": "string",
        "time.precision.mode": "adaptive_time_microseconds",
        "heartbeat.interval.ms": "10000",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }


def redact_connector_config(config: dict[str, str]) -> dict[str, str]:
    redacted = dict(config)
    for sensitive in ("database.password", "database.user"):
        if sensitive in redacted:
            redacted[sensitive] = "***REDACTED***"
    return redacted


def connect_pg(settings: CdcSettings):
    import psycopg

    return psycopg.connect(
        host=settings.pg_host_endpoint,
        port=settings.pg_port,
        dbname=settings.pg_database,
        user=settings.pg_user,
        password=settings.pg_password,
        connect_timeout=5,
        autocommit=True,
    )


def inspect_source(settings: CdcSettings) -> dict[str, object]:
    with connect_pg(settings) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_user, version()")
            current_role, version_str = cur.fetchone()

            pg_settings: dict[str, str] = {}
            for key in ("wal_level", "max_replication_slots", "max_wal_senders", "max_slot_wal_keep_size"):
                cur.execute("SELECT current_setting(%s)", (key,))
                pg_settings[key] = cur.fetchone()[0]

            cur.execute(
                """
                SELECT rolsuper, rolreplication,
                       has_database_privilege(current_user, current_database(), 'CREATE')
                FROM pg_roles
                WHERE rolname = current_user
                """
            )
            rolsuper, rolreplication, db_create = cur.fetchone()

            cur.execute(
                """
                SELECT c.relname, c.relreplident, pg_get_userbyid(c.relowner) = current_user
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = %s AND c.relkind = 'r'
                ORDER BY c.relname
                """,
                (settings.pg_schema,),
            )
            tables = {
                row[0]: {"replica_identity": row[1], "is_owner": bool(row[2])}
                for row in cur.fetchall()
            }

            cur.execute(
                """
                SELECT schemaname || '.' || tablename
                FROM pg_publication_tables
                WHERE pubname = %s
                ORDER BY schemaname, tablename
                """,
                (settings.publication_name,),
            )
            pub_tables = [row[0] for row in cur.fetchall()]

            cur.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (settings.publication_name,))
            pub_exists = cur.fetchone() is not None

            cur.execute(
                """
                SELECT slot_name, plugin, active,
                       restart_lsn::text, confirmed_flush_lsn::text,
                       pg_wal_lsn_diff(pg_current_wal_lsn(), COALESCE(confirmed_flush_lsn, restart_lsn))::bigint
                FROM pg_replication_slots
                WHERE slot_name = %s
                """,
                (settings.slot_name,),
            )
            slot_row = cur.fetchone()
            slot_info = None
            if slot_row is not None:
                slot_info = {
                    "slot_name": slot_row[0],
                    "plugin": slot_row[1],
                    "active": bool(slot_row[2]),
                    "restart_lsn": slot_row[3],
                    "confirmed_flush_lsn": slot_row[4],
                    "retained_lag_bytes": slot_row[5],
                }

    missing_tables = [t for t in CDC_TABLES if t not in tables]
    blockers: list[str] = []
    if pg_settings["wal_level"] != "logical":
        blockers.append(f"wal_level is {pg_settings['wal_level']!r}; expected 'logical'")
    if missing_tables:
        blockers.append(f"missing source tables in {settings.pg_schema}: {', '.join(missing_tables)}")
    if not (rolsuper or rolreplication):
        blockers.append(
            f"PostgreSQL role lacks REPLICATION privilege (run as superuser: "
            f"ALTER ROLE {current_role} WITH REPLICATION;)"
        )
    expected_pub_tables = sorted(settings.qualified_tables)
    if not pub_exists or pub_tables != expected_pub_tables:
        blockers.append(
            f"publication {settings.publication_name!r} is missing or out of sync "
            f"(run: python streaming/cdc_admin.py prepare-source)"
        )

    return {
        "server_version": version_str.split(",")[0],
        "schema": settings.pg_schema,
        "settings": pg_settings,
        "privileges": {
            "superuser": bool(rolsuper),
            "replication": bool(rolreplication),
            "database_create": bool(db_create),
        },
        "tables": tables,
        "publication": {
            "name": settings.publication_name,
            "exists": pub_exists,
            "tables": pub_tables,
        },
        "replication_slot": slot_info,
        "ready_for_debezium": len(blockers) == 0,
        "blockers": blockers,
    }


def prepare_source(settings: CdcSettings) -> dict[str, object]:
    table_csv = ", ".join(f"{settings.pg_schema}.{t}" for t in CDC_TABLES)
    pub = settings.publication_name
    with connect_pg(settings) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (pub,))
            exists = cur.fetchone() is not None
            if not exists:
                cur.execute(f"CREATE PUBLICATION {pub} FOR TABLE {table_csv}")
            else:
                cur.execute(f"ALTER PUBLICATION {pub} SET TABLE {table_csv}")
    return inspect_source(settings)


def connect_request(settings: CdcSettings, method: str, path: str, payload: dict | None = None) -> object:
    url = f"{settings.connect_url}{path}"
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = Request(url, data=body, headers=headers, method=method)
    try:
        with urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw.strip() else {}
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace").strip()[:600]
        raise RuntimeError(f"Debezium Connect HTTP {exc.code} on {method} {path}: {detail}") from None
    except URLError as exc:
        raise RuntimeError(f"Debezium Connect unreachable at {settings.connect_url}: {exc.reason}") from None


def register_connector(settings: CdcSettings, *, snapshot_mode: str = "initial", wait_seconds: int = 30) -> dict:
    source_report = prepare_source(settings)
    if not source_report["ready_for_debezium"]:
        raise RuntimeError("Source PostgreSQL is not ready for Debezium: " + "; ".join(source_report["blockers"]))

    config = build_connector_config(settings, snapshot_mode=snapshot_mode)
    connect_request(settings, "PUT", f"/connectors/{settings.connector_name}/config", config)

    deadline = time.monotonic() + wait_seconds
    last_status: dict = {}
    while time.monotonic() < deadline:
        try:
            last_status = connect_request(settings, "GET", f"/connectors/{settings.connector_name}/status")  # type: ignore[assignment]
        except RuntimeError as exc:
            if "HTTP 404" in str(exc):
                time.sleep(1.0)
                continue
            raise
        connector_state = last_status.get("connector", {}).get("state")
        tasks = last_status.get("tasks", [])
        if any(t.get("state") == "FAILED" for t in tasks) or connector_state == "FAILED":
            raise RuntimeError(f"Connector entered FAILED state: {json.dumps(last_status)}")
        if connector_state == "RUNNING" and tasks and all(t.get("state") == "RUNNING" for t in tasks):
            return {
                "connector_name": settings.connector_name,
                "expected_topics": list(settings.expected_topics),
                "connector_status": last_status,
                "source": inspect_source(settings),
            }
        time.sleep(1.0)

    raise RuntimeError(f"Timed out waiting for RUNNING connector state; last status: {json.dumps(last_status)}")


def delete_connector(settings: CdcSettings, *, drop_slot: bool = False) -> dict[str, object]:
    deleted = False
    try:
        connect_request(settings, "DELETE", f"/connectors/{settings.connector_name}")
        deleted = True
    except RuntimeError as exc:
        if "HTTP 404" not in str(exc):
            raise

    slot_dropped = False
    if drop_slot:
        with connect_pg(settings) as conn:
            with conn.cursor() as cur:
                for _ in range(15):
                    cur.execute(
                        "SELECT active FROM pg_replication_slots WHERE slot_name = %s",
                        (settings.slot_name,),
                    )
                    row = cur.fetchone()
                    if row is None:
                        break
                    if not row[0]:
                        cur.execute("SELECT pg_drop_replication_slot(%s)", (settings.slot_name,))
                        slot_dropped = True
                        break
                    time.sleep(1.0)
    return {
        "connector_name": settings.connector_name,
        "connector_deleted": deleted,
        "slot_dropped": slot_dropped,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Manage PostgreSQL CDC source and Debezium connector")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check-source", help="Inspect PostgreSQL logical replication readiness")
    sub.add_parser("prepare-source", help="Create or update the filtered PostgreSQL publication")
    cfg_p = sub.add_parser("connector-config", help="Print redacted Debezium connector config JSON")
    cfg_p.add_argument("--snapshot-mode", default="initial", choices=("initial", "never", "no_data", "always"))
    reg_p = sub.add_parser("register-connector", help="Prepare publication and register Debezium connector")
    reg_p.add_argument("--snapshot-mode", default="initial", choices=("initial", "never", "no_data", "always"))
    sub.add_parser("status", help="Show Debezium connector status and PostgreSQL replication slot lag")
    del_p = sub.add_parser("delete-connector", help="Delete Debezium connector and optionally drop WAL slot")
    del_p.add_argument("--drop-slot", action="store_true", help="Drop the PostgreSQL replication slot once inactive")

    args = parser.parse_args(argv)
    settings = CdcSettings.from_mapping(merged_env())

    if args.command == "check-source":
        report = inspect_source(settings)
        print(json.dumps(report, indent=2))
        return 0 if report["ready_for_debezium"] else 1
    if args.command == "prepare-source":
        report = prepare_source(settings)
        print(json.dumps(report, indent=2))
        return 0
    if args.command == "connector-config":
        cfg = redact_connector_config(build_connector_config(settings, snapshot_mode=args.snapshot_mode))
        print(json.dumps(cfg, indent=2))
        return 0
    if args.command == "register-connector":
        print(json.dumps(register_connector(settings, snapshot_mode=args.snapshot_mode), indent=2))
        return 0
    if args.command == "status":
        connector_status = connect_request(settings, "GET", f"/connectors/{settings.connector_name}/status")
        print(json.dumps({"connector": connector_status, "source": inspect_source(settings)}, indent=2))
        return 0
    if args.command == "delete-connector":
        print(json.dumps(delete_connector(settings, drop_slot=args.drop_slot), indent=2))
        return 0
    return 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        raise SystemExit(1)
