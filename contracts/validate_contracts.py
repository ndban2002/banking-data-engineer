"""Structural checks for the source contracts, mappings and simulator DDL.

Offline and stdlib + PyYAML only. This validates structure and cross references. It does
not execute the SQL quality rules or connect to any database.
Run from anywhere: python contracts/validate_contracts.py
"""
from __future__ import annotations

from pathlib import Path
import re
import sys

import yaml

ROOT = Path(__file__).resolve().parent
SOURCES = ROOT / "sources" / "postgresql" / "core_sim"
MAPPINGS = ROOT / "mappings" / "postgresql"
SCHEMA_SQL = ROOT.parent / "data-source" / "src" / "bank_sim" / "schema.sql"
TABLES = ("customers", "merchants", "accounts", "transactions")
SOURCE_KEYS = ("apiVersion", "kind", "id", "name", "version", "status", "schema")
MAPPING_KEYS = ("mapping_version", "source", "targets", "column_mappings")


def load(path: Path):
    with path.open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def ddl_columns(table: str) -> set[str]:
    text = SCHEMA_SQL.read_text(encoding="utf-8")
    block = re.search(rf"CREATE TABLE IF NOT EXISTS \{{schema\}}\.{table} \((.*?)\n\);", text, re.S)
    if not block:
        raise ValueError(f"{table} is missing from schema.sql")
    columns = set()
    for line in block.group(1).splitlines():
        match = re.match(r"\s+([a-z_]+)\s+[A-Z]", line)
        if match:
            columns.add(match.group(1))
    return columns


def check_source(table: str) -> tuple[list[str], set[str]]:
    errors: list[str] = []
    path = SOURCES / f"{table}.yaml"
    if not path.is_file():
        return [f"{path}: missing contract"], set()
    contract = load(path)
    if not isinstance(contract, dict):
        return [f"{path}: not a YAML mapping"], set()
    errors += [f"{path.name}: missing '{key}'" for key in SOURCE_KEYS if key not in contract]
    if contract.get("apiVersion") != "v3.2.0" or contract.get("kind") != "DataContract":
        errors.append(f"{path.name}: expected ODCS apiVersion v3.2.0 and kind DataContract")
    if contract.get("name") != table:
        errors.append(f"{path.name}: name must be '{table}'")
    objects = contract.get("schema") or []
    if len(objects) != 1 or objects[0].get("name") != table or objects[0].get("physicalName") != table:
        errors.append(f"{path.name}: schema must hold exactly the '{table}' object")
        return errors, set()
    names = []
    for prop in objects[0].get("properties", []):
        for key in ("name", "logicalType", "physicalType"):
            if key not in prop:
                errors.append(f"{path.name}: property {prop.get('name', '?')} lacks '{key}'")
        names.append(prop.get("name"))
    if len(names) != len(set(names)):
        errors.append(f"{path.name}: duplicate property names")
    try:
        columns = ddl_columns(table)
    except ValueError as exc:
        return errors + [str(exc)], set(names)
    if set(names) != columns:
        errors.append(f"{path.name}: properties differ from schema.sql: "
                      f"only contract={sorted(set(names) - columns)}, only DDL={sorted(columns - set(names))}")
    for rule in objects[0].get("quality", []):
        if rule.get("type") == "sql" and ("query" not in rule or "mustBe" not in rule):
            errors.append(f"{path.name}: SQL quality rule {rule.get('id', '?')} needs query and mustBe")
    return errors, set(names)


def check_mapping(table: str, properties: set[str]) -> list[str]:
    path = MAPPINGS / f"{table}.yaml"
    if not path.is_file():
        return [f"{path}: missing mapping"]
    mapping = load(path)
    errors = [f"{path.name}: missing '{key}'" for key in MAPPING_KEYS if key not in mapping]
    source = mapping.get("source", {})
    if source.get("table") != table:
        errors.append(f"{path.name}: source.table must be '{table}'")
    contract = (path.parent / source.get("contract", "")).resolve()
    if contract != (SOURCES / f"{table}.yaml").resolve():
        errors.append(f"{path.name}: source.contract does not resolve to the {table} contract")
    mapped = [item.get("source") for item in mapping.get("column_mappings", [])]
    if len(mapped) != len(set(mapped)):
        errors.append(f"{path.name}: a source column is mapped twice")
    if properties:
        for column in sorted(set(mapped) - properties):
            errors.append(f"{path.name}: maps unknown source column '{column}'")
        for column in sorted(properties - set(mapped)):
            errors.append(f"{path.name}: source column '{column}' has no mapping")
    return errors


def main() -> int:
    errors: list[str] = []
    for table in TABLES:
        source_errors, properties = check_source(table)
        errors += source_errors + check_mapping(table, properties)
    for error in errors:
        print(f"ERROR {error}", file=sys.stderr)
    print(f"checked {len(TABLES)} contracts and mappings: {len(errors)} error(s)")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
