"""Machine-readable mzDuck schema-v4 helpers."""

from __future__ import annotations

import copy
import functools
import hashlib
import json

from . import schema_v3

SCHEMA_VERSION = "4"
MANIFEST_VERSION = 1


def schema_spec() -> dict:
    """Return a private copy of the v4 contract (callers may mutate it)."""
    return copy.deepcopy(_cached_schema_spec())


@functools.lru_cache(maxsize=1)
def _cached_schema_spec() -> dict:
    """Build the v4 contract once, derived from the retained v3 contract."""
    spec = schema_v3.schema_spec()
    spec["schema_version"] = 4
    selected_ions = spec["relations"]["selected_ions"]["columns"]
    compact_mgf = spec["relations"]["mgf"]["columns"]
    for column in selected_ions:
        if column[0] == "charge":
            column[1] = "TINYINT"
    for column in compact_mgf:
        if column[0] == "precursor_charge":
            column[1] = "TINYINT"
    return spec


def relation_spec(name: str) -> dict:
    """Return a private copy of the relation contract."""
    try:
        return copy.deepcopy(_cached_schema_spec()["relations"][name])
    except KeyError as exc:
        raise KeyError(f"Unknown mzDuck v4 relation: {name}") from exc


def relation_columns(name: str) -> list[str]:
    return [column[0] for column in relation_spec(name)["columns"]]


def relation_schema_sha256(name: str) -> str:
    payload = json.dumps(
        relation_spec(name)["columns"],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def create_relation(conn, name: str):
    columns = []
    for column_name, sql_type, nullable in relation_spec(name)["columns"]:
        null_sql = "" if nullable else " NOT NULL"
        columns.append(f'"{column_name}" {sql_type}{null_sql}')
    conn.execute(f'CREATE TABLE "{name}" (\n  ' + ",\n  ".join(columns) + "\n)")


def create_relations(conn, names):
    for name in names:
        create_relation(conn, name)


def validate_relation_schema(conn, name: str):
    actual = [
        (str(row[1]), str(row[2]).upper(), not bool(row[3]))
        for row in conn.execute(f"PRAGMA table_info('{name}')").fetchall()
    ]
    expected = [tuple(column) for column in relation_spec(name)["columns"]]
    if actual != expected:
        raise ValueError(
            f"Invalid schema for v4 relation {name}: expected {expected!r}, got {actual!r}"
        )


create_full_mgf_view = schema_v3.create_full_mgf_view
owner_kind = schema_v3.owner_kind
enum_name = schema_v3.enum_name
