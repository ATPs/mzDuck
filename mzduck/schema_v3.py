"""Machine-readable mzDuck schema-v3 helpers."""

from __future__ import annotations

import copy
import functools
import hashlib
import json
from importlib.resources import files

SCHEMA_VERSION = "3"
MANIFEST_VERSION = 1


@functools.lru_cache(maxsize=1)
def _cached_schema_spec() -> dict:
    resource = files("mzduck").joinpath("schemas/v3.json")
    return json.loads(resource.read_text(encoding="utf-8"))


def schema_spec() -> dict:
    """Return a private copy of the v3 contract (callers may mutate it)."""
    return copy.deepcopy(_cached_schema_spec())


def relation_spec(name: str) -> dict:
    """Return a private copy of the relation contract."""
    try:
        return copy.deepcopy(_cached_schema_spec()["relations"][name])
    except KeyError as exc:
        raise KeyError(f"Unknown mzDuck v3 relation: {name}") from exc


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
            f"Invalid schema for v3 relation {name}: expected {expected!r}, got {actual!r}"
        )


def create_full_mgf_view(conn):
    """Create the canonical centroid-MS2 MGF projection."""
    conn.execute(
        """
        CREATE VIEW mgf AS
        WITH first_precursor AS (
            SELECT p.*, row_number() OVER (
                PARTITION BY owner_index ORDER BY precursor_ordinal
            ) AS owner_rank
            FROM precursors p
            WHERE owner_kind = 1
        ), first_ion AS (
            SELECT i.*, row_number() OVER (
                PARTITION BY owner_index, precursor_ordinal ORDER BY ion_ordinal
            ) AS precursor_rank
            FROM selected_ions i
            WHERE owner_kind = 1
        )
        SELECT
            s.spectrum_index,
            s.source_index,
            s.scan_number,
            s.rt_seconds,
            s.rt_seconds AS rt,
            COALESCE(i.mz, p.isolation_target_mz) AS precursor_mz,
            i.intensity AS precursor_intensity,
            i.charge AS precursor_charge,
            COALESCE(d.mz_f32, d.mz_f64) AS mz_array,
            COALESCE(d.intensity_f32, d.intensity_f64) AS intensity_array
        FROM spectra s
        JOIN spectrum_data d USING (spectrum_index)
        LEFT JOIN first_precursor p
          ON p.owner_index = s.spectrum_index AND p.owner_rank = 1
        LEFT JOIN first_ion i
          ON i.owner_index = s.spectrum_index
         AND i.precursor_ordinal = p.precursor_ordinal
         AND i.precursor_rank = 1
        WHERE s.ms_level = 2 AND s.representation = 1
        """
    )


def owner_kind(name: str) -> int:
    return int(_cached_schema_spec()["enums"]["owner_kind"][name])


def enum_name(group: str, value: int):
    for name, code in _cached_schema_spec()["enums"][group].items():
        if int(code) == int(value):
            return None if name == "unknown" else name
    return None
