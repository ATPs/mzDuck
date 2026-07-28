"""Structured mzDuck container validation."""

from __future__ import annotations

import hashlib
import json
import zipfile
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path

from .container import MANIFEST_NAME
from .file import MzDuckFile, fetch_dicts, reconstruct_v3_id
from .schema import schema_version, table_exists, validate_required_schema


@dataclass
class ValidationIssue:
    severity: str
    code: str
    message: str
    context: str | None = None
    entity_index: int | None = None
    path: str | None = None


class ValidationReport:
    def __init__(self, input_path, *, max_issues=100):
        self.input = str(input_path)
        self.max_issues = int(max_issues)
        self.issues = []
        self.counts = Counter()
        self.schema_version = None
        self.container_format = None

    def add(self, severity, code, message, **location):
        self.counts[severity] += 1
        if len(self.issues) < self.max_issues:
            self.issues.append(ValidationIssue(severity, code, message, **location))

    @property
    def valid(self):
        return self.counts["error"] == 0

    def as_dict(self):
        return {
            "report_version": 1,
            "command": "validate",
            "input": self.input,
            "schema_version": self.schema_version,
            "container_format": self.container_format,
            "valid": self.valid,
            "counts": {name: int(self.counts[name]) for name in ("error", "warning", "info")},
            "issues": [asdict(issue) for issue in self.issues],
            "details_truncated": sum(self.counts.values()) > len(self.issues),
        }


def validate_path(path, *, verify_checksums=True, max_issues=100):
    source = Path(path)
    if not source.exists():
        raise FileNotFoundError(f"Input does not exist: {source}")
    report = ValidationReport(source, max_issues=max_issues)
    try:
        handle = MzDuckFile.open(source, read_only=True)
    except Exception as exc:
        report.add("error", "unreadable_container", str(exc), path=str(source))
        return report
    try:
        report.schema_version = schema_version(handle.conn)
        report.container_format = handle.container_format
        try:
            validate_required_schema(handle.conn)
        except Exception as exc:
            report.add("error", "schema", str(exc))
            return report
        if report.schema_version == "2":
            validate_v2_adapter(handle, report)
        else:
            validate_v3(handle, report)
            if verify_checksums and handle.container_format != "duckdb":
                validate_parquet_checksums(source, handle.manifest, report)
    finally:
        handle.close()
    return report


def validate_v2_adapter(handle, report):
    report.add("info", "legacy_schema", "schema v2 was validated through the read adapter")
    try:
        spectra = list(handle.iter_spectra())
    except Exception as exc:
        report.add("error", "v2_adapter", str(exc))
        return
    for index, spectrum in enumerate(spectra):
        mz_values = spectrum.get("mz")
        intensity_values = spectrum.get("intensity")
        if mz_values is None or intensity_values is None:
            report.add("error", "missing_primary_array", "v2 spectrum is missing a primary array", context="spectrum", entity_index=index)
        elif len(mz_values) != len(intensity_values):
            report.add("error", "primary_array_length_mismatch", "v2 spectrum primary arrays differ in length", context="spectrum", entity_index=index)


def validate_v3(handle, report):
    conn = handle.conn
    validate_stored_issues(conn, report)
    profile = handle.metadata().get("profile") or "full"
    if profile == "mgf-compact":
        validate_compact(conn, report)
        validate_rounded_intensity(handle, report)
        validate_array_precision(handle, report)
        return
    validate_dense_index(conn, "spectra", "spectrum_index", report)
    validate_dense_index(conn, "chromatograms", "chromatogram_index", report)
    validate_unique_ids(handle, report)
    validate_ordinals(conn, report)
    validate_references(conn, report)
    validate_arrays(conn, report)
    validate_rounded_intensity(handle, report)
    validate_array_precision(handle, report)
    validate_params(conn, report)
    validate_manifest_relations(handle, report)


def validate_rounded_intensity(handle, report):
    if handle.metadata().get("intensity_rounding") != "half_away_from_zero":
        return
    conn = handle.conn
    selects = []
    if table_exists(conn, "mgf") and not table_exists(conn, "spectrum_data"):
        selects.extend(
            [
                "SELECT UNNEST(intensity_f32) AS value FROM mgf WHERE intensity_f32 IS NOT NULL",
                "SELECT UNNEST(intensity_f64) AS value FROM mgf WHERE intensity_f64 IS NOT NULL",
            ]
        )
    for table in ("spectrum_data", "chromatogram_data"):
        if table_exists(conn, table):
            selects.extend(
                [
                    f"SELECT UNNEST(intensity_f32) AS value FROM {table} WHERE intensity_f32 IS NOT NULL",
                    f"SELECT UNNEST(intensity_f64) AS value FROM {table} WHERE intensity_f64 IS NOT NULL",
                ]
            )
    if table_exists(conn, "auxiliary_arrays") and table_exists(conn, "array_definitions"):
        selects.extend(
            [
                "SELECT UNNEST(x.values_f32) AS value FROM auxiliary_arrays x JOIN array_definitions a USING (definition_id) WHERE a.role='intensity' AND x.values_f32 IS NOT NULL",
                "SELECT UNNEST(x.values_f64) AS value FROM auxiliary_arrays x JOIN array_definitions a USING (definition_id) WHERE a.role='intensity' AND x.values_f64 IS NOT NULL",
            ]
        )
    if not selects:
        return
    count = int(
        conn.execute(
            "SELECT COUNT(*) FROM ("
            + " UNION ALL ".join(selects)
            + ") values_ WHERE isfinite(value) AND value != trunc(value)"
        ).fetchone()[0]
    )
    if count:
        report.add(
            "error",
            "rounded_intensity_fractional",
            f"{count} finite intensity values are fractional despite the recorded half-away-from-zero policy",
        )


def validate_array_precision(handle, report):
    metadata = handle.metadata()
    declared = {
        "mz": metadata.get("mz_array_precision"),
        "intensity": metadata.get("intensity_array_precision"),
    }
    expected = {role: {"float32": "f32", "float64": "f64"}.get(value) for role, value in declared.items()}
    if not any(expected.values()):
        return
    conn = handle.conn
    if table_exists(conn, "array_definitions"):
        for role, dtype in expected.items():
            if not dtype:
                continue
            count = int(
                conn.execute(
                    "SELECT COUNT(*) FROM array_definitions "
                    "WHERE role=? AND physical_dtype NOT IN (?, 'raw', 'ascii')",
                    [role, dtype],
                ).fetchone()[0]
            )
            if count:
                report.add(
                    "error",
                    "array_precision_dtype",
                    f"{count} {role} array definitions do not use declared {declared[role]} precision",
                )
        payload_checks = [
            ("spectrum_data", "mz", "mz"),
            ("spectrum_data", "intensity", "intensity"),
            ("chromatogram_data", "intensity", "intensity"),
        ]
        for table, role, prefix in payload_checks:
            dtype = expected.get(role)
            if not dtype or not table_exists(conn, table):
                continue
            forbidden = [f"{prefix}_{name} IS NOT NULL" for name in {"f32", "f64", "i32", "i64"} - {dtype}]
            count = int(conn.execute(f"SELECT COUNT(*) FROM {table} WHERE {' OR '.join(forbidden)}").fetchone()[0])
            if count:
                report.add(
                    "error",
                    "array_precision_payload",
                    f"{count} {role} payload rows do not use declared {declared[role]} precision",
                )
        if table_exists(conn, "auxiliary_arrays"):
            for role, dtype in expected.items():
                if not dtype:
                    continue
                forbidden = [f"x.values_{name} IS NOT NULL" for name in {"f32", "f64", "i32", "i64"} - {dtype}]
                count = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM auxiliary_arrays x "
                        "JOIN array_definitions d USING (definition_id) "
                        f"WHERE d.role=? AND ({' OR '.join(forbidden)})",
                        [role],
                    ).fetchone()[0]
                )
                if count:
                    report.add(
                        "error",
                        "array_precision_payload",
                        f"{count} auxiliary {role} payloads do not use declared {declared[role]} precision",
                    )
    if table_exists(conn, "mgf") and not table_exists(conn, "spectrum_data"):
        for role, dtype in expected.items():
            if not dtype:
                continue
            other = "f64" if dtype == "f32" else "f32"
            count = int(conn.execute(f"SELECT COUNT(*) FROM mgf WHERE {role}_{other} IS NOT NULL").fetchone()[0])
            if count:
                report.add(
                    "error",
                    "array_precision_payload",
                    f"{count} compact {role} payloads do not use declared {declared[role]} precision",
                )


def validate_stored_issues(conn, report):
    if not table_exists(conn, "import_issues"):
        report.add("error", "missing_issue_relation", "v3 container is missing import_issues")
        return
    for row in fetch_dicts(
        conn,
        "SELECT severity, code, message, context, entity_index, path FROM import_issues WHERE NOT resolved ORDER BY issue_index",
    ):
        report.add(row["severity"], f"import:{row['code']}", row["message"], context=row.get("context"), entity_index=row.get("entity_index"), path=row.get("path"))


def validate_dense_index(conn, table, column, report):
    if not table_exists(conn, table):
        return
    count, distinct_count, low, high = conn.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT {column}), MIN({column}), MAX({column}) FROM {table}"
    ).fetchone()
    if count == 0:
        return
    if distinct_count != count or low != 0 or high != count - 1:
        report.add("error", "non_dense_index", f"{table}.{column} must be unique and dense from 0 through {count - 1}", context=table)


def validate_unique_ids(handle, report):
    ids = defaultdict(list)
    metadata = handle.metadata()
    if table_exists(handle.conn, "spectra"):
        for row in fetch_dicts(handle.conn, "SELECT spectrum_index, source_index, scan_number, native_id_override FROM spectra"):
            ids[("spectrum", reconstruct_v3_id(row, metadata))].append(row["spectrum_index"])
    if table_exists(handle.conn, "chromatograms"):
        for row in fetch_dicts(handle.conn, "SELECT chromatogram_index, source_index, native_id_override FROM chromatograms"):
            ids[("chromatogram", reconstruct_v3_id(row, metadata, kind="chromatogram"))].append(row["chromatogram_index"])
    for (context, native_id), indices in ids.items():
        if native_id is None:
            for index in indices:
                report.add("error", "missing_id", f"{context} ID is missing", context=context, entity_index=index)
        elif len(indices) > 1:
            report.add("error", "duplicate_id", f"{context} ID {native_id!r} is duplicated at {indices}", context=context)


def validate_ordinals(conn, report):
    groups = [
        ("scans", ["spectrum_index"], "scan_ordinal"),
        ("scan_windows", ["spectrum_index", "scan_ordinal"], "window_ordinal"),
        ("precursors", ["owner_kind", "owner_index"], "precursor_ordinal"),
        ("selected_ions", ["owner_kind", "owner_index", "precursor_ordinal"], "ion_ordinal"),
        ("products", ["owner_kind", "owner_index"], "product_ordinal"),
    ]
    for table, keys, ordinal in groups:
        if not table_exists(conn, table):
            continue
        key_sql = ", ".join(keys)
        rows = conn.execute(
            f"SELECT {key_sql}, COUNT(*), COUNT(DISTINCT {ordinal}), MIN({ordinal}), MAX({ordinal}) FROM {table} GROUP BY {key_sql}"
        ).fetchall()
        for row in rows:
            count, distinct_count, low, high = row[-4:]
            if distinct_count != count or low != 0 or high != count - 1:
                report.add("error", "non_dense_ordinal", f"{table}.{ordinal} is not dense for owner {row[:-4]}", context=table)


def validate_references(conn, report):
    checks = [
        ("spectrum_data", "spectrum_index", "spectra", "spectrum_index"),
        ("scans", "spectrum_index", "spectra", "spectrum_index"),
        ("scan_windows", "spectrum_index", "spectra", "spectrum_index"),
    ]
    for source, source_key, target, target_key in checks:
        if not table_exists(conn, source) or not table_exists(conn, target):
            continue
        missing = conn.execute(
            f"SELECT COUNT(*) FROM {source} s LEFT JOIN {target} t ON s.{source_key}=t.{target_key} WHERE t.{target_key} IS NULL"
        ).fetchone()[0]
        if missing:
            report.add("error", "missing_reference", f"{missing} rows in {source} reference missing {target} rows", context=source)
    if table_exists(conn, "precursors") and table_exists(conn, "spectra"):
        missing = conn.execute(
            "SELECT COUNT(*) FROM precursors p LEFT JOIN spectra s ON p.precursor_spectrum_index=s.spectrum_index WHERE p.precursor_spectrum_index IS NOT NULL AND s.spectrum_index IS NULL"
        ).fetchone()[0]
        if missing:
            report.add("error", "missing_precursor_reference", f"{missing} precursor spectrum references are missing")


def validate_arrays(conn, report):
    for table, index, roles in (
        ("spectrum_data", "spectrum_index", ("mz", "intensity")),
        ("chromatogram_data", "chromatogram_index", ("time", "intensity")),
    ):
        if not table_exists(conn, table):
            continue
        role_results = {}
        for role in roles:
            rows = conn.execute(
                f"""
                SELECT d.{index}, a.physical_dtype,
                       CAST(d.{role}_f32 IS NOT NULL AS INTEGER)
                     + CAST(d.{role}_f64 IS NOT NULL AS INTEGER)
                     + CAST(d.{role}_i32 IS NOT NULL AS INTEGER)
                     + CAST(d.{role}_i64 IS NOT NULL AS INTEGER)
                     + CAST(d.{role}_ascii IS NOT NULL AS INTEGER)
                     + CAST(d.{role}_raw IS NOT NULL AS INTEGER) AS payload_count,
                       CASE a.physical_dtype
                         WHEN 'f32' THEN d.{role}_f32 IS NOT NULL
                         WHEN 'f64' THEN d.{role}_f64 IS NOT NULL
                         WHEN 'i32' THEN d.{role}_i32 IS NOT NULL
                         WHEN 'i64' THEN d.{role}_i64 IS NOT NULL
                         WHEN 'ascii' THEN d.{role}_ascii IS NOT NULL
                         WHEN 'raw' THEN d.{role}_raw IS NOT NULL
                         ELSE FALSE
                       END AS matching_payload,
                       COALESCE(len(d.{role}_f32), len(d.{role}_f64), len(d.{role}_i32), len(d.{role}_i64)) AS value_count
                FROM {table} d
                LEFT JOIN array_definitions a ON a.definition_id=d.{role}_definition_id
                ORDER BY d.{index}
                """
            ).fetchall()
            role_results[role] = {row[0]: row[4] for row in rows}
            for entity_index, dtype, payload_count, matching_payload, _ in rows:
                if dtype is None:
                    report.add("error", "missing_primary_array", f"{table} row {entity_index} lacks {role}", context=table, entity_index=entity_index)
                elif payload_count != 1 or not matching_payload:
                    report.add("error", "array_payload_union", f"{table} {entity_index} {role} payload does not match {dtype}", context=table, entity_index=entity_index)
        for entity_index in set().union(*(values.keys() for values in role_results.values())):
            lengths = [values.get(entity_index) for values in role_results.values()]
            if None not in lengths and len(set(lengths)) > 1:
                report.add("error", "primary_array_length_mismatch", f"{table} row {entity_index} has lengths {lengths}", context=table, entity_index=entity_index)
    validate_auxiliary_array_unions(conn, report)


def validate_auxiliary_array_unions(conn, report):
    if not table_exists(conn, "auxiliary_arrays"):
        return
    rows = conn.execute(
        """
        SELECT x.owner_kind, x.owner_index, x.array_ordinal, a.physical_dtype,
               CAST(x.values_f32 IS NOT NULL AS INTEGER)
             + CAST(x.values_f64 IS NOT NULL AS INTEGER)
             + CAST(x.values_i32 IS NOT NULL AS INTEGER)
             + CAST(x.values_i64 IS NOT NULL AS INTEGER)
             + CAST(x.values_ascii IS NOT NULL AS INTEGER)
             + CAST(x.values_raw IS NOT NULL AS INTEGER) AS payload_count,
               CASE a.physical_dtype
                 WHEN 'f32' THEN x.values_f32 IS NOT NULL WHEN 'f64' THEN x.values_f64 IS NOT NULL
                 WHEN 'i32' THEN x.values_i32 IS NOT NULL WHEN 'i64' THEN x.values_i64 IS NOT NULL
                 WHEN 'ascii' THEN x.values_ascii IS NOT NULL WHEN 'raw' THEN x.values_raw IS NOT NULL
                 ELSE FALSE
               END AS matching_payload
        FROM auxiliary_arrays x LEFT JOIN array_definitions a USING (definition_id)
        """
    ).fetchall()
    for owner_kind, owner_index, ordinal, dtype, payload_count, matching in rows:
        if dtype is None or payload_count != 1 or not matching:
            context = "spectrum" if owner_kind == 1 else "chromatogram"
            report.add("error", "array_payload_union", f"auxiliary array {ordinal} payload does not match {dtype}", context=context, entity_index=owner_index)


def validate_params(conn, report):
    if not table_exists(conn, "entity_params"):
        return
    for row in fetch_dicts(conn, "SELECT * FROM entity_params"):
        present = [name for name in ("bool", "int", "float", "string") if row.get(f"value_{name}") is not None]
        expected = [] if row["value_type"] == "null" else [row["value_type"]]
        if present != expected:
            report.add("error", "parameter_value_union", f"parameter {row['name']!r} value columns {present} do not match {row['value_type']}", context=row["context"], entity_index=row["entity_index"])


def validate_manifest_relations(handle, report):
    manifest = handle.manifest
    if manifest is None:
        raw = handle.metadata().get("mzduck_manifest")
        try:
            manifest = json.loads(raw or "")
        except json.JSONDecodeError:
            report.add("error", "manifest_json", "DuckDB mzduck_manifest is invalid JSON")
            return
    declared = {row["name"]: row for row in manifest.get("relations", [])}
    actual = {
        row[0]: row[1]
        for row in handle.conn.execute(
            "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema='main'"
        ).fetchall()
    }
    for name, relation in declared.items():
        if relation.get("required") and name not in actual:
            report.add("error", "manifest_missing_relation", f"required relation {name} is missing")
            continue
        if name in actual:
            count = handle.conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
            if int(relation.get("row_count", -1)) != int(count):
                report.add("error", "manifest_row_count", f"manifest row count for {name} is {relation.get('row_count')}, actual {count}")


def validate_compact(conn, report):
    validate_dense_index(conn, "mgf", "spectrum_index", report)
    if not table_exists(conn, "mgf"):
        return
    for row in fetch_dicts(conn, "SELECT * FROM mgf ORDER BY spectrum_index"):
        mz_columns = [name for name in ("f32", "f64") if row.get(f"mz_{name}") is not None]
        intensity_columns = [name for name in ("f32", "f64") if row.get(f"intensity_{name}") is not None]
        if len(mz_columns) != 1 or len(intensity_columns) != 1:
            report.add("error", "compact_payload_union", "MGF compact row must have one m/z and intensity payload", context="spectrum", entity_index=row["spectrum_index"])
        elif len(row[f"mz_{mz_columns[0]}"]) != len(row[f"intensity_{intensity_columns[0]}"]):
            report.add("error", "primary_array_length_mismatch", "MGF compact arrays differ in length", context="spectrum", entity_index=row["spectrum_index"])


def validate_parquet_checksums(source, manifest, report):
    if manifest is None:
        report.add("error", "missing_manifest", "Parquet container manifest is unavailable")
        return
    if source.is_dir():
        for relation in manifest.get("relations", []):
            path = source / relation.get("path", "")
            if path.is_file() and relation.get("sha256") and sha256_file(path) != relation["sha256"]:
                report.add("error", "checksum", f"SHA-256 mismatch for {relation['path']}")
    else:
        with zipfile.ZipFile(source) as archive:
            for relation in manifest.get("relations", []):
                member = relation.get("path")
                if not member or not relation.get("sha256"):
                    continue
                digest = hashlib.sha256()
                with archive.open(member) as handle:
                    for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                        digest.update(chunk)
                if digest.hexdigest() != relation["sha256"]:
                    report.add("error", "checksum", f"SHA-256 mismatch for {member}")


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def format_validation_text(report):
    data = report.as_dict()
    status = "valid" if data["valid"] else "invalid"
    lines = [
        f"{data['input']}: {status}",
        f"schema_version: {data['schema_version']}",
        f"container_format: {data['container_format']}",
        "issues: " + ", ".join(f"{key}={value}" for key, value in data["counts"].items()),
    ]
    for issue in data["issues"]:
        location = "" if issue["entity_index"] is None else f" [{issue['context']} {issue['entity_index']}]"
        lines.append(f"{issue['severity']}: {issue['code']}{location}: {issue['message']}")
    if data["details_truncated"]:
        lines.append("issue details truncated")
    return "\n".join(lines)
