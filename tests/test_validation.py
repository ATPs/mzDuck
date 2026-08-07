from __future__ import annotations

import duckdb
import json
import pytest

from mzduck import MzDuckFile
from mzduck.import_mzml import convert_mzml_to_parquet
from mzduck.validation import validate_path


def test_validate_v4_and_historical_v2(tiny_mzduck):
    current = validate_path(tiny_mzduck)
    assert current.valid
    assert current.schema_version == "4"

    historical = validate_path("mzduck/example_data/tiny-v2.mzduck")
    assert historical.valid
    assert historical.schema_version == "2"
    assert historical.counts["info"] == 1


def test_validate_reports_non_dense_spectrum_index(tiny_mzduck):
    with duckdb.connect(str(tiny_mzduck)) as conn:
        conn.execute("UPDATE spectra SET spectrum_index = 9 WHERE spectrum_index = 1")

    report = validate_path(tiny_mzduck)

    assert not report.valid
    assert any(issue.code == "non_dense_index" for issue in report.issues)


def test_validate_parquet_member_checksum(tiny_mzml, tmp_path):
    output = tmp_path / "parquet"
    convert_mzml_to_parquet(tiny_mzml, output, compute_sha256=False)
    manifest_path = output / "mzduck_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["relations"][0]["sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    report = validate_path(output)
    assert not report.valid
    assert any(issue.code == "checksum" for issue in report.issues)


@pytest.mark.parametrize(
    ("mutation", "expected_code"),
    [
        ("DELETE FROM spectrum_data WHERE spectrum_index=0", "primary_data_cardinality"),
        (
            "UPDATE scan_windows SET scan_ordinal=99 WHERE spectrum_index=0",
            "missing_reference",
        ),
        (
            "UPDATE selected_ions SET owner_index=999 WHERE owner_index=0",
            "missing_reference",
        ),
        ("UPDATE precursors SET owner_index=999 WHERE owner_index=0", "missing_owner"),
        (
            "INSERT INTO products(owner_kind, owner_index, product_ordinal) VALUES (1, 999, 0)",
            "missing_owner",
        ),
        (
            "INSERT INTO auxiliary_arrays(owner_kind, owner_index, array_ordinal, definition_id) "
            "VALUES (1, 999, 99, 0)",
            "missing_owner",
        ),
        (
            "UPDATE spectrum_data SET intensity_array_ordinal=mz_array_ordinal "
            "WHERE spectrum_index=0",
            "non_dense_ordinal",
        ),
        (
            "UPDATE spectrum_data SET mz_definition_id=999 WHERE spectrum_index=0",
            "array_definition_reference",
        ),
        (
            "INSERT INTO entity_params(context, entity_index, scope, param_ordinal, "
            "param_kind, name, value_type) VALUES ('spectrum', 999, 'spectrum', 0, "
            "'user', 'broken', 'null')",
            "missing_parameter_owner",
        ),
        (
            "INSERT INTO entity_params(context, entity_index, scope, owner_ordinal, "
            "param_ordinal, param_kind, name, value_type) VALUES "
            "('spectrum', 0, 'scan', 999, 0, 'user', 'broken', 'null')",
            "missing_parameter_structure",
        ),
        (
            "INSERT INTO entity_params(context, entity_index, scope, param_ordinal, "
            "param_kind, name, value_type) VALUES ('spectrum', 0, 'unknown', 0, "
            "'user', 'broken', 'null')",
            "invalid_parameter_scope",
        ),
        (
            "INSERT INTO products(owner_kind, owner_index, product_ordinal) VALUES (3, 0, 0)",
            "invalid_owner_kind",
        ),
        (
            "INSERT INTO chromatograms(chromatogram_index, source_index, polarity) VALUES (0, 0, 0)",
            "primary_data_cardinality",
        ),
    ],
)
def test_validate_normalized_reference_graph(tiny_mzduck, mutation, expected_code):
    with duckdb.connect(str(tiny_mzduck)) as conn:
        conn.execute(mutation)

    report = validate_path(tiny_mzduck)

    assert not report.valid
    assert any(issue.code == expected_code for issue in report.issues), report.as_dict()


def test_validate_compact_manifest_row_count(tiny_mzml, tmp_path):
    output = tmp_path / "compact.mzduck"
    with MzDuckFile.from_mzml(
        tiny_mzml,
        output,
        ms2_mgf_only=True,
        compute_sha256=False,
    ) as db:
        manifest = json.loads(db.metadata()["mzduck_manifest"])
        next(row for row in manifest["relations"] if row["name"] == "mgf")[
            "row_count"
        ] += 1
        db.query(
            "UPDATE run_metadata SET value=? WHERE key='mzduck_manifest'",
            [json.dumps(manifest)],
        )

    report = validate_path(output)

    assert not report.valid
    assert any(issue.code == "manifest_row_count" for issue in report.issues)


def test_validate_parquet_manifest_row_count(tiny_mzml, tmp_path):
    output = tmp_path / "parquet-row-count"
    convert_mzml_to_parquet(tiny_mzml, output, compute_sha256=False)
    manifest_path = output / "mzduck_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["relations"][0]["row_count"] += 1
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    report = validate_path(output, verify_checksums=False)

    assert not report.valid
    assert any(issue.code == "manifest_row_count" for issue in report.issues)


def test_validate_quotes_external_manifest_relation_names(tiny_mzml, tmp_path):
    output = tmp_path / "quoted-relation"
    convert_mzml_to_parquet(tiny_mzml, output, compute_sha256=False)
    relation_path = output / "quoted.parquet"
    relation_sql = str(relation_path).replace("'", "''")
    with duckdb.connect() as conn:
        conn.execute(
            f"COPY (SELECT 1 AS value LIMIT 0) TO '{relation_sql}' (FORMAT PARQUET)"
        )

    manifest_path = output / "mzduck_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    relation_name = 'quoted"; SELECT 999; SELECT COUNT(*) FROM "quoted'
    manifest["relations"].append(
        {
            "name": relation_name,
            "path": relation_path.name,
            "required": True,
            "derived": False,
            "row_count": 0,
        }
    )
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    report = validate_path(output, verify_checksums=False)

    assert report.valid, report.as_dict()
    with MzDuckFile.open(output) as handle:
        assert relation_name in {row["table"] for row in handle.inspect()["tables"]}


def test_validate_rejects_undeclared_actual_relation(tiny_mzduck):
    with duckdb.connect(str(tiny_mzduck)) as conn:
        conn.execute("CREATE TABLE stray_relation(value INTEGER)")

    report = validate_path(tiny_mzduck)

    assert not report.valid
    assert any(issue.code == "manifest_undeclared_relation" for issue in report.issues)


def test_validate_requires_duckdb_manifest(tiny_mzduck):
    with duckdb.connect(str(tiny_mzduck)) as conn:
        conn.execute("DELETE FROM run_metadata WHERE key='mzduck_manifest'")

    report = validate_path(tiny_mzduck)

    assert not report.valid
    assert any(issue.code == "missing_manifest" for issue in report.issues)
