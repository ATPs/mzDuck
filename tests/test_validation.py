from __future__ import annotations

import duckdb
import json

from mzduck.import_mzml import convert_mzml_to_parquet
from mzduck.validation import validate_path


def test_validate_v3_and_historical_v2(tiny_mzduck):
    current = validate_path(tiny_mzduck)
    assert current.valid
    assert current.schema_version == "3"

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
