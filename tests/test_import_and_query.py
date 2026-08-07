from __future__ import annotations

import importlib
import json
from pathlib import Path

import numpy as np
import pytest
from lxml import etree

from mzduck import (
    AmbiguousLookupError,
    MzDuckFile,
    convert_mzml_to_parquet,
    to_mgf,
    to_mzml,
)
from mzduck.errors import UsageError


def test_import_creates_v4_schema_manifest_and_metadata(tiny_mzduck):
    with MzDuckFile.open(tiny_mzduck, read_only=True) as db:
        metadata = db.metadata()
        assert metadata["schema_version"] == "4"
        assert metadata["format_name"] == "mzDuck"
        assert metadata["source_filename"] == "tiny.mzML"
        assert metadata["source_compression"] == "none"
        assert metadata["container_format"] == "duckdb"
        assert metadata["run_id"] == "tiny_run"
        assert metadata["spectrum_count"] == "2"
        assert metadata["rt_unit"] == "second"
        assert metadata["native_id_template"] == "controllerType=0 controllerNumber=1 scan={scan_number}"
        manifest = json.loads(metadata["mzduck_manifest"])
        assert manifest["format"] == {"name": "mzDuck", "schema_version": 4}

        assert db.query("SELECT COUNT(*) FROM spectra").fetchone()[0] == 2
        assert db.query("SELECT SUM(COALESCE(len(mz_f32), len(mz_f64))) FROM spectrum_data").fetchone()[0] == 5
        assert db.query("SELECT COUNT(*) FROM mgf").fetchone()[0] == 2
        assert db.query("SELECT table_type FROM information_schema.tables WHERE table_name='mgf'").fetchone()[0] == "VIEW"
        assert {row[0]: row[1] for row in db.query("DESCRIBE selected_ions").fetchall()}["charge"] == "TINYINT"
        assert {row[0]: row[1] for row in db.query("DESCRIBE mgf").fetchall()}["precursor_charge"] == "TINYINT"


def test_import_normalizes_out_of_range_charge_to_zero(tiny_invalid_charge_mzml, tmp_path, capsys):
    path = tmp_path / "invalid-charge.mzduck"

    with MzDuckFile.from_mzml(
        tiny_invalid_charge_mzml,
        path,
        overwrite=True,
        batch_size=1,
        compute_sha256=False,
    ) as db:
        assert db.query("SELECT charge FROM selected_ions WHERE owner_index = 0").fetchone()[0] == 0
        assert db.query("SELECT precursor_charge FROM mgf WHERE spectrum_index = 0").fetchone()[0] == 0
        assert db.metadata()["unresolved_error_count"] == "0"
        issue = db.query(
            """
            SELECT severity, original_value_json, repaired_value_json, resolved
            FROM import_issues WHERE code = 'charge_state_out_of_range'
            """
        ).fetchone()
        assert issue == ("warning", "1294941225", "0", True)

    assert "mzduck warning: charge state 1294941225" in capsys.readouterr().err


def test_get_spectrum_preserves_peak_order_and_nested_structure(tiny_mzduck):
    with MzDuckFile.open(tiny_mzduck, read_only=True) as db:
        spectrum = db.get_spectrum(2)
        assert spectrum["spectrum_index"] == 1
        assert spectrum["id"] == "controllerType=0 controllerNumber=1 scan=2"
        assert spectrum["instrument_configuration_ref"] == "IC2"
        assert spectrum["scan_number"] == 2
        assert spectrum["rt"] == 120.0
        assert spectrum["rt_unit"] == "second"
        assert spectrum["precursors"][0]["selected_ions"][0]["charge"] == 3
        assert spectrum["title"] == "tiny.2.2.3"
        np.testing.assert_allclose(spectrum["mz"], [300.0, 250.0])
        np.testing.assert_allclose(spectrum["intensity"], [5.0, 15.0])


def test_index_and_id_lookup_api(tiny_mzduck):
    with MzDuckFile.open(tiny_mzduck, read_only=True) as db:
        assert db.get_spectrum_by_index(0)["scan_number"] == 1
        assert db.get_spectrum_by_id("controllerType=0 controllerNumber=1 scan=2")["spectrum_index"] == 1
        assert [item["spectrum_index"] for item in db.iter_spectra()] == [0, 1]


def test_complete_id_index_accelerates_template_ids(tiny_mzml, tmp_path):
    path = tmp_path / "indexed-id.mzduck"
    with MzDuckFile.from_mzml(
        tiny_mzml, path, index=("id",), compute_sha256=False
    ) as db:
        assert db.metadata()["id_index_complete"] == "true"
        assert db.query("SELECT COUNT(*) FROM spectrum_id_index").fetchone()[0] == 2
        assert db.query("SELECT COUNT(*) FROM spectra WHERE native_id_override IS NULL").fetchone()[0] == 2
        assert db.get_spectrum_by_id(
            "controllerType=0 controllerNumber=1 scan=2"
        )["spectrum_index"] == 1


def test_old_partial_id_index_falls_back_to_reconstruction(tiny_mzml, tmp_path):
    path = tmp_path / "partial-id.mzduck"
    with MzDuckFile.from_mzml(
        tiny_mzml, path, index=("id",), compute_sha256=False
    ) as db:
        db.query("DELETE FROM spectrum_id_index WHERE spectrum_index=1")
        db.query("DELETE FROM run_metadata WHERE key='id_index_complete'")
    with MzDuckFile.open(path) as db:
        assert db.get_spectrum_by_id(
            "controllerType=0 controllerNumber=1 scan=2"
        )["spectrum_index"] == 1


def test_id_index_handles_raw_ids_and_ambiguity(tiny_mzml, tmp_path):
    source = tmp_path / "raw-ids.mzML"
    tree = etree.parse(str(tiny_mzml))
    spectra = tree.xpath("//*[local-name()='spectrum']")
    spectra[0].set("id", "index=0")
    spectra[1].set("id", "index=1")
    tree.write(str(source), xml_declaration=True, encoding="utf-8")
    path = tmp_path / "raw-ids.mzduck"
    with MzDuckFile.from_mzml(
        source, path, index=("id",), compute_sha256=False
    ) as db:
        assert db.get_spectrum_by_id("index=1")["spectrum_index"] == 1
        db.query("UPDATE spectrum_id_index SET native_id='duplicate'")
        with pytest.raises(AmbiguousLookupError):
            db.get_spectrum_by_id("duplicate")


def test_top_level_exports_and_parquet_conversion(tiny_mzml, tiny_mzduck, tmp_path):
    mgf_output = tmp_path / "top-level.mgf"
    mzml_output = tmp_path / "top-level.mzML"
    parquet_output = tmp_path / "top-level-parquet"
    mgf_output.write_text("old")
    mzml_output.write_text("old")

    with pytest.raises(FileExistsError):
        to_mgf(tiny_mzduck, mgf_output)
    with pytest.raises(FileExistsError):
        to_mzml(tiny_mzduck, mzml_output)

    to_mgf(tiny_mzduck, mgf_output, overwrite=True)
    to_mzml(tiny_mzduck, mzml_output, overwrite=True)
    convert_mzml_to_parquet(tiny_mzml, parquet_output, compute_sha256=False)

    assert "BEGIN IONS" in mgf_output.read_text()
    assert "<mzML" in mzml_output.read_text()
    with MzDuckFile.open(parquet_output) as db:
        assert db.inspect()["spectrum_count"] == 2

    with pytest.raises(UsageError):
        to_mzml(tiny_mzduck, tmp_path / "invalid.mzML", mz_precision=16)

    misleading_name = tmp_path / "duckdb-container.parquet"
    misleading_name.write_bytes(Path(tiny_mzduck).read_bytes())
    to_mgf(misleading_name, tmp_path / "misleading-name.mgf")


def test_sql_queries_use_seconds(tiny_mzduck):
    with MzDuckFile.open(tiny_mzduck, read_only=True) as db:
        assert db.query("SELECT scan_number FROM mgf WHERE precursor_mz BETWEEN ? AND ?", [445.0, 446.0]).fetchall() == [(1,)]
        xic = db.query(
            """
            SELECT rt_seconds, SUM(p.intensity)
            FROM (
                SELECT rt_seconds, UNNEST(mz_array) AS mz, UNNEST(intensity_array) AS intensity
                FROM mgf
            ) p
            WHERE p.mz BETWEEN 149.0 AND 151.0
            GROUP BY rt_seconds ORDER BY rt_seconds
            """
        ).fetchall()
        assert xic == [(90.0, 50.0)]


def test_inspect_summary(tiny_mzduck):
    with MzDuckFile.open(tiny_mzduck, read_only=True) as db:
        summary = db.inspect()
    assert summary["schema_version"] == "4"
    assert summary["source_filename"] == "tiny.mzML"
    assert summary["source_compression"] == "none"
    assert summary["spectrum_count"] == 2
    assert summary["peak_count"] == 5
    assert summary["ms2_spectrum_count"] == 2
    assert summary["scan_number_range"] == [1, 2]
    assert summary["rt_range"] == [90.0, 120.0]


def test_optional_scan_number_index(tiny_mzml, tmp_path):
    path = tmp_path / "indexed.mzduck"
    with MzDuckFile.from_mzml(tiny_mzml, path, overwrite=True, batch_size=1, index_scan_number=True, compute_sha256=False):
        pass
    with MzDuckFile.open(path, read_only=True) as db:
        indexes = {row[0] for row in db.query("SELECT index_name FROM duckdb_indexes()").fetchall()}
        assert "idx_spectra_scan_number" in indexes


def test_ms2_mgf_only_mode_has_physical_contract(tiny_mzml, tmp_path):
    path = tmp_path / "mgf-only.mzduck"
    with MzDuckFile.from_mzml(tiny_mzml, path, overwrite=True, batch_size=1, ms2_mgf_only=True, compute_sha256=False):
        pass
    with MzDuckFile.open(path, read_only=True) as db:
        tables = {row[0] for row in db.query("SHOW TABLES").fetchall()}
        assert tables == {"mgf", "run_metadata", "import_issues"}
        assert db.metadata()["profile"] == "mgf-compact"
        assert db.query("SELECT table_type FROM information_schema.tables WHERE table_name='mgf'").fetchone()[0] == "BASE TABLE"
        assert {row[0]: row[1] for row in db.query("DESCRIBE mgf").fetchall()}["precursor_charge"] == "TINYINT"
        spectrum = db.get_spectrum(1)
        assert spectrum["title"] == "mgf-only.1.1.2"
        mzml_path = tmp_path / "mgf-only-roundtrip.mzML"
        db.to_mzml(mzml_path)
    assert mzml_path.exists()


def test_ms1_default_and_ms1_only_modes(tiny_with_ms1_mzml, tmp_path):
    default_path = tmp_path / "with-ms1.mzduck"
    with MzDuckFile.from_mzml(tiny_with_ms1_mzml, default_path, overwrite=True, batch_size=1, compute_sha256=False):
        pass
    with MzDuckFile.open(default_path, read_only=True) as db:
        assert db.inspect()["ms1_spectrum_count"] == 2
        assert db.inspect()["ms2_spectrum_count"] == 1
        np.testing.assert_allclose(db.get_spectrum(1)["mz"], [400.0, 500.0])

    ms1_only_path = tmp_path / "ms1-only.mzduck"
    with MzDuckFile.from_mzml(tiny_with_ms1_mzml, ms1_only_path, overwrite=True, batch_size=1, ms1_only=True, compute_sha256=False):
        pass
    with MzDuckFile.open(ms1_only_path, read_only=True) as db:
        assert db.inspect()["spectrum_count"] == 2
        assert db.inspect()["ms2_spectrum_count"] == 0
        with pytest.raises(ValueError, match="MGF-compatible"):
            db.to_mgf(tmp_path / "should-not-exist.mgf")


def test_start_end_scan_and_index_subset(tiny_with_ms1_mzml, tmp_path):
    path = tmp_path / "subset.mzduck"
    with MzDuckFile.from_mzml(tiny_with_ms1_mzml, path, overwrite=True, batch_size=1, start_scan=2, end_scan=2, start_index=1, end_index=1, compute_sha256=False):
        pass
    with MzDuckFile.open(path, read_only=True) as db:
        assert db.inspect()["spectrum_count"] == 1
        assert db.get_spectrum(2)["spectrum_index"] == 0


def test_filter_string_exact_rule_and_raw_fallback(tiny_thermo_filter_mzml, tiny_raw_filter_mzml, tmp_path):
    rule_path = tmp_path / "thermo-filter.mzduck"
    with MzDuckFile.from_mzml(tiny_thermo_filter_mzml, rule_path, overwrite=True, compute_sha256=False):
        pass
    with MzDuckFile.open(rule_path, read_only=True) as db:
        assert db.metadata()["filter_string_encoding"] == "thermo_ms2_v1"
        assert db.query("SELECT COUNT(*) FROM scans WHERE filter_string_override IS NOT NULL").fetchone()[0] == 0
        assert db.get_spectrum(1)["filter_string"] == "FTMS + c NSI d Full ms2 445.3400@hcd27.50 [90.0000-1000.0000]"

    raw_path = tmp_path / "raw-filter.mzduck"
    with MzDuckFile.from_mzml(tiny_raw_filter_mzml, raw_path, overwrite=True, compute_sha256=False):
        pass
    with MzDuckFile.open(raw_path, read_only=True) as db:
        assert db.metadata()["filter_string_encoding"] == "raw"
        assert db.get_spectrum(1)["filter_string"] == "CUSTOM FILTER STRING"


def test_ms2_only_and_gzip(tiny_mzml, tiny_mzml_gz, tmp_path):
    ms2_path = tmp_path / "ms2-only.mzduck"
    with MzDuckFile.from_mzml(tiny_mzml, ms2_path, overwrite=True, ms2_only=True, compute_sha256=False):
        pass
    with MzDuckFile.open(ms2_path, read_only=True) as db:
        assert db.inspect()["spectrum_count"] == 2
        assert all(item["ms_level"] == 2 for item in db.iter_spectra())

    gzip_path = tmp_path / "tiny-from-gzip.mzduck"
    with MzDuckFile.from_mzml(tiny_mzml_gz, gzip_path, overwrite=True, compute_sha256=False):
        pass
    with MzDuckFile.open(gzip_path, read_only=True) as db:
        assert db.inspect()["source_compression"] == "gzip"
        assert db.get_spectrum(2)["title"] == "tiny-from-gzip.2.2.3"


def test_historical_v2_fixture_remains_readable():
    with MzDuckFile.open("mzduck/example_data/tiny-v2.mzduck", read_only=True) as db:
        assert db.metadata()["schema_version"] == "2"
        assert db.get_spectrum(2)["scan_number"] == 2
        assert len(list(db.iter_spectra())) == 2


def test_importable_top_level_api_stays_available():
    module = importlib.import_module("mzduck")
    for name in (
        "MzDuckFile",
        "from_mzml",
        "open",
        "to_mgf",
        "to_mzml",
        "convert_mzml_to_parquet",
        "convert_mzml_to_mgf_parquet",
        "AmbiguousLookupError",
    ):
        assert hasattr(module, name)
