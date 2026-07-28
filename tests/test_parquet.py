from __future__ import annotations

import json
import zipfile

import duckdb

from mzduck import MzDuckFile
from mzduck.cli import main


def parquet_scalar(path, sql):
    conn = duckdb.connect()
    try:
        return conn.execute(sql.format(path=str(path))).fetchone()[0]
    finally:
        conn.close()


def parquet_columns(path):
    conn = duckdb.connect()
    try:
        rows = conn.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)",
            [str(path)],
        ).fetchall()
        return [row[0] for row in rows]
    finally:
        conn.close()


def parquet_format_version(path):
    return parquet_scalar(path, "SELECT format_version FROM parquet_file_metadata('{path}')")


def parquet_kv_metadata(path):
    conn = duckdb.connect()
    try:
        return {
            key.decode(): value.decode()
            for key, value in conn.execute(
                "SELECT key, value FROM parquet_kv_metadata(?)", [str(path)]
            ).fetchall()
        }
    finally:
        conn.close()


def test_cli_convert_parquet_directory_omits_empty_tables(tiny_mzml, tmp_path):
    output = tmp_path / "tiny-parquet"

    assert main(
        [
            "convert",
            str(tiny_mzml),
            "-o",
            str(output),
            "--parquet",
            "--overwrite",
            "--batch-size",
            "1",
            "--no-sha256",
        ]
    ) == 0

    members = {path.name for path in output.iterdir()}
    assert "mzduck_manifest.json" in members
    assert {"run_metadata.parquet", "spectra.parquet", "spectrum_data.parquet", "import_issues.parquet"} <= members
    assert "chromatograms.parquet" not in members
    assert parquet_scalar(
        output / "spectra.parquet",
        "SELECT COUNT(*) FROM read_parquet('{path}')",
    ) == 2
    assert parquet_scalar(
        output / "run_metadata.parquet",
        "SELECT value FROM read_parquet('{path}') WHERE key = 'container_format'",
    ) == "parquet"
    assert {
        parquet_format_version(path)
        for path in output.glob("*.parquet")
    } == {2}
    manifest = json.loads((output / "mzduck_manifest.json").read_text())
    assert manifest["container"]["parquet_version"] == "v2"
    with MzDuckFile.open(output) as handle:
        assert handle.inspect()["parquet_version"] == "v2"
        assert handle.inspect()["intensity_rounding"] == "half_away_from_zero"
        assert handle.query("SELECT COUNT(*) FROM mgf").fetchone()[0] == 2
        mgf_output = tmp_path / "container.mgf"
        handle.to_mgf(mgf_output)
        assert mgf_output.is_file()


def test_cli_convert_parquet_zip_uses_stored_members(tiny_mzml, tmp_path):
    output = tmp_path / "tiny.parquet.zip"

    assert main(
        [
            "convert",
            str(tiny_mzml),
            "-o",
            str(output),
            "--parquet-zip",
            "--overwrite",
            "--batch-size",
            "1",
            "--no-sha256",
        ]
    ) == 0

    with zipfile.ZipFile(output) as archive:
        members = {info.filename for info in archive.infolist()}
        assert "mzduck_manifest.json" in members
        assert {"run_metadata.parquet", "spectra.parquet", "spectrum_data.parquet"} <= members
        assert all(info.compress_type == zipfile.ZIP_STORED for info in archive.infolist())
        archive.extract("spectra.parquet", path=tmp_path)

    assert parquet_scalar(
        tmp_path / "spectra.parquet",
        "SELECT COUNT(*) FROM read_parquet('{path}')",
    ) == 2
    assert parquet_format_version(tmp_path / "spectra.parquet") == 2


def test_cli_convert_parquet_outputs_can_disable_v2_and_rounding(tiny_mzml, tmp_path):
    for container_option, output_name in (
        ("--parquet", "tiny-v1-exact"),
        ("--parquet-zip", "tiny-v1-exact.zip"),
    ):
        output = tmp_path / output_name
        assert main(
            [
                "convert",
                str(tiny_mzml),
                "-o",
                str(output),
                container_option,
                "--overwrite",
                "--no-sha256",
                "--no-parquet-v2",
                "--no-round-intensity",
            ]
        ) == 0

        if container_option == "--parquet-zip":
            root = tmp_path / "unzipped-v1-exact"
            with zipfile.ZipFile(output) as archive:
                archive.extractall(root)
        else:
            root = output

        assert {parquet_format_version(path) for path in root.glob("*.parquet")} == {1}
        manifest = json.loads((root / "mzduck_manifest.json").read_text())
        assert manifest["container"]["parquet_version"] == "v1"
        with MzDuckFile.open(output) as handle:
            assert handle.inspect()["parquet_version"] == "v1"
            assert handle.inspect()["intensity_rounding"] == "none"


def test_parquet_keeps_raw_filter_scan_values(tiny_raw_filter_mzml, tmp_path):
    output = tmp_path / "raw-filter-parquet"

    assert main(
        [
            "convert",
            str(tiny_raw_filter_mzml),
            "-o",
            str(output),
            "--parquet",
            "--overwrite",
            "--batch-size",
            "1",
            "--no-sha256",
        ]
    ) == 0

    members = {path.name for path in output.iterdir()}
    assert "scans.parquet" in members
    assert parquet_scalar(
        output / "scans.parquet",
        "SELECT COUNT(*) FROM read_parquet('{path}') WHERE filter_string_override = 'CUSTOM FILTER STRING'",
    ) == 1


def test_cli_mzml_mgf_writes_single_self_describing_parquet(tiny_mzml, tmp_path):
    output = tmp_path / "tiny.mgf.parquet"

    assert main(
        [
            "mzml-mgf",
            str(tiny_mzml),
            "-o",
            str(output),
            "--overwrite",
            "--batch-size",
            "1",
        ]
    ) == 0

    assert output.exists()
    assert parquet_columns(output) == [
        "scan_number",
        "source_index",
        "rt",
        "precursor_mz",
        "precursor_intensity",
        "precursor_charge",
        "title",
        "rt_unit",
        "rt_seconds",
        "mz_array",
        "intensity_array",
    ]
    assert parquet_scalar(
        output,
        "SELECT COUNT(*) FROM read_parquet('{path}')",
    ) == 2
    assert parquet_scalar(
        output,
        "SELECT title FROM read_parquet('{path}') WHERE scan_number = 1",
    ) == "tiny"
    assert parquet_scalar(
        output,
        "SELECT title FROM read_parquet('{path}') WHERE scan_number = 2",
    ) == "tiny"
    assert parquet_scalar(
        output,
        "SELECT rt_unit FROM read_parquet('{path}') LIMIT 1",
    ) == "minute"
    assert parquet_scalar(
        output,
        "SELECT rt_seconds FROM read_parquet('{path}') WHERE scan_number = 1",
    ) == 90.0
    assert parquet_format_version(output) == 2
    assert parquet_kv_metadata(output) == {
        "mzduck_parquet_version": "v2",
        "mzduck_round_intensity": "true",
    }


def test_cli_mzml_mgf_can_disable_parquet_v2_and_intensity_rounding(tiny_mzml, tmp_path):
    output = tmp_path / "tiny-v1-exact.mgf.parquet"

    assert main(
        [
            "mzml-mgf",
            str(tiny_mzml),
            "-o",
            str(output),
            "--overwrite",
            "--no-parquet-v2",
            "--no-round-intensity",
        ]
    ) == 0

    assert parquet_format_version(output) == 1
    assert parquet_kv_metadata(output) == {
        "mzduck_parquet_version": "v1",
        "mzduck_round_intensity": "false",
    }


def test_cli_mzml_mgf_supports_gzip_input_and_scan_windows(tiny_mzml_gz, tmp_path):
    output = tmp_path / "window.mgf.parquet"

    assert main(
        [
            "mzml-mgf",
            str(tiny_mzml_gz),
            "-o",
            str(output),
            "--overwrite",
            "--start-scan",
            "2",
            "--end-scan",
            "2",
        ]
    ) == 0

    assert parquet_scalar(
        output,
        "SELECT COUNT(*) FROM read_parquet('{path}')",
    ) == 1
    assert parquet_scalar(
        output,
        "SELECT scan_number FROM read_parquet('{path}')",
    ) == 2
    assert parquet_scalar(
        output,
        "SELECT title FROM read_parquet('{path}')",
    ) == "window"


def test_cli_mzml_mgf_keeps_invalid_charge_spectrum_with_null_charge(
    tiny_invalid_charge_mzml, tmp_path, capsys
):
    output = tmp_path / "tiny-invalid.mgf.parquet"

    assert main(
        [
            "mzml-mgf",
            str(tiny_invalid_charge_mzml),
            "-o",
            str(output),
            "--overwrite",
            "--batch-size",
            "1",
        ]
    ) == 1

    captured = capsys.readouterr()
    assert "charge state 1294941225 is outside the supported physical range" in captured.err
    assert parquet_scalar(
        output,
        "SELECT COUNT(*) FROM read_parquet('{path}')",
    ) == 2
    assert parquet_scalar(
        output,
        "SELECT COUNT(*) FROM read_parquet('{path}') WHERE scan_number=1 AND precursor_charge IS NULL",
    ) == 1


def test_cli_mzml_mgf_fails_when_selected_scans_have_no_ms2(
    tiny_with_ms1_mzml, tmp_path, capsys
):
    output = tmp_path / "ms1-only.mgf.parquet"

    assert main(
        [
            "mzml-mgf",
            str(tiny_with_ms1_mzml),
            "-o",
            str(output),
            "--start-scan",
            "1",
            "--end-scan",
            "1",
        ]
    ) == 1

    captured = capsys.readouterr()
    assert "do not contain any MS2 spectra" in captured.err
    assert not output.exists()
