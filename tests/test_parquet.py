from __future__ import annotations

import json
import zipfile

import duckdb
import pytest
from lxml import etree

from mzduck import MzDuckFile, convert_mzml_to_mgf_parquet as public_mzml_to_mgf
from mzduck import to_mgf
from mzduck.cli import main
from mzduck.errors import UsageError
from mzduck.import_mzml import convert_mzml_to_mgf_parquet


MGF_PARQUET_COLUMNS = [
    "spectrum_index",
    "scan_number",
    "source_index",
    "precursor_mz",
    "precursor_intensity",
    "precursor_charge",
    "title",
    "rt_seconds",
    "mz_array",
    "intensity_array",
]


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


def parquet_types(path):
    conn = duckdb.connect()
    try:
        return {
            row[0]: row[1]
            for row in conn.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]).fetchall()
        }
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


def rewrite_spectrum_ids(source, output, ids):
    tree = etree.parse(str(source))
    spectra = tree.xpath("//*[local-name()='spectrum']")
    assert len(spectra) == len(ids)
    for spectrum, native_id in zip(spectra, ids):
        spectrum.set("id", native_id)
    tree.write(str(output), xml_declaration=True, encoding="utf-8")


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
    assert manifest["normalization"]["mz_array_precision"] == "float32"
    assert manifest["normalization"]["intensity_array_precision"] == "float32"
    with MzDuckFile.open(output) as handle:
        assert handle.inspect()["parquet_version"] == "v2"
        assert handle.inspect()["intensity_rounding"] == "half_away_from_zero"
        assert handle.inspect()["mz_array_precision"] == "float32"
        assert handle.inspect()["intensity_array_precision"] == "float32"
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
    assert parquet_columns(output) == MGF_PARQUET_COLUMNS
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
        "SELECT rt_seconds FROM read_parquet('{path}') WHERE scan_number = 1",
    ) == 90.0
    assert parquet_format_version(output) == 2
    assert parquet_kv_metadata(output) == {
        "mzduck_intensity_dtype": "float32",
        "mzduck_intensity_mantissa_bits": "13",
        "mzduck_mgf_schema_version": "2",
        "mzduck_mz_dtype": "float32",
        "mzduck_mz_mantissa_bits": "20",
        "mzduck_parquet_version": "v2",
        "mzduck_round_intensity": "true",
    }
    assert parquet_types(output)["mz_array"] == "FLOAT[]"
    assert parquet_types(output)["intensity_array"] == "FLOAT[]"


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
            "--mz-mantissa-bits",
            "23",
            "--intensity-mantissa-bits",
            "23",
        ]
    ) == 0

    assert parquet_format_version(output) == 1
    assert parquet_kv_metadata(output) == {
        "mzduck_intensity_dtype": "float32",
        "mzduck_intensity_mantissa_bits": "23",
        "mzduck_mgf_schema_version": "2",
        "mzduck_mz_dtype": "float32",
        "mzduck_mz_mantissa_bits": "23",
        "mzduck_parquet_version": "v1",
        "mzduck_round_intensity": "false",
    }


def test_cli_mzml_mgf_array_precision_combinations(tiny_mzml, tmp_path):
    cases = [
        ([], "FLOAT[]", "FLOAT[]", "float32", "float32"),
        (["--mz64"], "DOUBLE[]", "FLOAT[]", "float64", "float32"),
        (["--inten64"], "FLOAT[]", "DOUBLE[]", "float32", "float64"),
        (["--mz64", "--inten64"], "DOUBLE[]", "DOUBLE[]", "float64", "float64"),
    ]
    for index, (flags, mz_type, intensity_type, mz_dtype, intensity_dtype) in enumerate(cases):
        output = tmp_path / f"precision-{index}.mgf.parquet"
        assert main(
            ["mzml-mgf", str(tiny_mzml), "-o", str(output), "--overwrite", *flags]
        ) == 0
        types = parquet_types(output)
        assert types["mz_array"] == mz_type
        assert types["intensity_array"] == intensity_type
        metadata = parquet_kv_metadata(output)
        assert metadata["mzduck_mz_dtype"] == mz_dtype
        assert metadata["mzduck_intensity_dtype"] == intensity_dtype


def test_python_mzml_mgf_precision_arguments(tiny_mzml, tmp_path):
    output = tmp_path / "python-precision.mgf.parquet"
    convert_mzml_to_mgf_parquet(
        tiny_mzml,
        output,
        mz_precision=64,
        intensity_precision=32,
    )
    types = parquet_types(output)
    assert parquet_columns(output) == MGF_PARQUET_COLUMNS
    assert types["mz_array"] == "DOUBLE[]"
    assert types["intensity_array"] == "FLOAT[]"


def test_python_mzml_mgf_rejects_invalid_compression(tiny_mzml, tmp_path):
    with pytest.raises(UsageError, match="compression must be one of"):
        public_mzml_to_mgf(
            tiny_mzml,
            tmp_path / "invalid-compression.mgf.parquet",
            compression="auto",
        )


def test_mgf_parquet_export_detects_content_without_parquet_suffix(
    tiny_mzml, tmp_path
):
    parquet = tmp_path / "custom-name.data"
    python_output = tmp_path / "python.mgf"
    cli_output = tmp_path / "cli.mgf"
    public_mzml_to_mgf(tiny_mzml, parquet)

    to_mgf(parquet, python_output)
    assert main(["export-mgf", str(parquet), "-o", str(cli_output)]) == 0

    assert "BEGIN IONS" in python_output.read_text()
    assert cli_output.read_text() == python_output.read_text()


@pytest.mark.parametrize(
    ("native_ids", "scan_value"),
    [
        (["index=0", "index=1"], None),
        (["file=0 scan=7", "file=1 scan=7"], 7),
    ],
)
def test_mgf_parquet_titles_fall_back_to_spectrum_index(
    tiny_mzml, tmp_path, native_ids, scan_value
):
    source = tmp_path / "identity.mzML"
    parquet = tmp_path / "identity.mgf.parquet"
    output = tmp_path / "identity.mgf"
    rewrite_spectrum_ids(tiny_mzml, source, native_ids)

    public_mzml_to_mgf(source, parquet)
    to_mgf(parquet, output)

    assert parquet_scalar(
        parquet,
        "SELECT COUNT(*) FROM read_parquet('{path}') WHERE spectrum_index IN (0, 1)",
    ) == 2
    scans = parquet_scalar(
        parquet,
        "SELECT COUNT(*) FROM read_parquet('{path}') WHERE scan_number IS NULL",
    )
    assert scans == (2 if scan_value is None else 0)
    titles = [line for line in output.read_text().splitlines() if line.startswith("TITLE=")]
    assert titles == ["TITLE=identity.0.0.2", "TITLE=identity.1.1.3"]


def test_mgf_parquet_legacy_source_index_fallback(tiny_mzml, tmp_path):
    current = tmp_path / "current.mgf.parquet"
    legacy = tmp_path / "legacy.mgf.parquet"
    output = tmp_path / "legacy.mgf"
    public_mzml_to_mgf(tiny_mzml, current)
    conn = duckdb.connect()
    try:
        current_sql = str(current).replace("'", "''")
        legacy_sql = str(legacy).replace("'", "''")
        conn.execute(
            f"COPY (SELECT * EXCLUDE (spectrum_index) FROM read_parquet('{current_sql}')) "
            f"TO '{legacy_sql}' (FORMAT PARQUET)"
        )
    finally:
        conn.close()

    to_mgf(legacy, output)

    titles = [line for line in output.read_text().splitlines() if line.startswith("TITLE=")]
    assert titles == ["TITLE=current.1.1.2", "TITLE=current.2.2.3"]


def test_mgf_parquet_preserves_complete_legacy_titles(tiny_mzml, tmp_path):
    current = tmp_path / "current.mgf.parquet"
    legacy = tmp_path / "complete-title.mgf.parquet"
    output = tmp_path / "complete-title.mgf"
    public_mzml_to_mgf(tiny_mzml, current)
    conn = duckdb.connect()
    try:
        current_sql = str(current).replace("'", "''")
        legacy_sql = str(legacy).replace("'", "''")
        conn.execute(
            f"COPY (SELECT * REPLACE (title || '.' || scan_number || '.' || "
            f"scan_number || '.' || precursor_charge AS title) "
            f"FROM read_parquet('{current_sql}')) TO '{legacy_sql}' (FORMAT PARQUET)"
        )
    finally:
        conn.close()

    to_mgf(legacy, output)

    titles = [line for line in output.read_text().splitlines() if line.startswith("TITLE=")]
    assert titles == ["TITLE=current.1.1.2", "TITLE=current.2.2.3"]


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
    assert parquet_scalar(
        output,
        "SELECT spectrum_index FROM read_parquet('{path}')",
    ) == 0


def test_cli_mzml_mgf_normalizes_invalid_charge_to_zero(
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
    ) == 0

    captured = capsys.readouterr()
    assert "mzduck warning: charge state 1294941225 is outside the signed TINYINT range" in captured.err
    assert parquet_scalar(
        output,
        "SELECT COUNT(*) FROM read_parquet('{path}')",
    ) == 2
    assert parquet_scalar(
        output,
        "SELECT COUNT(*) FROM read_parquet('{path}') WHERE scan_number=1 AND precursor_charge = 0",
    ) == 1
    assert parquet_types(output)["precursor_charge"] == "TINYINT"


@pytest.mark.parametrize(
    ("container_option", "output_name"),
    [("--parquet", "invalid-charge.parquet"), ("--parquet-zip", "invalid-charge.parquet.zip")],
)
def test_cli_convert_normalizes_invalid_charge_in_parquet_containers(
    tiny_invalid_charge_mzml, tmp_path, capsys, container_option, output_name
):
    output = tmp_path / output_name

    assert main(
        [
            "convert",
            str(tiny_invalid_charge_mzml),
            "-o",
            str(output),
            container_option,
            "--overwrite",
            "--batch-size",
            "1",
        ]
    ) == 0

    with MzDuckFile.open(output) as handle:
        assert handle.query("SELECT charge FROM selected_ions WHERE owner_index = 0").fetchone()[0] == 0
        assert {row[0]: row[1] for row in handle.query("DESCRIBE selected_ions").fetchall()}["charge"] == "TINYINT"
        assert handle.metadata()["schema_version"] == "4"
    assert "mzduck warning: charge state 1294941225" in capsys.readouterr().err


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
