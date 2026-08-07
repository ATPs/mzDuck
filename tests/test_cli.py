from __future__ import annotations

import json

import pytest

from mzduck import __version__
from mzduck.cli import main


def test_cli_help_includes_examples_and_precision_flags(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--help"])

    assert exc.value.code == 0
    captured = capsys.readouterr()
    assert "Examples:" in captured.out
    assert "mzduck convert input.mzML -o output.mzduck" in captured.out
    assert "input.mzML.gz" in captured.out
    assert "--parquet" in captured.out
    assert "mzml-mgf" in captured.out
    assert "physical MGF table" in captured.out
    assert "--mz64" in captured.out
    assert "--inten32" in captured.out
    assert "Commands:" in captured.out
    assert "Storage defaults:" in captured.out
    assert "Compatibility and safety:" in captured.out
    assert "Exit status:" in captured.out
    assert "mzduck COMMAND --help" in captured.out


def test_cli_version(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--version"])

    assert exc.value.code == 0
    assert capsys.readouterr().out == f"mzduck {__version__}\n"


def test_convert_help_mentions_parquet_and_mode_split(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["convert", "--help"])

    assert exc.value.code == 0
    captured = capsys.readouterr()
    assert "--parquet" in captured.out
    assert "--parquet-zip" in captured.out
    assert "--duckdb-compression" in captured.out
    assert "--parquet-compression" in captured.out
    assert "--parquet-v2" in captured.out
    assert "--no-parquet-v2" in captured.out
    assert "--round-intensity" in captured.out
    assert "--no-round-intensity" in captured.out
    assert "--mz32" in captured.out
    assert "--mz64" in captured.out
    assert "--inten32" in captured.out
    assert "--inten64" in captured.out
    assert "--issue-mode" in captured.out


def test_mzml_mgf_help_mentions_self_describing_output(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["mzml-mgf", "--help"])

    assert exc.value.code == 0
    captured = capsys.readouterr()
    assert "self-describing" in captured.out
    assert "rt_seconds" in captured.out
    assert "rt_unit" not in captured.out
    assert "no default output path is inferred" in captured.out
    assert "convert --parquet" in captured.out
    assert "mzduck export-mgf output.mgf.parquet -o output.mgf --overwrite" in captured.out
    assert "--parquet-v2" in captured.out
    assert "--round-intensity" in captured.out
    assert "--mz32" in captured.out
    assert "--inten64" in captured.out


def test_cli_convert_rejects_conflicting_array_precision_flags(tiny_mzml, tmp_path):
    with pytest.raises(SystemExit) as exc:
        main(
            [
                "convert",
                str(tiny_mzml),
                "-o",
                str(tmp_path / "conflict.mzduck"),
                "--mz32",
                "--mz64",
            ]
        )
    assert exc.value.code == 2


@pytest.mark.parametrize(
    "arguments",
    [
        ["convert", "{input}", "-o", "{output}", "--batch-size", "0"],
        ["convert", "{input}", "-o", "{output}", "--no-ms1", "--ms2-only"],
        ["convert", "{input}", "-o", "{output}", "--start-scan", "2", "--end-scan", "1"],
        [
            "mzml-mgf",
            "{input}",
            "-o",
            "{output}",
            "--parquet-compression-level",
            "-1",
        ],
    ],
)
def test_cli_usage_errors_return_two(tiny_mzml, tmp_path, arguments):
    rendered = [
        value.format(input=tiny_mzml, output=tmp_path / "invalid-output")
        for value in arguments
    ]
    assert main(rendered) == 2


def test_cli_negative_diff_tolerance_returns_two(tiny_mzduck):
    assert main(["diff", str(tiny_mzduck), str(tiny_mzduck), "--ppm=-1"]) == 2


def test_export_mgf_help_mentions_parquet_input(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["export-mgf", "--help"])

    assert exc.value.code == 0
    captured = capsys.readouterr()
    assert "input.mgf.parquet" in captured.out
    assert "self-describing" in captured.out
    assert "mzduck mzml-mgf" in captured.out


def test_cli_convert_inspect_and_export_mgf(tiny_mzml, tmp_path, capsys):
    db_path = tmp_path / "cli.mzduck"
    mgf_path = tmp_path / "cli.mgf"

    assert main(
        [
            "convert",
            str(tiny_mzml),
            "-o",
            str(db_path),
            "--overwrite",
            "--batch-size",
            "1",
            "--no-sha256",
        ]
    ) == 0
    assert db_path.exists()

    assert main(["inspect", str(db_path), "--json"]) == 0
    captured = capsys.readouterr()
    summary = json.loads(captured.out)
    assert summary["spectrum_count"] == 2
    assert summary["peak_count"] == 5
    assert summary["intensity_rounding"] == "half_away_from_zero"

    assert main(["export-mgf", str(db_path), str(mgf_path)]) == 0
    assert mgf_path.exists()


def test_cli_export_mzml_with_out_and_precision_flags(tiny_mzduck, tmp_path):
    output = tmp_path / "cli.mzML"

    assert main(
        [
            "export-mzml",
            str(tiny_mzduck),
            "--out",
            str(output),
            "--32",
            "--mz64",
        ]
    ) == 0
    assert output.exists()
    text = output.read_text()
    assert 'name="64-bit float"' in text
    assert 'name="32-bit float"' in text
