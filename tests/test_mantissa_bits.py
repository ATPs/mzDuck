from __future__ import annotations

import base64
import zlib

import duckdb
import numpy as np
import pyarrow.parquet as pq
import pytest
from lxml import etree

from mzduck import MzDuckFile
from mzduck.cli import main
from mzduck.diff import diff_paths
from mzduck.errors import UsageError
from mzduck.import_v3 import (
    DEFAULT_INTENSITY_MANTISSA_BITS,
    DEFAULT_MZ_MANTISSA_BITS,
    normalize_mantissa_bits,
    round_float_mantissa,
    round_intensity_half_away_from_zero,
)
from mzduck.validation import validate_path


def reference_round(values, bits):
    """Round half away from zero to ``bits`` mantissa bits via exact rational arithmetic."""
    result = []
    for value in values:
        if not np.isfinite(value) or value == 0:
            result.append(value)
            continue
        mantissa, exponent = np.frexp(np.float64(value))  # value = mantissa * 2**exponent, 0.5 <= |m| < 1
        scale = 2.0 ** (bits + 1)
        scaled = abs(mantissa) * scale
        rounded = np.floor(scaled + 0.5)
        result.append(np.copysign(rounded / scale * 2.0 ** exponent, value))
    return np.asarray(result)


@pytest.mark.parametrize("bits", [DEFAULT_MZ_MANTISSA_BITS, DEFAULT_INTENSITY_MANTISSA_BITS, 1, 22])
def test_float32_mantissa_rounding_matches_reference(bits):
    rng = np.random.default_rng(bits)
    powers = np.float32(2.0) ** np.arange(-100, 100, dtype=np.float32)
    halfway = np.float32(1) + np.float32(2.0 ** -(bits + 1)) * np.arange(1, 8, 2, dtype=np.float32)
    values = np.concatenate([
        rng.lognormal(8, 5, 5000).astype(np.float32), -rng.uniform(0, 2000, 5000).astype(np.float32),
        powers, np.nextafter(powers, np.float32(0)), halfway.astype(np.float32), -halfway.astype(np.float32),
    ]).astype(np.float32)
    got = round_float_mantissa(values, bits)
    assert got.dtype == np.float32
    expected = reference_round(values, bits).astype(np.float32)
    np.testing.assert_array_equal(got, expected)
    relative = np.abs(got.astype(np.float64) - values) / np.abs(values.astype(np.float64))
    assert relative.max() <= 2.0 ** -(bits + 1)
    np.testing.assert_array_equal(round_float_mantissa(got, bits), got)  # idempotent


def test_mantissa_rounding_special_values_and_noops():
    special = np.array([0.0, -0.0, np.nan, np.inf, -np.inf, np.finfo(np.float32).max], dtype=np.float32)
    got = round_float_mantissa(special, 13)
    np.testing.assert_array_equal(got[:5], special[:5])
    assert np.signbit(got[1])
    assert got[5] == special[5]  # would round up to infinity, so it is kept
    values = np.array([1.2345678, 987.654321], dtype=np.float32)
    np.testing.assert_array_equal(round_float_mantissa(values, 23), values)
    np.testing.assert_array_equal(round_float_mantissa(values, None), values)
    integers = np.array([1, 2, 3], dtype=np.int32)
    assert round_float_mantissa(integers, 5) is integers or np.array_equal(round_float_mantissa(integers, 5), integers)
    doubles = np.array([1.0 / 3.0, 123456.789], dtype=np.float64)
    np.testing.assert_array_equal(round_float_mantissa(doubles, 40), reference_round(doubles, 40))
    np.testing.assert_array_equal(round_float_mantissa(doubles, 52), doubles)


def test_mantissa_bits_validation():
    assert normalize_mantissa_bits(None, "m/z") is None
    assert normalize_mantissa_bits("20", "m/z") == 20
    for bad in (0, 53, "x", 1.5j, 1.9, np.inf, True):
        with pytest.raises(UsageError):
            normalize_mantissa_bits(bad, "m/z")


@pytest.mark.parametrize("dtype,precision", [(np.float32, 23), (np.float64, 52)])
def test_intensity_rounding_preserves_large_odd_integers(dtype, precision):
    odd = 2 ** precision + 1
    below_half = np.nextafter(dtype(0.5), dtype(0))
    values = np.asarray([odd, -odd, below_half, 0.5, -0.5, np.inf], dtype=dtype)
    expected = np.asarray([odd, -odd, 0.0, 1.0, -1.0, np.inf], dtype=dtype)
    np.testing.assert_array_equal(round_intensity_half_away_from_zero(values), expected)


def low_bits(values, drop):
    raw = np.asarray(values, dtype=np.float32).view(np.uint32)
    return raw & np.uint32((1 << drop) - 1)


def test_mzml_mgf_defaults_round_mz_20_and_intensity_13(tiny_mzml, tmp_path):
    rounded = tmp_path / "rounded.mgf.parquet"
    exact = tmp_path / "exact.mgf.parquet"
    assert main(["mzml-mgf", str(tiny_mzml), "-o", str(rounded), "--overwrite"]) == 0
    assert main([
        "mzml-mgf", str(tiny_mzml), "-o", str(exact), "--overwrite",
        "--mz-mantissa-bits", "23", "--intensity-mantissa-bits", "23",
    ]) == 0
    got, ref = pq.read_table(rounded), pq.read_table(exact)
    for column, bits in (("mz_array", DEFAULT_MZ_MANTISSA_BITS), ("intensity_array", DEFAULT_INTENSITY_MANTISSA_BITS)):
        new = np.concatenate([np.asarray(x, dtype=np.float32) for x in got.column(column).to_pylist()])
        old = np.concatenate([np.asarray(x, dtype=np.float32) for x in ref.column(column).to_pylist()])
        assert not low_bits(new, 23 - bits).any()
        np.testing.assert_array_equal(new, round_float_mantissa(old, bits))
    meta = {k.decode(): v.decode() for k, v in pq.read_schema(rounded).metadata.items()}
    assert meta["mzduck_mz_mantissa_bits"] == "20"
    assert meta["mzduck_intensity_mantissa_bits"] == "13"


def test_container_records_validates_and_diffs_mantissa_policy(tiny_mzml, tmp_path):
    path = tmp_path / "rounded.mzduck"
    with MzDuckFile.from_mzml(tiny_mzml, path, compute_sha256=False) as handle:
        metadata = handle.metadata()
        assert metadata["mz_mantissa_bits"] == "20"
        assert metadata["intensity_mantissa_bits"] == "13"
    assert validate_path(path).valid
    assert diff_paths(tiny_mzml, path).equal

    with duckdb.connect(str(path)) as conn:
        values = conn.execute("SELECT mz_f32 FROM spectrum_data WHERE spectrum_index=0").fetchone()[0]
        values[0] = float(np.nextafter(np.float32(values[0]), np.float32(np.inf)))  # one float32 ulp off-grid
        conn.execute("UPDATE spectrum_data SET mz_f32=? WHERE spectrum_index=0", [values])
    report = validate_path(path)
    assert not report.valid
    assert any(issue.code == "mantissa_bits_exceeded" for issue in report.issues)


@pytest.mark.parametrize("dtype,precision,column", [(np.float32, 32, "mz_f32"), (np.float64, 64, "mz_f64")])
@pytest.mark.parametrize("compact", [False, True])
def test_validation_matches_rounding_for_float_boundaries(
    tiny_mzml, tmp_path, dtype, precision, column, compact
):
    path = tmp_path / "boundaries.mzduck"
    subnormal = np.nextafter(dtype(0), dtype(1))
    values = np.asarray([0, subnormal, np.finfo(dtype).max], dtype=dtype)
    np.testing.assert_array_equal(round_float_mantissa(values, 20), values)
    table = "mgf" if compact else "spectrum_data"
    with MzDuckFile.from_mzml(
        tiny_mzml, path, compute_sha256=False, mz_precision=precision, ms2_mgf_only=compact
    ) as handle:
        handle.query(f"UPDATE {table} SET {column}=? WHERE spectrum_index=0", [values.tolist()])
    assert validate_path(path).valid

    values[0] = np.nextafter(dtype(100), dtype(101))
    with duckdb.connect(str(path)) as conn:
        conn.execute(f"UPDATE {table} SET {column}=? WHERE spectrum_index=0", [values.tolist()])
    report = validate_path(path)
    assert not report.valid
    assert any(issue.code == "mantissa_bits_exceeded" for issue in report.issues)


def test_diff_reconciles_rounding_at_mantissa_midpoints(tiny_mzml, tmp_path):
    coarse = tmp_path / "coarse.mzduck"
    fine = tmp_path / "fine.mzduck"
    with MzDuckFile.from_mzml(tiny_mzml, coarse, compute_sha256=False, mz_mantissa_bits=1):
        pass
    with MzDuckFile.from_mzml(tiny_mzml, fine, compute_sha256=False, mz_mantissa_bits=2):
        pass
    assert diff_paths(tiny_mzml, coarse).equal
    assert diff_paths(coarse, fine).equal
    assert diff_paths(fine, coarse).equal

    with duckdb.connect(str(fine)) as conn:
        conn.execute("UPDATE spectrum_data SET mz_f32=[112, 224, 192] WHERE spectrum_index=0")
    assert not diff_paths(coarse, fine).equal


def replace_primary_array(tiny_mzml, tmp_path, accession, values):
    tree = etree.parse(str(tiny_mzml))
    array = tree.xpath(
        "(//*[local-name()='binaryDataArray'][*[local-name()='cvParam'][@accession=$accession]])[1]",
        accession=accession,
    )[0]
    encoded = base64.b64encode(zlib.compress(values.tobytes())).decode("ascii")
    array.set("encodedLength", str(len(encoded)))
    array.find("{*}binary").text = encoded
    source = tmp_path / "modified.mzML"
    tree.write(source)
    return source


def test_diff_reconciles_float32_cast_at_float64_midpoint(tiny_mzml, tmp_path):
    just_below_midpoint = np.nextafter(1.0 + 2.0 ** -21, 0.0)
    values = np.array([just_below_midpoint, 150.5, 200.25], dtype="<f8")
    source = replace_primary_array(tiny_mzml, tmp_path, "MS:1000514", values)
    narrow = tmp_path / "narrow.mzduck"
    wide = tmp_path / "wide.mzduck"
    with MzDuckFile.from_mzml(source, narrow, compute_sha256=False) as handle:
        assert handle.query("SELECT mz_f32[1] FROM spectrum_data WHERE spectrum_index=0").fetchone()[0] == 1 + 2.0 ** -20
    with MzDuckFile.from_mzml(source, wide, compute_sha256=False, mz_precision=64) as handle:
        assert handle.query("SELECT mz_f64[1] FROM spectrum_data WHERE spectrum_index=0").fetchone()[0] == 1.0
    assert diff_paths(wide, narrow).equal
    assert diff_paths(narrow, wide).equal

    with duckdb.connect(str(narrow)) as conn:
        conn.execute("UPDATE spectrum_data SET mz_f32=[1.01, 150.5, 200.25] WHERE spectrum_index=0")
    assert not diff_paths(wide, narrow).equal


def test_diff_reconciles_integer_rounding_after_mantissa_rounding(tiny_mzml, tmp_path):
    values = np.array([1.49999, 50.0, 25.0], dtype="<f4")
    source = replace_primary_array(tiny_mzml, tmp_path, "MS:1000515", values)
    unrounded = tmp_path / "unrounded.mzduck"
    rounded = tmp_path / "rounded.mzduck"
    with MzDuckFile.from_mzml(source, unrounded, compute_sha256=False, round_intensity=False) as handle:
        assert handle.query("SELECT intensity_f32[1] FROM spectrum_data WHERE spectrum_index=0").fetchone()[0] == 1.5
    with MzDuckFile.from_mzml(source, rounded, compute_sha256=False) as handle:
        assert handle.query("SELECT intensity_f32[1] FROM spectrum_data WHERE spectrum_index=0").fetchone()[0] == 1.0
    assert diff_paths(rounded, unrounded).equal
    assert diff_paths(unrounded, rounded).equal

    with duckdb.connect(str(rounded)) as conn:
        conn.execute("UPDATE spectrum_data SET intensity_f32=[3, 50, 25] WHERE spectrum_index=0")
    assert not diff_paths(unrounded, rounded).equal


def test_diff_compact_profile_compares_peak_arrays(tiny_mzml, tmp_path):
    left = tmp_path / "left.mzduck"
    right = tmp_path / "right.mzduck"
    with MzDuckFile.from_mzml(tiny_mzml, left, compute_sha256=False, ms2_mgf_only=True, mz_mantissa_bits=1):
        pass
    with MzDuckFile.from_mzml(tiny_mzml, right, compute_sha256=False, ms2_mgf_only=True, mz_mantissa_bits=2):
        pass
    assert diff_paths(left, right).equal

    with duckdb.connect(str(right)) as conn:
        conn.execute("UPDATE mgf SET intensity_f32=[20, 50, 25] WHERE spectrum_index=0")
    assert not diff_paths(left, right).equal


def test_python_api_can_disable_mantissa_rounding(tiny_mzml, tmp_path):
    path = tmp_path / "exact.mzduck"
    with MzDuckFile.from_mzml(
        tiny_mzml, path, compute_sha256=False, mz_mantissa_bits=None, intensity_mantissa_bits=None
    ) as handle:
        assert handle.metadata()["mz_mantissa_bits"] == "full"
        assert handle.metadata()["intensity_mantissa_bits"] == "full"
    assert validate_path(path).valid
