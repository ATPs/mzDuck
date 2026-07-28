from __future__ import annotations

import numpy as np

from mzduck.diff import DiffOptions, DiffReport, compare_array_data, diff_paths


def test_diff_identical_container_is_equal(tiny_mzduck):
    report = diff_paths(tiny_mzduck, tiny_mzduck)
    assert report.equal
    assert report.counts["difference"] == 0


def test_diff_requires_array_dtype_identity():
    report = DiffReport("left", "right")
    compare_array_data(
        np.asarray([100.0], dtype=np.float32),
        np.asarray([100.0], dtype=np.float64),
        "spectra[0].arrays[0].data",
        report,
        DiffOptions(atol=1.0),
    )
    assert not report.equal
    assert report.issues[0].code == "array_dtype"


def test_diff_numeric_tolerance_is_opt_in():
    exact = DiffReport("left", "right")
    compare_array_data(
        np.asarray([100.0], dtype=np.float64),
        np.asarray([100.0005], dtype=np.float64),
        "array",
        exact,
        DiffOptions(),
    )
    assert not exact.equal

    tolerant = DiffReport("left", "right")
    compare_array_data(
        np.asarray([100.0], dtype=np.float64),
        np.asarray([100.0005], dtype=np.float64),
        "array",
        tolerant,
        DiffOptions(ppm=10),
    )
    assert tolerant.equal
