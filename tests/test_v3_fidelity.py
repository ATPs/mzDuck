from __future__ import annotations

import base64
import json
import zlib
from copy import deepcopy
from pathlib import Path

import duckdb
import numpy as np
import pytest
from lxml import etree

from mzduck import AmbiguousLookupError, MzDuckFile
from mzduck.diff import diff_paths
from mzduck.import_v3 import StrictImportError
from mzduck.validation import validate_path


NS = "http://psi.hupo.org/ms/mzml"
Q = lambda name: f"{{{NS}}}{name}"


def cv(parent, accession, name, value=None, *, unit_accession=None, unit_name=None):
    attributes = {"cvRef": accession.split(":", 1)[0], "accession": accession, "name": name}
    if value is not None:
        attributes["value"] = str(value)
    if unit_accession:
        attributes.update(unitCvRef=unit_accession.split(":", 1)[0], unitAccession=unit_accession, unitName=unit_name)
    return etree.SubElement(parent, Q("cvParam"), **attributes)


def binary_array(values, dtype, type_accession, type_name, *, unit=None):
    payload = np.asarray(values, dtype=dtype).tobytes()
    element = etree.Element(Q("binaryDataArray"), encodedLength=str(len(base64.b64encode(payload))))
    cv(element, type_accession, type_name, unit_accession=unit[0] if unit else None, unit_name=unit[1] if unit else None)
    dtype_accession, dtype_name = {
        np.dtype("<f4"): ("MS:1000521", "32-bit float"),
        np.dtype("<f8"): ("MS:1000523", "64-bit float"),
        np.dtype("<i4"): ("MS:1000519", "32-bit integer"),
        np.dtype("<i8"): ("MS:1000522", "64-bit integer"),
    }[np.dtype(dtype)]
    cv(element, dtype_accession, dtype_name)
    cv(element, "MS:1000576", "no compression")
    etree.SubElement(element, Q("binary")).text = base64.b64encode(payload).decode("ascii")
    return element


def rich_mzml(tiny_mzml, tmp_path):
    tree = etree.parse(str(tiny_mzml))
    spectra = tree.findall(f".//{Q('spectrum')}")
    first, second = spectra

    centroid = second.find(f"{Q('cvParam')}[@accession='MS:1000127']")
    centroid.set("accession", "MS:1000128")
    centroid.set("name", "profile spectrum")
    polarity = second.find(f"{Q('cvParam')}[@accession='MS:1000130']")
    polarity.set("accession", "MS:1000129")
    polarity.set("name", "negative scan")

    scan_list = first.find(Q("scanList"))
    extra_scan = deepcopy(scan_list.find(Q("scan")))
    extra_scan.set("instrumentConfigurationRef", "IC2")
    start = extra_scan.find(f"{Q('cvParam')}[@accession='MS:1000016']")
    start.set("value", "1.6")
    scan_list.append(extra_scan)
    scan_list.set("count", "2")

    precursor_list = first.find(Q("precursorList"))
    first_precursor = precursor_list.find(Q("precursor"))
    extra_ion = deepcopy(first_precursor.find(f"{Q('selectedIonList')}/{Q('selectedIon')}"))
    extra_ion.find(f"{Q('cvParam')}[@accession='MS:1000744']").set("value", "446.34")
    extra_ion.find(f"{Q('cvParam')}[@accession='MS:1000041']").set("value", "3")
    selected_list = first_precursor.find(Q("selectedIonList"))
    selected_list.append(extra_ion)
    selected_list.set("count", "2")
    extra_precursor = deepcopy(first_precursor)
    extra_precursor.set("spectrumRef", second.get("id"))
    precursor_list.append(extra_precursor)
    precursor_list.set("count", "2")

    array_list = first.find(Q("binaryDataArrayList"))
    array_list.append(binary_array([2, 3, 1], "<i4", "MS:1000516", "charge array"))
    ascii_payload = b"a\x00b\x00"
    ascii_array = etree.Element(Q("binaryDataArray"), encodedLength=str(len(base64.b64encode(ascii_payload))))
    cv(ascii_array, "MS:1000786", "non-standard data array", "label array")
    cv(ascii_array, "MS:1001479", "null-terminated ASCII string")
    cv(ascii_array, "MS:1000576", "no compression")
    etree.SubElement(ascii_array, Q("binary")).text = base64.b64encode(ascii_payload).decode("ascii")
    array_list.append(ascii_array)
    array_list.set("count", str(len(array_list)))

    run = tree.find(f".//{Q('run')}")
    spectrum_list = run.find(Q("spectrumList"))
    chromatogram_list = etree.Element(Q("chromatogramList"), count="1", defaultDataProcessingRef="mzduck-test-processing")
    chromatogram = etree.SubElement(chromatogram_list, Q("chromatogram"), index="0", id="TIC", defaultArrayLength="3")
    cv(chromatogram, "MS:1000235", "total ion current chromatogram")
    precursor = etree.SubElement(chromatogram, Q("precursor"))
    isolation = etree.SubElement(precursor, Q("isolationWindow"))
    cv(isolation, "MS:1000827", "isolation window target m/z", 445.34)
    product = etree.SubElement(chromatogram, Q("product"))
    product_window = etree.SubElement(product, Q("isolationWindow"))
    cv(product_window, "MS:1000827", "isolation window target m/z", 150.5)
    chrom_arrays = etree.SubElement(chromatogram, Q("binaryDataArrayList"), count="2")
    chrom_arrays.append(binary_array([0.0, 1.0, 2.0], "<f8", "MS:1000595", "time array", unit=("UO:0000010", "second")))
    chrom_arrays.append(binary_array([10.0, 20.0, 15.0], "<f4", "MS:1000515", "intensity array"))
    run.insert(run.index(spectrum_list) + 1, chromatogram_list)

    path = tmp_path / "rich.mzML"
    tree.write(str(path), encoding="UTF-8", xml_declaration=True)
    return path


def raw_fallback_mzml(tiny_mzml, tmp_path):
    tree = etree.parse(str(tiny_mzml))
    spectrum = tree.find(f".//{Q('spectrum')}")
    array_list = spectrum.find(Q("binaryDataArrayList"))
    payload = b"\x01\x02\x03\x04"
    array = etree.Element(Q("binaryDataArray"), encodedLength=str(len(base64.b64encode(payload))))
    cv(array, "MS:1000786", "non-standard data array", "vendor payload")
    cv(array, "MS:1000576", "no compression")
    etree.SubElement(array, Q("binary")).text = base64.b64encode(payload).decode("ascii")
    array_list.append(array)
    array_list.set("count", str(len(array_list)))
    path = tmp_path / "raw-fallback.mzML"
    tree.write(str(path), encoding="UTF-8", xml_declaration=True)
    return path, payload


def empty_primary_arrays_mzml(
    tiny_mzml, tmp_path, *, declared_length=0, array_length=None, payload=b"",
    compression=("MS:1000574", "zlib compression"),
):
    """Replace one spectrum's primary arrays with explicitly typed payloads."""

    tree = etree.parse(str(tiny_mzml))
    spectrum = tree.find(f".//{Q('spectrum')}")
    spectrum.set("defaultArrayLength", str(declared_length))
    array_list = spectrum.find(Q("binaryDataArrayList"))
    for array, dtype_accession, dtype_name, type_accession, type_name in zip(
        list(array_list),
        ("MS:1000523", "MS:1000521"),
        ("64-bit float", "32-bit float"),
        ("MS:1000514", "MS:1000515"),
        ("m/z array", "intensity array"),
    ):
        array.clear()
        array.set(
            "encodedLength",
            "0" if not payload else str(len(base64.b64encode(payload))),
        )
        if array_length is not None:
            array.set("arrayLength", str(array_length))
        cv(array, type_accession, type_name)
        cv(array, *compression)
        cv(array, dtype_accession, dtype_name)
        etree.SubElement(array, Q("binary")).text = base64.b64encode(payload).decode("ascii")
    path = tmp_path / "empty-primary-arrays.mzML"
    tree.write(str(path), encoding="UTF-8", xml_declaration=True)
    return path


def fractional_intensity_mzml(tiny_mzml, tmp_path):
    path = rich_mzml(tiny_mzml, tmp_path)
    tree = etree.parse(str(path))

    def replace_primary(parent, values, dtype):
        old = next(
            item
            for item in parent.findall(Q("binaryDataArray"))
            if item.find(f"{Q('cvParam')}[@accession='MS:1000515']") is not None
        )
        parent.replace(old, binary_array(values, dtype, "MS:1000515", "intensity array"))

    spectra = tree.findall(f".//{Q('spectrum')}")
    first_arrays = spectra[0].find(Q("binaryDataArrayList"))
    second_arrays = spectra[1].find(Q("binaryDataArrayList"))
    replace_primary(first_arrays, [0.49, 0.5, 1.5], "<f4")
    replace_primary(second_arrays, [-0.5, np.inf], "<f8")
    first_arrays.append(binary_array([2.5, -1.5, np.nan], "<f8", "MS:1000515", "intensity array"))
    first_arrays.set("count", str(len(first_arrays)))

    chromatogram_arrays = tree.find(f".//{Q('chromatogram')}/{Q('binaryDataArrayList')}")
    replace_primary(chromatogram_arrays, [10.4, 20.5, 15.6], "<f4")

    output = tmp_path / "fractional-intensity.mzML"
    tree.write(str(output), encoding="UTF-8", xml_declaration=True)
    return output


def precision_policy_mzml(tiny_mzml, tmp_path):
    path = rich_mzml(tiny_mzml, tmp_path)
    tree = etree.parse(str(path))

    def replace_primary(parent, accession, values, dtype, name):
        old = next(
            item
            for item in parent.findall(Q("binaryDataArray"))
            if item.find(f"{Q('cvParam')}[@accession='{accession}']") is not None
        )
        parent.replace(old, binary_array(values, dtype, accession, name))

    first_arrays = tree.findall(f".//{Q('spectrum')}")[0].find(Q("binaryDataArrayList"))
    replace_primary(first_arrays, "MS:1000514", [100.125, 150.5, 200.25], "<f8", "m/z array")
    replace_primary(first_arrays, "MS:1000515", [10, 50, 25], "<i4", "intensity array")
    first_arrays.append(binary_array([101, 151, 201], "<i8", "MS:1000514", "m/z array"))
    first_arrays.append(binary_array([1.5, 2.5, np.nan], "<f8", "MS:1000515", "intensity array"))
    first_arrays.set("count", str(len(first_arrays)))

    chrom_arrays = tree.find(f".//{Q('chromatogram')}/{Q('binaryDataArrayList')}")
    replace_primary(chrom_arrays, "MS:1000515", [10.4, 20.5, np.inf], "<f8", "intensity array")

    output = tmp_path / "precision-policy.mzML"
    tree.write(str(output), encoding="UTF-8", xml_declaration=True)
    return output


def test_mixed_profile_structures_auxiliary_arrays_and_chromatogram(tiny_mzml, tmp_path):
    source = rich_mzml(tiny_mzml, tmp_path)
    output = tmp_path / "rich.mzduck"
    with MzDuckFile.from_mzml(source, output, overwrite=True, compute_sha256=False) as db:
        first = db.get_spectrum_by_index(0)
        second = db.get_spectrum_by_index(1)
        assert (first["polarity"], first["representation"]) == ("positive", "centroid")
        assert (second["polarity"], second["representation"]) == ("negative", "profile")
        assert len(first["scans"]) == 2
        assert len(first["precursors"]) == 2
        assert len(first["precursors"][0]["selected_ions"]) == 2
        charge = next(array for array in first["arrays"] if array["name"] == "charge array")
        assert charge["dtype"] == "i32"
        np.testing.assert_array_equal(charge["data"], [2, 3, 1])
        labels = next(array for array in first["arrays"] if array.get("nonstandard_name") == "label array")
        assert labels["dtype"] == "ascii"
        assert labels["data"] == b"a\x00b\x00"
        chromatogram = db.get_chromatogram_by_id("TIC")
        assert chromatogram["products"][0]["isolation_window"]["target_mz"] == 150.5
        assert [array["role"] for array in chromatogram["arrays"]] == ["time", "intensity"]
        roundtrip = tmp_path / "rich-roundtrip.mzML"
        db.to_mzml(roundtrip)
    report = diff_paths(output, roundtrip)
    assert report.equal, report.as_dict()


def test_round_intensity_defaults_preserve_float_dtype_and_diff_semantics(tiny_mzml, tmp_path):
    source = fractional_intensity_mzml(tiny_mzml, tmp_path)
    rounded_path = tmp_path / "rounded.mzduck"
    exact_path = tmp_path / "exact.mzduck"

    with MzDuckFile.from_mzml(
        source, exact_path, compute_sha256=False, round_intensity=False, intensity_mantissa_bits=None
    ) as exact:
        exact_first = exact.get_spectrum_by_index(0)
        exact_summary = exact_first["summary"]
        exact_intensities = [array for array in exact_first["arrays"] if array["role"] == "intensity"]
        assert exact.metadata()["intensity_rounding"] == "none"
        np.testing.assert_allclose(exact_intensities[0]["data"], [0.49, 0.5, 1.5])

    with MzDuckFile.from_mzml(source, rounded_path, compute_sha256=False) as rounded:
        first = rounded.get_spectrum_by_index(0)
        second = rounded.get_spectrum_by_index(1)
        intensities = [array for array in first["arrays"] if array["role"] == "intensity"]
        assert rounded.metadata()["intensity_rounding"] == "half_away_from_zero"
        assert "rounded_intensity" in json.loads(rounded.metadata()["mzduck_manifest"])["features"]
        assert intensities[0]["data"].dtype == np.dtype("float32")
        assert intensities[1]["data"].dtype == np.dtype("float32")
        np.testing.assert_array_equal(intensities[0]["data"], [0.0, 1.0, 2.0])
        np.testing.assert_array_equal(intensities[1]["data"], [3.0, -2.0, np.nan])
        np.testing.assert_array_equal(
            next(array for array in second["arrays"] if array["role"] == "intensity")["data"],
            [-1.0, np.inf],
        )
        chromatogram = rounded.get_chromatogram_by_id("TIC")
        np.testing.assert_array_equal(
            next(array for array in chromatogram["arrays"] if array["role"] == "intensity")["data"],
            [10.0, 21.0, 16.0],
        )
        assert first["summary"] == exact_summary
        assert rounded.inspect()["intensity_rounding"] == "half_away_from_zero"

    assert validate_path(rounded_path).valid
    assert diff_paths(source, rounded_path).equal

    with duckdb.connect(str(rounded_path)) as conn:
        values = conn.execute(
            "SELECT intensity_f32 FROM spectrum_data WHERE spectrum_index=0"
        ).fetchone()[0]
        values[0] = 1.25
        conn.execute(
            "UPDATE spectrum_data SET intensity_f32=? WHERE spectrum_index=0",
            [values],
        )
    validation = validate_path(rounded_path)
    assert not validation.valid
    assert any(issue.code == "rounded_intensity_fractional" for issue in validation.issues)
    assert not diff_paths(source, rounded_path).equal


def test_array_precision_converts_all_numeric_mz_and_intensity_arrays(tiny_mzml, tmp_path):
    source = precision_policy_mzml(tiny_mzml, tmp_path)
    default_path = tmp_path / "default-f32.mzduck"
    f64_path = tmp_path / "all-f64.mzduck"

    with MzDuckFile.from_mzml(source, default_path, compute_sha256=False) as db:
        assert db.metadata()["mz_array_precision"] == "float32"
        assert db.metadata()["intensity_array_precision"] == "float32"
        assert db.inspect()["mz_array_precision"] == "float32"
        assert db.inspect()["intensity_array_precision"] == "float32"
        records = [db.get_spectrum_by_index(0), db.get_chromatogram_by_id("TIC")]
        converted = [
            array
            for record in records
            for array in record["arrays"]
            if array["role"] in {"mz", "intensity"}
        ]
        assert {array["dtype"] for array in converted} == {"f32"}
        assert next(array for array in records[0]["arrays"] if array["dtype"] == "ascii")["data"] == b"a\x00b\x00"
        source_dtypes = {
            row[0]
            for row in db.conn.execute(
                "SELECT DISTINCT source_dtype_accession FROM array_definitions "
                "WHERE role IN ('mz', 'intensity')"
            ).fetchall()
        }
        assert {"MS:1000519", "MS:1000522", "MS:1000523"} <= source_dtypes
    assert validate_path(default_path).valid
    assert diff_paths(source, default_path).equal

    with MzDuckFile.from_mzml(
        source, f64_path, compute_sha256=False, mz_precision=64, intensity_precision=64
    ) as db:
        assert db.metadata()["mz_array_precision"] == "float64"
        assert db.metadata()["intensity_array_precision"] == "float64"
        records = [db.get_spectrum_by_index(0), db.get_chromatogram_by_id("TIC")]
        assert {
            array["dtype"]
            for record in records
            for array in record["arrays"]
            if array["role"] in {"mz", "intensity"}
        } == {"f64"}
        exported = tmp_path / "all-f64.mzML"
        db.to_mzml(exported)
    assert 'name="64-bit float"' in exported.read_text()
    assert validate_path(f64_path).valid
    assert diff_paths(source, f64_path).equal

    with duckdb.connect(str(default_path)) as conn:
        conn.execute(
            "UPDATE array_definitions SET physical_dtype='f64' "
            "WHERE role='mz' AND physical_dtype='f32'"
        )
    report = validate_path(default_path)
    assert not report.valid
    assert any(issue.code == "array_precision_dtype" for issue in report.issues)

    payload_path = tmp_path / "wrong-payload.mzduck"
    with MzDuckFile.from_mzml(source, payload_path, compute_sha256=False):
        pass
    with duckdb.connect(str(payload_path)) as conn:
        values = conn.execute("SELECT mz_f32 FROM spectrum_data WHERE spectrum_index=0").fetchone()[0]
        conn.execute(
            "UPDATE spectrum_data SET mz_f32=NULL, mz_f64=? WHERE spectrum_index=0",
            [[float(value) for value in values]],
        )
    report = validate_path(payload_path)
    assert not report.valid
    assert any(issue.code == "array_precision_payload" for issue in report.issues)

    with pytest.raises(ValueError, match="m/z precision must be 32 or 64"):
        MzDuckFile.from_mzml(source, tmp_path / "invalid.mzduck", mz_precision=16)


def test_raw_blob_fallback_warn_strict_export_and_validation(tiny_mzml, tmp_path):
    source, payload = raw_fallback_mzml(tiny_mzml, tmp_path)
    output = tmp_path / "raw.mzduck"
    with MzDuckFile.from_mzml(source, output, overwrite=True, compute_sha256=False, issue_mode="warn") as db:
        raw = next(array for array in db.get_spectrum_by_index(0)["arrays"] if array["dtype"] == "raw")
        assert raw["data"] == payload
        assert int(db.metadata()["unresolved_error_count"]) == 1
        roundtrip = tmp_path / "raw-roundtrip.mzML"
        db.to_mzml(roundtrip)
    assert not validate_path(output).valid
    exported_binary = etree.parse(str(roundtrip)).xpath(
        "string((//*[local-name()='binaryDataArray'][*[local-name()='cvParam'][@accession='MS:1000786']]/*[local-name()='binary'])[1])"
    )
    assert base64.b64decode(exported_binary) == payload
    with pytest.raises(StrictImportError, match="raw_array_fallback"):
        MzDuckFile.from_mzml(source, tmp_path / "strict.mzduck", issue_mode="strict", compute_sha256=False)


def test_declared_empty_zlib_arrays_remain_typed_in_mgf_compact(tiny_mzml, tmp_path):
    """Zero-length arrays have no zlib stream but remain valid MGF arrays."""

    source = empty_primary_arrays_mzml(tiny_mzml, tmp_path)
    output = tmp_path / "empty-mgf.mzduck"
    with MzDuckFile.from_mzml(
        source, output, overwrite=True, ms2_mgf_only=True, compute_sha256=False,
    ) as db:
        spectrum = db.get_spectrum_by_index(0)
        assert np.asarray(spectrum["mz"]).size == 0
        assert np.asarray(spectrum["mz"]).dtype == np.dtype("<f4")
        assert np.asarray(spectrum["intensity"]).size == 0
        assert np.asarray(spectrum["intensity"]).dtype == np.dtype("<f4")
        assert int(db.metadata()["unresolved_error_count"]) == 0
    assert validate_path(output).valid


@pytest.mark.parametrize(
    "declared_length,array_length,payload",
    [(1, None, b""), (1, None, b"not-zlib"), (0, 1, b"")],
)
def test_empty_or_corrupt_payload_is_not_accepted_for_nonempty_array(
    tiny_mzml, tmp_path, declared_length, array_length, payload,
):
    """The empty-array exception requires an explicit zero-length declaration."""

    source = empty_primary_arrays_mzml(
        tiny_mzml, tmp_path, declared_length=declared_length,
        array_length=array_length, payload=payload,
    )
    with pytest.raises(StrictImportError, match="raw_array_fallback"):
        MzDuckFile.from_mzml(
            source, tmp_path / f"invalid-{declared_length}-{len(payload)}.mzduck",
            ms2_mgf_only=True, issue_mode="strict", compute_sha256=False,
        )


def test_empty_numpress_pic_payload_requires_an_explicit_zero_length(tiny_mzml, tmp_path):
    pytest.importorskip("pynumpress")
    source = empty_primary_arrays_mzml(
        tiny_mzml, tmp_path, declared_length=1,
        compression=("MS:1002313", "MS-Numpress positive integer compression"),
    )
    with pytest.raises(StrictImportError, match="raw_array_fallback"):
        MzDuckFile.from_mzml(
            source, tmp_path / "invalid-empty-pic.mzduck", issue_mode="strict", compute_sha256=False,
        )


def test_repair_is_only_deterministic_and_recorded(tiny_mzml, tmp_path):
    tree = etree.parse(str(tiny_mzml))
    tree.find(f".//{Q('spectrum')}").set("defaultArrayLength", "99")
    source = tmp_path / "length-mismatch.mzML"
    tree.write(str(source), encoding="UTF-8", xml_declaration=True)
    output = tmp_path / "repaired.mzduck"
    with MzDuckFile.from_mzml(source, output, overwrite=True, issue_mode="repair", compute_sha256=False) as db:
        assert db.metadata()["repair_count"] == "1"
        assert db.metadata()["unresolved_error_count"] == "0"
        assert db.get_spectrum_by_index(0)["summary"]["default_array_length"] == 3
    assert validate_path(output).valid
    assert not diff_paths(output, output).equal


def test_duplicate_scan_lookup_is_ambiguous_but_index_lookup_is_stable(tiny_mzml, tmp_path):
    tree = etree.parse(str(tiny_mzml))
    spectra = tree.findall(f".//{Q('spectrum')}")
    spectra[1].set("id", "sample=other scan=1")
    source = tmp_path / "duplicate-scan.mzML"
    tree.write(str(source), encoding="UTF-8", xml_declaration=True)
    output = tmp_path / "duplicate-scan.mzduck"
    with MzDuckFile.from_mzml(source, output, overwrite=True, compute_sha256=False) as db:
        with pytest.raises(AmbiguousLookupError):
            db.get_spectrum(1)
        assert db.get_spectrum_by_index(0)["source_index"] == 0
        assert db.get_spectrum_by_index(1)["source_index"] == 1


def _precursor_rows(path):
    conn = duckdb.connect(str(path), read_only=True)
    try:
        rows = conn.execute(
            "SELECT owner_index, precursor_ordinal, precursor_spectrum_index, spectrum_ref_override "
            "FROM precursors WHERE owner_kind=1 ORDER BY owner_index, precursor_ordinal"
        ).fetchall()
        issues = conn.execute(
            "SELECT code, original_value_json FROM import_issues ORDER BY issue_index"
        ).fetchall()
    finally:
        conn.close()
    return rows, issues


def test_precursor_references_resolve_in_bulk_and_keep_unresolved_raw(tiny_mzml, tmp_path):
    from mzduck.import_v3 import convert_mzml_to_mzduck_v3

    source = rich_mzml(tiny_mzml, tmp_path)
    resolved_output = tmp_path / "refs-resolved.mzduck"
    convert_mzml_to_mzduck_v3(source, resolved_output, compute_sha256=False)
    rows, issues = _precursor_rows(resolved_output)
    # The added precursor references the second spectrum (a forward reference).
    assert (0, 1, 1, None) in rows
    assert "unresolved_spectrum_reference" not in {code for code, _ in issues}

    tree = etree.parse(str(source))
    first, second = tree.findall(f".//{Q('spectrum')}")
    precursors = first.find(Q("precursorList")).findall(Q("precursor"))
    precursors[1].set("spectrumRef", "missing scan")
    missing_source = tmp_path / "refs-missing.mzML"
    tree.write(str(missing_source), encoding="UTF-8", xml_declaration=True)
    missing_output = tmp_path / "refs-missing.mzduck"
    convert_mzml_to_mzduck_v3(missing_source, missing_output, compute_sha256=False)
    rows, issues = _precursor_rows(missing_output)
    assert (0, 1, None, "missing scan") in rows
    assert ("unresolved_spectrum_reference", '"missing scan"') in issues

    # A duplicated native ID makes the reference ambiguous; it must not resolve.
    precursors[1].set("spectrumRef", second.get("id"))
    first.set("id", second.get("id"))
    ambiguous_source = tmp_path / "refs-ambiguous.mzML"
    tree.write(str(ambiguous_source), encoding="UTF-8", xml_declaration=True)
    ambiguous_output = tmp_path / "refs-ambiguous.mzduck"
    convert_mzml_to_mzduck_v3(ambiguous_source, ambiguous_output, compute_sha256=False)
    rows, issues = _precursor_rows(ambiguous_output)
    assert (0, 1, None, second.get("id")) in rows
    codes = [code for code, _ in issues]
    assert codes.index("duplicate_spectrum_id") < codes.index("unresolved_spectrum_reference")


def test_new_duckdb_outputs_pin_storage_version_without_dead_blocks(tiny_mzml, tmp_path):
    from mzduck.import_v3 import DUCKDB_STORAGE_VERSION, convert_mzml_to_mzduck_v3

    for options in ({}, {"ms2_mgf_only": True}):
        output = tmp_path / f'storage-"{len(options)}".mzduck'
        convert_mzml_to_mzduck_v3(tiny_mzml, output, compute_sha256=False, **options)
        conn = duckdb.connect(str(output), read_only=True)
        try:
            tags = conn.execute(
                "SELECT tags FROM duckdb_databases() WHERE database_name = current_database()"
            ).fetchone()[0]
            block_size, free_blocks = conn.execute(
                "SELECT block_size, free_blocks FROM pragma_database_size()"
            ).fetchone()
        finally:
            conn.close()
        assert tags["storage_version"].startswith(DUCKDB_STORAGE_VERSION)
        # Tiny outputs are rewritten with small blocks and carry no dead blocks.
        assert block_size == 16384
        assert free_blocks <= 1
        assert validate_path(output).valid


def test_compacted_database_reports_its_own_storage_codecs(tmp_path):
    from mzduck.import_v3 import convert_mzml_to_mzduck_v3, storage_codecs

    source = Path(__file__).resolve().parents[1] / "examples/data/small.mzML"
    output = tmp_path / "small.mzduck"
    convert_mzml_to_mzduck_v3(source, output, compute_sha256=False)
    with duckdb.connect(str(output), read_only=True) as conn:
        assert conn.execute("SELECT block_size FROM pragma_database_size()").fetchone()[0] == 16384
        recorded = conn.execute("SELECT value FROM run_metadata WHERE key='duckdb_storage_codecs'").fetchone()[0]
        assert json.loads(recorded) == storage_codecs(conn)


def test_fast_numpress_decoders_match_pynumpress_bit_for_bit():
    pynumpress = pytest.importorskip("pynumpress")
    pytest.importorskip("numba")
    from mzduck import numpress

    rng = np.random.default_rng(7)
    for length in (0, 2, 3, 17, 300):
        mz = np.sort(rng.uniform(100, 2000, length))
        for fixed_point in (pynumpress.optimal_linear_fixed_point(mz) if length else 1000.0, 1e4):
            encoded = np.asarray(pynumpress.encode_linear(mz, fixed_point), dtype=np.uint8)
            expected = pynumpress.decode_linear(encoded)
            actual = numpress.decode_linear(encoded)
            assert actual.dtype == expected.dtype
            assert np.array_equal(actual.view(np.uint64), expected.view(np.uint64))
        counts = np.round(rng.exponential(1e5, length))
        encoded = np.asarray(pynumpress.encode_pic(counts), dtype=np.uint8)
        assert np.array_equal(numpress.decode_pic(encoded), pynumpress.decode_pic(encoded))
    encoded = np.asarray(pynumpress.encode_linear(np.sort(rng.uniform(100, 2000, 50)), 1e4), dtype=np.uint8)
    # pynumpress aborts the process on truncated input; the fast decoder raises.
    for cut in (7, 11, 13, 14, 15):
        with pytest.raises(ValueError):
            numpress.decode_linear(encoded[:cut])
    for cut in range(16, len(encoded)):
        try:
            numpress.decode_linear(encoded[:cut])
        except ValueError:
            pass


@pytest.mark.parametrize("zlib_compressed", [False, True])
def test_single_value_numpress_linear_array_imports(tiny_mzml, tmp_path, zlib_compressed):
    pynumpress = pytest.importorskip("pynumpress")
    tree = etree.parse(str(tiny_mzml))
    spectrum = tree.find(f".//{Q('spectrum')}")
    spectrum.set("defaultArrayLength", "1")
    arrays = spectrum.find(Q("binaryDataArrayList"))
    mz = binary_array([123.5], "<f8", "MS:1000514", "m/z array")
    raw = bytes(pynumpress.encode_linear(np.array([123.5]), 1e4))
    accession = "MS:1002746" if zlib_compressed else "MS:1002312"
    name = "MS-Numpress linear prediction compression"
    if zlib_compressed:
        name += " followed by zlib compression"
        raw = zlib.compress(raw)
    compression = mz.find(f"{Q('cvParam')}[@accession='MS:1000576']")
    compression.set("accession", accession)
    compression.set("name", name)
    encoded = base64.b64encode(raw).decode("ascii")
    mz.set("encodedLength", str(len(encoded)))
    mz.find(Q("binary")).text = encoded
    arrays[:] = [mz, binary_array([42.0], "<f4", "MS:1000515", "intensity array")]
    source = tmp_path / "single-linear.mzML"
    tree.write(str(source), encoding="UTF-8", xml_declaration=True)
    with MzDuckFile.from_mzml(
        source, tmp_path / "single-linear.mzduck", issue_mode="strict", compute_sha256=False,
    ) as db:
        np.testing.assert_array_equal(db.get_spectrum_by_index(0)["mz"], [123.5])


def test_numpress_falls_back_if_numba_cannot_import(monkeypatch):
    pynumpress = pytest.importorskip("pynumpress")
    from mzduck import numpress
    from mzduck.import_v3 import decompress_payload

    def import_unavailable(name):
        assert name == "numba"
        raise ImportError("numba's LLVM library is unavailable")

    raw = bytes(pynumpress.encode_linear(np.array([123.5, 124.0]), 1e4))
    numpress.available.cache_clear()
    monkeypatch.setattr(numpress.importlib, "import_module", import_unavailable)
    try:
        actual = decompress_payload("MS-Numpress linear prediction compression", raw)
        np.testing.assert_array_equal(actual, [123.5, 124.0])
    finally:
        numpress.available.cache_clear()


def test_schema_relation_specs_are_independent_copies():
    from mzduck import schema_v3, schema_v4

    for schema in (schema_v3, schema_v4):
        before = schema.relation_schema_sha256("spectra")
        relation = schema.relation_spec("spectra")
        relation["columns"][0][1] = "VARCHAR"
        assert schema.relation_schema_sha256("spectra") == before
