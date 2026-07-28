from __future__ import annotations

import base64
import json
from copy import deepcopy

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
        source, exact_path, compute_sha256=False, round_intensity=False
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
