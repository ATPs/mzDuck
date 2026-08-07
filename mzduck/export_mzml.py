"""mzML export for mzDuck using psims."""

from __future__ import annotations

import base64
import os
import uuid
import warnings
from copy import deepcopy
from pathlib import Path

import numpy as np
from lxml import etree

from . import __version__
from .errors import UsageError
from .export_mgf import ensure_output_path
from .reconstruction import promote_structural_scan_fields, reconstruct_text_field
from .schema import (
    get_table_columns,
    msn_levels_present,
    msn_table_name,
    schema_version,
    table_exists,
)

SHORT_ACTIVATION_TO_TERM = {
    "HCD": "beam-type collision-induced dissociation",
    "CID": "collision-induced dissociation",
    "ETD": "electron transfer dissociation",
    "ECD": "electron capture dissociation",
    "IRMPD": "infrared multiphoton dissociation",
    "SID": "supplemental collision-induced dissociation",
}

EXPORT_COLUMNS = [
    "scan_number",
    "source_index",
    "instrument_configuration_ref",
    "native_id",
    "ms_level",
    "rt",
    "precursor_mz",
    "precursor_charge",
    "precursor_intensity",
    "collision_energy",
    "activation_type",
    "isolation_window_target",
    "isolation_window_lower",
    "isolation_window_upper",
    "spectrum_ref",
    "precursor_scan_number",
    "base_peak_mz",
    "base_peak_intensity",
    "tic",
    "lowest_mz",
    "highest_mz",
    "filter_string",
    "ion_injection_time",
    "monoisotopic_mz",
    "scan_window_lower",
    "scan_window_upper",
    "mz_array",
    "intensity_array",
]


def rt_to_minutes(value, unit):
    if value is None:
        return None
    unit = (unit or "").lower()
    if unit in {"minute", "minutes", "min", "mins"}:
        return float(value)
    if unit in {"second", "seconds", "sec", "secs", "s"}:
        return float(value) / 60.0
    raise ValueError(f"Cannot convert retention time unit to minutes: {unit!r}")


def export_mzml(
    conn,
    output_path,
    *,
    overwrite=False,
    mz_precision=None,
    intensity_precision=None,
):
    if schema_version(conn) in {"3", "4"}:
        return export_mzml_v3(
            conn,
            output_path,
            overwrite=overwrite,
            mz_precision=mz_precision,
            intensity_precision=intensity_precision,
        )
    try:
        from psims.document import ReferentialIntegrityWarning
        from psims.mzml import MzMLWriter
    except ImportError as exc:
        raise RuntimeError("psims is required for mzML export") from exc

    path = ensure_output_path(output_path, overwrite=overwrite)
    metadata = dict(conn.execute("SELECT key, value FROM run_metadata").fetchall())
    mz_dtype = dtype_for_precision(
        mz_precision, "m/z", metadata.get("mz_array_storage_dtype")
    )
    intensity_dtype = dtype_for_precision(
        intensity_precision,
        "intensity",
        metadata.get("intensity_array_storage_dtype"),
    )
    run_id = metadata.get("run_id") or "mzduck_run"
    count = export_spectrum_count(conn)
    if count == 0:
        raise ValueError("This mzDuck file does not contain exportable spectra")
    text_overrides = load_text_overrides(conn)
    extra_params = load_extra_params(conn)
    instrument_configuration_refs = {}

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=ReferentialIntegrityWarning)
        with path.open("wb") as stream:
            with MzMLWriter(
                stream,
                close=False,
                missing_reference_is_error=False,
            ) as writer:
                writer.register("Software", "mzduck")
                writer.controlled_vocabularies()
                writer.file_description(file_description_params(conn))
                writer.software_list(
                    [
                        writer.Software(
                            version=metadata.get("mzduck_version") or "0.1.0",
                            id="mzduck",
                            params=["custom unreleased software tool", "python-psims"],
                        )
                    ]
                )
                writer.instrument_configuration_list(
                    [
                        writer.InstrumentConfiguration(
                            id="IC1",
                            component_list=writer.ComponentList(
                                [
                                    writer.Source(params=["electrospray ionization"], order=1),
                                    writer.Analyzer(params=["quadrupole"], order=2),
                                    writer.Detector(params=["inductive detector"], order=3),
                                ]
                            ),
                        )
                    ]
                )
                writer.data_processing_list(
                    [
                        writer.DataProcessing(
                            processing_methods=[
                                {
                                    "order": 0,
                                    "software_reference": "mzduck",
                                    "params": ["Conversion to mzML"],
                                }
                            ],
                            id="mzduck_processing",
                        )
                    ]
                )
                with writer.run(id=run_id):
                    with writer.spectrum_list(count=count):
                        for spectrum in iter_export_spectra(
                            conn,
                            metadata=metadata,
                            text_overrides=text_overrides,
                            extra_params=extra_params,
                        ):
                            if spectrum.get("instrument_configuration_ref"):
                                instrument_configuration_refs[spectrum["native_id"]] = (
                                    spectrum["instrument_configuration_ref"]
                                )
                            mz_array = np.asarray(spectrum["mz_array"], dtype=mz_dtype)
                            intensity_array = np.asarray(
                                spectrum["intensity_array"], dtype=intensity_dtype
                            )
                            writer.write_spectrum(
                                mz_array=mz_array,
                                intensity_array=intensity_array,
                                encoding={
                                    "m/z array": mz_dtype,
                                    "intensity array": intensity_dtype,
                                },
                                id=spectrum["native_id"],
                                polarity=polarity_param(metadata.get("polarity")),
                                centroided=metadata_bool(
                                    metadata.get("centroided"), True
                                ),
                                precursor_information=precursor_information(
                                    writer, spectrum
                                ),
                                scan_start_time=rt_to_minutes(
                                    spectrum.get("rt"), metadata.get("rt_unit")
                                ),
                                params=spectrum_params(spectrum),
                                scan_params=scan_params(spectrum, metadata),
                                scan_window_list=scan_window_list(spectrum),
                                instrument_configuration_id=spectrum.get(
                                    "instrument_configuration_ref"
                                ),
                            )
    restore_original_header_fragments(
        path,
        metadata,
        instrument_configuration_refs=instrument_configuration_refs,
    )
    return path


def export_mzml_v3(conn, output_path, *, overwrite=False, mz_precision=None, intensity_precision=None):
    output = Path(output_path)
    if output.exists() and not overwrite:
        raise FileExistsError(f"Output already exists: {output}")
    if output.exists() and output.is_dir():
        raise IsADirectoryError(f"Output is a directory: {output}")
    if not output.parent.exists():
        raise FileNotFoundError(f"Output directory does not exist: {output.parent}")
    staging = output.with_name(f".{output.name}.staging.{uuid.uuid4().hex}")
    try:
        write_mzml_v3(conn, staging, mz_precision=mz_precision, intensity_precision=intensity_precision)
        os.replace(staging, output)
    except Exception:
        staging.unlink(missing_ok=True)
        raise
    return output


def write_mzml_v3(conn, path, *, mz_precision=None, intensity_precision=None):
    try:
        from psims.document import ReferentialIntegrityWarning
        from psims.mzml import MzMLWriter
    except ImportError as exc:
        raise RuntimeError("psims is required for mzML export") from exc
    from .file import get_chromatogram_v3, get_compact_spectrum_v3, get_spectrum_v3

    metadata = dict(conn.execute("SELECT key, value FROM run_metadata").fetchall())
    spectrum_table = "spectra" if table_exists(conn, "spectra") else "mgf" if table_exists(conn, "mgf") else None
    spectrum_indices = conn.execute(f"SELECT spectrum_index FROM {spectrum_table} ORDER BY spectrum_index").fetchall() if spectrum_table else []
    chromatogram_indices = conn.execute("SELECT chromatogram_index FROM chromatograms ORDER BY chromatogram_index").fetchall() if table_exists(conn, "chromatograms") else []
    if not spectrum_indices and not chromatogram_indices:
        raise ValueError("This mzDuck file does not contain exportable spectra or chromatograms")
    if spectrum_table == "spectra":
        spectra = [get_spectrum_v3(conn, row[0], metadata) for row in spectrum_indices]
    else:
        spectra = [canonicalize_compact_spectrum(get_compact_spectrum_v3(conn, row[0], metadata)) for row in spectrum_indices]
    chromatograms = [get_chromatogram_v3(conn, row[0], metadata) for row in chromatogram_indices]
    raw_plan = {"spectrum": {}, "chromatogram": {}}

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=ReferentialIntegrityWarning)
        with path.open("wb") as stream:
            with MzMLWriter(stream, close=False, missing_reference_is_error=False) as writer:
                writer.register("Software", "mzduck")
                writer.controlled_vocabularies()
                writer.file_description(file_description_params_v3(spectra))
                writer.software_list([writer.Software(version=metadata.get("mzduck_version") or __version__, id="mzduck", params=["custom unreleased software tool", "python-psims"])])
                writer.instrument_configuration_list([
                    writer.InstrumentConfiguration(
                        id="IC1",
                        component_list=writer.ComponentList([
                            writer.Source(params=["electrospray ionization"], order=1),
                            writer.Analyzer(params=["quadrupole"], order=2),
                            writer.Detector(params=["inductive detector"], order=3),
                        ]),
                    )
                ])
                writer.data_processing_list([
                    writer.DataProcessing(
                        processing_methods=[{"order": 0, "software_reference": "mzduck", "params": ["Conversion to mzML"]}],
                        id="mzduck_processing",
                    )
                ])
                with writer.run(id=metadata.get("run_id") or "mzduck_run"):
                    if spectra:
                        with writer.spectrum_list(count=len(spectra)):
                            for record in spectra:
                                write_spectrum_v3(writer, record, raw_plan, mz_precision, intensity_precision)
                    if chromatograms:
                        with writer.chromatogram_list(count=len(chromatograms)):
                            for record in chromatograms:
                                write_chromatogram_v3(writer, record, raw_plan)
    restore_original_header_fragments(path, metadata)
    patch_v3_xml(path, spectra, chromatograms, raw_plan)
    return path


def canonicalize_compact_spectrum(record):
    mz = np.asarray(record["mz"])
    intensity = np.asarray(record["intensity"])
    dtype_name = lambda value: "f32" if value.dtype == np.float32 else "f64"
    record = dict(record)
    record["arrays"] = [
        {"ordinal": 0, "role": "mz", "name": "m/z array", "accession": "MS:1000514", "dtype": dtype_name(mz), "data": mz, "params": [], "unit": {"accession": "MS:1000040", "name": "m/z", "cv_ref": "MS"}},
        {"ordinal": 1, "role": "intensity", "name": "intensity array", "accession": "MS:1000515", "dtype": dtype_name(intensity), "data": intensity, "params": [], "unit": None},
    ]
    record["scans"] = [{"ordinal": 0, "start_time": record.get("rt"), "params": [], "scan_windows": []}]
    if any(record.get(key) is not None for key in ("precursor_mz", "precursor_intensity", "precursor_charge")):
        record["precursors"] = [{
            "ordinal": 0,
            "spectrum_ref": None,
            "source_file_ref": None,
            "external_spectrum_id": None,
            "isolation_window": {"target_mz": record.get("precursor_mz"), "lower_offset": None, "upper_offset": None, "params": []},
            "selected_ions": [{"ordinal": 0, "mz": record.get("precursor_mz"), "intensity": record.get("precursor_intensity"), "charge": record.get("precursor_charge"), "params": []}],
            "activation": {"collision_energy": None, "params": []},
            "params": [],
        }]
    return record


def file_description_params_v3(spectra):
    params = []
    if any(record.get("ms_level") == 1 for record in spectra):
        params.append("MS1 spectrum")
    if any((record.get("ms_level") or 0) > 1 for record in spectra):
        params.append("MSn spectrum")
    return params or ["mass spectrum"]


def write_spectrum_v3(writer, record, raw_plan, mz_precision, intensity_precision):
    typed, raw = split_arrays(record["arrays"])
    mz = first_role(typed, "mz")
    intensity = first_role(typed, "intensity")
    if mz is None or intensity is None:
        raise ValueError(f"spectrum {record['spectrum_index']} lacks typed primary arrays")
    mz_dtype = requested_dtype(mz, mz_precision, "m/z")
    intensity_dtype = requested_dtype(intensity, intensity_precision, "intensity")
    primary = {id(mz), id(intensity)}
    other = [array for array in typed if id(array) not in primary]
    other_arrays = [(array_type(array), np.asarray(array["data"])) for array in other]
    encoding = {"m/z array": mz_dtype, "intensity array": intensity_dtype}
    for array in other:
        encoding[array_name(array)] = numpy_dtype(array["dtype"])
    raw_plan["spectrum"][record.get("id") or f"spectrum={record['spectrum_index']}"] = {"typed": [mz, intensity, *other], "raw": raw}
    first_scan = record.get("scans", [{}])[0] if record.get("scans") else {}
    writer.write_spectrum(
        mz_array=np.asarray(mz["data"], dtype=mz_dtype),
        intensity_array=np.asarray(intensity["data"], dtype=intensity_dtype),
        encoding=encoding,
        other_arrays=other_arrays,
        id=record.get("id") or f"spectrum={record['spectrum_index']}",
        polarity=polarity_param(record.get("polarity")),
        centroided=record.get("representation") != "profile",
        precursor_information=[precursor_builder_v3(writer, precursor) for precursor in record.get("precursors", [])],
        scan_start_time=(record.get("rt") / 60.0) if record.get("rt") is not None else None,
        params=spectrum_params_v3(record),
        scan_params=[param_to_psims(param) for param in first_scan.get("params", [])],
        scan_window_list=[(item.get("lower_mz"), item.get("upper_mz")) for item in first_scan.get("scan_windows", [])],
        instrument_configuration_id=first_scan.get("instrument_configuration_ref"),
        intensity_unit=(intensity.get("unit") or {}).get("name"),
    )


def write_chromatogram_v3(writer, record, raw_plan):
    typed, raw = split_arrays(record["arrays"])
    time = first_role(typed, "time")
    intensity = first_role(typed, "intensity")
    if time is None or intensity is None:
        raise ValueError(f"chromatogram {record['chromatogram_index']} lacks typed primary arrays")
    primary = {id(time), id(intensity)}
    other = [array for array in typed if id(array) not in primary]
    encoding = {"time array": numpy_dtype(time["dtype"]), "intensity array": numpy_dtype(intensity["dtype"])}
    for array in other:
        encoding[array_name(array)] = numpy_dtype(array["dtype"])
    raw_plan["chromatogram"][record.get("id") or f"chromatogram={record['chromatogram_index']}"] = {"typed": [time, intensity, *other], "raw": raw}
    precursors = record.get("precursors", [])
    writer.write_chromatogram(
        time_array=np.asarray(time["data"]),
        intensity_array=np.asarray(intensity["data"]),
        id=record.get("id") or f"chromatogram={record['chromatogram_index']}",
        chromatogram_type=array_type(record.get("type") or {"name": "selected ion current"}),
        precursor_information=precursor_builder_v3(writer, precursors[0]) if precursors else None,
        params=[param_to_psims(param) for param in record.get("params", [])],
        encoding=encoding,
        other_arrays=[(array_type(array), np.asarray(array["data"])) for array in other],
        intensity_unit=(intensity.get("unit") or {}).get("name"),
        time_unit="second",
    )


def split_arrays(arrays):
    custom = {"raw", "ascii"}
    return ([array for array in arrays if array["dtype"] not in custom], [array for array in arrays if array["dtype"] in custom])


def first_role(arrays, role):
    return next((array for array in arrays if array.get("role") == role), None)


def requested_dtype(array, precision, label):
    if precision is None:
        return numpy_dtype(array["dtype"])
    value = requested_precision(precision, label)
    if value == 32:
        return np.float32
    return np.float64


def requested_precision(precision, label):
    try:
        value = int(precision)
    except (TypeError, ValueError) as exc:
        raise UsageError(
            f"{label} precision must be 32 or 64, got {precision!r}"
        ) from exc
    if value not in {32, 64}:
        raise UsageError(f"{label} precision must be 32 or 64, got {precision!r}")
    return value


def numpy_dtype(dtype):
    try:
        return {"f32": np.float32, "f64": np.float64, "i32": np.int32, "i64": np.int64, "ascii": np.uint8}[dtype]
    except KeyError as exc:
        raise ValueError(f"Unsupported typed mzML array dtype: {dtype!r}") from exc


def array_name(array):
    return array.get("nonstandard_name") or array.get("name") or "non-standard data array"


def array_type(array):
    name = array_name(array)
    result = {"name": name}
    for source, target in (("accession", "accession"), ("cv_ref", "cv_ref")):
        if array.get(source):
            result[target] = array[source]
    unit = array.get("unit") or {}
    if unit.get("accession"):
        result["unit_accession"] = unit["accession"]
    if unit.get("name"):
        result["unit_name"] = unit["name"]
    return result


def param_to_psims(param):
    result = {"name": param.get("name") or param.get("accession")}
    for key in ("accession", "cv_ref"):
        if param.get(key):
            result[key] = param[key]
    if param.get("value") is not None:
        result["value"] = param["value"]
    unit = param.get("unit") or {}
    if unit.get("accession"):
        result["unit_accession"] = unit["accession"]
    if unit.get("name"):
        result["unit_name"] = unit["name"]
    return result


def precursor_builder_v3(writer, precursor):
    from psims.mzml.writer import PrecursorBuilder

    builder = PrecursorBuilder(
        writer,
        spectrum_reference=precursor.get("spectrum_ref"),
        source_file_reference=precursor.get("source_file_ref"),
        external_spectrum_id=precursor.get("external_spectrum_id"),
    )
    for param in precursor.get("params", []):
        builder.add_param(param_to_psims(param))
    isolation = precursor.get("isolation_window") or {}
    if any(isolation.get(key) is not None for key in ("target_mz", "lower_offset", "upper_offset")) or isolation.get("params"):
        target = builder.isolation_window(target=isolation.get("target_mz"), lower=isolation.get("lower_offset"), upper=isolation.get("upper_offset"))
        for param in isolation.get("params", []):
            target.add_param(param_to_psims(param))
    for ion in precursor.get("selected_ions", []):
        selected = builder.selected_ion(selected_ion_mz=ion.get("mz"), intensity=ion.get("intensity"), charge=ion.get("charge"))
        for param in ion.get("params", []):
            selected.add_param(param_to_psims(param))
    activation = precursor.get("activation") or {}
    if activation.get("collision_energy") is not None or activation.get("params"):
        target = builder.activation()
        if activation.get("collision_energy") is not None:
            target.add_param({"name": "collision energy", "value": activation["collision_energy"]})
        for param in activation.get("params", []):
            target.add_param(param_to_psims(param))
    return writer.prepare_precursor_information(builder)


def spectrum_params_v3(record):
    summary = record.get("summary") or {}
    params = [{"ms level": int(record.get("ms_level") or 1)}]
    for key, name in (("tic", "total ion current"), ("base_peak_mz", "base peak m/z"), ("base_peak_intensity", "base peak intensity"), ("lowest_mz", "lowest observed m/z"), ("highest_mz", "highest observed m/z")):
        if summary.get(key) is not None:
            params.append({"name": name, "value": summary[key]})
    params.extend(param_to_psims(param) for param in record.get("params", []))
    return params


def patch_v3_xml(path, spectra, chromatograms, raw_plan):
    from lxml import etree

    parser = etree.XMLParser(remove_blank_text=False)
    tree = etree.parse(str(path), parser)
    root = tree.getroot()
    mzml_root = mzml_document_root(root)
    namespace = etree.QName(mzml_root.tag).namespace
    spectrum_records = {record.get("id") or f"spectrum={record['spectrum_index']}": record for record in spectra}
    chromatogram_records = {record.get("id") or f"chromatogram={record['chromatogram_index']}": record for record in chromatograms}
    for element in mzml_root.iter(qname(namespace, "spectrum")):
        record = spectrum_records.get(element.get("id"))
        if record is None:
            continue
        replace_scan_list(element, record.get("scans", []), namespace)
        merge_raw_arrays(element, raw_plan["spectrum"].get(element.get("id")), namespace)
    for element in mzml_root.iter(qname(namespace, "chromatogram")):
        record = chromatogram_records.get(element.get("id"))
        if record is None:
            continue
        for old in list(element.findall(qname(namespace, "product"))):
            element.remove(old)
        binary_list = element.find(qname(namespace, "binaryDataArrayList"))
        insertion = element.index(binary_list) if binary_list is not None else len(element)
        for product in record.get("products", []):
            element.insert(insertion, product_element(product, namespace))
            insertion += 1
        merge_raw_arrays(element, raw_plan["chromatogram"].get(element.get("id")), namespace)
    tree.write(str(path), encoding="UTF-8", xml_declaration=True, pretty_print=False)


def replace_scan_list(spectrum_element, scans, namespace):
    scan_list = spectrum_element.find(qname(namespace, "scanList"))
    if scan_list is None:
        scan_list = etree.Element(qname(namespace, "scanList"))
        binary_list = spectrum_element.find(qname(namespace, "binaryDataArrayList"))
        spectrum_element.insert(spectrum_element.index(binary_list) if binary_list is not None else len(spectrum_element), scan_list)
    for scan in list(scan_list.findall(qname(namespace, "scan"))):
        scan_list.remove(scan)
    scan_list.set("count", str(len(scans)))
    for scan in scans:
        scan_list.append(scan_element(scan, namespace))


def scan_element(scan, namespace):
    element = etree.Element(qname(namespace, "scan"))
    for key, attribute in (("instrument_configuration_ref", "instrumentConfigurationRef"), ("source_file_ref", "sourceFileRef"), ("spectrum_ref", "spectrumRef"), ("external_spectrum_id", "externalSpectrumID")):
        if scan.get(key) is not None:
            element.set(attribute, str(scan[key]))
    if scan.get("start_time") is not None:
        element.append(cv_param(namespace, "MS:1000016", "scan start time", scan["start_time"], "UO:0000010", "second", "UO"))
    if scan.get("filter_string") is not None:
        element.append(cv_param(namespace, "MS:1000512", "filter string", scan["filter_string"]))
    if scan.get("ion_injection_time") is not None:
        element.append(cv_param(namespace, "MS:1000927", "ion injection time", scan["ion_injection_time"], "UO:0000028", "millisecond", "UO"))
    if scan.get("preset_scan_configuration") is not None:
        element.append(cv_param(namespace, "MS:1000616", "preset scan configuration", scan["preset_scan_configuration"]))
    for param in scan.get("params", []):
        element.append(param_element(namespace, param))
    windows = scan.get("scan_windows", [])
    if windows:
        window_list = etree.SubElement(element, qname(namespace, "scanWindowList"), count=str(len(windows)))
        for window in windows:
            node = etree.SubElement(window_list, qname(namespace, "scanWindow"))
            if window.get("lower_mz") is not None:
                node.append(cv_param(namespace, "MS:1000501", "scan window lower limit", window["lower_mz"], "MS:1000040", "m/z", "MS"))
            if window.get("upper_mz") is not None:
                node.append(cv_param(namespace, "MS:1000500", "scan window upper limit", window["upper_mz"], "MS:1000040", "m/z", "MS"))
            for param in window.get("params", []):
                node.append(param_element(namespace, param))
    return element


def product_element(product, namespace):
    element = etree.Element(qname(namespace, "product"))
    isolation = product.get("isolation_window") or {}
    if any(isolation.get(key) is not None for key in ("target_mz", "lower_offset", "upper_offset")):
        window = etree.SubElement(element, qname(namespace, "isolationWindow"))
        for key, accession, name in (
            ("target_mz", "MS:1000827", "isolation window target m/z"),
            ("lower_offset", "MS:1000828", "isolation window lower offset"),
            ("upper_offset", "MS:1000829", "isolation window upper offset"),
        ):
            if isolation.get(key) is not None:
                window.append(cv_param(namespace, accession, name, isolation[key], "MS:1000040", "m/z", "MS"))
    for param in product.get("params", []):
        element.append(param_element(namespace, param))
    return element


def merge_raw_arrays(entity, plan, namespace):
    if not plan:
        return
    array_list = entity.find(qname(namespace, "binaryDataArrayList"))
    if array_list is None:
        array_list = etree.SubElement(entity, qname(namespace, "binaryDataArrayList"))
    existing = list(array_list.findall(qname(namespace, "binaryDataArray")))
    if len(existing) != len(plan["typed"]):
        raise ValueError(f"typed binary array count changed while exporting {entity.get('id')!r}")
    for array, node in zip(plan["typed"], existing):
        type_param = next(
            (
                param for param in node.findall(qname(namespace, "cvParam"))
                if param.get("accession") == array.get("accession")
                or param.get("name") == array_name(array)
            ),
            None,
        )
        if type_param is not None:
            unit = array.get("unit") or {}
            for attribute in ("unitCvRef", "unitAccession", "unitName"):
                type_param.attrib.pop(attribute, None)
            if unit.get("cv_ref"):
                type_param.set("unitCvRef", unit["cv_ref"])
            if unit.get("accession"):
                type_param.set("unitAccession", unit["accession"])
            if unit.get("name"):
                type_param.set("unitName", unit["name"])
    ordered = [(array["ordinal"], node) for array, node in zip(plan["typed"], existing)]
    ordered.extend((array["ordinal"], raw_array_element(array, namespace)) for array in plan["raw"])
    for node in existing:
        array_list.remove(node)
    for _, node in sorted(ordered, key=lambda item: item[0]):
        array_list.append(node)
    array_list.set("count", str(len(ordered)))


def raw_array_element(array, namespace):
    payload = bytes(array["data"])
    encoded = base64.b64encode(payload).decode("ascii")
    raw = array.get("raw_encoding") or {}
    element = etree.Element(qname(namespace, "binaryDataArray"), encodedLength=str(raw.get("encoded_length") or len(encoded)))
    if array.get("data_processing_ref"):
        element.set("dataProcessingRef", array["data_processing_ref"])
    if array.get("accession") == "MS:1000786":
        element.append(cv_param(namespace, "MS:1000786", array.get("name") or "non-standard data array", array.get("nonstandard_name")))
    elif array.get("accession"):
        unit = array.get("unit") or {}
        element.append(cv_param(namespace, array["accession"], array.get("name") or array["accession"], None, unit.get("accession"), unit.get("name"), unit.get("cv_ref")))
    else:
        element.append(user_param(namespace, array.get("name") or "unknown binary array", array.get("nonstandard_name")))
    if array.get("source_dtype_accession"):
        element.append(cv_param(namespace, array["source_dtype_accession"], dtype_name(array["source_dtype_accession"])))
    for accession in raw.get("compression", []):
        element.append(cv_param(namespace, accession, compression_name(accession)))
    for param in array.get("params", []):
        element.append(param_element(namespace, param))
    binary = etree.SubElement(element, qname(namespace, "binary"))
    binary.text = encoded
    return element


def qname(namespace, local):
    return f"{{{namespace}}}{local}" if namespace else local


def cv_param(namespace, accession, name, value=None, unit_accession=None, unit_name=None, unit_cv_ref=None):
    attributes = {"cvRef": accession.split(":", 1)[0], "accession": accession, "name": name}
    if value is not None:
        attributes["value"] = str(value)
    if unit_accession:
        attributes["unitAccession"] = unit_accession
    if unit_name:
        attributes["unitName"] = unit_name
    if unit_cv_ref:
        attributes["unitCvRef"] = unit_cv_ref
    return etree.Element(qname(namespace, "cvParam"), **attributes)


def user_param(namespace, name, value=None, value_type=None):
    attributes = {"name": str(name)}
    if value is not None:
        attributes["value"] = str(value)
    if value_type:
        attributes["type"] = value_type
    return etree.Element(qname(namespace, "userParam"), **attributes)


def param_element(namespace, param):
    unit = param.get("unit") or {}
    if param.get("param_kind") == "cv" or param.get("kind") == "cv" or param.get("accession"):
        return cv_param(namespace, param.get("accession") or "MS:1003275", param.get("name") or param.get("accession") or "unknown parameter", param.get("value"), unit.get("accession"), unit.get("name"), unit.get("cv_ref"))
    return user_param(namespace, param.get("name") or "unknown parameter", param.get("value"), param.get("value_xsd_type"))


def dtype_name(accession):
    return {
        "MS:1000521": "32-bit float",
        "MS:1000523": "64-bit float",
        "MS:1000519": "32-bit integer",
        "MS:1000522": "64-bit integer",
        "MS:1001479": "null-terminated ASCII string",
    }.get(accession, accession)


def compression_name(accession):
    return {
        "MS:1000576": "no compression",
        "MS:1000574": "zlib compression",
        "MS:1002312": "MS-Numpress linear prediction compression",
        "MS:1002313": "MS-Numpress positive integer compression",
        "MS:1002314": "MS-Numpress short logged float compression",
        "MS:1002746": "MS-Numpress linear prediction compression followed by zlib compression",
        "MS:1002747": "MS-Numpress positive integer compression followed by zlib compression",
        "MS:1002748": "MS-Numpress short logged float compression followed by zlib compression",
    }.get(accession, accession)


def export_spectrum_count(conn):
    count = 0
    if table_exists(conn, "ms1_spectra"):
        count += conn.execute("SELECT COUNT(*) FROM ms1_spectra").fetchone()[0]
    if table_exists(conn, "mgf"):
        count += conn.execute("SELECT COUNT(*) FROM mgf").fetchone()[0]
    elif table_exists(conn, "ms2_spectra"):
        count += conn.execute("SELECT COUNT(*) FROM ms2_spectra").fetchone()[0]
    for level in msn_levels_present(conn):
        count += conn.execute(
            f"SELECT COUNT(*) FROM {msn_table_name(level)}"
        ).fetchone()[0]
    return int(count)


def file_description_params(conn):
    params = []
    if table_exists(conn, "ms1_spectra") and conn.execute(
        "SELECT COUNT(*) FROM ms1_spectra"
    ).fetchone()[0]:
        params.append("MS1 spectrum")
    if table_exists(conn, "mgf") and conn.execute(
        "SELECT COUNT(*) FROM mgf"
    ).fetchone()[0]:
        params.append("MSn spectrum")
    elif table_exists(conn, "ms2_spectra") and conn.execute(
        "SELECT COUNT(*) FROM ms2_spectra"
    ).fetchone()[0]:
        params.append("MSn spectrum")
    for level in msn_levels_present(conn):
        if conn.execute(f"SELECT COUNT(*) FROM {msn_table_name(level)}").fetchone()[0]:
            params.append("MSn spectrum")
            break
    return params or ["MSn spectrum"]


def iter_export_spectra(conn, *, metadata, text_overrides, extra_params):
    selects = []
    if table_exists(conn, "ms1_spectra"):
        ms1_columns = set(get_table_columns(conn, "ms1_spectra"))
        instrument_config_expr = (
            "instrument_configuration_ref"
            if "instrument_configuration_ref" in ms1_columns
            else "CAST(NULL AS VARCHAR) AS instrument_configuration_ref"
        )
        selects.append(
            f"""
            SELECT
                scan_number,
                source_index,
                {instrument_config_expr},
                native_id,
                ms_level,
                rt,
                CAST(NULL AS DOUBLE) AS precursor_mz,
                CAST(NULL AS TINYINT) AS precursor_charge,
                CAST(NULL AS FLOAT) AS precursor_intensity,
                CAST(NULL AS FLOAT) AS collision_energy,
                CAST(NULL AS VARCHAR) AS activation_type,
                CAST(NULL AS DOUBLE) AS isolation_window_target,
                CAST(NULL AS FLOAT) AS isolation_window_lower,
                CAST(NULL AS FLOAT) AS isolation_window_upper,
                CAST(NULL AS VARCHAR) AS spectrum_ref,
                CAST(NULL AS INTEGER) AS precursor_scan_number,
                base_peak_mz,
                base_peak_intensity,
                tic,
                lowest_mz,
                highest_mz,
                filter_string,
                ion_injection_time,
                CAST(NULL AS DOUBLE) AS monoisotopic_mz,
                scan_window_lower,
                scan_window_upper,
                mz_array,
                intensity_array
            FROM ms1_spectra
            """
        )
    if v2_ms2_storage(conn):
        ms2_columns = set(get_table_columns(conn, "ms2_spectra"))
        instrument_config_expr = (
            "d.instrument_configuration_ref"
            if "instrument_configuration_ref" in ms2_columns
            else "CAST(NULL AS VARCHAR) AS instrument_configuration_ref"
        )
        selects.append(
            f"""
            SELECT
                m.scan_number,
                m.source_index,
                {instrument_config_expr},
                CAST(NULL AS VARCHAR) AS native_id,
                2 AS ms_level,
                m.rt,
                m.precursor_mz,
                m.precursor_charge,
                m.precursor_intensity,
                d.collision_energy,
                d.activation_type,
                d.isolation_window_target,
                d.isolation_window_lower,
                d.isolation_window_upper,
                CAST(NULL AS VARCHAR) AS spectrum_ref,
                d.precursor_scan_number,
                d.base_peak_mz,
                d.base_peak_intensity,
                d.tic,
                d.lowest_mz,
                d.highest_mz,
                CAST(NULL AS VARCHAR) AS filter_string,
                d.ion_injection_time,
                d.monoisotopic_mz,
                d.scan_window_lower,
                d.scan_window_upper,
                m.mz_array,
                m.intensity_array
            FROM mgf m
            LEFT JOIN ms2_spectra d USING (scan_number)
            """
        )
    elif table_exists(conn, "mgf"):
        if table_exists(conn, "ms2_spectra") and schema_version(conn) == "1":
            selects.append(
                """
                SELECT
                    m.scan_number,
                    CAST(NULL AS INTEGER) AS source_index,
                    CAST(NULL AS VARCHAR) AS instrument_configuration_ref,
                    d.native_id,
                    2 AS ms_level,
                    COALESCE(d.rt, m.rt) AS rt,
                    m.precursor_mz,
                    m.precursor_charge,
                    m.precursor_intensity,
                    d.collision_energy,
                    d.activation_type,
                    d.isolation_window_target,
                    d.isolation_window_lower,
                    d.isolation_window_upper,
                    d.spectrum_ref,
                    CAST(NULL AS INTEGER) AS precursor_scan_number,
                    d.base_peak_mz,
                    d.base_peak_intensity,
                    d.tic,
                    d.lowest_mz,
                    d.highest_mz,
                    d.filter_string,
                    d.ion_injection_time,
                    d.monoisotopic_mz,
                    d.scan_window_lower,
                    d.scan_window_upper,
                    m.mz_array,
                    m.intensity_array
                FROM mgf m
                LEFT JOIN ms2_spectra d USING (scan_number)
                """
            )
        else:
            selects.append(
                """
                SELECT
                    scan_number,
                    source_index,
                    CAST(NULL AS VARCHAR) AS instrument_configuration_ref,
                    CAST(NULL AS VARCHAR) AS native_id,
                    2 AS ms_level,
                    rt,
                    precursor_mz,
                    precursor_charge,
                    precursor_intensity,
                    CAST(NULL AS FLOAT) AS collision_energy,
                    CAST(NULL AS VARCHAR) AS activation_type,
                    precursor_mz AS isolation_window_target,
                    CAST(NULL AS FLOAT) AS isolation_window_lower,
                    CAST(NULL AS FLOAT) AS isolation_window_upper,
                    CAST(NULL AS VARCHAR) AS spectrum_ref,
                    CAST(NULL AS INTEGER) AS precursor_scan_number,
                    CAST(NULL AS FLOAT) AS base_peak_mz,
                    CAST(NULL AS FLOAT) AS base_peak_intensity,
                    CAST(NULL AS FLOAT) AS tic,
                    CAST(NULL AS FLOAT) AS lowest_mz,
                    CAST(NULL AS FLOAT) AS highest_mz,
                    CAST(NULL AS VARCHAR) AS filter_string,
                    CAST(NULL AS FLOAT) AS ion_injection_time,
                    CAST(NULL AS DOUBLE) AS monoisotopic_mz,
                    CAST(NULL AS FLOAT) AS scan_window_lower,
                    CAST(NULL AS FLOAT) AS scan_window_upper,
                    mz_array,
                    intensity_array
                FROM mgf
                """
            )
    for level in msn_levels_present(conn):
        table_name = msn_table_name(level)
        columns = set(get_table_columns(conn, table_name))
        instrument_config_expr = (
            "instrument_configuration_ref"
            if "instrument_configuration_ref" in columns
            else "CAST(NULL AS VARCHAR) AS instrument_configuration_ref"
        )
        if "precursor_scan_number" in columns:
            selects.append(
                f"""
                SELECT
                    scan_number,
                    source_index,
                    {instrument_config_expr},
                    CAST(NULL AS VARCHAR) AS native_id,
                    ms_level,
                    rt,
                    precursor_mz,
                    precursor_charge,
                    precursor_intensity,
                    collision_energy,
                    activation_type,
                    isolation_window_target,
                    isolation_window_lower,
                    isolation_window_upper,
                    CAST(NULL AS VARCHAR) AS spectrum_ref,
                    precursor_scan_number,
                    base_peak_mz,
                    base_peak_intensity,
                    tic,
                    lowest_mz,
                    highest_mz,
                    CAST(NULL AS VARCHAR) AS filter_string,
                    ion_injection_time,
                    monoisotopic_mz,
                    scan_window_lower,
                    scan_window_upper,
                    mz_array,
                    intensity_array
                FROM {table_name}
                """
            )
        else:
            selects.append(f"SELECT {', '.join(EXPORT_COLUMNS)} FROM {table_name}")

    if not selects:
        raise ValueError("This mzDuck file does not contain exportable spectra")
    sql = "\nUNION ALL\n".join(selects) + "\nORDER BY source_index NULLS LAST, scan_number"
    cursor = conn.execute(sql)
    columns = [item[0] for item in cursor.description]
    while True:
        row = cursor.fetchone()
        if row is None:
            break
        spectrum = dict(zip(columns, row))
        scan_number = spectrum["scan_number"]
        overrides = text_overrides.get(scan_number, {})
        spectrum["native_id"] = spectrum.get("native_id") or reconstruct_text_field(
            "native_id", spectrum, metadata, override=overrides.get("native_id")
        )
        if spectrum.get("spectrum_ref") is None:
            spectrum["spectrum_ref"] = reconstruct_text_field(
                "spectrum_ref",
                spectrum,
                metadata,
                override=overrides.get("spectrum_ref"),
            )
        if spectrum.get("filter_string") is None:
            spectrum["filter_string"] = reconstruct_text_field(
                "filter_string",
                spectrum,
                metadata,
                override=overrides.get("filter_string"),
            )
        spectrum["extra_params"] = deepcopy(extra_params.get(scan_number, {}))
        promote_structural_scan_fields(spectrum)
        yield spectrum


def dtype_for_precision(precision, label, storage_dtype):
    if precision is None:
        if storage_dtype == "FLOAT":
            return np.float32
        if storage_dtype == "DOUBLE":
            return np.float64
        raise ValueError(f"Unknown stored {label} dtype: {storage_dtype!r}")
    value = requested_precision(precision, label)
    if value == 32:
        return np.float32
    return np.float64


def metadata_bool(value, default):
    if value is None:
        return default
    return str(value).lower() == "true"


def polarity_param(value):
    if value == "positive":
        return "positive scan"
    if value == "negative":
        return "negative scan"
    return None


def spectrum_params(spectrum):
    params = [{"ms level": int(spectrum.get("ms_level") or 2)}]
    if spectrum.get("tic") is not None:
        params.append({"total ion current": spectrum["tic"]})
    if spectrum.get("base_peak_mz") is not None:
        params.append({"base peak m/z": spectrum["base_peak_mz"]})
    if spectrum.get("base_peak_intensity") is not None:
        params.append(
            {
                "name": "base peak intensity",
                "value": spectrum["base_peak_intensity"],
                "unit_accession": "MS:1000131",
            }
        )
    if spectrum.get("lowest_mz") is not None:
        params.append({"lowest observed m/z": spectrum["lowest_mz"]})
    if spectrum.get("highest_mz") is not None:
        params.append({"highest observed m/z": spectrum["highest_mz"]})
    params.extend(params_for_scope(spectrum, "spectrum"))
    return params


def scan_params(spectrum, metadata):
    params = []
    if spectrum.get("filter_string"):
        params.append({"filter string": spectrum["filter_string"]})
    if spectrum.get("ion_injection_time") is not None:
        params.append(
            {
                "name": "ion injection time",
                "value": spectrum["ion_injection_time"],
                "unitName": metadata.get("ion_injection_time_unit") or "millisecond",
            }
        )
    if spectrum.get("monoisotopic_mz") is not None:
        params.append(
            {
                "name": "[Thermo Trailer Extra]Monoisotopic M/Z:",
                "value": spectrum["monoisotopic_mz"],
            }
        )
    params.extend(params_for_scope(spectrum, "scan"))
    return params


def scan_window_list(spectrum):
    lower = spectrum.get("scan_window_lower")
    upper = spectrum.get("scan_window_upper")
    if lower is None or upper is None:
        return []
    return [(lower, upper)]


def precursor_information(writer, spectrum):
    try:
        from psims.mzml.writer import PrecursorBuilder
    except ImportError:
        return plain_precursor_information(spectrum)

    if int(spectrum.get("ms_level") or 1) < 2:
        return None
    extra = spectrum.get("extra_params") or {}
    has_selected_ion = any(
        spectrum.get(key) is not None
        for key in ("precursor_mz", "precursor_intensity", "precursor_charge")
    )
    has_isolation = any(
        spectrum.get(key) is not None
        for key in (
            "isolation_window_target",
            "isolation_window_lower",
            "isolation_window_upper",
        )
    )
    has_activation = bool(
        spectrum.get("activation_type") or spectrum.get("collision_energy") is not None
    )
    has_extra = any(extra.get(scope) for scope in extra)
    if not any((has_selected_ion, has_isolation, has_activation, has_extra)):
        return None

    builder = PrecursorBuilder(
        writer, spectrum_reference=spectrum.get("spectrum_ref")
    )
    for param in params_for_scope(spectrum, "precursor"):
        builder.add_param(param)
    if has_selected_ion or extra.get("selected_ion"):
        ion = builder.selected_ion(
            selected_ion_mz=spectrum.get("precursor_mz"),
            intensity=spectrum.get("precursor_intensity"),
            charge=spectrum.get("precursor_charge"),
        )
        for param in params_for_scope(spectrum, "selected_ion"):
            ion.add_param(param)
    if has_isolation or extra.get("isolation_window"):
        isolation = builder.isolation_window(
            target=spectrum.get("isolation_window_target"),
            lower=spectrum.get("isolation_window_lower"),
            upper=spectrum.get("isolation_window_upper"),
        )
        for param in params_for_scope(spectrum, "isolation_window"):
            isolation.add_param(param)
    if has_activation or extra.get("activation"):
        activation = builder.activation()
        activation_type = spectrum.get("activation_type")
        if activation_type:
            activation.add_param(
                SHORT_ACTIVATION_TO_TERM.get(activation_type, activation_type)
            )
        if spectrum.get("collision_energy") is not None:
            activation.add_param({"collision energy": spectrum["collision_energy"]})
        for param in params_for_scope(spectrum, "activation"):
            activation.add_param(param)
    return builder


def plain_precursor_information(spectrum):
    if int(spectrum.get("ms_level") or 1) < 2:
        return None
    precursor_mz = spectrum.get("precursor_mz")
    precursor_intensity = spectrum.get("precursor_intensity")
    precursor_charge = spectrum.get("precursor_charge")
    has_selected_ion = any(
        value is not None
        for value in (precursor_mz, precursor_intensity, precursor_charge)
    )
    isolation = isolation_window(spectrum)
    activation = activation_params(spectrum)
    if not has_selected_ion and isolation is None and activation is None:
        return None
    info = {}
    if precursor_mz is not None:
        info["mz"] = precursor_mz
    if precursor_intensity is not None:
        info["intensity"] = precursor_intensity
    if precursor_charge is not None:
        info["charge"] = int(precursor_charge)
    if spectrum.get("spectrum_ref"):
        info["spectrum_reference"] = spectrum["spectrum_ref"]
    if isolation is not None:
        info["isolation_window"] = isolation
    if activation is not None:
        info["activation"] = activation
    return info


def isolation_window(spectrum):
    target = spectrum.get("isolation_window_target")
    lower = spectrum.get("isolation_window_lower")
    upper = spectrum.get("isolation_window_upper")
    if target is None and lower is None and upper is None:
        return None
    return {"target": target, "lower": lower, "upper": upper}


def activation_params(spectrum):
    params = []
    activation_type = spectrum.get("activation_type")
    if activation_type:
        params.append(SHORT_ACTIVATION_TO_TERM.get(activation_type, activation_type))
    if spectrum.get("collision_energy") is not None:
        params.append({"collision energy": spectrum["collision_energy"]})
    return params or None


def load_text_overrides(conn):
    if not table_exists(conn, "spectrum_text_overrides"):
        return {}
    rows = conn.execute(
        """
        SELECT scan_number, field_name, value
        FROM spectrum_text_overrides
        ORDER BY scan_number, field_name
        """
    ).fetchall()
    result = {}
    for scan_number, field_name, value in rows:
        result.setdefault(int(scan_number), {})[field_name] = value
    return result


def load_extra_params(conn):
    if not table_exists(conn, "spectrum_extra_params"):
        return {}
    rows = conn.execute(
        """
        SELECT
            scan_number,
            scope,
            ordinal,
            accession,
            name,
            value,
            unit_accession,
            unit_name,
            cv_ref
        FROM spectrum_extra_params
        ORDER BY scan_number, scope, ordinal
        """
    ).fetchall()
    result = {}
    for row in rows:
        scan_number = int(row[0])
        entry = {
            "scan_number": scan_number,
            "scope": row[1],
            "ordinal": row[2],
            "accession": row[3],
            "name": row[4],
            "value": row[5],
            "unit_accession": row[6],
            "unit_name": row[7],
            "cv_ref": row[8],
        }
        result.setdefault(scan_number, {}).setdefault(entry["scope"], []).append(entry)
    return result


def params_for_scope(spectrum, scope):
    rows = (spectrum.get("extra_params") or {}).get(scope, [])
    return [param_row_to_psims(row) for row in rows]


def param_row_to_psims(row):
    param = {"name": row["name"]}
    if row.get("accession"):
        param["accession"] = row["accession"]
    if row.get("value") is not None:
        param["value"] = row["value"]
    if row.get("unit_accession"):
        param["unit_accession"] = row["unit_accession"]
    if row.get("unit_name"):
        param["unitName"] = row["unit_name"]
    return param


def v2_ms2_storage(conn):
    if not table_exists(conn, "ms2_spectra"):
        return False
    if schema_version(conn) != "2":
        return False
    return True


def restore_original_header_fragments(path, metadata, *, instrument_configuration_refs=None):
    try:
        from lxml import etree
    except ImportError:
        return

    parser = etree.XMLParser(remove_blank_text=False)
    tree = etree.parse(str(path), parser)
    root = tree.getroot()
    mzml_root = mzml_document_root(root)
    namespace = etree.QName(mzml_root.tag).namespace

    for tag_name, metadata_key in (
        ("cvList", "cv_list_xml"),
        ("fileDescription", "file_description_xml"),
        ("referenceableParamGroupList", "referenceable_param_groups_xml"),
        ("softwareList", "software_list_xml"),
        ("instrumentConfigurationList", "instrument_configuration_xml"),
        ("dataProcessingList", "data_processing_xml"),
    ):
        fragment = metadata.get(metadata_key)
        if fragment:
            replace_root_fragment(mzml_root, tag_name, fragment, namespace)

    run = find_child(mzml_root, "run", namespace)
    if run is not None:
        if metadata.get("run_id"):
            run.set("id", metadata["run_id"])
        if metadata.get("run_start_time"):
            run.set("startTimeStamp", metadata["run_start_time"])
        if metadata.get("instrument_config_ref"):
            run.set(
                "defaultInstrumentConfigurationRef",
                metadata["instrument_config_ref"],
            )
        spectrum_list = find_child(run, "spectrumList", namespace)
        if (
            spectrum_list is not None
            and metadata.get("spectrum_list_default_data_processing_ref")
        ):
            spectrum_list.set(
                "defaultDataProcessingRef",
                metadata["spectrum_list_default_data_processing_ref"],
            )
        if instrument_configuration_refs:
            restore_scan_instrument_configuration_refs(
                spectrum_list,
                namespace,
                instrument_configuration_refs,
            )

    tree.write(str(path), encoding="UTF-8", xml_declaration=True, pretty_print=True)


def replace_root_fragment(root, tag_name, fragment, namespace):
    new_element = parse_fragment(fragment, namespace)
    current = find_child(root, tag_name, namespace)
    if current is not None:
        root.replace(current, new_element)
        return
    run = find_child(root, "run", namespace)
    if run is not None:
        root.insert(root.index(run), new_element)
        return
    root.append(new_element)


def parse_fragment(fragment, namespace):
    if namespace:
        wrapped = f'<wrapper xmlns="{namespace}">{fragment}</wrapper>'
    else:
        wrapped = f"<wrapper>{fragment}</wrapper>"
    from lxml import etree

    wrapper = etree.fromstring(wrapped.encode("utf-8"))
    return wrapper[0]


def find_child(parent, tag_name, namespace):
    if namespace:
        return parent.find(f"{{{namespace}}}{tag_name}")
    return parent.find(tag_name)


def restore_scan_instrument_configuration_refs(
    spectrum_list,
    namespace,
    instrument_configuration_refs,
):
    if spectrum_list is None:
        return
    spectrum_tag = namespaced_tag("spectrum", namespace)
    scan_tag = namespaced_tag("scan", namespace)
    for spectrum in spectrum_list.iterfind(spectrum_tag):
        native_id = spectrum.get("id")
        if not native_id:
            continue
        instrument_config_ref = instrument_configuration_refs.get(native_id)
        if not instrument_config_ref:
            continue
        scan = spectrum.find(f".//{scan_tag}")
        if scan is not None:
            scan.set("instrumentConfigurationRef", instrument_config_ref)


def mzml_document_root(root):
    if root.tag.rsplit("}", 1)[-1] == "mzML":
        return root
    namespace = getattr(root, "nsmap", {}).get(None)
    child = find_child(root, "mzML", namespace)
    return child if child is not None else root


def namespaced_tag(tag_name, namespace):
    if namespace:
        return f"{{{namespace}}}{tag_name}"
    return tag_name
