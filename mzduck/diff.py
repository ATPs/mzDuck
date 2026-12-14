"""Semantic comparison for mzML and mzDuck containers."""

from __future__ import annotations

import math
import tempfile
from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal, InvalidOperation
from pathlib import Path

import numpy as np
from lxml import etree

from .errors import UsageError
from .file import MzDuckFile
from .import_v3 import (
    convert_mzml_to_mzduck_v3,
    normalize_mantissa_bits,
    round_float_mantissa,
    round_intensity_half_away_from_zero,
)


HEADER_KEYS = (
    "cv_list_xml",
    "file_description_xml",
    "source_file_list_xml",
    "referenceable_param_groups_xml",
    "software_list_xml",
    "instrument_configuration_xml",
    "data_processing_xml",
)
SPECTRUM_KEYS = (
    "spectrum_index",
    "source_index",
    "id",
    "scan_number",
    "ms_level",
    "rt",
    "rt_unit",
    "polarity",
    "representation",
    "data_processing_ref",
    "source_file_ref",
    "spot_id",
    "summary",
    "scans",
    "precursors",
    "arrays",
    "params",
)
CHROMATOGRAM_KEYS = (
    "chromatogram_index",
    "source_index",
    "id",
    "type",
    "polarity",
    "data_processing_ref",
    "arrays",
    "precursors",
    "products",
    "params",
)


@dataclass
class DiffIssue:
    severity: str
    code: str
    path: str
    message: str
    expected: object = None
    actual: object = None


class DiffReport:
    def __init__(self, left, right, *, max_issues=100):
        self.left = str(left)
        self.right = str(right)
        self.max_issues = int(max_issues)
        self.issues = []
        self.counts = Counter()

    def add(self, severity, code, path, message, expected=None, actual=None):
        self.counts[severity] += 1
        if len(self.issues) < self.max_issues:
            self.issues.append(DiffIssue(severity, code, path, message, json_value(expected), json_value(actual)))

    @property
    def equal(self):
        return self.counts["difference"] == 0

    def as_dict(self):
        return {
            "report_version": 1,
            "command": "diff",
            "left": self.left,
            "right": self.right,
            "equal": self.equal,
            "counts": {name: int(self.counts[name]) for name in ("difference", "info")},
            "issues": [asdict(issue) for issue in self.issues],
            "details_truncated": sum(self.counts.values()) > len(self.issues),
        }


def diff_paths(left, right, *, ppm=None, atol=None, rtol=None, max_issues=100):
    options = DiffOptions(ppm=ppm, atol=atol, rtol=rtol)
    report = DiffReport(left, right, max_issues=max_issues)
    with ComparableInput(left) as left_handle, ComparableInput(right) as right_handle:
        compare_repairs(left_handle, "left", report)
        compare_repairs(right_handle, "right", report)
        compare_headers(left_handle, right_handle, report)
        left_spectra = comparable_spectra(left_handle)
        right_spectra = comparable_spectra(right_handle)
        left_chromatograms = list(left_handle.iter_chromatograms())
        right_chromatograms = list(right_handle.iter_chromatograms())
        mz_precision = comparison_precision(left_handle, right_handle, "mz")
        intensity_precision = comparison_precision(left_handle, right_handle, "intensity")
        if mz_precision or intensity_precision:
            left_spectra = normalize_array_dtype_metadata(left_spectra, mz_precision, intensity_precision)
            right_spectra = normalize_array_dtype_metadata(right_spectra, mz_precision, intensity_precision)
            left_chromatograms = normalize_array_dtype_metadata(left_chromatograms, mz_precision, intensity_precision)
            right_chromatograms = normalize_array_dtype_metadata(right_chromatograms, mz_precision, intensity_precision)
        options = replace(
            options,
            intensity_rounding=(has_rounded_intensity(left_handle), has_rounded_intensity(right_handle)),
            mantissa_bits={
                role: (declared_mantissa_bits(left_handle, role), declared_mantissa_bits(right_handle, role))
                for role in ("mz", "intensity")
            },
        )
        compare_entities(
            left_spectra,
            right_spectra,
            SPECTRUM_KEYS,
            "spectra",
            report,
            options,
        )
        compare_entities(
            left_chromatograms,
            right_chromatograms,
            CHROMATOGRAM_KEYS,
            "chromatograms",
            report,
            options,
        )
    return report


class ComparableInput:
    def __init__(self, path):
        self.path = Path(path)
        self.temporary = None
        self.handle = None

    def __enter__(self):
        if not self.path.exists():
            raise FileNotFoundError(f"Input does not exist: {self.path}")
        if is_mzml(self.path):
            self.temporary = tempfile.TemporaryDirectory(prefix="mzduck-diff-")
            converted = Path(self.temporary.name) / "input.mzduck"
            convert_mzml_to_mzduck_v3(
                self.path,
                converted,
                compute_sha256=False,
                round_intensity=False,
                _preserve_array_precision=True,
            )
            self.handle = MzDuckFile.open(converted, read_only=True)
        else:
            self.handle = MzDuckFile.open(self.path, read_only=True)
        return self.handle

    def __exit__(self, exc_type, exc, tb):
        if self.handle is not None:
            self.handle.close()
        if self.temporary is not None:
            self.temporary.cleanup()


@dataclass(frozen=True)
class DiffOptions:
    ppm: float | None = None
    atol: float | None = None
    rtol: float | None = None
    intensity_rounding: tuple[bool, bool] = (False, False)
    mantissa_bits: dict[str, tuple[int | None, int | None]] = field(default_factory=dict)

    def __post_init__(self):
        for name in ("ppm", "atol", "rtol"):
            value = getattr(self, name)
            if value is not None and (not math.isfinite(float(value)) or float(value) < 0):
                raise UsageError(f"{name} must be a finite non-negative number")


def is_mzml(path):
    name = path.name.lower()
    return name.endswith(".mzml") or name.endswith(".mzml.gz")


def comparable_spectra(handle):
    spectra = list(handle.iter_spectra())
    if handle.metadata().get("profile") == "mgf-compact":
        for spectrum in spectra:
            spectrum["arrays"] = [
                {
                    "role": role,
                    "dtype": "f32" if spectrum[role].dtype == np.float32 else "f64",
                    "data": spectrum[role],
                }
                for role in ("mz", "intensity")
            ]
    return spectra


def has_rounded_intensity(handle):
    return handle.metadata().get("intensity_rounding") == "half_away_from_zero"


def declared_array_precision(handle, role):
    value = handle.metadata().get(f"{role}_array_precision")
    return {"float32": 32, "float64": 64}.get(value)


def declared_mantissa_bits(handle, role):
    value = handle.metadata().get(f"{role}_mantissa_bits")
    try:
        return normalize_mantissa_bits(value, role) if value != "full" else None
    except UsageError:
        return None


def normalize_array_pair(left, right, options):
    role = left.get("role")
    bits = options.mantissa_bits.get(role)
    if bits is None or left.get("dtype") not in {"f32", "f64"}:
        return left, right
    left_source, right_source = left["data"], right["data"]
    left = cast_array_data(left)
    right = cast_array_data(right)
    if left_source is None or right_source is None:
        return left, right
    if role == "intensity":
        left_rounded, right_rounded = options.intensity_rounding
        if left_rounded != right_rounded:
            if left_rounded:
                return left, reconcile_array_rounding(right, right_source, bits[1], left, bits[0], round_intensity=True)
            return reconcile_array_rounding(left, left_source, bits[0], right, bits[1], round_intensity=True), right
    if not any(bits):
        return left, right
    dtype = left["data"].dtype
    if dtype == np.float32:
        if left_source.dtype == np.float64 and right_source.dtype == np.float32:
            return reconcile_array_rounding(left, left_source, bits[0], right, bits[1]), right
        if right_source.dtype == np.float64 and left_source.dtype == np.float32:
            return left, reconcile_array_rounding(right, right_source, bits[1], left, bits[0])
    width = np.finfo(dtype).nmant
    left_bits, right_bits = (min(value or width, width) for value in bits)
    if left_bits == right_bits:
        return left, right
    if left_bits < right_bits:
        return left, reconcile_array_rounding(right, right_source, bits[1], left, left_bits)
    return reconcile_array_rounding(left, left_source, bits[0], right, right_bits), right


def reconcile_array_rounding(source, stored_values, source_bits, target, target_bits, *, round_intensity=False):
    """Apply the target policy to values compatible with the stored array."""
    observed = target["data"]
    floating = np.issubdtype(stored_values.dtype, np.floating)

    def target_rounding(values):
        if round_intensity and floating:
            values = round_intensity_half_away_from_zero(values)
        with np.errstate(over="ignore", under="ignore"):
            return round_float_mantissa(values.astype(observed.dtype, copy=False), target_bits)

    converted = target_rounding(stored_values)
    if (
        converted.shape != observed.shape
        or not floating or source_bits is None or source_bits >= np.finfo(stored_values.dtype).nmant
    ):
        return {**source, "data": converted}

    candidates = np.isfinite(stored_values) & np.isfinite(observed) & (converted != observed)
    if not candidates.any():
        return {**source, "data": converted}
    signed = stored_values[candidates]
    stored = np.abs(signed)
    wanted = np.abs(observed[candidates])
    mantissa, exponent = np.frexp(stored)
    significand = np.ldexp(mantissa, source_bits + 1)
    tiny = np.finfo(stored.dtype).tiny
    rounded = (stored >= tiny) & (significand == np.trunc(significand))
    # The lower midpoint belongs to this magnitude under half-away rounding.
    # The upper midpoint belongs to the next magnitude. At powers of two the
    # spacing below the stored value is half the spacing above it.
    half_step = np.ldexp(rounded.astype(stored.dtype), exponent - source_bits - 2)
    lower_step = np.where(mantissa == 0.5, half_step * 0.5, half_step)
    lower = stored - np.where(stored == tiny, 0.0, lower_step)
    upper = np.where(rounded, np.nextafter(stored + half_step, stored.dtype.type(0)), stored)
    first, last = target_rounding(lower), target_rounding(upper)
    valid = (
        ((wanted == 0) | (np.signbit(observed[candidates]) == np.signbit(signed)))
        & (first <= wanted) & (wanted <= last)
        & (round_float_mantissa(wanted, target_bits) == wanted)
    )
    if round_intensity:
        valid &= wanted == np.trunc(wanted)
    converted = converted.copy()
    converted[candidates] = np.where(valid, observed[candidates], converted[candidates])
    return {**source, "data": converted}


def comparison_precision(left, right, role):
    values = {declared_array_precision(left, role), declared_array_precision(right, role)} - {None}
    if 32 in values:
        return 32
    if 64 in values:
        return 64
    return None


def normalize_array_dtype_metadata(entities, mz_precision, intensity_precision):
    precisions = {"mz": mz_precision, "intensity": intensity_precision}
    converted = []
    for entity in entities:
        entity = dict(entity)
        arrays = []
        for array in entity.get("arrays", []):
            array = dict(array)
            precision = precisions.get(array.get("role"))
            if precision and array.get("dtype") in {"f32", "f64", "i32", "i64"}:
                array["dtype"] = "f32" if precision == 32 else "f64"
                if "source_dtype_accession" in array:
                    array["source_dtype_accession"] = "MS:1000521" if precision == 32 else "MS:1000523"
                    array["source_dtype_name"] = "32-bit float" if precision == 32 else "64-bit float"
            arrays.append(array)
        entity["arrays"] = arrays
        converted.append(entity)
    return converted


def cast_array_data(array):
    dtype = {"f32": np.float32, "f64": np.float64}.get(array.get("dtype"))
    if dtype is None or array["data"] is None:
        return array
    data = np.asarray(array["data"], dtype=dtype)
    return {**array, "data": data}


def compare_repairs(handle, side, report):
    count = int(handle.metadata().get("repair_count") or 0)
    if count:
        report.add("difference", "repair_present", side, f"{side} input contains {count} recorded repairs", 0, count)


def compare_headers(left, right, report):
    left_meta = left.metadata()
    right_meta = right.metadata()
    for key in ("run_id", "run_start_time"):
        compare_value(left_meta.get(key), right_meta.get(key), f"header.{key}", report, DiffOptions())
    for key in HEADER_KEYS:
        expected = canonical_xml(left_meta.get(key))
        actual = canonical_xml(right_meta.get(key))
        if expected != actual:
            report.add("difference", "header", f"header.{key}", "header XML differs")


def canonical_xml(value):
    if not value:
        return None
    try:
        element = etree.fromstring(value.encode("utf-8"))
    except (etree.XMLSyntaxError, UnicodeError):
        return value
    return etree.tostring(element, method="c14n", with_comments=False)


def compare_entities(left, right, keys, path, report, options):
    if len(left) != len(right):
        report.add("difference", "entity_count", path, f"{path} count differs", len(left), len(right))
    for index, (expected, actual) in enumerate(zip(left, right)):
        expected = {key: expected.get(key) for key in keys}
        actual = {key: actual.get(key) for key in keys}
        compare_value(expected, actual, f"{path}[{index}]", report, options)


def compare_value(expected, actual, path, report, options):
    if isinstance(expected, np.ndarray) or isinstance(actual, np.ndarray):
        compare_array_data(expected, actual, path, report, options)
        return
    if isinstance(expected, dict) and isinstance(actual, dict):
        for key in sorted(set(expected) | set(actual)):
            if key not in expected or key not in actual:
                report.add("difference", "missing_field", f"{path}.{key}", "field is present on only one side", key in expected, key in actual)
            else:
                compare_value(expected[key], actual[key], f"{path}.{key}", report, options)
        return
    if isinstance(expected, list) and isinstance(actual, list):
        terminal = path.rsplit(".", 1)[-1]
        if terminal == "params":
            compare_unordered(expected, actual, path, report, options, "parameter_order", parameter_signature)
        elif terminal == "arrays":
            compare_unordered(expected, actual, path, report, options, "array_order", array_signature)
        else:
            if len(expected) != len(actual):
                report.add("difference", "list_length", path, "list length differs", len(expected), len(actual))
            for index, (left_item, right_item) in enumerate(zip(expected, actual)):
                compare_value(left_item, right_item, f"{path}[{index}]", report, options)
        return
    if numbers_equal(expected, actual, options):
        return
    if expected != actual:
        report.add("difference", "value", path, "value differs", expected, actual)


def compare_unordered(expected, actual, path, report, options, order_code, signature):
    expected_order = [signature(item) for item in expected]
    actual_order = [signature(item) for item in actual]
    counts = Counter(expected_order)
    if counts != Counter(actual_order):
        report.add("difference", "content", path, "unordered content differs", expected_order, actual_order)
        return
    if expected_order != actual_order:
        report.add("info", order_code, path, "content is equal but order differs")

    def sort_key(item):
        if order_code != "array_order":
            return repr(stable_value(item))
        key = signature(item)
        if counts[key] == 1:
            return (repr(key),)
        fields = {name: value for name, value in item.items() if name != "data"}
        data = item["data"]
        if isinstance(data, np.ndarray):
            # Numeric ordering survives rounding across a decimal digit boundary.
            values = tuple((True, 0.0) if math.isnan(value) else (False, value) for value in data.tolist())
            return repr(key), repr(stable_value(fields)), 0, values
        return repr(key), repr(stable_value(fields)), 1, repr(data)

    expected_by_key = sorted(expected, key=sort_key)
    actual_by_key = sorted(actual, key=sort_key)
    for index, (left_item, right_item) in enumerate(zip(expected_by_key, actual_by_key)):
        if order_code == "parameter_order":
            left_item = normalized_parameter(left_item)
            right_item = normalized_parameter(right_item)
        elif order_code == "array_order":
            left_item, right_item = normalize_array_pair(left_item, right_item, options)
        compare_value(without_ordinal(left_item), without_ordinal(right_item), f"{path}[{index}]", report, options)


def parameter_signature(value):
    return stable_value(normalized_parameter(without_ordinal(value)))


def normalized_parameter(value):
    if not isinstance(value, dict):
        return value
    value = dict(value)
    if value.get("cv_ref") == "PSI-MS":
        value["cv_ref"] = "MS"
    if "value" in value:
        value["value"] = normalize_parameter_number(value["value"])
        value.pop("value_type", None)
    return value


def array_signature(value):
    if not isinstance(value, dict):
        return stable_value(value)
    return stable_value({key: value.get(key) for key in ("role", "accession", "name", "nonstandard_name", "dtype")})


def without_ordinal(value):
    if isinstance(value, dict):
        return {key: item for key, item in value.items() if key != "ordinal"}
    return value


def normalize_parameter_number(value):
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float, np.integer, np.floating, str)):
        try:
            return str(Decimal(str(value)).normalize())
        except InvalidOperation:
            return str(value) if isinstance(value, str) else value
    return value


def stable_value(value):
    if isinstance(value, dict):
        return tuple((key, stable_value(item)) for key, item in sorted(value.items()) if key != "ordinal")
    if isinstance(value, (list, tuple)):
        return tuple(stable_value(item) for item in value)
    if isinstance(value, np.ndarray):
        return (str(value.dtype), tuple(value.tolist()))
    if isinstance(value, bytes):
        return ("bytes", value.hex())
    return normalize_parameter_number(value)


def compare_array_data(expected, actual, path, report, options):
    expected = np.asarray(expected)
    actual = np.asarray(actual)
    if expected.dtype != actual.dtype:
        report.add("difference", "array_dtype", path, "array dtype differs", str(expected.dtype), str(actual.dtype))
        return
    if expected.shape != actual.shape:
        report.add("difference", "array_shape", path, "array shape differs", list(expected.shape), list(actual.shape))
        return
    if np.issubdtype(expected.dtype, np.floating) and any(value is not None for value in (options.ppm, options.atol, options.rtol)):
        atol = float(options.atol or 0.0)
        rtol = float(options.rtol or 0.0) + float(options.ppm or 0.0) * 1e-6
        equal = np.isclose(expected, actual, atol=atol, rtol=rtol, equal_nan=True)
    else:
        equal = expected == actual
        if np.issubdtype(expected.dtype, np.floating):
            equal = equal | (np.isnan(expected) & np.isnan(actual))
    if not bool(np.all(equal)):
        mismatch = int(np.flatnonzero(~equal)[0])
        report.add("difference", "array_value", f"{path}[{mismatch}]", "array value differs", expected.flat[mismatch], actual.flat[mismatch])


def numbers_equal(expected, actual, options):
    if isinstance(expected, bool) or isinstance(actual, bool):
        return False
    if not isinstance(expected, (int, float, np.integer, np.floating)) or not isinstance(actual, (int, float, np.integer, np.floating)):
        return False
    if expected == actual or (isinstance(expected, (float, np.floating)) and isinstance(actual, (float, np.floating)) and math.isnan(float(expected)) and math.isnan(float(actual))):
        return True
    if isinstance(expected, (int, np.integer)) or isinstance(actual, (int, np.integer)):
        return False
    if not any(value is not None for value in (options.ppm, options.atol, options.rtol)):
        return False
    tolerance = float(options.atol or 0.0) + (float(options.rtol or 0.0) + float(options.ppm or 0.0) * 1e-6) * abs(float(expected))
    return abs(float(expected) - float(actual)) <= tolerance


def json_value(value):
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, tuple):
        return [json_value(item) for item in value]
    if isinstance(value, list):
        return [json_value(item) for item in value]
    if isinstance(value, dict):
        return {key: json_value(item) for key, item in value.items()}
    return value


def format_diff_text(report):
    data = report.as_dict()
    lines = [
        f"{data['left']} <> {data['right']}: {'equal' if data['equal'] else 'different'}",
        "issues: " + ", ".join(f"{key}={value}" for key, value in data["counts"].items()),
    ]
    for issue in data["issues"]:
        lines.append(f"{issue['severity']}: {issue['code']} at {issue['path']}: {issue['message']}")
    if data["details_truncated"]:
        lines.append("issue details truncated")
    return "\n".join(lines)
