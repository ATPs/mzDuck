"""Streaming mzML to mzDuck schema-v4 conversion."""

from __future__ import annotations

import base64
import json
import operator
import os
import re
import sys
import uuid
import zlib
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from lxml import etree
from pyteomics.auxiliary import utils as pyteomics_utils

from . import __version__, numpress
from .errors import UsageError
from .metadata import (
    extract_header_metadata,
    open_mzml_binary,
    parse_scan_number,
    provenance_metadata,
    source_compression_for_path,
)
from .reconstruction import infer_scan_template
from .schema import quote_identifier
from .schema_v4 import (
    SCHEMA_VERSION,
    create_full_mgf_view,
    create_relations,
    owner_kind,
    relation_schema_sha256,
    relation_spec,
)
from .reconstruction import FilterStringDetector

SPECTRUM = owner_kind("spectrum")
CHROMATOGRAM = owner_kind("chromatogram")

ARRAY_TYPES = {
    "MS:1000514": "mz",
    "MS:1000515": "intensity",
    "MS:1000595": "time",
}
DTYPES = {
    "MS:1000521": ("f32", np.dtype("<f4")),
    "MS:1000523": ("f64", np.dtype("<f8")),
    "MS:1000519": ("i32", np.dtype("<i4")),
    "MS:1000522": ("i64", np.dtype("<i8")),
    "MS:1001479": ("ascii", None),
}
FLOAT_DTYPE_CODES = {32: ("f32", np.dtype("<f4")), 64: ("f64", np.dtype("<f8"))}
# Default explicit-mantissa bits kept for stored m/z and intensity arrays
# (relative error at most 2**-21 = 4.8e-7 and 2**-14 = 6.1e-5).
DEFAULT_MZ_MANTISSA_BITS = 20
DEFAULT_INTENSITY_MANTISSA_BITS = 13
COMPRESSIONS = {
    "MS:1000576": "no compression",
    "MS:1000574": "zlib compression",
    "MS:1002312": "MS-Numpress linear prediction compression",
    "MS:1002313": "MS-Numpress positive integer compression",
    "MS:1002314": "MS-Numpress short logged float compression",
    "MS:1002746": "MS-Numpress linear prediction compression followed by zlib compression",
    "MS:1002747": "MS-Numpress positive integer compression followed by zlib compression",
    "MS:1002748": "MS-Numpress short logged float compression followed by zlib compression",
}
TIME_UNITS = {
    "UO:0000010": 1.0,
    "UO:0000031": 60.0,
    "UO:0000028": 0.001,
    "second": 1.0,
    "minute": 60.0,
    "millisecond": 0.001,
}
INJECTION_UNITS = {
    "UO:0000010": 1000.0,
    "UO:0000031": 60000.0,
    "UO:0000028": 1.0,
    "second": 1000.0,
    "minute": 60000.0,
    "millisecond": 1.0,
}

PROMOTED_SPECTRUM_PARAMS = {
    "MS:1000511", "MS:1000130", "MS:1000129", "MS:1000127", "MS:1000128",
    "MS:1000504", "MS:1000505", "MS:1000285", "MS:1000528", "MS:1000527",
}
PROMOTED_SCAN_PARAMS = {"MS:1000016", "MS:1000512", "MS:1000927", "MS:1000616"}
PROMOTED_WINDOW_PARAMS = {"MS:1000501", "MS:1000500"}
PROMOTED_ISOLATION_PARAMS = {"MS:1000827", "MS:1000828", "MS:1000829"}
PROMOTED_ION_PARAMS = {"MS:1000744", "MS:1000041", "MS:1000042"}
PROMOTED_ACTIVATION_PARAMS = {"MS:1000045"}
PROMOTED_ARRAY_PARAMS = set(ARRAY_TYPES) | set(DTYPES) | set(COMPRESSIONS)


class StrictImportError(ValueError):
    """Raised when strict import sees the first error issue."""


@dataclass
class ConversionResult:
    path: Path
    unresolved_errors: int
    warnings: int
    repairs: int


_LOCAL_NAMES: dict[str, str] = {}


def local_name(element) -> str:
    """Return an element's local tag name without building an lxml QName."""
    tag = element.tag
    try:
        return _LOCAL_NAMES[tag]
    except KeyError:
        pass
    except TypeError:
        # Comments and processing instructions expose a factory function as tag.
        return ""
    if not isinstance(tag, str):
        return ""
    name = tag.rpartition("}")[2]
    if len(_LOCAL_NAMES) < 4096:
        _LOCAL_NAMES[tag] = name
    return name


def children(element, name):
    if element is None:
        return []
    return [child for child in element if local_name(child) == name]


def child(element, name):
    values = children(element, name)
    return values[0] if values else None


def as_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def as_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


CHARGE_MIN = -(2**7)
CHARGE_MAX = 2**7 - 1


def normalized_charge(value, *, state, context, entity_index, source_index, path):
    """Fit a scalar charge into the physical signed-TINYINT domain."""
    charge = as_int(value)
    if charge is None or CHARGE_MIN <= charge <= CHARGE_MAX:
        return charge
    message = (
        f"charge state {charge} is outside the signed TINYINT range "
        f"({CHARGE_MIN}..{CHARGE_MAX}); stored as 0"
    )
    print(f"mzduck warning: {message}", file=sys.stderr, flush=True)
    state.issues.add(
        "warning",
        "charge_state_out_of_range",
        message,
        context=context,
        entity_index=entity_index,
        source_index=source_index,
        path=path,
        original=charge,
        repaired=0,
        repair_rule="replace_out_of_range_tinyint_charge_with_zero",
        resolved=True,
    )
    return 0


def normalize_array_precision(value, label):
    """Return a supported floating-point array precision."""
    try:
        precision = int(value)
    except (TypeError, ValueError) as exc:
        raise UsageError(f"{label} precision must be 32 or 64, got {value!r}") from exc
    if precision not in FLOAT_DTYPE_CODES:
        raise UsageError(f"{label} precision must be 32 or 64, got {value!r}")
    return precision


def precision_name(precision):
    if precision is None:
        return "source"
    return f"float{normalize_array_precision(precision, 'array')}"


_PARAM_KINDS = {"cvParam": "cv", "userParam": "user"}


def direct_params(element):
    if element is None:
        return []
    result = []
    for item in element:
        kind = _PARAM_KINDS.get(local_name(item))
        if kind is None:
            continue
        get = item.get
        result.append(
            {
                "param_kind": kind,
                "accession": get("accession"),
                "name": get("name") or "",
                "cv_ref": get("cvRef"),
                "value": get("value"),
                "value_xsd_type": get("type"),
                "unit_accession": get("unitAccession"),
                "unit_name": get("unitName"),
                "unit_cv_ref": get("unitCvRef"),
            }
        )
    return result


def param_by_accession(params, accession):
    return next((param for param in params if param["accession"] == accession), None)


def param_by_name(params, name):
    return next((param for param in params if param["name"] == name), None)


def param_numeric(param):
    return as_float(param.get("value")) if param else None


_INT_TEXT = re.compile(r"[+-]?\d+")
_FLOAT_TEXT = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


def typed_param_value(value, xsd_type=None):
    if value in {None, ""}:
        return "null", None
    text = str(value)
    xtype = (xsd_type or "").lower()
    if xtype.endswith("boolean") or text.lower() in {"true", "false"}:
        return "bool", text.lower() == "true"
    if any(token in xtype for token in ("int", "long", "short", "byte")) or _INT_TEXT.fullmatch(text):
        try:
            return "int", int(text)
        except ValueError:
            pass
    if any(token in xtype for token in ("float", "double", "decimal")) or _FLOAT_TEXT.fullmatch(text):
        try:
            return "float", float(text)
        except ValueError:
            pass
    return "string", text


class IssueCollector:
    def __init__(self, mode):
        if mode not in {"warn", "strict", "repair"}:
            raise UsageError("issue_mode must be one of {'warn', 'strict', 'repair'}")
        self.mode = mode
        self.rows = []

    def add(
        self,
        severity,
        code,
        message,
        *,
        context=None,
        entity_index=None,
        source_index=None,
        path=None,
        original=None,
        repaired=None,
        repair_rule=None,
        resolved=False,
    ):
        row = {
            "issue_index": len(self.rows),
            "severity": severity,
            "code": code,
            "context": context,
            "entity_index": entity_index,
            "source_index": source_index,
            "path": path,
            "message": message,
            "original_value_json": json_value(original),
            "repaired_value_json": json_value(repaired),
            "repair_rule": repair_rule,
            "resolved": bool(resolved),
        }
        self.rows.append(row)
        if severity == "error" and not resolved and self.mode == "strict":
            raise StrictImportError(f"{code}: {message}")

    @property
    def unresolved_errors(self):
        return sum(row["severity"] == "error" and not row["resolved"] for row in self.rows)

    @property
    def warnings(self):
        return sum(row["severity"] == "warning" for row in self.rows)

    @property
    def repairs(self):
        return sum(bool(row["resolved"] and row["repair_rule"]) for row in self.rows)


def json_value(value):
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


class ParamCollector:
    """Assign parameter ordinals and stream rows to the entity_params writer.

    Without a sink (the MGF-compact profile has no entity_params relation) the
    rows are discarded, exactly as before, but without holding them in RAM.
    """

    def __init__(self, sink=None):
        self.sink = sink
        self.counts = defaultdict(int)

    def add_many(self, context, entity_index, scope, params, *, parent=None, owner=None, skip=()):
        if not params:
            return
        sink = self.sink
        counts = self.counts
        key = (context, entity_index, scope, parent, owner)
        for param in params:
            if skip and param["accession"] in skip:
                continue
            ordinal = counts[key]
            counts[key] = ordinal + 1
            if sink is None:
                continue
            value_type, value = typed_param_value(param["value"], param["value_xsd_type"])
            sink.append_values(
                (
                    context,
                    entity_index,
                    scope,
                    parent,
                    owner,
                    ordinal,
                    param["param_kind"],
                    param["accession"],
                    param["name"] or "",
                    param["cv_ref"],
                    value_type,
                    value if value_type == "bool" else None,
                    value if value_type == "int" else None,
                    value if value_type == "float" else None,
                    value if value_type == "string" else None,
                    param["value_xsd_type"],
                    param["unit_accession"],
                    param["unit_name"],
                    param["unit_cv_ref"],
                )
            )


ARROW_TYPES = {
    "VARCHAR": pa.string(), "UBIGINT": pa.uint64(), "UINTEGER": pa.uint32(),
    "UTINYINT": pa.uint8(), "TINYINT": pa.int8(), "BIGINT": pa.int64(),
    "INTEGER": pa.int32(), "DOUBLE": pa.float64(), "FLOAT": pa.float32(),
    "BOOLEAN": pa.bool_(), "BLOB": pa.binary(), "FLOAT[]": pa.list_(pa.float32()),
    "DOUBLE[]": pa.list_(pa.float64()), "INTEGER[]": pa.list_(pa.int32()),
    "BIGINT[]": pa.list_(pa.int64()),
}
_LIST_NUMPY_DTYPES = {
    "FLOAT[]": np.dtype("<f4"), "DOUBLE[]": np.dtype("<f8"),
    "INTEGER[]": np.dtype("<i4"), "BIGINT[]": np.dtype("<i8"),
}
_INT32_MAX = 2**31 - 1


def _list_array(values, field, numpy_dtype):
    """Build a list array from NumPy chunks without per-element Python work."""
    lengths = np.zeros(len(values), dtype=np.int64)
    valid = np.ones(len(values), dtype=bool)
    chunks = []
    for position, value in enumerate(values):
        if value is None:
            valid[position] = False
            continue
        chunk = value if isinstance(value, np.ndarray) and value.dtype == numpy_dtype else np.asarray(value, dtype=numpy_dtype)
        if chunk.ndim != 1:
            return pa.array(values, type=field.type)
        chunks.append(chunk)
        lengths[position] = chunk.shape[0]
    offsets = np.zeros(len(values) + 1, dtype=np.int64)
    np.cumsum(lengths, out=offsets[1:])
    if offsets[-1] > _INT32_MAX:
        return pa.array(values, type=field.type)
    flat = np.concatenate(chunks) if chunks else np.empty(0, dtype=numpy_dtype)
    mask = None if valid.all() else pa.array(~valid)
    return pa.ListArray.from_arrays(
        pa.array(offsets.astype(np.int32)), pa.array(flat, type=field.type.value_type), type=field.type, mask=mask
    )


# Scalar relations are kept in memory and inserted once at the end of import:
# finalization rewrites some of their columns, and a single bulk insert packs
# them into fewer DuckDB blocks than many incremental batch appends do. The
# large array relations stream to DuckDB batch by batch.
STREAMED_RELATIONS = frozenset({"spectrum_data", "chromatogram_data", "auxiliary_arrays"})


class RelationWriter:
    """Columnar Arrow batch writer for one physical relation.

    With ``defer=True`` batches are kept in memory as Arrow tables and written
    by :meth:`commit`; finalization can then rewrite columns before the first
    insert, which avoids post-insert ``UPDATE`` statements and the dead DuckDB
    blocks they leave behind.
    """

    def __init__(self, conn, name, batch_size=5000, *, defer=False):
        self.conn = conn
        self.name = name
        spec = relation_spec(name)["columns"]
        self.columns = [column for column, _, _ in spec]
        self.batch_size = batch_size
        self.schema = pa.schema(
            [pa.field(column, ARROW_TYPES[sql_type], nullable=nullable) for column, sql_type, nullable in spec]
        )
        self._list_dtypes = [_LIST_NUMPY_DTYPES.get(sql_type) for _, sql_type, _ in spec]
        self._buffers = [[] for _ in self.columns]
        self._pending = 0
        self.total_rows = 0
        self.deferred = [] if defer else None

    def append(self, row):
        get = row.get
        for column, buffer in zip(self.columns, self._buffers):
            buffer.append(get(column))
        self._appended()

    def append_values(self, values):
        """Append one row given as a tuple in relation column order."""
        for value, buffer in zip(values, self._buffers, strict=True):
            buffer.append(value)
        self._appended()

    def _appended(self):
        self._pending += 1
        self.total_rows += 1
        if self._pending >= self.batch_size:
            self.flush()

    def _build_table(self):
        arrays = []
        for field, numpy_dtype, buffer in zip(self.schema, self._list_dtypes, self._buffers):
            if numpy_dtype is not None:
                arrays.append(_list_array(buffer, field, numpy_dtype))
            else:
                arrays.append(pa.array(buffer, type=field.type))
        return pa.Table.from_arrays(arrays, schema=self.schema)

    def flush(self):
        if not self._pending:
            return
        table = self._build_table()
        self._buffers = [[] for _ in self.columns]
        self._pending = 0
        if self.deferred is not None:
            self.deferred.append(table)
        else:
            self._insert(table)

    def _insert(self, table):
        view = f"_mzduck_v3_{self.name}_batch"
        self.conn.register(view, table)
        try:
            self.conn.execute(f'INSERT INTO "{self.name}" SELECT * FROM "{view}"')
        finally:
            self.conn.unregister(view)

    def deferred_table(self):
        """Return all deferred rows as one Arrow table (flushes pending rows)."""
        self.flush()
        if self.deferred is None:
            raise RuntimeError(f"relation {self.name} is not deferred")
        table = pa.concat_tables(self.deferred) if self.deferred else self.schema.empty_table()
        self.deferred = [table]
        return table

    def replace_column(self, column, values):
        """Replace one column of the deferred table before it is committed."""
        table = self.deferred_table()
        position = self.columns.index(column)
        field = self.schema.field(position)
        array = values if isinstance(values, (pa.Array, pa.ChunkedArray)) else pa.array(values, type=field.type)
        self.deferred = [table.set_column(position, field, array)]

    def commit(self):
        """Insert deferred rows once; later appends write through directly."""
        if self.deferred is None:
            self.flush()
            return
        table = self.deferred_table()
        self.deferred = None
        if table.num_rows:
            self._insert(table)


class ArrayDefinitions:
    def __init__(self, writer):
        self.writer = writer
        self.ids = {}

    def intern(self, definition):
        key = tuple(sorted(definition.items()))
        definition_id = self.ids.get(key)
        if definition_id is not None:
            return definition_id
        definition_id = len(self.ids)
        self.ids[key] = definition_id
        self.writer.append({"definition_id": definition_id, **definition})
        return definition_id


def convert_mzml_to_mzduck_v3(
    mzml_path,
    output_path,
    *,
    overwrite=False,
    batch_size=5000,
    duckdb_compression="auto",
    duckdb_compression_level=None,
    compute_sha256=True,
    indexes=(),
    issue_mode="warn",
    ms2_mgf_only=False,
    no_ms1=False,
    ms2_only=False,
    ms1_only=False,
    start_scan=None,
    end_scan=None,
    start_index=None,
    end_index=None,
    no_chromatograms=False,
    chromatograms_only=False,
    round_intensity=True,
    mz_precision=32,
    intensity_precision=32,
    mz_mantissa_bits=DEFAULT_MZ_MANTISSA_BITS,
    intensity_mantissa_bits=DEFAULT_INTENSITY_MANTISSA_BITS,
    _preserve_array_precision=False,
    mgf_title_source=None,
    _temporary_output=False,
) -> ConversionResult:
    """Convert one mzML run to a schema-v4 DuckDB container.

    ``_temporary_output`` is for internal callers (Parquet and MGF-Parquet
    export) that read the database once and delete it; it skips the final
    storage-compaction copy.
    """
    source = Path(mzml_path)
    output = Path(output_path)
    validate_paths(source, output, overwrite)
    if batch_size < 1:
        raise UsageError("batch_size must be >= 1")
    options = resolve_options(
        ms2_mgf_only=ms2_mgf_only, no_ms1=no_ms1, ms2_only=ms2_only,
        ms1_only=ms1_only, start_scan=start_scan, end_scan=end_scan,
        start_index=start_index, end_index=end_index,
        no_chromatograms=no_chromatograms, chromatograms_only=chromatograms_only,
        round_intensity=bool(round_intensity),
        mz_precision=None if _preserve_array_precision else normalize_array_precision(mz_precision, "m/z"),
        intensity_precision=None if _preserve_array_precision else normalize_array_precision(intensity_precision, "intensity"),
        mz_mantissa_bits=None if _preserve_array_precision else normalize_mantissa_bits(mz_mantissa_bits, "m/z"),
        intensity_mantissa_bits=None if _preserve_array_precision else normalize_mantissa_bits(intensity_mantissa_bits, "intensity"),
    )
    staging = output.with_name(f".{output.name}.v3-staging.{uuid.uuid4().hex}.duckdb")
    compact = output.with_name(f".{output.name}.v3-compact.{uuid.uuid4().hex}.duckdb")
    issues = IssueCollector(issue_mode)
    conn = duckdb.connect(str(staging), config=duckdb_storage_config())
    try:
        apply_duckdb_compression(conn, duckdb_compression, duckdb_compression_level)
        conn.execute(f"SET checkpoint_threshold = '{IMPORT_CHECKPOINT_THRESHOLD}'")
        if ms2_mgf_only:
            relation_names = ["run_metadata", "mgf", "import_issues"]
        else:
            relation_names = [name for name in relation_spec_names() if name != "mgf"]
        create_relations(conn, relation_names)
        # Relations that finalization rewrites stay in memory until their final
        # values are known, so the full profile never issues post-insert UPDATEs.
        writers = {
            name: RelationWriter(
                conn, name, batch_size=batch_size,
                defer=not ms2_mgf_only and name not in STREAMED_RELATIONS,
            )
            for name in relation_names
            if name != "run_metadata"
        }
        params = ParamCollector(writers.get("entity_params"))
        definitions = ArrayDefinitions(writers["array_definitions"]) if "array_definitions" in writers else None
        metadata = build_initial_metadata(
            source,
            output,
            compute_sha256,
            options,
            duckdb_compression,
            mgf_title_source=mgf_title_source,
        )
        insert_metadata(conn, metadata)

        state = ImportState(
            writers=writers, params=params, definitions=definitions, issues=issues,
            options=options, compact=ms2_mgf_only,
        )
        parse_mzml_entities(source, state)
        if state.included_spectra == 0 and state.included_chromatograms == 0:
            raise ValueError("No spectra or chromatograms matched the requested import options")

        for writer in writers.values():
            if writer.name != "import_issues":
                writer.flush()

        if not ms2_mgf_only:
            finalize_text_reconstruction(conn, state, metadata)
            resolve_precursor_references(conn, state)
            # The filter-string rule reads spectra, precursors, scan windows and
            # activation params from DuckDB; only scans stay deferred because
            # the rule may still clear their filter_string_override column.
            for name, writer in writers.items():
                if name not in {"scans", "import_issues"}:
                    writer.commit()
            finalize_filter_string_reconstruction(conn, metadata, writers["scans"])
            writers["scans"].commit()
            if state.included_spectra:
                create_full_mgf_view(conn)
        for row in issues.rows:
            writers["import_issues"].append(row)
        for writer in writers.values():
            writer.commit()
        create_requested_indexes(
            conn,
            indexes,
            compact=ms2_mgf_only,
            spectrum_ids=state.spectrum_ids,
        )
        finalize_metadata(conn, state, issues, metadata, profile="mgf-compact" if ms2_mgf_only else "full")
        record_storage_codecs(conn)
        conn.close()
        conn = None
        finish_database_output(
            staging, compact, output, duckdb_compression, duckdb_compression_level,
            always_copy=ms2_mgf_only and not _temporary_output,
            try_small_blocks=not _temporary_output,
        )
        return ConversionResult(output, issues.unresolved_errors, issues.warnings, issues.repairs)
    except Exception:
        if conn is not None:
            conn.close()
        for path in (staging, Path(str(staging) + ".wal"), compact, Path(str(compact) + ".wal")):
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        raise


# Pin the on-disk format explicitly instead of following the DuckDB default:
# DuckDB 2.x defaults new files to the newest format, which 1.x cannot read.
# v1.2.0 storage is readable by DuckDB >= 1.2 and allows non-default block sizes.
DUCKDB_STORAGE_VERSION = "v1.2.0"
# Small outputs are dominated by per-column 256 KiB blocks; 16 KiB blocks shrink
# them by ~70%, but inflate large files, so they are only tried below this size
# and kept only when the result is actually smaller.
SMALL_BLOCK_SIZE = 16384
SMALL_BLOCK_TRIAL_MAX_BYTES = 64 * 1024 * 1024
# Fewer automatic checkpoints during import pack streamed arrays more tightly.
IMPORT_CHECKPOINT_THRESHOLD = "256MB"


def duckdb_storage_config(block_size=None):
    config = {"storage_compatibility_version": DUCKDB_STORAGE_VERSION}
    if block_size is not None:
        config["default_block_size"] = str(int(block_size))
    return config


def finish_database_output(staging, candidate, output, compression, compression_level, *, always_copy, try_small_blocks):
    """Move the staging database to ``output``, compacting it when worthwhile.

    ``always_copy`` rewrites the database with ``COPY FROM DATABASE`` (the
    MGF-compact profile). ``try_small_blocks`` additionally rewrites small
    outputs with 16 KiB blocks and keeps whichever file is smaller.
    """
    staging_size = staging.stat().st_size
    if try_small_blocks and staging_size <= SMALL_BLOCK_TRIAL_MAX_BYTES:
        copy_database_fresh(staging, candidate, compression, compression_level, block_size=SMALL_BLOCK_SIZE)
        if candidate.stat().st_size < staging_size:
            os.replace(candidate, output)
            staging.unlink(missing_ok=True)
            return
        candidate.unlink(missing_ok=True)
    if always_copy:
        copy_database_fresh(staging, candidate, compression, compression_level)
        os.replace(candidate, output)
        staging.unlink(missing_ok=True)
        return
    os.replace(staging, output)


def copy_database_fresh(source, destination, compression, compression_level, *, block_size=None):
    conn = duckdb.connect(str(destination), config=duckdb_storage_config(block_size))
    try:
        apply_duckdb_compression(conn, compression, compression_level)
        escaped = str(source).replace("'", "''")
        conn.execute(f"ATTACH '{escaped}' AS source_db (READ_ONLY)")
        destination_name = conn.execute("PRAGMA database_list").fetchone()[1]
        conn.execute(f"COPY FROM DATABASE source_db TO {quote_identifier(destination_name)}")
        conn.execute("DETACH source_db")
        record_storage_codecs(conn)
    finally:
        conn.close()


def record_storage_codecs(conn):
    conn.execute("CHECKPOINT")
    actual = json.dumps(storage_codecs(conn), sort_keys=True, separators=(",", ":"))
    previous = conn.execute(
        "SELECT value FROM run_metadata WHERE key='duckdb_storage_codecs'"
    ).fetchone()[0]
    if actual != previous:
        set_metadata(conn, "duckdb_storage_codecs", actual)
        conn.execute("CHECKPOINT")


def storage_codecs(conn):
    result = {}
    tables = conn.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main' AND table_type='BASE TABLE' ORDER BY table_name"
    ).fetchall()
    for (table,) in tables:
        escaped = table.replace("'", "''")
        rows = conn.execute(
            f"SELECT column_name, list_sort(list(DISTINCT compression)) FROM pragma_storage_info('{escaped}') GROUP BY column_name ORDER BY column_name"
        ).fetchall()
        result[table] = {column: codecs for column, codecs in rows}
    return result


def relation_spec_names():
    from .schema_v3 import _cached_schema_spec
    return list(_cached_schema_spec()["relations"])


def validate_paths(source, output, overwrite):
    if not source.is_file():
        raise FileNotFoundError(f"Input mzML does not exist: {source}")
    if not (str(source).lower().endswith(".mzml") or str(source).lower().endswith(".mzml.gz")):
        raise UsageError(f"Unsupported input format: {source}")
    if not output.parent.exists():
        raise FileNotFoundError(f"Output directory does not exist: {output.parent}")
    if output.exists() and not overwrite:
        raise FileExistsError(f"Output already exists: {output}")


def resolve_options(**values):
    primary = [values["ms2_mgf_only"], values["ms2_only"], values["ms1_only"], values["chromatograms_only"]]
    if sum(bool(value) for value in primary) > 1:
        raise UsageError("only one primary import mode may be selected")
    if (values["no_ms1"] or values["no_chromatograms"]) and any(primary):
        raise UsageError("--no-ms1/--no-chromatograms are only valid in default mode")
    if values["chromatograms_only"] and any(values[name] is not None for name in ("start_scan", "end_scan", "start_index", "end_index")):
        raise UsageError("spectrum range filters are invalid with chromatograms-only")
    for low, high, label in (
        (values["start_scan"], values["end_scan"], "scan"),
        (values["start_index"], values["end_index"], "index"),
    ):
        if low is not None and high is not None and low > high:
            raise UsageError(f"start-{label} must be <= end-{label}")
    return values


def build_initial_metadata(source, output, compute_sha256, options, compression, *, mgf_title_source=None):
    metadata = provenance_metadata(
        source, creator="mzduck convert", mzduck_version=__version__, compute_sha256=compute_sha256
    )
    metadata.update(extract_header_metadata(source))
    metadata.update(
        {
            "schema_version": SCHEMA_VERSION,
            "container_format": "duckdb",
            "duckdb_compression": compression,
            "duckdb_storage_codecs": "{}",
            "rt_unit": "second",
            "ion_injection_time_unit": "millisecond",
            "intensity_rounding": "half_away_from_zero" if options["round_intensity"] else "none",
            "mz_array_precision": precision_name(options["mz_precision"]),
            "intensity_array_precision": precision_name(options["intensity_precision"]),
            "mz_mantissa_bits": mantissa_bits_name(options["mz_mantissa_bits"]),
            "intensity_mantissa_bits": mantissa_bits_name(options["intensity_mantissa_bits"]),
            "mgf_title_source": mgf_title_source or output.stem,
            "source_compression": source_compression_for_path(source),
            "import_options": json.dumps(options, sort_keys=True, separators=(",", ":")),
            "mzduck_manifest": "{}",
        }
    )
    return metadata


def insert_metadata(conn, metadata):
    conn.executemany(
        "INSERT INTO run_metadata(key, value) VALUES (?, ?)",
        [(str(key), None if value is None else str(value)) for key, value in metadata.items()],
    )


class ImportState:
    def __init__(self, *, writers, params, definitions, issues, options, compact):
        self.writers = writers
        self.params = params
        self.definitions = definitions
        self.issues = issues
        self.options = options
        self.compact = compact
        self.included_spectra = 0
        self.included_chromatograms = 0
        self.source_spectra = 0
        self.source_chromatograms = 0
        self.spectrum_ids = []
        self.chromatogram_ids = []
        self.spectrum_refs = []
        self.counts = Counter()
        self.peak_counts = Counter()


def parse_mzml_entities(source, state):
    with open_mzml_binary(source) as stream:
        context = etree.iterparse(stream, events=("end",), huge_tree=True)
        for _, element in context:
            name = local_name(element)
            if name == "spectrum":
                source_index = state.source_spectra
                state.source_spectra += 1
                parse_spectrum(element, source_index, state)
                element.clear()
            elif name == "chromatogram":
                source_index = state.source_chromatograms
                state.source_chromatograms += 1
                parse_chromatogram(element, source_index, state)
                element.clear()
            if name in {"spectrum", "chromatogram"}:
                while element.getprevious() is not None:
                    del element.getparent()[0]


def include_spectrum(source_index, scan_number, ms_level, state):
    o = state.options
    if o["chromatograms_only"]:
        return False
    if o["start_index"] is not None and source_index < o["start_index"]:
        return False
    if o["end_index"] is not None and source_index > o["end_index"]:
        return False
    if o["start_scan"] is not None and (scan_number is None or scan_number < o["start_scan"]):
        return False
    if o["end_scan"] is not None and (scan_number is None or scan_number > o["end_scan"]):
        return False
    if o["ms1_only"]:
        return ms_level == 1
    if o["ms2_only"] or o["ms2_mgf_only"]:
        return ms_level == 2
    if o["no_ms1"] and ms_level == 1:
        return False
    return True


def parse_spectrum(element, source_index, state):
    top_params = direct_params(element)
    native_id = element.get("id")
    scan_number = parse_scan_number(native_id)
    ms_param = param_by_accession(top_params, "MS:1000511") or param_by_name(top_params, "ms level")
    ms_level = as_int(ms_param.get("value")) if ms_param else None
    if not include_spectrum(source_index, scan_number, ms_level, state):
        return
    representation = 1 if param_by_accession(top_params, "MS:1000127") else 2 if param_by_accession(top_params, "MS:1000128") else 0
    if state.compact and representation != 1:
        return
    spectrum_index = state.included_spectra
    state.included_spectra += 1
    if not native_id:
        state.issues.add("error", "missing_spectrum_id", "spectrum id is missing", context="spectrum", entity_index=spectrum_index, source_index=source_index, path="spectrum/@id")
    if ms_level is None:
        state.issues.add("error", "missing_ms_level", "spectrum ms level is missing or invalid", context="spectrum", entity_index=spectrum_index, source_index=source_index, path="spectrum/ms level")
    polarity = 1 if param_by_accession(top_params, "MS:1000130") else -1 if param_by_accession(top_params, "MS:1000129") else 0
    scan_list = child(element, "scanList")
    scan_elements = children(scan_list, "scan")
    first_scan_params = direct_params(scan_elements[0]) if scan_elements else None
    rt_seconds = parse_first_scan_time(scan_elements, state, spectrum_index, source_index, first_scan_params)
    arrays = parse_binary_arrays(
        child(element, "binaryDataArrayList"), "spectrum", spectrum_index, source_index,
        state, declared_array_length=as_int(element.get("defaultArrayLength")),
    )
    primary = choose_primary_arrays(arrays, {"mz", "intensity"})
    if state.compact:
        append_compact_spectrum(element, source_index, spectrum_index, scan_number, rt_seconds, primary, state)
        return
    row = {
        "spectrum_index": spectrum_index, "source_index": source_index,
        "native_id_override": native_id, "scan_number": scan_number, "ms_level": ms_level,
        "rt_seconds": rt_seconds, "polarity": polarity, "representation": representation,
        "default_array_length": as_int(element.get("defaultArrayLength")),
        "data_processing_ref": element.get("dataProcessingRef"), "source_file_ref": element.get("sourceFileRef"),
        "spot_id": element.get("spotID"),
        "base_peak_mz": param_numeric(param_by_accession(top_params, "MS:1000504")),
        "base_peak_intensity": param_numeric(param_by_accession(top_params, "MS:1000505")),
        "tic": param_numeric(param_by_accession(top_params, "MS:1000285")),
        "lowest_mz": param_numeric(param_by_accession(top_params, "MS:1000528")),
        "highest_mz": param_numeric(param_by_accession(top_params, "MS:1000527")),
    }
    check_declared_length(row["default_array_length"], primary, "spectrum", spectrum_index, source_index, state, row)
    state.writers["spectra"].append(row)
    state.spectrum_ids.append((spectrum_index, native_id, scan_number))
    state.params.add_many("spectrum", spectrum_index, "spectrum", top_params, skip=PROMOTED_SPECTRUM_PARAMS)
    append_primary_data("spectrum", spectrum_index, primary, state)
    append_auxiliary_arrays(SPECTRUM, spectrum_index, arrays, primary, state)
    parse_scans(scan_list, scan_elements, spectrum_index, source_index, state, first_scan_params)
    parse_precursors(element, SPECTRUM, spectrum_index, source_index, state)
    state.counts[f"ms{ms_level}"] += 1
    state.peak_counts[f"ms{ms_level}"] += array_length(primary.get("mz"))


def parse_first_scan_time(scan_elements, state, entity_index, source_index, params=None):
    if not scan_elements:
        state.issues.add("error", "missing_scan", "spectrum has no scan", context="spectrum", entity_index=entity_index, source_index=source_index, path="scanList")
        return None
    if params is None:
        params = direct_params(scan_elements[0])
    start = param_by_accession(params, "MS:1000016") or param_by_name(params, "scan start time")
    return normalized_scalar_time(start, TIME_UNITS, state, "scan_start_time_unit", "spectrum", entity_index, source_index)


def normalized_scalar_time(param, conversions, state, code, context, entity_index, source_index):
    if not param:
        state.issues.add("error", f"missing_{code}", "required time value is missing", context=context, entity_index=entity_index, source_index=source_index)
        return None
    value = as_float(param.get("value"))
    unit = param.get("unit_accession") or (param.get("unit_name") or "").lower()
    factor = conversions.get(unit)
    if value is None or factor is None:
        state.issues.add("error", code, f"time value or unit is invalid: {param!r}", context=context, entity_index=entity_index, source_index=source_index, original=param)
        return None
    return value * factor


def parse_scans(scan_list, scan_elements, spectrum_index, source_index, state, first_scan_params=None):
    if scan_list is not None:
        state.params.add_many("spectrum", spectrum_index, "scan_list", direct_params(scan_list))
    for scan_ordinal, scan in enumerate(scan_elements):
        params = first_scan_params if scan_ordinal == 0 and first_scan_params is not None else direct_params(scan)
        start = param_by_accession(params, "MS:1000016") or param_by_name(params, "scan start time")
        start_seconds = None if scan_ordinal == 0 else normalized_scalar_time(start, TIME_UNITS, state, "scan_start_time_unit", "spectrum", spectrum_index, source_index)
        injection = param_by_accession(params, "MS:1000927") or param_by_name(params, "ion injection time")
        injection_ms = None
        if injection:
            injection_ms = normalized_scalar_time(injection, INJECTION_UNITS, state, "ion_injection_time_unit", "spectrum", spectrum_index, source_index)
        filter_param = param_by_accession(params, "MS:1000512") or param_by_name(params, "filter string")
        preset = param_by_accession(params, "MS:1000616")
        state.writers["scans"].append(
            {
                "spectrum_index": spectrum_index, "scan_ordinal": scan_ordinal,
                "start_time_seconds": start_seconds,
                "instrument_configuration_ref": scan.get("instrumentConfigurationRef"),
                "filter_string_override": filter_param.get("value") if filter_param else None,
                "ion_injection_time_ms": injection_ms,
                "preset_scan_configuration": as_int(preset.get("value")) if preset else None,
                "spectrum_ref": scan.get("spectrumRef"),
            }
        )
        state.params.add_many("spectrum", spectrum_index, "scan", params, owner=scan_ordinal, skip=PROMOTED_SCAN_PARAMS)
        window_list = child(scan, "scanWindowList")
        for window_ordinal, window in enumerate(children(window_list, "scanWindow")):
            window_params = direct_params(window)
            state.writers["scan_windows"].append(
                {
                    "spectrum_index": spectrum_index, "scan_ordinal": scan_ordinal, "window_ordinal": window_ordinal,
                    "lower_mz": param_numeric(param_by_accession(window_params, "MS:1000501")),
                    "upper_mz": param_numeric(param_by_accession(window_params, "MS:1000500")),
                }
            )
            state.params.add_many("spectrum", spectrum_index, "scan_window", window_params, parent=scan_ordinal, owner=window_ordinal, skip=PROMOTED_WINDOW_PARAMS)


def parse_precursors(element, owner, owner_index, source_index, state):
    precursor_list = child(element, "precursorList") if local_name(element) == "spectrum" else None
    precursor_elements = children(precursor_list, "precursor") if precursor_list is not None else children(element, "precursor")
    context = "spectrum" if owner == SPECTRUM else "chromatogram"
    for precursor_ordinal, precursor in enumerate(precursor_elements):
        isolation = child(precursor, "isolationWindow")
        isolation_params = direct_params(isolation)
        activation = child(precursor, "activation")
        activation_params = direct_params(activation)
        collision = param_by_accession(activation_params, "MS:1000045") or param_by_name(activation_params, "collision energy")
        raw_ref = precursor.get("spectrumRef")
        precursor_row = state.writers["precursors"].total_rows
        state.writers["precursors"].append(
            {
                "owner_kind": owner, "owner_index": owner_index, "precursor_ordinal": precursor_ordinal,
                "precursor_spectrum_index": None, "spectrum_ref_override": raw_ref,
                "source_file_ref": precursor.get("sourceFileRef"), "external_spectrum_id": precursor.get("externalSpectrumID"),
                "isolation_target_mz": param_numeric(param_by_accession(isolation_params, "MS:1000827")),
                "isolation_lower_offset": param_numeric(param_by_accession(isolation_params, "MS:1000828")),
                "isolation_upper_offset": param_numeric(param_by_accession(isolation_params, "MS:1000829")),
                "collision_energy": param_numeric(collision),
                "collision_energy_unit_accession": collision.get("unit_accession") if collision else None,
                "collision_energy_unit_name": collision.get("unit_name") if collision else None,
                "collision_energy_unit_cv_ref": collision.get("unit_cv_ref") if collision else None,
            }
        )
        if raw_ref:
            state.spectrum_refs.append((owner, owner_index, precursor_ordinal, raw_ref, source_index, precursor_row))
        state.params.add_many(context, owner_index, "precursor", direct_params(precursor), owner=precursor_ordinal)
        state.params.add_many(context, owner_index, "isolation_window", isolation_params, owner=precursor_ordinal, skip=PROMOTED_ISOLATION_PARAMS)
        state.params.add_many(context, owner_index, "activation", activation_params, owner=precursor_ordinal, skip=PROMOTED_ACTIVATION_PARAMS)
        selected_list = child(precursor, "selectedIonList")
        for ion_ordinal, ion in enumerate(children(selected_list, "selectedIon")):
            ion_params = direct_params(ion)
            mz_param = param_by_accession(ion_params, "MS:1000744") or param_by_name(ion_params, "selected ion m/z")
            charge_param = param_by_accession(ion_params, "MS:1000041") or param_by_name(ion_params, "charge state")
            intensity_param = param_by_accession(ion_params, "MS:1000042") or param_by_name(ion_params, "peak intensity")
            charge = normalized_charge(
                charge_param.get("value") if charge_param else None,
                state=state,
                context=context,
                entity_index=owner_index,
                source_index=source_index,
                path=f"precursor[{precursor_ordinal}].selectedIon[{ion_ordinal}].charge",
            )
            state.writers["selected_ions"].append(
                {
                    "owner_kind": owner, "owner_index": owner_index, "precursor_ordinal": precursor_ordinal, "ion_ordinal": ion_ordinal,
                    "mz": param_numeric(mz_param), "charge": charge,
                    "intensity": param_numeric(intensity_param),
                    "intensity_unit_accession": intensity_param.get("unit_accession") if intensity_param else None,
                    "intensity_unit_name": intensity_param.get("unit_name") if intensity_param else None,
                    "intensity_unit_cv_ref": intensity_param.get("unit_cv_ref") if intensity_param else None,
                }
            )
            state.params.add_many(context, owner_index, "selected_ion", ion_params, parent=precursor_ordinal, owner=ion_ordinal, skip=PROMOTED_ION_PARAMS)


def parse_chromatogram(element, source_index, state):
    if state.compact or state.options["no_chromatograms"] or any(state.options[name] for name in ("ms1_only", "ms2_only", "ms2_mgf_only")):
        return
    chromatogram_index = state.included_chromatograms
    state.included_chromatograms += 1
    params = direct_params(element)
    native_id = element.get("id")
    if not native_id:
        state.issues.add("error", "missing_chromatogram_id", "chromatogram id is missing", context="chromatogram", entity_index=chromatogram_index, source_index=source_index)
    polarity = 1 if param_by_accession(params, "MS:1000130") else -1 if param_by_accession(params, "MS:1000129") else 0
    type_param = next((p for p in params if p.get("accession") and p["accession"] not in {"MS:1000130", "MS:1000129"}), None)
    arrays = parse_binary_arrays(
        child(element, "binaryDataArrayList"), "chromatogram", chromatogram_index,
        source_index, state, declared_array_length=as_int(element.get("defaultArrayLength")),
    )
    primary = choose_primary_arrays(arrays, {"time", "intensity"})
    row = {
        "chromatogram_index": chromatogram_index, "source_index": source_index, "native_id_override": native_id,
        "default_array_length": as_int(element.get("defaultArrayLength")), "data_processing_ref": element.get("dataProcessingRef"),
        "chromatogram_type_accession": type_param.get("accession") if type_param else None,
        "chromatogram_type_name": type_param.get("name") if type_param else None, "polarity": polarity,
    }
    check_declared_length(row["default_array_length"], primary, "chromatogram", chromatogram_index, source_index, state, row)
    state.writers["chromatograms"].append(row)
    state.chromatogram_ids.append((chromatogram_index, native_id))
    state.params.add_many("chromatogram", chromatogram_index, "chromatogram", params, skip={p.get("accession") for p in (type_param,) if p} | {"MS:1000130", "MS:1000129"})
    append_primary_data("chromatogram", chromatogram_index, primary, state)
    append_auxiliary_arrays(CHROMATOGRAM, chromatogram_index, arrays, primary, state)
    parse_precursors(element, CHROMATOGRAM, chromatogram_index, source_index, state)
    for product_ordinal, product in enumerate(children(element, "product")):
        isolation_params = direct_params(child(product, "isolationWindow"))
        state.writers["products"].append(
            {
                "owner_kind": CHROMATOGRAM, "owner_index": chromatogram_index, "product_ordinal": product_ordinal,
                "isolation_target_mz": param_numeric(param_by_accession(isolation_params, "MS:1000827")),
                "isolation_lower_offset": param_numeric(param_by_accession(isolation_params, "MS:1000828")),
                "isolation_upper_offset": param_numeric(param_by_accession(isolation_params, "MS:1000829")),
            }
        )
        state.params.add_many("chromatogram", chromatogram_index, "product", direct_params(product), owner=product_ordinal)
        state.params.add_many("chromatogram", chromatogram_index, "product_isolation_window", isolation_params, owner=product_ordinal, skip=PROMOTED_ISOLATION_PARAMS)


def parse_binary_arrays(array_list, context, entity_index, source_index, state, declared_array_length=None):
    """Decode typed arrays, accepting empty bytes only for an explicit empty owner."""

    arrays = []
    default_processing = array_list.get("defaultDataProcessingRef") if array_list is not None else None
    for ordinal, array_element in enumerate(children(array_list, "binaryDataArray")):
        params = direct_params(array_element)
        type_param = next((p for p in params if p.get("accession") in ARRAY_TYPES), None)
        if type_param is None:
            type_param = next((p for p in params if p.get("accession") == "MS:1000786"), None)
        if type_param is None:
            type_param = next(
                (
                    p for p in params
                    if p.get("accession")
                    and p.get("accession") not in DTYPES
                    and p.get("accession") not in COMPRESSIONS
                ),
                None,
            )
        role = ARRAY_TYPES.get(type_param.get("accession") if type_param else None, "auxiliary")
        dtype_param = next((p for p in params if p.get("accession") in DTYPES), None)
        compression_params = [p for p in params if p.get("accession") in COMPRESSIONS]
        compression = compression_params[-1] if compression_params else None
        unit_source = next((p for p in params if p.get("unit_accession") or p.get("unit_name")), type_param)
        binary = child(array_element, "binary")
        encoded_text = "" if binary is None or binary.text is None else "".join(binary.text.split())
        raw_payload = None
        try:
            raw_payload = base64.b64decode(encoded_text, validate=True) if encoded_text else b""
        except Exception as exc:
            state.issues.add("error", "invalid_base64_payload", f"binary array base64 is invalid: {exc}", context=context, entity_index=entity_index, source_index=source_index, path=f"binaryDataArray[{ordinal}]")
        physical_dtype = "raw"
        data = raw_payload
        dtype_code = dtype_param.get("accession") if dtype_param else None
        compression_name = COMPRESSIONS.get(compression.get("accession")) if compression else "no compression"
        if raw_payload is not None and dtype_code in DTYPES and compression_name:
            physical_dtype, numpy_dtype = DTYPES[dtype_code]
            encoded_length = as_int(array_element.get("encodedLength"))
            array_length = (
                as_int(array_element.get("arrayLength"))
                if array_element.get("arrayLength") is not None
                else declared_array_length
            )
            is_declared_empty = (
                binary is not None
                and not encoded_text
                and raw_payload == b""
                and encoded_length == 0
                and array_length == 0
            )
            try:
                if is_declared_empty:
                    # A zero-element array has no compressed stream to inflate.
                    # Preserve its declared type as a correctly typed empty value.
                    data = b"" if physical_dtype == "ascii" else np.empty(0, dtype=numpy_dtype)
                elif not raw_payload and compression_name != "no compression":
                    raise ValueError("empty compressed payload without an explicit zero-length array")
                else:
                    if physical_dtype == "ascii":
                        decoded = decompress_payload(compression_name, raw_payload)
                        data = bytes(decoded)
                    else:
                        decoded = decompress_payload(compression_name, raw_payload)
                        if isinstance(decoded, np.ndarray):
                            data = decoded.astype(numpy_dtype, copy=False)
                        else:
                            data = np.frombuffer(decoded, dtype=numpy_dtype).copy()
                if role == "time":
                    unit_key = (unit_source or {}).get("unit_accession") or ((unit_source or {}).get("unit_name") or "").lower()
                    factor = TIME_UNITS.get(unit_key)
                    if factor is None:
                        raise ValueError(f"unsupported time-array unit {unit_key!r}")
                    data = (data * factor).astype(numpy_dtype, copy=False)
            except Exception as exc:
                physical_dtype = "raw"
                data = raw_payload
                state.issues.add("error", "raw_array_fallback", f"binary array requires raw fallback: {exc}", context=context, entity_index=entity_index, source_index=source_index, path=f"binaryDataArray[{ordinal}]")
        else:
            state.issues.add("error", "raw_array_fallback", "binary array dtype or compression is unsupported", context=context, entity_index=entity_index, source_index=source_index, path=f"binaryDataArray[{ordinal}]")
        raw_encoding = None
        if physical_dtype == "raw":
            raw_encoding = json.dumps(
                {
                    "compression": [p.get("accession") for p in compression_params],
                    "encoded_length": as_int(array_element.get("encodedLength")),
                    "payload_layer": "base64-decoded-encoded-bytes",
                }, sort_keys=True, separators=(",", ":"),
            )
        elif physical_dtype == "ascii":
            raw_encoding = json.dumps(
                {
                    "compression": ["MS:1000576"],
                    "encoded_length": None,
                    "payload_layer": "decoded-ascii-bytes",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        if role == "intensity" and physical_dtype in {"f32", "f64"} and state.options["round_intensity"]:
            data = round_intensity_half_away_from_zero(data)
        if (
            role in {"mz", "intensity"}
            and physical_dtype in {"f32", "f64", "i32", "i64"}
            and state.options[f"{role}_precision"] is not None
        ):
            precision = state.options[f"{role}_precision"]
            physical_dtype, data = convert_array_precision(data, precision)
            data = round_float_mantissa(data, state.options.get(f"{role}_mantissa_bits"))
        definition = {
            "context": context, "role": role,
            "accession": type_param.get("accession") if type_param else None,
            "name": type_param.get("name") if type_param else "unknown binary array",
            "nonstandard_name": type_param.get("value") if type_param and type_param.get("accession") == "MS:1000786" else None,
            "source_dtype_accession": dtype_param.get("accession") if dtype_param else None,
            "source_dtype_name": dtype_param.get("name") if dtype_param else None,
            "physical_dtype": physical_dtype,
            "unit_accession": "UO:0000010" if role == "time" and physical_dtype != "raw" else (unit_source or {}).get("unit_accession"),
            "unit_name": "second" if role == "time" and physical_dtype != "raw" else (unit_source or {}).get("unit_name"),
            "unit_cv_ref": "UO" if role == "time" and physical_dtype != "raw" else (unit_source or {}).get("unit_cv_ref"),
            "data_processing_ref": array_element.get("dataProcessingRef") or default_processing,
            "raw_encoding_json": raw_encoding,
        }
        definition_id = state.definitions.intern(definition) if state.definitions is not None else 0
        promoted = set(PROMOTED_ARRAY_PARAMS)
        if type_param and type_param.get("accession"):
            promoted.add(type_param["accession"])
        state.params.add_many(context, entity_index, "binary_array", params, owner=ordinal, skip=promoted)
        arrays.append({"ordinal": ordinal, "role": role, "definition_id": definition_id, "physical_dtype": physical_dtype, "data": data})
    return arrays


_FAST_NUMPRESS = {
    "MS-Numpress linear prediction compression": numpress.decode_linear,
    "MS-Numpress positive integer compression": numpress.decode_pic,
}
_NUMPRESS_ZLIB_SUFFIX = " followed by zlib compression"


def decompress_payload(compression_name, payload):
    """Decompress one base64-decoded payload.

    Plain zlib and the numba MS-Numpress linear/pic decoders bypass the
    pyteomics wrappers. Numpress codecs stay gated on pyteomics/pynumpress
    support. Valid one-value linear arrays are decoded directly on either path.
    """
    if compression_name == "zlib compression":
        return zlib.decompress(payload)
    if compression_name == "no compression":
        return payload
    plain_name = compression_name.removesuffix(_NUMPRESS_ZLIB_SUFFIX)
    decoder = _FAST_NUMPRESS.get(plain_name)
    codecs = pyteomics_utils._default_compression_map
    if decoder is None:
        return codecs[compression_name](payload)
    codec = codecs[plain_name]
    if plain_name != compression_name:
        payload = zlib.decompress(payload)
    if (decoder is numpress.decode_linear and len(payload) == 12) or numpress.available():
        return decoder(payload)
    return codec(payload)


def round_intensity_half_away_from_zero(values):
    """Round finite intensity values to integral values without changing dtype."""
    array = np.asarray(values)
    finite = np.isfinite(array)
    finite_values = array if finite.all() else array[finite]
    fraction, whole = np.modf(np.abs(finite_values))
    whole += fraction >= 0.5
    np.copysign(whole, finite_values, out=whole)
    if finite_values is array:
        return whole
    result = array.copy()
    result[finite] = whole
    return result


_MANTISSA_LAYOUT = {
    np.dtype(np.float32): (23, np.uint32, 32),
    np.dtype(np.float64): (52, np.uint64, 64),
}


def normalize_mantissa_bits(value, label):
    """Return a supported explicit-mantissa bit count (1-52), or None for no rounding."""
    if value is None:
        return None
    try:
        if isinstance(value, (bool, np.bool_)):
            raise TypeError
        bits = int(value) if isinstance(value, str) else operator.index(value)
    except (TypeError, ValueError) as exc:
        raise UsageError(f"{label} mantissa bits must be an integer from 1 to 52, got {value!r}") from exc
    if not 1 <= bits <= 52:
        raise UsageError(f"{label} mantissa bits must be an integer from 1 to 52, got {value!r}")
    return bits


def mantissa_bits_name(bits):
    """Metadata spelling of a mantissa policy: the bit count, or ``full``."""
    return "full" if bits is None else str(int(bits))


def round_float_mantissa(values, bits):
    """Round normal float32/float64 values to ``bits`` explicit mantissa bits.

    Rounds half away from zero on the stored bit pattern and keeps the dtype,
    so the relative change is at most 2**-(bits + 1). Preserve subnormal,
    zero, nonfinite and overflow-prone values. Bit counts at or above the
    dtype's mantissa width (23 for float32, 52 for float64) retain full precision.
    """
    array = np.asarray(values)
    layout = _MANTISSA_LAYOUT.get(array.dtype)
    if bits is None or layout is None or array.size == 0:
        return array
    width, unsigned, total = layout
    if bits >= width:
        return array
    drop = width - int(bits)
    array = np.ascontiguousarray(array)
    raw = array.view(unsigned).copy()
    normal = np.isfinite(array) & (np.abs(array) >= np.finfo(array.dtype).tiny)
    half = unsigned(1 << (drop - 1))
    keep = unsigned(((1 << total) - 1) ^ ((1 << drop) - 1))
    raw[normal] = (raw[normal] + half) & keep
    result = raw.view(array.dtype)
    overflow = normal & ~np.isfinite(result)
    if overflow.any():
        result[overflow] = array[overflow]
    return result


def convert_array_precision(values, precision):
    """Convert one decoded m/z or intensity array to the requested float dtype."""
    physical_dtype, numpy_dtype = FLOAT_DTYPE_CODES[normalize_array_precision(precision, "array")]
    return physical_dtype, np.asarray(values, dtype=numpy_dtype)


def choose_primary_arrays(arrays, roles):
    primary = {}
    for array in arrays:
        if array["role"] in roles and array["role"] not in primary:
            primary[array["role"]] = array
    return primary


def array_length(array):
    if not array or array["physical_dtype"] in {"raw", "ascii"}:
        return 0
    return len(array["data"])


def check_declared_length(declared, primary, context, entity_index, source_index, state, row):
    lengths = [array_length(array) for array in primary.values() if array and array["physical_dtype"] not in {"raw", "ascii"}]
    actual = max(lengths, default=0)
    if declared is not None and declared != actual:
        if state.issues.mode == "repair":
            state.issues.add("error", "default_array_length_mismatch", "declared array length was repaired from decoded arrays", context=context, entity_index=entity_index, source_index=source_index, original=declared, repaired=actual, repair_rule="decoded_array_length", resolved=True)
            row["default_array_length"] = actual
        else:
            state.issues.add("error", "default_array_length_mismatch", f"declared array length {declared} differs from decoded length {actual}", context=context, entity_index=entity_index, source_index=source_index, original=declared)
    if len(set(lengths)) > 1:
        state.issues.add("error", "primary_array_length_mismatch", f"primary array lengths differ: {lengths}", context=context, entity_index=entity_index, source_index=source_index, original=lengths)
    required = {"mz", "intensity"} if context == "spectrum" else {"time", "intensity"}
    missing = sorted(required - set(primary))
    if missing:
        state.issues.add("error", "missing_primary_array", f"missing primary array(s): {', '.join(missing)}", context=context, entity_index=entity_index, source_index=source_index, original=missing)


def append_primary_data(context, entity_index, primary, state):
    if context == "spectrum":
        row = {"spectrum_index": entity_index}
        prefixes = ("mz", "intensity")
        writer = state.writers["spectrum_data"]
    else:
        row = {"chromatogram_index": entity_index}
        prefixes = ("time", "intensity")
        writer = state.writers["chromatogram_data"]
    for prefix in prefixes:
        array = primary.get(prefix)
        if not array:
            continue
        row[f"{prefix}_array_ordinal"] = array["ordinal"]
        row[f"{prefix}_definition_id"] = array["definition_id"]
        row[f"{prefix}_{array['physical_dtype']}"] = array["data"]
    writer.append(row)


def append_auxiliary_arrays(owner, owner_index, arrays, primary, state):
    primary_ordinals = {array["ordinal"] for array in primary.values()}
    for array in arrays:
        if array["ordinal"] in primary_ordinals:
            continue
        state.writers["auxiliary_arrays"].append(
            {
                "owner_kind": owner, "owner_index": owner_index, "array_ordinal": array["ordinal"],
                "definition_id": array["definition_id"], f"values_{array['physical_dtype']}": array["data"],
            }
        )


def append_compact_spectrum(element, source_index, spectrum_index, scan_number, rt_seconds, primary, state):
    precursor_list = child(element, "precursorList")
    precursor = children(precursor_list, "precursor")
    precursor = precursor[0] if precursor else None
    isolation_params = direct_params(child(precursor, "isolationWindow")) if precursor is not None else []
    ion_list = child(precursor, "selectedIonList") if precursor is not None else None
    ion = children(ion_list, "selectedIon")
    ion_params = direct_params(ion[0]) if ion else []
    selected_mz = param_numeric(param_by_accession(ion_params, "MS:1000744"))
    isolation_mz = param_numeric(param_by_accession(isolation_params, "MS:1000827"))
    mz = primary.get("mz")
    intensity = primary.get("intensity")
    check_declared_length(as_int(element.get("defaultArrayLength")), primary, "spectrum", spectrum_index, source_index, state, {})
    charge_param = param_by_accession(ion_params, "MS:1000041") or param_by_name(ion_params, "charge state")
    charge = normalized_charge(
        charge_param.get("value") if charge_param else None,
        state=state,
        context="spectrum",
        entity_index=spectrum_index,
        source_index=source_index,
        path="precursor[0].selectedIon[0].charge",
    )
    row = {
        "spectrum_index": spectrum_index, "source_index": source_index, "scan_number": scan_number,
        "rt_seconds": rt_seconds, "precursor_mz": selected_mz if selected_mz is not None else isolation_mz,
        "precursor_intensity": param_numeric(param_by_accession(ion_params, "MS:1000042")),
        "precursor_charge": charge,
    }
    for prefix, array in (("mz", mz), ("intensity", intensity)):
        if array and array["physical_dtype"] in {"f32", "f64"}:
            row[f"{prefix}_{array['physical_dtype']}"] = array["data"]
        elif array:
            state.issues.add("error", "mgf_array_dtype", f"MGF compact requires floating {prefix} array", context="spectrum", entity_index=spectrum_index, source_index=source_index)
    state.writers["mgf"].append(row)
    state.spectrum_ids.append((spectrum_index, element.get("id"), scan_number))


def finalize_text_reconstruction(conn, state, metadata):
    pairs = [(native_id, scan) for _, native_id, scan in state.spectrum_ids]
    template = infer_scan_template(pairs, placeholder_name="scan_number") if pairs and all(scan is not None for _, scan in pairs) else None
    if template:
        writer = state.writers.get("spectra")
        if writer is not None and writer.deferred is not None:
            rows = writer.deferred_table().num_rows
            writer.replace_column("native_id_override", pa.nulls(rows, type=pa.string()))
        else:
            conn.execute("UPDATE spectra SET native_id_override = NULL")
        metadata["native_id_template"] = template
        set_metadata(conn, "native_id_template", template)
    else:
        set_metadata(conn, "native_id_template", "")
    duplicates = len([value for _, value, _ in state.spectrum_ids if value]) != len({value for _, value, _ in state.spectrum_ids if value})
    if duplicates:
        state.issues.add("error", "duplicate_spectrum_id", "selected spectra contain duplicate native IDs", context="spectrum")
    chrom_values = [value for _, value in state.chromatogram_ids if value]
    if len(chrom_values) != len(set(chrom_values)):
        state.issues.add("error", "duplicate_chromatogram_id", "selected chromatograms contain duplicate IDs", context="chromatogram")


def resolve_precursor_references(conn, state):
    """Resolve spectrumRef values to dense indexes without per-row UPDATEs.

    A reference resolves only when exactly one selected spectrum carries that
    native ID; ambiguous or missing references keep the raw override and record
    an unresolved error, in source order.
    """
    id_to_indices = defaultdict(list)
    for index, native_id, _ in state.spectrum_ids:
        if native_id:
            id_to_indices[native_id].append(index)
    resolved = []
    for owner, owner_index, ordinal, raw_ref, source_index, row in state.spectrum_refs:
        matches = id_to_indices.get(raw_ref, [])
        if len(matches) == 1:
            resolved.append((owner, owner_index, ordinal, matches[0], row))
        else:
            state.issues.add("error", "unresolved_spectrum_reference", f"spectrum reference {raw_ref!r} resolved to {len(matches)} spectra", context="spectrum" if owner == SPECTRUM else "chromatogram", entity_index=owner_index, source_index=source_index, original=raw_ref)
    if not resolved:
        return
    writer = state.writers["precursors"]
    if writer.deferred is not None:
        table = writer.deferred_table()
        indexes = table.column("precursor_spectrum_index").to_pylist()
        overrides = table.column("spectrum_ref_override").to_pylist()
        for _, _, _, match, row in resolved:
            indexes[row] = match
            overrides[row] = None
        writer.replace_column("precursor_spectrum_index", indexes)
        writer.replace_column("spectrum_ref_override", overrides)
        return
    updates = pa.table(
        {
            "owner_kind": pa.array([item[0] for item in resolved], type=pa.uint8()),
            "owner_index": pa.array([item[1] for item in resolved], type=pa.uint64()),
            "precursor_ordinal": pa.array([item[2] for item in resolved], type=pa.uint32()),
            "precursor_spectrum_index": pa.array([item[3] for item in resolved], type=pa.uint64()),
        }
    )
    conn.register("_mzduck_resolved_refs", updates)
    try:
        conn.execute(
            "UPDATE precursors SET precursor_spectrum_index = r.precursor_spectrum_index, spectrum_ref_override = NULL "
            "FROM _mzduck_resolved_refs r WHERE precursors.owner_kind = r.owner_kind "
            "AND precursors.owner_index = r.owner_index AND precursors.precursor_ordinal = r.precursor_ordinal"
        )
    finally:
        conn.unregister("_mzduck_resolved_refs")


def finalize_filter_string_reconstruction(conn, metadata, scans_writer=None):
    scans_relation = "scans"
    deferred_scans = scans_writer is not None and scans_writer.deferred is not None
    if deferred_scans:
        scans_relation = "_mzduck_deferred_scans"
        conn.register(scans_relation, scans_writer.deferred_table())
    try:
        rows = conn.execute(
            f"""
            SELECT
                s.spectrum_index,
                sc.filter_string_override,
                p.isolation_target_mz,
                p.collision_energy,
                w.lower_mz,
                w.upper_mz,
                a.activation_name
            FROM spectra s
            JOIN "{scans_relation}" sc ON sc.spectrum_index=s.spectrum_index AND sc.scan_ordinal=0
            LEFT JOIN precursors p ON p.owner_kind=1 AND p.owner_index=s.spectrum_index AND p.precursor_ordinal=0
            LEFT JOIN scan_windows w ON w.spectrum_index=s.spectrum_index AND w.scan_ordinal=0 AND w.window_ordinal=0
            LEFT JOIN (
                SELECT entity_index, owner_ordinal, arg_min(name, param_ordinal) AS activation_name
                FROM entity_params
                WHERE context='spectrum' AND scope='activation'
                GROUP BY entity_index, owner_ordinal
            ) a ON a.entity_index=s.spectrum_index AND a.owner_ordinal=p.precursor_ordinal
            ORDER BY s.spectrum_index
            """
        ).fetchall()
    finally:
        if deferred_scans:
            conn.unregister(scans_relation)
    if not rows or any(row[1] is None for row in rows):
        set_metadata(conn, "filter_string_encoding", "raw")
        return
    detector = FilterStringDetector()
    activation_names = {
        "beam-type collision-induced dissociation": "HCD",
        "beam-type collisional dissociation": "HCD",
        "higher-energy collision-induced dissociation": "HCD",
        "collision-induced dissociation": "CID",
    }
    for _, value, target, energy, lower, upper, activation_name in rows:
        detector.observe(
            {
                "filter_string": value,
                "activation_type": activation_names.get(activation_name, activation_name),
                "isolation_window_target": target,
                "collision_energy": energy,
                "scan_window_lower": lower,
                "scan_window_upper": upper,
            }
        )
    encoding = detector.encoding()
    set_metadata(conn, "filter_string_encoding", encoding)
    if encoding != "raw":
        if deferred_scans:
            table = scans_writer.deferred_table()
            first_scan = pc.equal(table.column("scan_ordinal"), 0)
            scans_writer.replace_column(
                "filter_string_override",
                pc.if_else(first_scan, pa.scalar(None, type=pa.string()), table.column("filter_string_override")),
            )
        else:
            conn.execute("UPDATE scans SET filter_string_override=NULL WHERE scan_ordinal=0")


def apply_duckdb_compression(conn, compression, level):
    compression = str(compression).lower()
    if compression not in {"auto", "zstd", "uncompressed"}:
        raise UsageError("duckdb_compression must be auto, zstd, or uncompressed")
    if level is not None and compression != "zstd":
        raise UsageError("duckdb_compression_level is only valid with zstd")
    conn.execute(f"SET force_compression = '{compression}'")
    if level is not None:
        try:
            level = int(level)
        except (TypeError, ValueError) as exc:
            raise UsageError("duckdb_compression_level must be an integer") from exc
        conn.execute(f"SET zstd_compression_level = {level}")


def create_requested_indexes(conn, indexes, *, compact, spectrum_ids=()):
    requested = set(indexes or ())
    unknown = requested - {"spectrum", "scan", "id"}
    if unknown:
        raise UsageError(f"unknown index target(s): {', '.join(sorted(unknown))}")
    table = "mgf" if compact else "spectra"
    if "spectrum" in requested:
        conn.execute(f"CREATE INDEX idx_{table}_spectrum_index ON {table}(spectrum_index)")
    if "scan" in requested:
        conn.execute(f"CREATE INDEX idx_{table}_scan_number ON {table}(scan_number)")
    if "id" in requested:
        if compact:
            raise UsageError("id indexes are unavailable in the MGF-compact profile")
        conn.execute(
            "CREATE TABLE spectrum_id_index ("
            "spectrum_index UBIGINT NOT NULL, native_id VARCHAR NOT NULL)"
        )
        rows = [
            (int(spectrum_index), str(native_id))
            for spectrum_index, native_id, _ in spectrum_ids
            if native_id is not None
        ]
        if rows:
            conn.executemany("INSERT INTO spectrum_id_index VALUES (?, ?)", rows)
        conn.execute("CREATE INDEX idx_spectrum_id ON spectrum_id_index(native_id)")
        set_metadata(conn, "id_index_complete", "true")


def finalize_metadata(conn, state, issues, metadata, profile):
    values = {
        "profile": profile,
        "spectrum_count": state.included_spectra,
        "chromatogram_count": state.included_chromatograms,
        "source_spectrum_count": state.source_spectra,
        "source_chromatogram_count": state.source_chromatograms,
        "unresolved_error_count": issues.unresolved_errors,
        "warning_count": issues.warnings,
        "repair_count": issues.repairs,
        "ms_level_counts": json.dumps(state.counts, sort_keys=True, separators=(",", ":")),
        "ms_level_peak_counts": json.dumps(state.peak_counts, sort_keys=True, separators=(",", ":")),
    }
    for key, value in values.items():
        set_metadata(conn, key, value)
    relations = []
    for name, relation_type in conn.execute(
        "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema='main' ORDER BY table_name"
    ).fetchall():
        derived = str(relation_type).upper() == "VIEW"
        if name in relation_spec_names():
            role = relation_spec(name)["role"]
            schema_hash = relation_schema_sha256(name)
        else:
            role = "index_acceleration"
            schema_hash = None
        count = int(conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0])
        relations.append(
            {"name": name, "role": role, "required": not derived, "derived": derived, "row_count": count, "schema_sha256": schema_hash}
        )
    manifest = {
        "manifest_version": 1,
        "format": {"name": "mzDuck", "schema_version": int(SCHEMA_VERSION)},
        "writer": {"name": "mzduck", "version": __version__},
        "container": {"kind": "duckdb", "profile": profile},
        "features": feature_list(conn, state, profile),
        "normalization": {
            "time_unit": "second",
            "ion_injection_time_unit": "millisecond",
            "mz_array_precision": precision_name(state.options["mz_precision"]),
            "intensity_array_precision": precision_name(state.options["intensity_precision"]),
            "mz_mantissa_bits": mantissa_bits_name(state.options.get("mz_mantissa_bits")),
            "intensity_mantissa_bits": mantissa_bits_name(state.options.get("intensity_mantissa_bits")),
        },
        "source": {
            "filename": metadata.get("source_filename"), "size_bytes": as_int(metadata.get("source_size_bytes")),
            "sha256": metadata.get("source_sha256"), "compression": metadata.get("source_compression"),
        },
        "controlled_vocabularies": cv_manifest(metadata.get("cv_list_xml")),
        "relations": relations,
    }
    set_metadata(conn, "mzduck_manifest", json.dumps(manifest, sort_keys=True, separators=(",", ":")))


def feature_list(conn, state, profile):
    features = [profile]
    features.extend(
        [
            f"mz_{precision_name(state.options['mz_precision'])}",
            f"intensity_{precision_name(state.options['intensity_precision'])}",
        ]
    )
    if state.options["round_intensity"]:
        features.append("rounded_intensity")
    for role in ("mz", "intensity"):
        if state.options.get(f"{role}_mantissa_bits") is not None:
            features.append(f"{role}_mantissa_{state.options[f'{role}_mantissa_bits']}")
    if state.included_spectra:
        features.append("spectra")
        representations = {row[0] for row in conn.execute("SELECT DISTINCT representation FROM spectra").fetchall()} if profile == "full" else {1}
        if 1 in representations:
            features.append("centroid_spectra")
        if 2 in representations:
            features.append("profile_spectra")
        if profile == "full" and conn.execute("SELECT COUNT(DISTINCT polarity) FROM spectra").fetchone()[0] > 1:
            features.append("mixed_polarity")
    if state.included_chromatograms:
        features.append("chromatograms")
    if profile == "full" and conn.execute("SELECT COUNT(*) FROM auxiliary_arrays").fetchone()[0]:
        features.append("auxiliary_arrays")
        if conn.execute("SELECT COUNT(*) FROM auxiliary_arrays a JOIN array_definitions d USING (definition_id) WHERE d.physical_dtype='raw'").fetchone()[0]:
            features.append("raw_arrays")
    return features


def cv_manifest(fragment):
    if not fragment:
        return []
    try:
        root = etree.fromstring(fragment.encode("utf-8"))
    except etree.XMLSyntaxError:
        return []
    result = []
    for item in root:
        if local_name(item) == "cv":
            result.append({key: item.get(key) for key in ("id", "fullName", "version", "URI")})
    return result


def set_metadata(conn, key, value):
    conn.execute("DELETE FROM run_metadata WHERE key = ?", [str(key)])
    conn.execute(
        "INSERT INTO run_metadata(key, value) VALUES (?, ?)",
        [str(key), None if value is None else str(value)],
    )
