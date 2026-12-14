"""mzML to mzDuck conversion."""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import duckdb

from .errors import UsageError
from .export_mgf import rt_to_seconds
from .schema import (
    table_count,
    table_exists,
)
from .import_v3 import (
    DEFAULT_INTENSITY_MANTISSA_BITS,
    DEFAULT_MZ_MANTISSA_BITS,
    convert_mzml_to_mzduck_v3,
    mantissa_bits_name,
)
from .parquet_v3 import convert_mzml_to_parquet_v3


def convert_mzml_to_mzduck(
    mzml_path,
    output_path,
    *,
    overwrite=False,
    batch_size=5000,
    duckdb_compression="auto",
    duckdb_compression_level=None,
    index=(),
    index_scan=False,
    index_scan_number=False,
    compute_sha256=True,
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
    issue_mode="warn",
    round_intensity=True,
    mz_precision=32,
    intensity_precision=32,
    mz_mantissa_bits=DEFAULT_MZ_MANTISSA_BITS,
    intensity_mantissa_bits=DEFAULT_INTENSITY_MANTISSA_BITS,
    _temporary_output=False,
):
    """Convert one mzML run into a schema-v4 mzDuck database."""
    indexes = list(index or ())
    if index_scan or index_scan_number:
        indexes.append("scan")
    result = convert_mzml_to_mzduck_v3(
        mzml_path,
        output_path,
        overwrite=overwrite,
        batch_size=batch_size,
        duckdb_compression=duckdb_compression,
        duckdb_compression_level=duckdb_compression_level,
        indexes=indexes,
        compute_sha256=compute_sha256,
        ms2_mgf_only=ms2_mgf_only,
        no_ms1=no_ms1,
        ms2_only=ms2_only,
        ms1_only=ms1_only,
        start_scan=start_scan,
        end_scan=end_scan,
        start_index=start_index,
        end_index=end_index,
        no_chromatograms=no_chromatograms,
        chromatograms_only=chromatograms_only,
        issue_mode=issue_mode,
        round_intensity=round_intensity,
        mz_precision=mz_precision,
        intensity_precision=intensity_precision,
        mz_mantissa_bits=mz_mantissa_bits,
        intensity_mantissa_bits=intensity_mantissa_bits,
        _temporary_output=_temporary_output,
    )
    return result.path


def coerce_optional_scan(name, value):
    if value is None:
        return None
    try:
        scan = int(value)
    except (TypeError, ValueError) as exc:
        raise UsageError(f"{name} must be an integer: {value!r}") from exc
    if scan < 0:
        raise UsageError(f"{name} must be non-negative: {scan}")
    return scan


def is_supported_mzml_path(source: Path):
    text = source.name.lower()
    return text.endswith(".mzml") or text.endswith(".mzml.gz")


def convert_mzml_to_parquet(
    mzml_path,
    output_path,
    *,
    overwrite=False,
    batch_size=5000,
    parquet_compression="zstd",
    parquet_compression_level=6,
    parquet_v2=True,
    round_intensity=True,
    mz_precision=32,
    intensity_precision=32,
    mz_mantissa_bits=DEFAULT_MZ_MANTISSA_BITS,
    intensity_mantissa_bits=DEFAULT_INTENSITY_MANTISSA_BITS,
    index=(),
    index_scan=False,
    index_scan_number=False,
    compute_sha256=True,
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
    issue_mode="warn",
    zip_output=False,
):
    indexes = list(index or ())
    if index_scan or index_scan_number:
        indexes.append("scan")
    result = convert_mzml_to_parquet_v3(
        mzml_path,
        output_path,
        overwrite=overwrite,
        batch_size=batch_size,
        parquet_compression=parquet_compression,
        parquet_compression_level=parquet_compression_level,
        parquet_v2=parquet_v2,
        round_intensity=round_intensity,
        mz_precision=mz_precision,
        intensity_precision=intensity_precision,
        mz_mantissa_bits=mz_mantissa_bits,
        intensity_mantissa_bits=intensity_mantissa_bits,
        compute_sha256=compute_sha256,
        indexes=indexes,
        issue_mode=issue_mode,
        ms2_mgf_only=ms2_mgf_only,
        no_ms1=no_ms1,
        ms2_only=ms2_only,
        ms1_only=ms1_only,
        start_scan=start_scan,
        end_scan=end_scan,
        start_index=start_index,
        end_index=end_index,
        no_chromatograms=no_chromatograms,
        chromatograms_only=chromatograms_only,
        zip_output=zip_output,
    )
    return result.path


def convert_mzml_to_mgf_parquet(
    mzml_path,
    output_path,
    *,
    overwrite=False,
    batch_size=5000,
    compression="zstd",
    compression_level=6,
    parquet_v2=True,
    round_intensity=True,
    mz_precision=32,
    intensity_precision=32,
    mz_mantissa_bits=DEFAULT_MZ_MANTISSA_BITS,
    intensity_mantissa_bits=DEFAULT_INTENSITY_MANTISSA_BITS,
    start_scan=None,
    end_scan=None,
    _return_issue_count=False,
):
    source = Path(mzml_path)
    output = Path(output_path)
    validate_input_source(source)
    validate_file_output_target(output, overwrite=overwrite)
    if batch_size < 1:
        raise UsageError("batch_size must be >= 1")
    compression = validate_compression(compression)
    compression_level = validate_compression_level(compression_level)
    start_scan = coerce_optional_scan("start_scan", start_scan)
    end_scan = coerce_optional_scan("end_scan", end_scan)
    if start_scan is not None and end_scan is not None and start_scan > end_scan:
        raise UsageError("--start-scan cannot be greater than --end-scan")

    temp_db = output.with_name(f".{output.name}.mgf-source.{uuid.uuid4().hex}.mzduck")
    temp_output = output.with_name(
        f".{output.name}.mgf-staging.{uuid.uuid4().hex}.parquet"
    )
    unresolved_errors = 0
    issue_messages = []
    try:
        try:
            convert_mzml_to_mzduck(
                source,
                temp_db,
                overwrite=True,
                batch_size=batch_size,
                duckdb_compression="auto",
                compute_sha256=False,
                ms2_mgf_only=True,
                round_intensity=round_intensity,
                mz_precision=mz_precision,
                intensity_precision=intensity_precision,
                mz_mantissa_bits=mz_mantissa_bits,
                intensity_mantissa_bits=intensity_mantissa_bits,
                start_scan=start_scan,
                end_scan=end_scan,
                _temporary_output=True,
            )
        except ValueError as exc:
            if str(exc) in {
                "No spectra matched the requested mzDuck import options",
                "No spectra or chromatograms matched the requested import options",
            }:
                raise ValueError(
                    "Selected mzML spectra do not contain any MS2 spectra for mzml-mgf export"
                ) from exc
            raise
        conn = duckdb.connect(str(temp_db), read_only=True)
        try:
            if not table_exists(conn, "mgf") or table_count(conn, "mgf") == 0:
                raise ValueError(
                    "Selected mzML spectra do not contain any MS2 spectra for mzml-mgf export"
                )
            metadata = dict(conn.execute("SELECT key, value FROM run_metadata").fetchall())
            unresolved_errors = int(metadata.get("unresolved_error_count") or 0)
            issue_messages = conn.execute(
                "SELECT code, message FROM import_issues WHERE NOT resolved ORDER BY issue_index"
            ).fetchall()
            metadata["mgf_title_source"] = mgf_parquet_title_source(output)
            copy_query_to_parquet(
                conn,
                mgf_parquet_projection_query(metadata),
                temp_output,
                compression=compression,
                compression_level=compression_level,
                parquet_v2=parquet_v2,
                kv_metadata={
                    "mzduck_mgf_schema_version": "2",
                    "mzduck_parquet_version": "v2" if parquet_v2 else "v1",
                    "mzduck_round_intensity": str(bool(round_intensity)).lower(),
                    "mzduck_mz_dtype": f"float{int(mz_precision)}",
                    "mzduck_intensity_dtype": f"float{int(intensity_precision)}",
                    "mzduck_mz_mantissa_bits": mantissa_bits_name(mz_mantissa_bits),
                    "mzduck_intensity_mantissa_bits": mantissa_bits_name(intensity_mantissa_bits),
                },
            )
        finally:
            conn.close()
        os.replace(temp_output, output)
    finally:
        safe_remove_database_artifacts(temp_db)
        safe_unlink(temp_output)
    if _return_issue_count:
        return output, unresolved_errors, issue_messages
    return output


def safe_unlink(path: Path):
    try:
        path.unlink()
    except FileNotFoundError:
        pass


def safe_remove_database_artifacts(path: Path):
    safe_unlink(path)
    safe_unlink(Path(str(path) + ".wal"))
    safe_unlink(Path(str(path) + ".tmp"))


def validate_input_source(source: Path):
    if not is_supported_mzml_path(source):
        raise UsageError(f"Unsupported input format for mzDuck conversion: {source}")
    if not source.exists():
        raise FileNotFoundError(f"Input mzML does not exist: {source}")
    if not source.is_file():
        raise UsageError(f"Input mzML is not a file: {source}")


def validate_file_output_target(output: Path, *, overwrite: bool):
    if output.exists():
        if output.is_dir():
            raise FileExistsError(f"Output already exists and is a directory: {output}")
        if not overwrite:
            raise FileExistsError(f"Output already exists: {output}")
    parent = output.parent or Path(".")
    if not parent.exists():
        raise FileNotFoundError(f"Output directory does not exist: {parent}")


def copy_query_to_parquet(
    conn,
    query: str,
    output_path: Path,
    *,
    compression: str,
    compression_level: int,
    parquet_v2: bool = True,
    kv_metadata: dict[str, str] | None = None,
):
    sql = (
        f"COPY ({query}) TO '{duckdb_sql_string(output_path)}' "
        f"({parquet_copy_options(compression, compression_level, parquet_v2=parquet_v2, kv_metadata=kv_metadata)})"
    )
    conn.execute(sql)


def mgf_parquet_projection_query(metadata: dict[str, str]) -> str:
    title_source = metadata.get("mgf_title_source") or "mzduck"
    if metadata.get("schema_version") in {"3", "4"}:
        mz_precision = metadata.get("mz_array_precision")
        intensity_precision = metadata.get("intensity_array_precision")
        mz_array = mgf_parquet_array_expression("mz", mz_precision)
        intensity_array = mgf_parquet_array_expression("intensity", intensity_precision)
        return f"""
            SELECT
                spectrum_index,
                scan_number,
                source_index,
                precursor_mz,
                precursor_intensity,
                precursor_charge,
                '{duckdb_sql_string(title_source)}' AS title,
                CAST(rt_seconds AS DOUBLE) AS rt_seconds,
                {mz_array} AS mz_array,
                {intensity_array} AS intensity_array
            FROM mgf
            ORDER BY spectrum_index
        """
    rt_unit = metadata.get("rt_unit") or ""
    rt_seconds_expr = mgf_parquet_rt_seconds_expression(rt_unit)
    return f"""
        SELECT
            scan_number,
            source_index,
            precursor_mz,
            precursor_intensity,
            precursor_charge,
            '{duckdb_sql_string(title_source)}' AS title,
            {rt_seconds_expr} AS rt_seconds,
            mz_array,
            intensity_array
        FROM mgf
        ORDER BY scan_number
    """


def mgf_parquet_array_expression(prefix: str, precision: str | None):
    value = f"COALESCE({prefix}_f32, {prefix}_f64)"
    if precision == "float32":
        return f"CAST({value} AS FLOAT[])"
    if precision == "float64":
        return f"CAST({value} AS DOUBLE[])"
    return value


def mgf_parquet_title_source(output: Path) -> str:
    name = output.name
    if name.lower().endswith(".mgf.parquet"):
        source = name[: -len(".mgf.parquet")]
        if source:
            return source
    return output.stem


def mgf_parquet_rt_seconds_expression(rt_unit: str) -> str:
    seconds_per_unit = rt_to_seconds(1.0, rt_unit)
    if seconds_per_unit == 1.0:
        return "CAST(rt AS DOUBLE)"
    return f"CAST(rt AS DOUBLE) * {format(float(seconds_per_unit), '.15g')}"


def parquet_copy_options(
    compression: str,
    compression_level: int,
    *,
    parquet_v2: bool = True,
    kv_metadata: dict[str, str] | None = None,
):
    options = ["FORMAT PARQUET", f"PARQUET_VERSION '{'V2' if parquet_v2 else 'V1'}'"]
    compression = validate_compression(compression)
    if compression == "zstd":
        options.append("COMPRESSION 'zstd'")
        options.append(f"COMPRESSION_LEVEL {int(compression_level)}")
    elif compression == "uncompressed":
        options.append("COMPRESSION 'uncompressed'")
    if kv_metadata:
        entries = ", ".join(
            f"{key}: '{duckdb_sql_string(value)}'" for key, value in kv_metadata.items()
        )
        options.append(f"KV_METADATA {{{entries}}}")
    return ", ".join(options)


def duckdb_sql_string(value):
    return str(value).replace("'", "''")


def validate_compression(value):
    compression = str(value).lower()
    if compression not in {"zstd", "uncompressed"}:
        raise UsageError(
            "compression must be one of {'zstd', 'uncompressed'}, "
            f"got {value!r}"
        )
    return compression


def validate_compression_level(value):
    try:
        level = int(value)
    except (TypeError, ValueError) as exc:
        raise UsageError(
            f"compression_level must be a non-negative integer: {value!r}"
        ) from exc
    if level < 0:
        raise UsageError(f"compression_level must be non-negative: {level}")
    return level
