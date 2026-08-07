"""MGF export for mzDuck."""

from __future__ import annotations

from pathlib import Path
import os
import uuid

import duckdb

from .reconstruction import mgf_title_for_scan
from .schema import table_exists
from .schema import schema_version

SELF_DESCRIBING_MGF_PARQUET_COLUMNS = {
    "scan_number",
    "title",
    "rt_seconds",
    "precursor_mz",
    "precursor_intensity",
    "precursor_charge",
    "mz_array",
    "intensity_array",
}
SELF_DESCRIBING_MGF_PARQUET_IDENTITY_COLUMNS = {"spectrum_index", "source_index"}

SELF_DESCRIBING_MGF_PARQUET_ERROR = (
    "Parquet input for export-mgf is supported only for self-describing "
    "mzduck mzml-mgf parquet output"
)
PARQUET_MAGIC = b"PAR1"


def is_parquet_file(input_path):
    """Return whether a regular file has the standard Parquet boundary magic."""
    path = Path(input_path)
    if not path.is_file() or path.stat().st_size < 8:
        return False
    with path.open("rb") as handle:
        if handle.read(4) != PARQUET_MAGIC:
            return False
        handle.seek(-4, os.SEEK_END)
        return handle.read(4) == PARQUET_MAGIC


def rt_to_seconds(value, unit):
    if value is None:
        return None
    unit = (unit or "").lower()
    if unit in {"minute", "minutes", "min", "mins"}:
        return float(value) * 60.0
    if unit in {"second", "seconds", "sec", "secs", "s"}:
        return float(value)
    raise ValueError(f"Cannot convert retention time unit to seconds: {unit!r}")


def format_float(value):
    return format(float(value), ".15g")


def ensure_output_path(output_path, *, overwrite=False):
    path = Path(output_path)
    if path.exists():
        if not overwrite:
            raise FileExistsError(f"Output already exists: {path}")
        path.unlink()
    if path.parent and not path.parent.exists():
        raise FileNotFoundError(f"Output directory does not exist: {path.parent}")
    return path


def ensure_input_file(input_path):
    path = Path(input_path)
    if not path.exists():
        raise FileNotFoundError(f"Input file does not exist: {path}")
    if not path.is_file():
        raise ValueError(f"Input path is not a file: {path}")
    return path


def write_mgf_record(
    handle,
    *,
    title,
    rt_seconds,
    precursor_mz,
    precursor_intensity,
    precursor_charge,
    mz_array,
    intensity_array,
):
    handle.write("BEGIN IONS\n")
    handle.write(f"TITLE={title}\n")
    if precursor_mz is not None:
        pepmass = format_float(precursor_mz)
        if precursor_intensity is not None:
            pepmass += " " + format_float(precursor_intensity)
        handle.write(f"PEPMASS={pepmass}\n")
    if precursor_charge is not None:
        charge = int(precursor_charge)
        sign = "+" if charge >= 0 else "-"
        handle.write(f"CHARGE={abs(charge)}{sign}\n")
    if rt_seconds is not None:
        handle.write(f"RTINSECONDS={format_float(rt_seconds)}\n")
    for mz, intensity in zip(mz_array, intensity_array):
        handle.write(f"{format_float(mz)} {format_float(intensity)}\n")
    handle.write("END IONS\n\n")


def title_from_parquet(
    title_source,
    scan_number,
    fallback_index,
    precursor_charge,
    *,
    unique_scan,
):
    charge = int(precursor_charge) if precursor_charge is not None else 0
    if title_source:
        for number in (scan_number, fallback_index):
            if number is None:
                continue
            expected_suffix = f".{int(number)}.{int(number)}.{charge}"
            if str(title_source).endswith(expected_suffix):
                return str(title_source)
    number = scan_number if unique_scan else fallback_index
    source = title_source or "mzduck"
    return f"{source}.{int(number)}.{int(number)}.{charge}"


def export_mgf(conn, output_path, *, overwrite=False):
    if not table_exists(conn, "mgf"):
        raise ValueError("This mzDuck file does not contain an mgf table")

    if schema_version(conn) in {"3", "4"}:
        return export_mgf_v3(conn, output_path, overwrite=overwrite)

    path = ensure_output_path(output_path, overwrite=overwrite)
    metadata = dict(conn.execute("SELECT key, value FROM run_metadata").fetchall())
    rt_unit = metadata.get("rt_unit")
    cursor = conn.execute(
        """
        SELECT
            scan_number,
            rt,
            precursor_mz,
            precursor_intensity,
            precursor_charge,
            mz_array,
            intensity_array
        FROM mgf
        ORDER BY scan_number
        """
    )

    with path.open("w", encoding="utf-8", newline="\n") as handle:
        while True:
            row = cursor.fetchone()
            if row is None:
                break
            (
                scan_number,
                rt,
                precursor_mz,
                precursor_intensity,
                precursor_charge,
                mz_array,
                intensity_array,
            ) = row
            title = mgf_title_for_scan(metadata, scan_number, precursor_charge)
            write_mgf_record(
                handle,
                title=title,
                rt_seconds=rt_to_seconds(rt, rt_unit),
                precursor_mz=precursor_mz,
                precursor_intensity=precursor_intensity,
                precursor_charge=precursor_charge,
                mz_array=mz_array,
                intensity_array=intensity_array,
            )
    return path


def export_mgf_v3(conn, output_path, *, overwrite=False):
    if conn.execute("SELECT COUNT(*) FROM mgf").fetchone()[0] == 0:
        raise ValueError("This mzDuck file does not contain any MGF-compatible spectra")
    final_path = Path(output_path)
    if final_path.exists() and not overwrite:
        raise FileExistsError(f"Output already exists: {final_path}")
    if not final_path.parent.exists():
        raise FileNotFoundError(f"Output directory does not exist: {final_path.parent}")
    staging = final_path.with_name(f".{final_path.name}.staging.{uuid.uuid4().hex}")
    metadata = dict(conn.execute("SELECT key, value FROM run_metadata").fetchall())
    relation = conn.execute(
        "SELECT table_type FROM information_schema.tables WHERE table_schema='main' AND table_name='mgf'"
    ).fetchone()[0]
    if str(relation).upper() == "VIEW":
        query = """
            WITH first_precursor AS (
                SELECT p.*, row_number() OVER (PARTITION BY owner_index ORDER BY precursor_ordinal) AS owner_rank
                FROM precursors p WHERE owner_kind=1
            ), first_ion AS (
                SELECT i.*, row_number() OVER (PARTITION BY owner_index, precursor_ordinal ORDER BY ion_ordinal) AS precursor_rank
                FROM selected_ions i WHERE owner_kind=1
            )
            SELECT s.spectrum_index, s.scan_number, s.rt_seconds,
                   COALESCE(i.mz, p.isolation_target_mz), i.intensity, i.charge,
                   d.mz_f32, d.mz_f64, d.intensity_f32, d.intensity_f64
            FROM spectra s JOIN spectrum_data d USING (spectrum_index)
            LEFT JOIN first_precursor p ON p.owner_index=s.spectrum_index AND p.owner_rank=1
            LEFT JOIN first_ion i ON i.owner_index=s.spectrum_index AND i.precursor_ordinal=p.precursor_ordinal AND i.precursor_rank=1
            WHERE s.ms_level=2 AND s.representation=1
            ORDER BY s.spectrum_index
        """
    else:
        query = """
            SELECT spectrum_index, scan_number, rt_seconds, precursor_mz,
                   precursor_intensity, precursor_charge, mz_f32, mz_f64,
                   intensity_f32, intensity_f64
            FROM mgf ORDER BY spectrum_index
        """
    duplicate_scans = {
        row[0]
        for row in conn.execute(
            "SELECT scan_number FROM mgf WHERE scan_number IS NOT NULL GROUP BY scan_number HAVING COUNT(*) > 1"
        ).fetchall()
    }
    cursor = conn.execute(query)
    try:
        with staging.open("w", encoding="utf-8", newline="\n") as handle:
            while True:
                row = cursor.fetchone()
                if row is None:
                    break
                spectrum_index, scan_number, rt_seconds, precursor_mz, precursor_intensity, precursor_charge, mz_f32, mz_f64, intensity_f32, intensity_f64 = row
                mz_array = mz_f32 if mz_f32 is not None else mz_f64
                intensity_array = intensity_f32 if intensity_f32 is not None else intensity_f64
                if mz_array is None or intensity_array is None:
                    raise ValueError(f"Spectrum {spectrum_index} has an unavailable primary array")
                if len(mz_array) != len(intensity_array):
                    raise ValueError(f"Spectrum {spectrum_index} has mismatched primary arrays")
                unique_scan = scan_number is not None and scan_number not in duplicate_scans
                number = scan_number if unique_scan else spectrum_index
                charge = int(precursor_charge) if precursor_charge is not None else 0
                source = metadata.get("mgf_title_source") or "mzduck"
                write_mgf_record(
                    handle,
                    title=f"{source}.{number}.{number}.{charge}",
                    rt_seconds=rt_seconds,
                    precursor_mz=precursor_mz,
                    precursor_intensity=precursor_intensity,
                    precursor_charge=precursor_charge,
                    mz_array=mz_array,
                    intensity_array=intensity_array,
                )
        os.replace(staging, final_path)
    except Exception:
        try:
            staging.unlink()
        except FileNotFoundError:
            pass
        raise
    return final_path


def export_mgf_parquet(parquet_path, output_path, *, overwrite=False):
    parquet = ensure_input_file(parquet_path)
    conn = duckdb.connect()
    try:
        columns = validate_self_describing_mgf_parquet(conn, parquet)
        path = ensure_output_path(output_path, overwrite=overwrite)
        fallback_column = "spectrum_index" if "spectrum_index" in columns else "source_index"
        duplicate_scans = {
            row[0]
            for row in conn.execute(
                "SELECT scan_number FROM read_parquet(?) "
                "WHERE scan_number IS NOT NULL GROUP BY scan_number HAVING COUNT(*) > 1",
                [str(parquet)],
            ).fetchall()
        }
        cursor = conn.execute(
            f"""
            SELECT
                scan_number,
                {fallback_column} AS fallback_index,
                title,
                rt_seconds,
                precursor_mz,
                precursor_intensity,
                precursor_charge,
                mz_array,
                intensity_array
            FROM read_parquet(?)
            ORDER BY fallback_index
            """,
            [str(parquet)],
        )
        with path.open("w", encoding="utf-8", newline="\n") as handle:
            while True:
                row = cursor.fetchone()
                if row is None:
                    break
                (
                    scan_number,
                    fallback_index,
                    title_source,
                    rt_seconds,
                    precursor_mz,
                    precursor_intensity,
                    precursor_charge,
                    mz_array,
                    intensity_array,
                ) = row
                write_mgf_record(
                    handle,
                    title=title_from_parquet(
                        title_source,
                        scan_number,
                        fallback_index,
                        precursor_charge,
                        unique_scan=(
                            scan_number is not None and scan_number not in duplicate_scans
                        ),
                    ),
                    rt_seconds=rt_seconds,
                    precursor_mz=precursor_mz,
                    precursor_intensity=precursor_intensity,
                    precursor_charge=precursor_charge,
                    mz_array=mz_array,
                    intensity_array=intensity_array,
                )
    finally:
        conn.close()
    return path


def validate_self_describing_mgf_parquet(conn, parquet_path: Path):
    columns = {
        row[0]
        for row in conn.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)",
            [str(parquet_path)],
        ).fetchall()
    }
    missing = SELF_DESCRIBING_MGF_PARQUET_COLUMNS - columns
    if missing:
        raise ValueError(
            f"{SELF_DESCRIBING_MGF_PARQUET_ERROR}; missing column(s): "
            + ", ".join(sorted(missing))
        )
    if not (columns & SELF_DESCRIBING_MGF_PARQUET_IDENTITY_COLUMNS):
        raise ValueError(
            f"{SELF_DESCRIBING_MGF_PARQUET_ERROR}; missing identity column "
            "(spectrum_index or source_index)"
        )
    identity_column = "spectrum_index" if "spectrum_index" in columns else "source_index"
    invalid_identity = conn.execute(
        f"SELECT COUNT(*) - COUNT(DISTINCT {identity_column}) FROM read_parquet(?)",
        [str(parquet_path)],
    ).fetchone()[0]
    if invalid_identity:
        raise ValueError(
            f"{SELF_DESCRIBING_MGF_PARQUET_ERROR}; {identity_column} must be "
            "non-null and unique"
        )
    mismatched = conn.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE len(mz_array) != len(intensity_array)
        """,
        [str(parquet_path)],
    ).fetchone()[0]
    if mismatched:
        raise ValueError(
            f"{SELF_DESCRIBING_MGF_PARQUET_ERROR}; "
            f"{mismatched} spectra have mismatched mz/intensity arrays"
        )
    return columns
