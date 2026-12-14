"""Public mzDuck file API."""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

import numpy as np

from .container import open_container
from .export_mgf import export_mgf
from .export_mzml import export_mzml, v2_ms2_storage
from .import_mzml import convert_mzml_to_mzduck
from .import_v3 import DEFAULT_INTENSITY_MANTISSA_BITS, DEFAULT_MZ_MANTISSA_BITS
from .reconstruction import (
    mgf_title_for_scan,
    promote_structural_scan_fields,
    reconstruct_filter_string,
    reconstruct_text_field,
)
from .schema import (
    msn_levels_present,
    msn_table_name,
    quote_identifier,
    schema_version,
    table_exists,
    validate_required_schema,
)
from .schema_v3 import enum_name


class AmbiguousLookupError(LookupError):
    """Raised when a lookup expected one entity but matched several."""


class MzDuckFile:
    """Read/write access to a .mzduck file."""

    def __init__(self, path, conn, *, read_only=True, cleanup=None, container_format="duckdb", manifest=None):
        self.path = Path(path)
        self.conn = conn
        self.read_only = read_only
        self._cleanup = cleanup
        self.container_format = container_format
        self.manifest = manifest

    @classmethod
    def from_mzml(
        cls,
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
    ) -> "MzDuckFile":
        output = convert_mzml_to_mzduck(
            mzml_path,
            output_path,
            overwrite=overwrite,
            batch_size=batch_size,
            duckdb_compression=duckdb_compression,
            duckdb_compression_level=duckdb_compression_level,
            index=index,
            index_scan=index_scan,
            index_scan_number=index_scan_number,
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
        )
        return cls.open(output, read_only=False)

    @classmethod
    def open(cls, path, read_only=True) -> "MzDuckFile":
        db_path = Path(path)
        if not db_path.exists():
            raise FileNotFoundError(f"mzDuck file does not exist: {db_path}")
        conn, cleanup, container_format, manifest = open_container(db_path, read_only=read_only)
        try:
            validate_required_schema(conn)
        except Exception:
            conn.close()
            if cleanup is not None:
                cleanup.cleanup()
            raise
        return cls(
            db_path,
            conn,
            read_only=read_only,
            cleanup=cleanup,
            container_format=container_format,
            manifest=manifest,
        )

    def to_mgf(self, output_path, *, overwrite=False):
        """Export the stored MGF compatibility contract to MGF format."""
        return export_mgf(self.conn, output_path, overwrite=overwrite)

    def to_mzml(
        self,
        output_path,
        *,
        overwrite=False,
        mz_precision=None,
        intensity_precision=None,
    ):
        """Export to mzML format using psims."""
        return export_mzml(
            self.conn,
            output_path,
            overwrite=overwrite,
            mz_precision=mz_precision,
            intensity_precision=intensity_precision,
        )

    def get_spectrum(self, scan_number) -> dict:
        """Get one spectrum by mzML scan number."""
        scan_number = int(scan_number)
        if schema_version(self.conn) in {"3", "4"}:
            table = "spectra" if table_exists(self.conn, "spectra") else "mgf"
            rows = self.conn.execute(
                f"SELECT spectrum_index FROM {table} WHERE scan_number = ? ORDER BY spectrum_index",
                [scan_number],
            ).fetchall()
            if not rows:
                raise KeyError(f"No spectrum with scan_number={scan_number}")
            if len(rows) > 1:
                raise AmbiguousLookupError(
                    f"Multiple spectra have scan_number={scan_number}: "
                    + ", ".join(str(row[0]) for row in rows)
                )
            return self.get_spectrum_by_index(rows[0][0])
        meta = self.metadata()
        is_v2_ms2 = v2_ms2_storage(self.conn)
        if is_v2_ms2:
            result = self._get_ms2_spectrum_v2(scan_number)
            if result is not None:
                return finalize_spectrum(
                    result,
                    meta,
                    overrides=self._text_overrides(scan_number),
                    extra_params=self._extra_params(scan_number),
                )

        if table_exists(self.conn, "mgf"):
            result = self._get_ms2_spectrum_v1(scan_number)
            if result is not None:
                return finalize_spectrum(
                    result,
                    meta,
                    overrides=self._text_overrides(scan_number),
                    extra_params=self._extra_params(scan_number),
                )

        if table_exists(self.conn, "ms1_spectra"):
            result = self._fetch_one("ms1_spectra", scan_number)
            if result is not None:
                return finalize_spectrum(
                    result,
                    meta,
                    overrides=self._text_overrides(scan_number),
                    extra_params=self._extra_params(scan_number),
                )

        for level in msn_levels_present(self.conn):
            result = self._fetch_one(msn_table_name(level), scan_number)
            if result is not None:
                return finalize_spectrum(
                    result,
                    meta,
                    overrides=self._text_overrides(scan_number),
                    extra_params=self._extra_params(scan_number),
                )

        raise KeyError(f"No spectrum with scan_number={scan_number}")

    def get_spectrum_by_index(self, spectrum_index) -> dict:
        """Get one spectrum by its dense zero-based entity index."""
        spectrum_index = int(spectrum_index)
        if schema_version(self.conn) in {"3", "4"}:
            if table_exists(self.conn, "spectra"):
                return get_spectrum_v3(self.conn, spectrum_index, self.metadata())
            if table_exists(self.conn, "mgf"):
                return get_compact_spectrum_v3(self.conn, spectrum_index, self.metadata())
        for record in self.iter_spectra():
            if record.get("spectrum_index") == spectrum_index:
                return record
        raise KeyError(f"No spectrum with spectrum_index={spectrum_index}")

    def get_spectrum_by_id(self, native_id) -> dict:
        """Get one spectrum by an exact, uniquely matching native ID."""
        native_id = str(native_id)
        if schema_version(self.conn) in {"3", "4"} and table_exists(
            self.conn, "spectrum_id_index"
        ):
            indices = self.conn.execute(
                "SELECT spectrum_index FROM spectrum_id_index "
                "WHERE native_id=? ORDER BY spectrum_index",
                [native_id],
            ).fetchall()
            if len(indices) > 1:
                raise AmbiguousLookupError(f"Multiple spectra have id={native_id!r}")
            if indices:
                return self.get_spectrum_by_index(indices[0][0])
            if self.metadata().get("id_index_complete") == "true":
                raise KeyError(f"No spectrum with id={native_id!r}")
        matches = [record for record in self.iter_spectra() if record.get("id") == native_id]
        if not matches:
            raise KeyError(f"No spectrum with id={native_id!r}")
        if len(matches) > 1:
            raise AmbiguousLookupError(f"Multiple spectra have id={native_id!r}")
        return matches[0]

    def iter_spectra(self):
        """Iterate spectra in dense entity-index order."""
        version = schema_version(self.conn)
        if version in {"3", "4"}:
            table = "spectra" if table_exists(self.conn, "spectra") else "mgf"
            indices = self.conn.execute(
                f"SELECT spectrum_index FROM {table} ORDER BY spectrum_index"
            ).fetchall()
            for (index,) in indices:
                yield self.get_spectrum_by_index(index)
            return
        rows = []
        if table_exists(self.conn, "ms1_spectra"):
            rows.extend(self.conn.execute("SELECT source_index, scan_number FROM ms1_spectra").fetchall())
        if table_exists(self.conn, "mgf"):
            rows.extend(self.conn.execute("SELECT source_index, scan_number FROM mgf").fetchall())
        for level in msn_levels_present(self.conn):
            rows.extend(
                self.conn.execute(
                    f"SELECT source_index, scan_number FROM {msn_table_name(level)}"
                ).fetchall()
            )
        for index, (_, scan_number) in enumerate(sorted(rows, key=lambda row: (row[0] is None, row[0], row[1]))):
            record = self.get_spectrum(scan_number)
            record.setdefault("spectrum_index", index)
            yield record

    def get_chromatogram_by_index(self, chromatogram_index) -> dict:
        """Get one chromatogram by dense zero-based entity index."""
        if schema_version(self.conn) not in {"3", "4"} or not table_exists(self.conn, "chromatograms"):
            raise KeyError(f"No chromatogram with chromatogram_index={chromatogram_index}")
        return get_chromatogram_v3(self.conn, int(chromatogram_index), self.metadata())

    def get_chromatogram_by_id(self, native_id) -> dict:
        matches = [record for record in self.iter_chromatograms() if record.get("id") == str(native_id)]
        if not matches:
            raise KeyError(f"No chromatogram with id={native_id!r}")
        if len(matches) > 1:
            raise AmbiguousLookupError(f"Multiple chromatograms have id={native_id!r}")
        return matches[0]

    def iter_chromatograms(self):
        if schema_version(self.conn) not in {"3", "4"} or not table_exists(self.conn, "chromatograms"):
            return
        for (index,) in self.conn.execute(
            "SELECT chromatogram_index FROM chromatograms ORDER BY chromatogram_index"
        ).fetchall():
            yield self.get_chromatogram_by_index(index)

    def _get_ms2_spectrum_v2(self, scan_number):
        cursor = self.conn.execute(
            """
            SELECT
                m.scan_number,
                m.source_index,
                d.instrument_configuration_ref,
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
            WHERE m.scan_number = ?
            """,
            [scan_number],
        )
        row = cursor.fetchone()
        if row is None:
            return None
        columns = [item[0] for item in cursor.description]
        return dict(zip(columns, row))

    def _get_ms2_spectrum_v1(self, scan_number):
        if schema_version(self.conn) == "2":
            cursor = self.conn.execute(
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
                    CAST(NULL AS DOUBLE) AS isolation_window_target,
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
                WHERE scan_number = ?
                """,
                [scan_number],
            )
        elif table_exists(self.conn, "ms2_spectra"):
            cursor = self.conn.execute(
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
                WHERE m.scan_number = ?
                """,
                [scan_number],
            )
        else:
            cursor = self.conn.execute(
                """
                SELECT
                    scan_number,
                    CAST(NULL AS INTEGER) AS source_index,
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
                WHERE scan_number = ?
                """,
                [scan_number],
            )
        row = cursor.fetchone()
        if row is None:
            return None
        columns = [item[0] for item in cursor.description]
        return dict(zip(columns, row))

    def _fetch_one(self, table_name, scan_number):
        cursor = self.conn.execute(
            f"SELECT * FROM {table_name} WHERE scan_number = ?",
            [scan_number],
        )
        row = cursor.fetchone()
        if row is None:
            return None
        columns = [item[0] for item in cursor.description]
        return dict(zip(columns, row))

    def _text_overrides(self, scan_number):
        if not table_exists(self.conn, "spectrum_text_overrides"):
            return {}
        rows = self.conn.execute(
            """
            SELECT field_name, value
            FROM spectrum_text_overrides
            WHERE scan_number = ?
            ORDER BY field_name
            """,
            [scan_number],
        ).fetchall()
        return {field_name: value for field_name, value in rows}

    def _extra_params(self, scan_number):
        if not table_exists(self.conn, "spectrum_extra_params"):
            return {}
        rows = self.conn.execute(
            """
            SELECT
                scope,
                ordinal,
                accession,
                name,
                value,
                unit_accession,
                unit_name,
                cv_ref
            FROM spectrum_extra_params
            WHERE scan_number = ?
            ORDER BY scope, ordinal
            """,
            [scan_number],
        ).fetchall()
        result = {}
        for scope, ordinal, accession, name, value, unit_accession, unit_name, cv_ref in rows:
            result.setdefault(scope, []).append(
                {
                    "scope": scope,
                    "ordinal": ordinal,
                    "accession": accession,
                    "name": name,
                    "value": value,
                    "unit_accession": unit_accession,
                    "unit_name": unit_name,
                    "cv_ref": cv_ref,
                }
            )
        return result

    def query(self, sql, parameters=None):
        """Run arbitrary SQL against the database."""
        return self.conn.execute(sql, parameters or [])

    def metadata(self) -> dict[str, str | None]:
        rows = self.conn.execute(
            "SELECT key, value FROM run_metadata ORDER BY key"
        ).fetchall()
        return {key: value for key, value in rows}

    def inspect(self) -> dict:
        if schema_version(self.conn) in {"3", "4"}:
            return inspect_v3(self)
        meta = self.metadata()
        registry = json.loads(meta.get("table_registry") or "[]")
        scan_range, rt_range = self._scan_and_rt_ranges()
        charge_distribution = {}
        precursor_mz_range = [None, None]
        if table_exists(self.conn, "mgf"):
            charge_distribution = dict(
                self.conn.execute(
                    """
                    SELECT COALESCE(CAST(precursor_charge AS VARCHAR), 'NULL'), COUNT(*)
                    FROM mgf
                    GROUP BY precursor_charge
                    ORDER BY precursor_charge
                    """
                ).fetchall()
            )
            precursor_mz_range = list(
                self.conn.execute(
                    "SELECT MIN(precursor_mz), MAX(precursor_mz) FROM mgf"
                ).fetchone()
            )
        return {
            "schema_version": meta.get("schema_version"),
            "source_filename": meta.get("source_filename"),
            "source_compression": meta.get("source_compression"),
            "run_id": meta.get("run_id"),
            "import_mode": meta.get("import_mode"),
            "container_format": meta.get("container_format"),
            "compaction_method": meta.get("compaction_method"),
            "total_spectrum_count": int(meta.get("total_spectrum_count") or 0),
            "total_peak_count": int(meta.get("total_peak_count") or 0),
            "spectrum_count": int(meta.get("spectrum_count") or 0),
            "peak_count": int(meta.get("peak_count") or 0),
            "ms1_spectrum_count": int(meta.get("ms1_spectrum_count") or 0),
            "ms1_peak_count": int(meta.get("ms1_peak_count") or 0),
            "ms2_spectrum_count": int(meta.get("ms2_spectrum_count") or 0),
            "ms2_peak_count": int(meta.get("ms2_peak_count") or 0),
            "mgf_spectrum_count": int(meta.get("mgf_spectrum_count") or 0),
            "mgf_peak_count": int(meta.get("mgf_peak_count") or 0),
            "scan_number_range": scan_range,
            "scan_numbers_contiguous": scan_numbers_contiguous(scan_range, meta),
            "rt_range": rt_range,
            "precursor_mz_range": precursor_mz_range,
            "charge_distribution": charge_distribution,
            "rt_unit": meta.get("rt_unit"),
            "polarity": meta.get("polarity"),
            "centroided": meta.get("centroided"),
            "ion_injection_time_unit": meta.get("ion_injection_time_unit"),
            "native_id_template": meta.get("native_id_template"),
            "spectrum_ref_template": meta.get("spectrum_ref_template"),
            "filter_string_encoding": meta.get("filter_string_encoding"),
            "mgf_title_template": meta.get("mgf_title_template"),
            "compression": meta.get("compression"),
            "compression_level": meta.get("compression_level"),
            "index_scan": meta.get("index_scan"),
            "mz_array_storage_dtype": meta.get("mz_array_storage_dtype"),
            "intensity_array_storage_dtype": meta.get(
                "intensity_array_storage_dtype"
            ),
            "tables": registry,
            "file_size": self.path.stat().st_size,
        }

    def _scan_and_rt_ranges(self):
        selects = []
        if table_exists(self.conn, "ms1_spectra"):
            selects.append("SELECT scan_number, rt FROM ms1_spectra")
        if table_exists(self.conn, "mgf"):
            selects.append("SELECT scan_number, rt FROM mgf")
        for level in msn_levels_present(self.conn):
            selects.append(f"SELECT scan_number, rt FROM {msn_table_name(level)}")
        if not selects:
            return [None, None], [None, None]
        row = self.conn.execute(
            "SELECT MIN(scan_number), MAX(scan_number), MIN(rt), MAX(rt) FROM ("
            + "\nUNION ALL\n".join(selects)
            + "\n) all_spectra"
        ).fetchone()
        return [row[0], row[1]], [row[2], row[3]]

    def close(self):
        """Close the database connection."""
        self.conn.close()
        if self._cleanup is not None:
            self._cleanup.cleanup()
            self._cleanup = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


def finalize_spectrum(result, metadata, *, overrides=None, extra_params=None):
    result = dict(result)
    overrides = overrides or {}
    result["title"] = result.get("title") or mgf_title_for_scan(
        metadata, result["scan_number"], result.get("precursor_charge")
    )
    result["native_id"] = result.get("native_id") or reconstruct_text_field(
        "native_id", result, metadata, override=overrides.get("native_id")
    )
    if result.get("spectrum_ref") is None:
        result["spectrum_ref"] = reconstruct_text_field(
            "spectrum_ref",
            result,
            metadata,
            override=overrides.get("spectrum_ref"),
        )
    if result.get("filter_string") is None:
        result["filter_string"] = reconstruct_text_field(
            "filter_string",
            result,
            metadata,
            override=overrides.get("filter_string"),
        )
    result["rt_unit"] = metadata.get("rt_unit")
    result["polarity"] = metadata.get("polarity") or None
    result["centroided"] = str(metadata.get("centroided", "")).lower() == "true"
    result["ion_injection_time_unit"] = metadata.get("ion_injection_time_unit")
    if extra_params:
        result["extra_params"] = extra_params
        promote_structural_scan_fields(result)
    if "mz_array" in result:
        result["mz"] = np.asarray(
            result["mz_array"],
            dtype=numpy_dtype_for_storage(metadata.get("mz_array_storage_dtype")),
        )
    if "intensity_array" in result:
        result["intensity"] = np.asarray(
            result["intensity_array"],
            dtype=numpy_dtype_for_storage(metadata.get("intensity_array_storage_dtype")),
        )
    return result


def fetch_dicts(conn, sql, parameters=None):
    cursor = conn.execute(sql, parameters or [])
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def fetch_one_dict(conn, sql, parameters=None):
    rows = fetch_dicts(conn, sql, parameters)
    return rows[0] if rows else None


def reconstruct_v3_id(row, metadata, *, kind="spectrum"):
    override = row.get("native_id_override")
    if override is not None:
        return override
    template = metadata.get("native_id_template" if kind == "spectrum" else "chromatogram_id_template")
    if not template:
        return None
    values = {
        "scan_number": row.get("scan_number"),
        "source_index": row.get("source_index"),
        "spectrum_index": row.get("spectrum_index"),
        "chromatogram_index": row.get("chromatogram_index"),
    }
    try:
        return template.format(**values)
    except (KeyError, TypeError, ValueError):
        return None


def parameter_value(row):
    return row.get(
        {
            "bool": "value_bool",
            "int": "value_int",
            "float": "value_float",
            "string": "value_string",
        }.get(row["value_type"], "value_string")
    )


def unit_object(row, prefix="unit"):
    unit = {
        "accession": row.get(f"{prefix}_accession"),
        "name": row.get(f"{prefix}_name"),
        "cv_ref": row.get(f"{prefix}_cv_ref"),
    }
    return unit if any(value is not None for value in unit.values()) else None


def param_object(row):
    return {
        "ordinal": row["param_ordinal"],
        "kind": row["param_kind"],
        "accession": row.get("accession"),
        "name": row["name"],
        "cv_ref": row.get("cv_ref"),
        "value": parameter_value(row),
        "value_type": row["value_type"],
        "value_xsd_type": row.get("value_xsd_type"),
        "unit": unit_object(row),
    }


def params_for_entity(conn, context, entity_index):
    if not table_exists(conn, "entity_params"):
        return []
    return fetch_dicts(
        conn,
        """
        SELECT * FROM entity_params
        WHERE context = ? AND entity_index = ?
        ORDER BY scope, parent_ordinal NULLS FIRST, owner_ordinal NULLS FIRST, param_ordinal
        """,
        [context, entity_index],
    )


def params_at(rows, scope, *, parent=None, owner=None):
    return [
        param_object(row)
        for row in rows
        if row["scope"] == scope
        and row.get("parent_ordinal") == parent
        and row.get("owner_ordinal") == owner
    ]


def array_payload(row, prefix, dtype):
    value = row.get(f"{prefix}_{dtype}")
    if value is None:
        return None
    if dtype in {"ascii", "raw"}:
        return bytes(value)
    return np.asarray(value, dtype={"f32": np.float32, "f64": np.float64, "i32": np.int32, "i64": np.int64}[dtype])


def definition_map(conn):
    if not table_exists(conn, "array_definitions"):
        return {}
    return {row["definition_id"]: row for row in fetch_dicts(conn, "SELECT * FROM array_definitions")}


def array_object(definition, ordinal, data, params=None):
    return {
        "ordinal": int(ordinal),
        "role": definition["role"],
        "accession": definition.get("accession"),
        "name": definition["name"],
        "nonstandard_name": definition.get("nonstandard_name"),
        "dtype": definition["physical_dtype"],
        "source_dtype_accession": definition.get("source_dtype_accession"),
        "unit": unit_object(definition),
        "data_processing_ref": definition.get("data_processing_ref"),
        "raw_encoding": json.loads(definition["raw_encoding_json"]) if definition.get("raw_encoding_json") else None,
        "data": data,
        "params": params or [],
    }


def entity_issues(conn, context, entity_index):
    if not table_exists(conn, "import_issues"):
        return []
    rows = fetch_dicts(
        conn,
        "SELECT * FROM import_issues WHERE context = ? AND (entity_index = ? OR entity_index IS NULL) ORDER BY issue_index",
        [context, entity_index],
    )
    for row in rows:
        for name in ("original_value_json", "repaired_value_json"):
            if row.get(name):
                row[name[:-5]] = json.loads(row[name])
    return rows


def get_spectrum_v3(conn, spectrum_index, metadata):
    spectrum = fetch_one_dict(
        conn, "SELECT * FROM spectra WHERE spectrum_index = ?", [spectrum_index]
    )
    if spectrum is None:
        raise KeyError(f"No spectrum with spectrum_index={spectrum_index}")
    data = fetch_one_dict(
        conn, "SELECT * FROM spectrum_data WHERE spectrum_index = ?", [spectrum_index]
    ) or {}
    definitions = definition_map(conn)
    param_rows = params_for_entity(conn, "spectrum", spectrum_index)
    arrays = []
    for role in ("mz", "intensity"):
        definition_id = data.get(f"{role}_definition_id")
        ordinal = data.get(f"{role}_array_ordinal")
        if definition_id is None or ordinal is None:
            continue
        definition = definitions[definition_id]
        payload = array_payload(data, role, definition["physical_dtype"])
        arrays.append(
            array_object(
                definition,
                ordinal,
                payload,
                params_at(param_rows, "binary_array", owner=ordinal),
            )
        )
    if table_exists(conn, "auxiliary_arrays"):
        for row in fetch_dicts(
            conn,
            "SELECT * FROM auxiliary_arrays WHERE owner_kind=1 AND owner_index=? ORDER BY array_ordinal",
            [spectrum_index],
        ):
            definition = definitions[row["definition_id"]]
            arrays.append(
                array_object(
                    definition,
                    row["array_ordinal"],
                    array_payload(row, "values", definition["physical_dtype"]),
                    params_at(param_rows, "binary_array", owner=row["array_ordinal"]),
                )
            )
    arrays.sort(key=lambda item: item["ordinal"])
    scans = build_scans_v3(conn, spectrum, param_rows)
    precursors = build_precursors_v3(conn, 1, spectrum_index, param_rows, metadata)
    native_id = reconstruct_v3_id(spectrum, metadata)
    record = {
        "spectrum_index": int(spectrum["spectrum_index"]),
        "source_index": int(spectrum["source_index"]),
        "id": native_id,
        "scan_number": spectrum.get("scan_number"),
        "ms_level": spectrum.get("ms_level"),
        "rt": spectrum.get("rt_seconds"),
        "rt_unit": "second",
        "polarity": enum_name("polarity", spectrum["polarity"]),
        "representation": enum_name("representation", spectrum["representation"]),
        "data_processing_ref": spectrum.get("data_processing_ref"),
        "source_file_ref": spectrum.get("source_file_ref"),
        "spot_id": spectrum.get("spot_id"),
        "summary": {
            "base_peak_mz": spectrum.get("base_peak_mz"),
            "base_peak_intensity": spectrum.get("base_peak_intensity"),
            "tic": spectrum.get("tic"),
            "lowest_mz": spectrum.get("lowest_mz"),
            "highest_mz": spectrum.get("highest_mz"),
            "default_array_length": spectrum.get("default_array_length"),
        },
        "scans": scans,
        "precursors": precursors,
        "arrays": arrays,
        "params": params_at(param_rows, "spectrum"),
        "issues": entity_issues(conn, "spectrum", spectrum_index),
    }
    add_legacy_spectrum_aliases(conn, record, metadata)
    if record["scans"] and record["scans"][0].get("filter_string") is None:
        value = reconstruct_filter_string(record, metadata)
        record["scans"][0]["filter_string"] = value
        record["filter_string"] = value
    return record


def build_scans_v3(conn, spectrum, param_rows):
    scans = []
    if not table_exists(conn, "scans"):
        return scans
    for row in fetch_dicts(
        conn, "SELECT * FROM scans WHERE spectrum_index=? ORDER BY scan_ordinal", [spectrum["spectrum_index"]]
    ):
        ordinal = row["scan_ordinal"]
        windows = []
        if table_exists(conn, "scan_windows"):
            for window in fetch_dicts(
                conn,
                "SELECT * FROM scan_windows WHERE spectrum_index=? AND scan_ordinal=? ORDER BY window_ordinal",
                [spectrum["spectrum_index"], ordinal],
            ):
                windows.append(
                    {
                        "ordinal": window["window_ordinal"],
                        "lower_mz": window.get("lower_mz"),
                        "upper_mz": window.get("upper_mz"),
                        "params": params_at(param_rows, "scan_window", parent=ordinal, owner=window["window_ordinal"]),
                    }
                )
        scans.append(
            {
                "ordinal": ordinal,
                "start_time": spectrum.get("rt_seconds") if ordinal == 0 else row.get("start_time_seconds"),
                "start_time_unit": "second",
                "instrument_configuration_ref": row.get("instrument_configuration_ref"),
                "filter_string": row.get("filter_string_override"),
                "ion_injection_time": row.get("ion_injection_time_ms"),
                "ion_injection_time_unit": "millisecond",
                "preset_scan_configuration": row.get("preset_scan_configuration"),
                "spectrum_ref": row.get("spectrum_ref"),
                "scan_windows": windows,
                "params": params_at(param_rows, "scan", owner=ordinal),
            }
        )
    return scans


def build_precursors_v3(conn, owner_kind, owner_index, param_rows, metadata):
    if not table_exists(conn, "precursors"):
        return []
    result = []
    for row in fetch_dicts(
        conn,
        "SELECT * FROM precursors WHERE owner_kind=? AND owner_index=? ORDER BY precursor_ordinal",
        [owner_kind, owner_index],
    ):
        ordinal = row["precursor_ordinal"]
        ions = []
        if table_exists(conn, "selected_ions"):
            for ion in fetch_dicts(
                conn,
                "SELECT * FROM selected_ions WHERE owner_kind=? AND owner_index=? AND precursor_ordinal=? ORDER BY ion_ordinal",
                [owner_kind, owner_index, ordinal],
            ):
                ions.append(
                    {
                        "ordinal": ion["ion_ordinal"], "mz": ion.get("mz"), "charge": ion.get("charge"),
                        "intensity": ion.get("intensity"), "intensity_unit": unit_object(ion, "intensity_unit"),
                        "params": params_at(param_rows, "selected_ion", parent=ordinal, owner=ion["ion_ordinal"]),
                    }
                )
        spectrum_ref = row.get("spectrum_ref_override")
        referenced_index = row.get("precursor_spectrum_index")
        if spectrum_ref is None and referenced_index is not None and table_exists(conn, "spectra"):
            target = fetch_one_dict(conn, "SELECT * FROM spectra WHERE spectrum_index=?", [referenced_index])
            if target:
                spectrum_ref = reconstruct_v3_id(target, metadata)
        result.append(
            {
                "ordinal": ordinal,
                "precursor_spectrum_index": referenced_index,
                "spectrum_ref": spectrum_ref,
                "source_file_ref": row.get("source_file_ref"),
                "external_spectrum_id": row.get("external_spectrum_id"),
                "isolation_window": {
                    "target_mz": row.get("isolation_target_mz"),
                    "lower_offset": row.get("isolation_lower_offset"),
                    "upper_offset": row.get("isolation_upper_offset"),
                    "params": params_at(param_rows, "isolation_window", owner=ordinal),
                },
                "selected_ions": ions,
                "activation": {
                    "collision_energy": row.get("collision_energy"),
                    "collision_energy_unit": unit_object(row, "collision_energy_unit"),
                    "params": params_at(param_rows, "activation", owner=ordinal),
                },
                "params": params_at(param_rows, "precursor", owner=ordinal),
            }
        )
    return result


def add_legacy_spectrum_aliases(conn, record, metadata):
    record["native_id"] = record["id"]
    record["centroided"] = record["representation"] == "centroid"
    record["ion_injection_time_unit"] = "millisecond"
    for key, value in record["summary"].items():
        record[key] = value
    mz = next((array for array in record["arrays"] if array["role"] == "mz"), None)
    intensity = next((array for array in record["arrays"] if array["role"] == "intensity"), None)
    if mz:
        record["mz"] = mz["data"]
        record["mz_array"] = mz["data"].tolist() if isinstance(mz["data"], np.ndarray) else mz["data"]
    if intensity:
        record["intensity"] = intensity["data"]
        record["intensity_array"] = intensity["data"].tolist() if isinstance(intensity["data"], np.ndarray) else intensity["data"]
    first_scan = record["scans"][0] if record["scans"] else {}
    record["instrument_configuration_ref"] = first_scan.get("instrument_configuration_ref")
    record["filter_string"] = first_scan.get("filter_string")
    record["ion_injection_time"] = first_scan.get("ion_injection_time")
    first_window = (first_scan.get("scan_windows") or [{}])[0]
    record["scan_window_lower"] = first_window.get("lower_mz")
    record["scan_window_upper"] = first_window.get("upper_mz")
    first_precursor = record["precursors"][0] if record["precursors"] else {}
    first_ion = (first_precursor.get("selected_ions") or [{}])[0]
    isolation = first_precursor.get("isolation_window") or {}
    activation = first_precursor.get("activation") or {}
    record["precursor_mz"] = first_ion.get("mz") if first_ion.get("mz") is not None else isolation.get("target_mz")
    record["precursor_charge"] = first_ion.get("charge")
    record["precursor_intensity"] = first_ion.get("intensity")
    record["spectrum_ref"] = first_precursor.get("spectrum_ref")
    record["precursor_scan_number"] = None
    record["isolation_window_target"] = isolation.get("target_mz")
    record["isolation_window_lower"] = isolation.get("lower_offset")
    record["isolation_window_upper"] = isolation.get("upper_offset")
    record["collision_energy"] = activation.get("collision_energy")
    methods = activation.get("params") or []
    record["activation_type"] = methods[0]["name"] if methods else None
    scan = record.get("scan_number")
    unique_scan = False
    if scan is not None:
        unique_scan = conn.execute("SELECT COUNT(*) FROM spectra WHERE scan_number=?", [scan]).fetchone()[0] == 1
    title_number = scan if unique_scan else record["spectrum_index"]
    charge = int(record["precursor_charge"]) if record.get("precursor_charge") is not None else 0
    source = metadata.get("mgf_title_source") or "mzduck"
    record["title"] = f"{source}.{title_number}.{title_number}.{charge}"
    extra = defaultdict(list)
    for scope_object in record.get("params", []):
        extra["spectrum"].append(scope_object)
    record["extra_params"] = dict(extra)


def get_compact_spectrum_v3(conn, spectrum_index, metadata):
    row = fetch_one_dict(conn, "SELECT * FROM mgf WHERE spectrum_index=?", [spectrum_index])
    if row is None:
        raise KeyError(f"No spectrum with spectrum_index={spectrum_index}")
    mz = np.asarray(row["mz_f32"], dtype=np.float32) if row.get("mz_f32") is not None else np.asarray(row.get("mz_f64") or [], dtype=np.float64)
    intensity = np.asarray(row["intensity_f32"], dtype=np.float32) if row.get("intensity_f32") is not None else np.asarray(row.get("intensity_f64") or [], dtype=np.float64)
    scan = row.get("scan_number")
    unique = scan is not None and conn.execute("SELECT COUNT(*) FROM mgf WHERE scan_number=?", [scan]).fetchone()[0] == 1
    number = scan if unique else spectrum_index
    charge = row.get("precursor_charge")
    source = metadata.get("mgf_title_source") or "mzduck"
    return {
        "spectrum_index": spectrum_index, "source_index": row["source_index"], "id": None,
        "native_id": None, "scan_number": scan, "ms_level": 2, "rt": row.get("rt_seconds"),
        "rt_unit": "second", "representation": "centroid", "centroided": True,
        "polarity": None, "summary": {}, "scans": [], "precursors": [],
        "arrays": [], "params": [], "issues": entity_issues(conn, "spectrum", spectrum_index),
        "mz": mz, "intensity": intensity, "mz_array": mz.tolist(), "intensity_array": intensity.tolist(),
        "precursor_mz": row.get("precursor_mz"), "precursor_intensity": row.get("precursor_intensity"),
        "precursor_charge": charge, "title": f"{source}.{number}.{number}.{int(charge) if charge is not None else 0}",
    }


def get_chromatogram_v3(conn, chromatogram_index, metadata):
    chrom = fetch_one_dict(conn, "SELECT * FROM chromatograms WHERE chromatogram_index=?", [chromatogram_index])
    if chrom is None:
        raise KeyError(f"No chromatogram with chromatogram_index={chromatogram_index}")
    data = fetch_one_dict(conn, "SELECT * FROM chromatogram_data WHERE chromatogram_index=?", [chromatogram_index]) or {}
    definitions = definition_map(conn)
    param_rows = params_for_entity(conn, "chromatogram", chromatogram_index)
    arrays = []
    for role in ("time", "intensity"):
        definition_id = data.get(f"{role}_definition_id")
        ordinal = data.get(f"{role}_array_ordinal")
        if definition_id is not None:
            definition = definitions[definition_id]
            arrays.append(array_object(definition, ordinal, array_payload(data, role, definition["physical_dtype"]), params_at(param_rows, "binary_array", owner=ordinal)))
    if table_exists(conn, "auxiliary_arrays"):
        for row in fetch_dicts(conn, "SELECT * FROM auxiliary_arrays WHERE owner_kind=2 AND owner_index=? ORDER BY array_ordinal", [chromatogram_index]):
            definition = definitions[row["definition_id"]]
            arrays.append(array_object(definition, row["array_ordinal"], array_payload(row, "values", definition["physical_dtype"]), params_at(param_rows, "binary_array", owner=row["array_ordinal"])))
    arrays.sort(key=lambda item: item["ordinal"])
    products = []
    if table_exists(conn, "products"):
        for row in fetch_dicts(conn, "SELECT * FROM products WHERE owner_kind=2 AND owner_index=? ORDER BY product_ordinal", [chromatogram_index]):
            products.append({"ordinal": row["product_ordinal"], "isolation_window": {"target_mz": row.get("isolation_target_mz"), "lower_offset": row.get("isolation_lower_offset"), "upper_offset": row.get("isolation_upper_offset")}, "params": params_at(param_rows, "product", owner=row["product_ordinal"])})
    return {
        "chromatogram_index": chromatogram_index, "source_index": chrom["source_index"],
        "id": reconstruct_v3_id(chrom, metadata, kind="chromatogram"),
        "type": {"accession": chrom.get("chromatogram_type_accession"), "name": chrom.get("chromatogram_type_name")},
        "polarity": enum_name("polarity", chrom["polarity"]), "data_processing_ref": chrom.get("data_processing_ref"),
        "arrays": arrays, "precursors": build_precursors_v3(conn, 2, chromatogram_index, param_rows, metadata),
        "products": products, "params": params_at(param_rows, "chromatogram"),
        "issues": entity_issues(conn, "chromatogram", chromatogram_index),
    }


def inspect_v3(handle):
    meta = handle.metadata()
    tables = []
    for name, relation_type in handle.conn.execute(
        "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema='main' ORDER BY table_name"
    ).fetchall():
        tables.append(
            {
                "table": name,
                "relation_type": relation_type,
                "row_count": int(
                    handle.conn.execute(
                        f"SELECT COUNT(*) FROM {quote_identifier(name)}"
                    ).fetchone()[0]
                ),
            }
        )
    if handle.path.is_file():
        file_size = handle.path.stat().st_size
    else:
        file_size = sum(path.stat().st_size for path in handle.path.rglob("*") if path.is_file())
    spectrum_count = int(meta.get("spectrum_count") or 0)
    chromatogram_count = int(meta.get("chromatogram_count") or 0)
    if table_exists(handle.conn, "spectrum_data"):
        peak_count = int(handle.conn.execute(
            "SELECT COALESCE(SUM(COALESCE(len(mz_f32), len(mz_f64), len(mz_i32), len(mz_i64))), 0) FROM spectrum_data"
        ).fetchone()[0])
    elif table_exists(handle.conn, "mgf"):
        peak_count = int(handle.conn.execute(
            "SELECT COALESCE(SUM(COALESCE(len(mz_f32), len(mz_f64))), 0) FROM mgf"
        ).fetchone()[0])
    else:
        peak_count = 0
    ms_counts = json.loads(meta.get("ms_level_counts") or "{}")
    scan_range = [None, None]
    rt_range = [None, None]
    if table_exists(handle.conn, "spectra"):
        row = handle.conn.execute("SELECT MIN(scan_number), MAX(scan_number), MIN(rt_seconds), MAX(rt_seconds) FROM spectra").fetchone()
        scan_range, rt_range = [row[0], row[1]], [row[2], row[3]]
    elif table_exists(handle.conn, "mgf"):
        row = handle.conn.execute("SELECT MIN(scan_number), MAX(scan_number), MIN(rt_seconds), MAX(rt_seconds) FROM mgf").fetchone()
        scan_range, rt_range = [row[0], row[1]], [row[2], row[3]]
    parquet_version = None
    if handle.manifest is not None:
        parquet_version = (handle.manifest.get("container") or {}).get("parquet_version")
    return {
        "schema_version": meta.get("schema_version"), "container_format": handle.container_format,
        "source_filename": meta.get("source_filename"), "source_compression": meta.get("source_compression"),
        "profile": meta.get("profile"),
        "spectrum_count": spectrum_count, "total_spectrum_count": spectrum_count,
        "peak_count": peak_count, "total_peak_count": peak_count,
        "chromatogram_count": chromatogram_count,
        "ms1_spectrum_count": int(ms_counts.get("ms1", 0)),
        "ms2_spectrum_count": int(ms_counts.get("ms2", 0)),
        "mgf_spectrum_count": int(handle.conn.execute("SELECT COUNT(*) FROM mgf").fetchone()[0]) if table_exists(handle.conn, "mgf") else 0,
        "scan_number_range": scan_range, "rt_range": rt_range,
        "unresolved_error_count": int(meta.get("unresolved_error_count") or 0),
        "warning_count": int(meta.get("warning_count") or 0), "rt_unit": "second",
        "intensity_rounding": meta.get("intensity_rounding") or "none",
        "mz_array_precision": meta.get("mz_array_precision") or "source",
        "intensity_array_precision": meta.get("intensity_array_precision") or "source",
        "parquet_version": parquet_version,
        "tables": tables, "file_size": file_size,
    }


def numpy_dtype_for_storage(storage_dtype):
    if storage_dtype == "FLOAT":
        return np.float32
    if storage_dtype == "DOUBLE":
        return np.float64
    return None


def scan_numbers_contiguous(scan_range, metadata):
    low, high = scan_range
    if low is None or high is None:
        return False
    total = int(metadata.get("total_spectrum_count") or metadata.get("spectrum_count") or 0)
    return high - low + 1 == total
