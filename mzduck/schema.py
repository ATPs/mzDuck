"""DuckDB schema contract for mzDuck."""

from __future__ import annotations

import re


SUPPORTED_SCHEMA_VERSIONS = {"2", "3", "4"}


MGF_COLUMNS = [
    "scan_number",
    "source_index",
    "rt",
    "precursor_mz",
    "precursor_intensity",
    "precursor_charge",
    "mz_array",
    "intensity_array",
]


MS1_COLUMNS = [
    "scan_number",
    "source_index",
    "instrument_configuration_ref",
    "native_id",
    "ms_level",
    "rt",
    "base_peak_mz",
    "base_peak_intensity",
    "tic",
    "lowest_mz",
    "highest_mz",
    "filter_string",
    "ion_injection_time",
    "scan_window_lower",
    "scan_window_upper",
    "mz_array",
    "intensity_array",
]


MS2_COLUMNS = [
    "scan_number",
    "instrument_configuration_ref",
    "collision_energy",
    "activation_type",
    "isolation_window_target",
    "isolation_window_lower",
    "isolation_window_upper",
    "precursor_scan_number",
    "base_peak_mz",
    "base_peak_intensity",
    "tic",
    "lowest_mz",
    "highest_mz",
    "ion_injection_time",
    "monoisotopic_mz",
    "scan_window_lower",
    "scan_window_upper",
]


MSN_COLUMNS = [
    "scan_number",
    "source_index",
    "instrument_configuration_ref",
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
    "precursor_scan_number",
    "base_peak_mz",
    "base_peak_intensity",
    "tic",
    "lowest_mz",
    "highest_mz",
    "ion_injection_time",
    "monoisotopic_mz",
    "scan_window_lower",
    "scan_window_upper",
    "mz_array",
    "intensity_array",
]


TEXT_OVERRIDE_COLUMNS = ["scan_number", "field_name", "value"]

EXTRA_PARAM_COLUMNS = [
    "scan_number",
    "scope",
    "ordinal",
    "accession",
    "name",
    "value",
    "unit_accession",
    "unit_name",
    "cv_ref",
]

V2_REQUIRED_MS1_COLUMNS = [
    column for column in MS1_COLUMNS if column != "instrument_configuration_ref"
]
V2_REQUIRED_MS2_COLUMNS = [
    column for column in MS2_COLUMNS if column != "instrument_configuration_ref"
]
V2_REQUIRED_MSN_COLUMNS = [
    column for column in MSN_COLUMNS if column != "instrument_configuration_ref"
]


MSN_TABLE_RE = re.compile(r"^ms([3-9]\d*)_spectra$")


def msn_table_name(level):
    level = int(level)
    if level < 3:
        raise ValueError(f"MSn detail tables require ms_level >= 3, got {level}")
    return f"ms{level}_spectra"


def relation_type(conn, table_name):
    row = conn.execute(
        """
        SELECT table_type
        FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = ?
        """,
        [table_name],
    ).fetchone()
    if row is None:
        return None
    return str(row[0]).upper()


def table_exists(conn, table_name):
    return relation_type(conn, table_name) is not None


def base_table_exists(conn, table_name):
    return relation_type(conn, table_name) == "BASE TABLE"


def data_table_names(conn):
    names = [
        row[0]
        for row in conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'main'
            ORDER BY table_name
            """
        ).fetchall()
    ]
    return [
        name
        for name in names
        if name == "mgf"
        or name == "ms1_spectra"
        or name == "ms2_spectra"
        or MSN_TABLE_RE.match(name)
    ]


def msn_levels_present(conn):
    levels = []
    for table_name in data_table_names(conn):
        match = MSN_TABLE_RE.match(table_name)
        if match and base_table_exists(conn, table_name):
            levels.append(int(match.group(1)))
    return sorted(levels)


def get_table_columns(conn, table_name):
    rows = conn.execute(f"PRAGMA table_info('{table_name}')").fetchall()
    return [row[1] for row in rows]


def schema_version(conn):
    row = conn.execute(
        "SELECT value FROM run_metadata WHERE key = 'schema_version'"
    ).fetchone()
    if row is None:
        raise ValueError("Missing run_metadata schema_version")
    return str(row[0]).split(".", 1)[0]


def validate_required_schema(conn):
    """Validate that a connection exposes a supported mzDuck schema."""
    if not table_exists(conn, "run_metadata"):
        raise ValueError("Missing required mzDuck table: run_metadata")

    metadata_missing = {"key", "value"} - set(get_table_columns(conn, "run_metadata"))
    if metadata_missing:
        raise ValueError(
            "Missing required run_metadata column(s): "
            + ", ".join(sorted(metadata_missing))
        )

    version = schema_version(conn)
    if version not in SUPPORTED_SCHEMA_VERSIONS:
        raise ValueError(f"Unsupported mzDuck schema_version: {version}")
    if version == "3":
        validate_v3_schema(conn)
        return
    if version == "4":
        validate_v4_schema(conn)
        return
    validate_v2_schema(conn)


def validate_v3_schema(conn):
    from .schema_v3 import relation_spec, validate_relation_schema

    relations = {
        row[0]: str(row[1]).upper()
        for row in conn.execute(
            "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema='main'"
        ).fetchall()
    }
    names = set(relations)
    profile_row = conn.execute(
        "SELECT value FROM run_metadata WHERE key='profile'"
    ).fetchone()
    profile = profile_row[0] if profile_row else "full"
    required = {"run_metadata", "import_issues"}
    if profile == "mgf-compact":
        required.add("mgf")
    else:
        required.update({"spectra", "spectrum_data"})
    missing = required - names
    if missing:
        raise ValueError("Missing required v3 relation(s): " + ", ".join(sorted(missing)))
    for name in names:
        if relations[name] == "VIEW":
            continue
        try:
            relation_spec(name)
        except KeyError:
            continue
        validate_relation_schema(conn, name)


def validate_v4_schema(conn):
    from .schema_v4 import relation_spec, validate_relation_schema

    relations = {
        row[0]: str(row[1]).upper()
        for row in conn.execute(
            "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema='main'"
        ).fetchall()
    }
    names = set(relations)
    profile_row = conn.execute(
        "SELECT value FROM run_metadata WHERE key='profile'"
    ).fetchone()
    profile = profile_row[0] if profile_row else "full"
    required = {"run_metadata", "import_issues"}
    if profile == "mgf-compact":
        required.add("mgf")
    else:
        required.update({"spectra", "spectrum_data"})
    missing = required - names
    if missing:
        raise ValueError("Missing required v4 relation(s): " + ", ".join(sorted(missing)))
    for name in names:
        if relations[name] == "VIEW":
            continue
        try:
            relation_spec(name)
        except KeyError:
            continue
        validate_relation_schema(conn, name)


def validate_v2_schema(conn):
    base_tables = {name for name in data_table_names(conn) if base_table_exists(conn, name)}
    if not base_tables:
        raise ValueError("mzDuck file does not contain a base data table")
    if "mgf" in base_tables:
        missing = set(MGF_COLUMNS) - set(get_table_columns(conn, "mgf"))
        if missing:
            raise ValueError("Missing mgf column(s): " + ", ".join(sorted(missing)))
    if "ms1_spectra" in base_tables:
        missing = set(V2_REQUIRED_MS1_COLUMNS) - set(
            get_table_columns(conn, "ms1_spectra")
        )
        if missing:
            raise ValueError(
                "Missing ms1_spectra column(s): " + ", ".join(sorted(missing))
            )
    if "ms2_spectra" in base_tables:
        missing = set(V2_REQUIRED_MS2_COLUMNS) - set(
            get_table_columns(conn, "ms2_spectra")
        )
        if missing:
            raise ValueError(
                "Missing ms2_spectra column(s): " + ", ".join(sorted(missing))
            )
        if not base_table_exists(conn, "mgf"):
            raise ValueError("Missing required v2 base table: mgf")
    for table_name in base_tables:
        if MSN_TABLE_RE.match(table_name):
            missing = set(V2_REQUIRED_MSN_COLUMNS) - set(
                get_table_columns(conn, table_name)
            )
            if missing:
                raise ValueError(
                    f"Missing {table_name} column(s): "
                    + ", ".join(sorted(missing))
                )
    if base_table_exists(conn, "spectrum_text_overrides"):
        missing = set(TEXT_OVERRIDE_COLUMNS) - set(
            get_table_columns(conn, "spectrum_text_overrides")
        )
        if missing:
            raise ValueError(
                "Missing spectrum_text_overrides column(s): "
                + ", ".join(sorted(missing))
            )
    if base_table_exists(conn, "spectrum_extra_params"):
        missing = set(EXTRA_PARAM_COLUMNS) - set(
            get_table_columns(conn, "spectrum_extra_params")
        )
        if missing:
            raise ValueError(
                "Missing spectrum_extra_params column(s): "
                + ", ".join(sorted(missing))
            )


def table_count(conn, table_name):
    if not table_exists(conn, table_name):
        return 0
    return int(conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0])


def quote_identifier(value):
    """Quote one DuckDB identifier without changing its literal name."""
    return '"' + str(value).replace('"', '""') + '"'
