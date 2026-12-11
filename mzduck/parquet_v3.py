"""Schema-v3 Parquet directory and ZIP container writer."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
import zipfile
from pathlib import Path

import duckdb

from .container import MANIFEST_NAME
from .errors import UsageError
from .import_v3 import convert_mzml_to_mzduck_v3
from .schema_v3 import relation_schema_sha256 as relation_schema_sha256_v3
from .schema_v3 import relation_spec as relation_spec_v3
from .schema_v4 import relation_schema_sha256 as relation_schema_sha256_v4
from .schema_v4 import relation_spec as relation_spec_v4


def convert_mzml_to_parquet_v3(
    mzml_path,
    output_path,
    *,
    zip_output=False,
    overwrite=False,
    batch_size=5000,
    parquet_compression="zstd",
    parquet_compression_level=6,
    parquet_v2=True,
    compute_sha256=True,
    indexes=(),
    **import_options,
):
    if indexes:
        raise UsageError("physical indexes are unavailable for Parquet containers")
    output = Path(output_path)
    if output.exists() and not overwrite:
        raise FileExistsError(f"Output already exists: {output}")
    if not output.parent.exists():
        raise FileNotFoundError(f"Output directory does not exist: {output.parent}")
    validate_parquet_compression(parquet_compression, parquet_compression_level)
    token = uuid.uuid4().hex
    temporary_db = output.parent / f".{output.name}.source.{token}.mzduck"
    staging_dir = output.parent / f".{output.name}.staging.{token}"
    staging_zip = output.parent / f".{output.name}.staging.{token}.zip"
    try:
        result = convert_mzml_to_mzduck_v3(
            mzml_path,
            temporary_db,
            batch_size=batch_size,
            duckdb_compression="auto",
            compute_sha256=compute_sha256,
            indexes=(),
            mgf_title_source=output.stem,
            _temporary_output=True,
            **import_options,
        )
        staging_dir.mkdir()
        export_database_to_parquet(
            temporary_db,
            staging_dir,
            container_kind="parquet-zip" if zip_output else "parquet",
            compression=parquet_compression,
            compression_level=parquet_compression_level,
            parquet_v2=parquet_v2,
        )
        if zip_output:
            with zipfile.ZipFile(staging_zip, "w", compression=zipfile.ZIP_STORED) as archive:
                for member in sorted(staging_dir.iterdir(), key=lambda path: path.name):
                    archive.write(member, arcname=member.name)
            replace_file(staging_zip, output, overwrite=overwrite)
        else:
            replace_directory(staging_dir, output, overwrite=overwrite)
        return result.__class__(output, result.unresolved_errors, result.warnings, result.repairs)
    finally:
        for path in (temporary_db, Path(str(temporary_db) + ".wal"), staging_zip):
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        if staging_dir.exists():
            shutil.rmtree(staging_dir)


def export_database_to_parquet(
    database,
    directory,
    *,
    container_kind,
    compression,
    compression_level,
    parquet_v2,
):
    conn = duckdb.connect(str(database), read_only=True)
    try:
        base_manifest = json.loads(
            conn.execute("SELECT value FROM run_metadata WHERE key='mzduck_manifest'").fetchone()[0]
        )
        schema_version = int(base_manifest["format"]["schema_version"])
        if schema_version == 4:
            relation_spec = relation_spec_v4
            relation_schema_sha256 = relation_schema_sha256_v4
        else:
            relation_spec = relation_spec_v3
            relation_schema_sha256 = relation_schema_sha256_v3
        relations = []
        physical = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main' AND table_type='BASE TABLE' ORDER BY table_name"
        ).fetchall()
        for (name,) in physical:
            source_row_count = int(conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0])
            if source_row_count == 0 and name != "import_issues":
                continue
            member = directory / f"{name}.parquet"
            sql_path = str(member).replace("'", "''")
            if name == "run_metadata":
                query = "SELECT key, CASE WHEN key='container_format' THEN ? ELSE value END AS value FROM run_metadata WHERE key <> 'mzduck_manifest'"
                result = conn.execute(query, [container_kind])
                fetch_table = getattr(result, "to_arrow_table", None) or result.fetch_arrow_table
                view = fetch_table()
                conn.register("_mzduck_parquet_metadata", view)
                try:
                    copy_query(
                        conn,
                        "SELECT * FROM _mzduck_parquet_metadata",
                        sql_path,
                        compression,
                        compression_level,
                        parquet_v2,
                    )
                finally:
                    conn.unregister("_mzduck_parquet_metadata")
            else:
                copy_query(conn, f'SELECT * FROM "{name}"', sql_path, compression, compression_level, parquet_v2)
            row_count = parquet_row_count(member)
            try:
                role = relation_spec(name)["role"]
                schema_hash = relation_schema_sha256(name)
            except KeyError:
                role = "index_acceleration"
                schema_hash = None
            relations.append(
                {
                    "name": name,
                    "path": member.name,
                    "role": role,
                    "required": True,
                    "derived": False,
                    "row_count": row_count,
                    "schema_sha256": schema_hash,
                    "sha256": sha256_file(member),
                }
            )
        manifest = dict(base_manifest)
        manifest["container"] = dict(
            manifest["container"],
            kind=container_kind,
            parquet_version="v2" if parquet_v2 else "v1",
        )
        manifest["relations"] = relations
        (directory / MANIFEST_NAME).write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return manifest
    finally:
        conn.close()


def copy_query(conn, query, path, compression, level, parquet_v2=True):
    version = "V2" if parquet_v2 else "V1"
    options = [
        "FORMAT PARQUET",
        f"COMPRESSION '{compression}'",
        f"PARQUET_VERSION '{version}'",
    ]
    if compression == "zstd":
        options.append(f"COMPRESSION_LEVEL {int(level)}")
    conn.execute(f"COPY ({query}) TO '{path}' ({', '.join(options)})")


def validate_parquet_compression(compression, level):
    if compression not in {"zstd", "uncompressed"}:
        raise UsageError("parquet_compression must be zstd or uncompressed")
    try:
        level = int(level)
    except (TypeError, ValueError) as exc:
        raise UsageError("parquet_compression_level must be an integer") from exc
    if level < 0:
        raise UsageError("parquet_compression_level must be non-negative")


def parquet_row_count(path):
    conn = duckdb.connect()
    try:
        return int(conn.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(path)]).fetchone()[0])
    finally:
        conn.close()


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def replace_file(staging, output, *, overwrite):
    if output.exists() and not overwrite:
        raise FileExistsError(f"Output already exists: {output}")
    os.replace(staging, output)


def replace_directory(staging, output, *, overwrite):
    if output.exists():
        if not overwrite:
            raise FileExistsError(f"Output already exists: {output}")
        if output.is_dir():
            shutil.rmtree(output)
        else:
            output.unlink()
    os.replace(staging, output)
