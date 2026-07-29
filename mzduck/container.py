"""Read-only mounting for mzDuck DuckDB and Parquet containers."""

from __future__ import annotations

import json
import tempfile
import zipfile
from pathlib import Path, PurePosixPath

import duckdb

MANIFEST_NAME = "mzduck_manifest.json"


def open_container(path, *, read_only=True):
    source = Path(path)
    if not source.exists():
        raise FileNotFoundError(f"mzDuck container does not exist: {source}")
    if source.is_dir():
        if not read_only:
            raise ValueError("Parquet mzDuck containers are read-only")
        conn = duckdb.connect()
        manifest = mount_parquet_directory(conn, source)
        return conn, None, "parquet", manifest
    if zipfile.is_zipfile(source):
        if not read_only:
            raise ValueError("Parquet ZIP mzDuck containers are read-only")
        temporary = tempfile.TemporaryDirectory(prefix="mzduck-zip-")
        try:
            extract_safe_zip(source, Path(temporary.name))
            conn = duckdb.connect()
            manifest = mount_parquet_directory(conn, Path(temporary.name))
        except Exception:
            temporary.cleanup()
            raise
        return conn, temporary, "parquet-zip", manifest
    conn = duckdb.connect(str(source), read_only=read_only)
    return conn, None, "duckdb", None


def load_manifest(directory: Path):
    path = directory / MANIFEST_NAME
    if not path.is_file():
        raise ValueError(f"Parquet mzDuck container is missing {MANIFEST_NAME}")
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid mzDuck manifest: {exc}") from exc
    version = manifest.get("format", {}).get("schema_version")
    if version not in {3, 4}:
        raise ValueError("Only schema-v3 and schema-v4 Parquet mzDuck containers are supported")
    return manifest


def mount_parquet_directory(conn, directory: Path):
    manifest = load_manifest(directory)
    for relation in manifest.get("relations", []):
        if relation.get("derived"):
            continue
        path_text = relation.get("path")
        if not path_text:
            continue
        member = safe_member_path(directory, path_text)
        if not member.is_file():
            if relation.get("required"):
                raise ValueError(f"Missing required Parquet member: {path_text}")
            continue
        name = relation["name"].replace('"', '""')
        sql_path = str(member).replace("'", "''")
        conn.execute(f'CREATE VIEW "{name}" AS SELECT * FROM read_parquet(\'{sql_path}\')')
    if not relation_exists(conn, "run_metadata"):
        raise ValueError("Parquet mzDuck container is missing run_metadata")
    profile_row = conn.execute(
        "SELECT value FROM run_metadata WHERE key='profile'"
    ).fetchone()
    profile = profile_row[0] if profile_row else "full"
    if (
        profile == "full"
        and relation_exists(conn, "spectra")
        and relation_exists(conn, "spectrum_data")
        and not relation_exists(conn, "mgf")
    ):
        from .schema_v3 import create_full_mgf_view

        create_full_mgf_view(conn)
    return manifest


def safe_member_path(root: Path, member: str):
    pure = PurePosixPath(member)
    if pure.is_absolute() or ".." in pure.parts or not pure.parts:
        raise ValueError(f"Unsafe manifest member path: {member!r}")
    path = root.joinpath(*pure.parts)
    if path.resolve().parent != root.resolve() and root.resolve() not in path.resolve().parents:
        raise ValueError(f"Manifest member escapes container: {member!r}")
    return path


def extract_safe_zip(source: Path, destination: Path):
    seen = set()
    with zipfile.ZipFile(source) as archive:
        for info in archive.infolist():
            name = info.filename
            pure = PurePosixPath(name)
            if pure.is_absolute() or ".." in pure.parts or name in seen:
                raise ValueError(f"Unsafe or duplicate ZIP member: {name!r}")
            seen.add(name)
            if info.is_dir():
                continue
            target = destination.joinpath(*pure.parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(info) as source_handle, target.open("wb") as target_handle:
                while True:
                    chunk = source_handle.read(1024 * 1024)
                    if not chunk:
                        break
                    target_handle.write(chunk)


def relation_exists(conn, name):
    return conn.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='main' AND table_name=?",
        [name],
    ).fetchone()[0] > 0
