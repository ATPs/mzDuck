from __future__ import annotations

import zipfile

import pytest

from mzduck import MzDuckFile


def test_zip_rejects_parent_traversal_member(tmp_path):
    path = tmp_path / "unsafe.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("../escape.parquet", b"not parquet")
    with pytest.raises(ValueError, match="Unsafe or duplicate ZIP member"):
        MzDuckFile.open(path)


def test_zip_rejects_duplicate_member(tmp_path):
    path = tmp_path / "duplicate.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("same.parquet", b"first")
        archive.writestr("same.parquet", b"second")
    with pytest.raises(ValueError, match="Unsafe or duplicate ZIP member"):
        MzDuckFile.open(path)
