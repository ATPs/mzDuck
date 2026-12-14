"""mzDuck: DuckDB-backed storage for mzML spectra and chromatograms."""

from pathlib import Path

__version__ = "0.2.6"

from .file import AmbiguousLookupError, MzDuckFile
from .examples import example_data_path
from .diff import diff_paths
from .validation import validate_path
from .export_mgf import export_mgf_parquet, is_parquet_file
from .import_mzml import convert_mzml_to_mgf_parquet, convert_mzml_to_parquet
from .import_v3 import DEFAULT_INTENSITY_MANTISSA_BITS, DEFAULT_MZ_MANTISSA_BITS


def from_mzml(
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
):
    """Convert one mzML file into one mzDuck file."""
    return MzDuckFile.from_mzml(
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


def open(path, read_only=True):
    """Open an existing mzDuck file."""
    return MzDuckFile.open(path, read_only=read_only)


def to_mgf(source_path, output_path, *, overwrite=False):
    """Export an mzDuck container or self-describing MGF Parquet file to MGF."""
    source = Path(source_path)
    if is_parquet_file(source):
        return export_mgf_parquet(source, output_path, overwrite=overwrite)
    handle = MzDuckFile.open(source, read_only=True)
    try:
        return handle.to_mgf(output_path, overwrite=overwrite)
    finally:
        handle.close()


def to_mzml(
    mzduck_path,
    output_path,
    *,
    overwrite=False,
    mz_precision=None,
    intensity_precision=None,
):
    """Export an mzDuck file to mzML."""
    handle = MzDuckFile.open(mzduck_path, read_only=True)
    try:
        return handle.to_mzml(
            output_path,
            overwrite=overwrite,
            mz_precision=mz_precision,
            intensity_precision=intensity_precision,
        )
    finally:
        handle.close()


__all__ = [
    "MzDuckFile",
    "AmbiguousLookupError",
    "__version__",
    "example_data_path",
    "diff_paths",
    "convert_mzml_to_mgf_parquet",
    "convert_mzml_to_parquet",
    "from_mzml",
    "open",
    "to_mgf",
    "to_mzml",
    "validate_path",
]
