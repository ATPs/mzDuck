"""mzDuck: DuckDB-backed storage for mzML spectra and chromatograms."""

__version__ = "0.2.3"

from .file import AmbiguousLookupError, MzDuckFile
from .examples import example_data_path
from .diff import diff_paths
from .validation import validate_path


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
    )


def open(path, read_only=True):
    """Open an existing mzDuck file."""
    return MzDuckFile.open(path, read_only=read_only)


def to_mgf(mzduck_path, output_path):
    """Export an mzDuck file to MGF."""
    handle = MzDuckFile.open(mzduck_path, read_only=True)
    try:
        return handle.to_mgf(output_path)
    finally:
        handle.close()


def to_mzml(mzduck_path, output_path, *, mz_precision=None, intensity_precision=None):
    """Export an mzDuck file to mzML."""
    handle = MzDuckFile.open(mzduck_path, read_only=True)
    try:
        return handle.to_mzml(
            output_path,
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
    "from_mzml",
    "open",
    "to_mgf",
    "to_mzml",
    "validate_path",
]
