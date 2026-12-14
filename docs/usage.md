# mzDuck usage guide

The bundled `tiny.mzML` contains two MS2 spectra and five peaks. `tiny.mzduck` is a schema-v3 compatibility conversion; new output uses schema v4. `tiny-v2.mzduck` is retained for reader compatibility tests.

Use `mzduck --version` to print the installed package version. Top-level
`mzduck --help` summarizes workflows and policies; `mzduck COMMAND --help`
shows complete command-specific options and examples.

## Convert

```bash
mzduck convert input.mzML.gz -o output.mzduck --overwrite
```

DuckDB defaults to automatic native compression. Parquet has its own options:

```bash
mzduck convert input.mzML -o output.zstd.mzduck \
  --duckdb-compression zstd --duckdb-compression-level 6 --overwrite

mzduck convert input.mzML.gz -o parquet-dir \
  --parquet --parquet-compression zstd --parquet-compression-level 6 --overwrite

mzduck convert input.mzML.gz -o parquet.zip --parquet-zip --overwrite
```

Parquet V2 encoding and intensity-array rounding are enabled by default.
Decoded m/z and intensity arrays are also stored as float32 by default. The
policies are explicit and independently reversible:

```bash
mzduck convert input.mzML -o exact.mzduck --no-round-intensity --overwrite
mzduck convert input.mzML -o parquet-v1 --parquet --no-parquet-v2 --overwrite
mzduck mzml-mgf input.mzML -o full-precision-v1.mgf.parquet \
  --no-round-intensity --mz-mantissa-bits 23 --intensity-mantissa-bits 23 \
  --no-parquet-v2 --overwrite
mzduck convert input.mzML -o high-precision.mzduck \
  --mz64 --inten64 --mz-mantissa-bits 52 --intensity-mantissa-bits 52 --overwrite
```

Rounding uses half-away-from-zero for finite intensity-array values before the
selected precision conversion. `--mz32/--mz64` and `--inten32/--inten64`
control m/z and intensity independently across spectrum, chromatogram, and
auxiliary arrays. The defaults are `--mz32 --inten32`; raw/ASCII arrays,
unrelated array roles, non-finite values, and TIC/base-peak/precursor scalars
are unchanged.

After the dtype conversion, normal floating-point values are rounded half away
from zero to a fixed number of explicit mantissa bits. `--mz-mantissa-bits`
defaults to `20` (relative error at most 2^-21, about 0.48 ppm).
`--intensity-mantissa-bits` defaults to `13` (relative error at most 2^-14,
about 6.1e-5). Zeroed low bits make
the peak arrays compress much better: about 11-16% smaller MGF Parquet on
PRIDE PXD042233 runs. Pass `23` (float32) or `52` (float64) to keep full
precision; in Python, pass `mz_mantissa_bits=None` /
`intensity_mantissa_bits=None`. The policy is recorded as
`mz_mantissa_bits`/`intensity_mantissa_bits` run metadata (`full` when off)
and as `mzduck_mz_mantissa_bits`/`mzduck_intensity_mantissa_bits` MGF Parquet
KV metadata. `validate` checks stored values against it in full and compact
mzDuck containers. `diff` accounts for each input's declared policy, including
rounding at midpoints when their bit counts or dtypes differ.

```bash
mzduck mzml-mgf input.mzML -o full-precision.mgf.parquet \
  --mz-mantissa-bits 23 --intensity-mantissa-bits 23 --overwrite
```

Content handling is explicit:

```bash
mzduck convert input.mzML -o warn.mzduck --issue-mode warn
mzduck convert input.mzML -o strict.mzduck --issue-mode strict
mzduck convert input.mzML -o repaired.mzduck --issue-mode repair
```

Warn mode retains recoverable content and writes structured issues, but returns exit code 1 if unresolved errors remain. Repair mode applies only deterministic lossless structural repairs. Strict mode stops at the first unresolved error.

## Select data and indexes

```bash
# MGF-native physical table only.
mzduck convert input.mzML -o compact.mzduck --ms2-mgf-only --overwrite

# Full normalized layout restricted by MS level or source/scan range.
mzduck convert input.mzML -o ms2.mzduck --ms2-only --overwrite
mzduck convert input.mzML -o subset.mzduck --start-index 100 --end-index 999 --overwrite
mzduck convert input.mzML -o scan-window.mzduck --start-scan 500 --end-scan 1000 --overwrite

# Spectrum-only or chromatogram-only selection.
mzduck convert input.mzML -o spectra.mzduck --no-chromatograms --overwrite
mzduck convert input.mzML -o chromatograms.mzduck --chromatograms-only --overwrite

# Repeat --index for multiple DuckDB indexes.
mzduck convert input.mzML -o indexed.mzduck --index spectrum --index scan --index id --overwrite
```

## Inspect, validate, and compare

```bash
mzduck inspect output.mzduck --json
mzduck validate output.mzduck
mzduck validate parquet.zip --json
mzduck diff input.mzML output.mzduck
mzduck diff left.mzduck right.mzduck --ppm 5 --atol 1e-8 --json
```

Validation checks dense identities and structural ordinals, one-to-one primary-data ownership, normalized references, array/parameter unions, rounded-intensity and declared-array-precision invariants, complete manifest relation sets and row counts, stored issues, and Parquet checksums. Diff is exact by default, including array dtype; when inputs declare mzDuck rounding or m/z/intensity precision policies, the untransformed side is normalized with the declared transform before comparing those arrays. Other arrays remain exact. Explicit tolerances relax continuous numeric values only. Parameter and array reordering is reported but does not make equal content fail. Exit codes are 0 for valid/equal, 1 for invalid/different content, and 2 for invalid options or other argument, I/O, and unreadable-input failures.

## Python API

```python
from mzduck import (
    MzDuckFile,
    convert_mzml_to_mgf_parquet,
    convert_mzml_to_parquet,
    diff_paths,
    to_mgf,
    to_mzml,
    validate_path,
)

convert_mzml_to_parquet(
    "input.mzML",
    "parquet-dir",
    parquet_v2=True,
    round_intensity=True,
    mz_precision=32,
    intensity_precision=32,
)
convert_mzml_to_mgf_parquet(
    "input.mzML",
    "output.mgf.parquet",
    parquet_v2=False,
    round_intensity=False,
    mz_precision=64,
    intensity_precision=64,
)

with MzDuckFile.open("output.mzduck") as db:
    first = db.get_spectrum_by_index(0)
    same = db.get_spectrum_by_id(first["id"])
    for spectrum in db.iter_spectra():
        print(spectrum["spectrum_index"], spectrum["scan_number"], spectrum["rt_seconds"])
    for chromatogram in db.iter_chromatograms():
        print(chromatogram["id"])

print(validate_path("output.mzduck").as_dict())
print(diff_paths("input.mzML", "output.mzduck").as_dict())
to_mgf("output.mgf.parquet", "output.mgf", overwrite=True)
to_mzml("output.mzduck", "roundtrip.mzML", overwrite=True)
```

`spectrum_index` is the stable dense identity. `scan_number` is nullable and may repeat; `get_spectrum(scan_number)` raises `AmbiguousLookupError` for repeated values. A requested `id` index materializes every non-null canonical native ID and is used directly by `get_spectrum_by_id`; older partial indexes retain reconstruction fallback behavior. Retention and chromatogram time are exposed in seconds, and ion injection time in milliseconds.

The same API opens DuckDB files, Parquet directories, and Parquet ZIP files. Parquet handles are read-only; full Parquet containers rebuild the derived `mgf` view in memory and support MGF export.

## SQL

The full profile uses normalized physical relations and an MGF compatibility view:

```sql
SELECT spectrum_index, scan_number, ms_level, rt_seconds
FROM spectra
ORDER BY spectrum_index;

SELECT spectrum_index, scan_number, precursor_mz, rt_seconds
FROM mgf
WHERE precursor_mz BETWEEN 440 AND 450;

SELECT s.spectrum_index, p.precursor_ordinal, i.ion_ordinal, i.mz, i.charge
FROM spectra s
JOIN precursors p ON p.owner_kind = 1 AND p.owner_index = s.spectrum_index
LEFT JOIN selected_ions i
  ON i.owner_kind = p.owner_kind
 AND i.owner_index = p.owner_index
 AND i.precursor_ordinal = p.precursor_ordinal
ORDER BY s.spectrum_index, p.precursor_ordinal, i.ion_ordinal;
```

## Export

```bash
mzduck export-mgf output.mzduck -o output.mgf --overwrite
mzduck export-mzml output.mzduck -o roundtrip.mzML --overwrite
mzduck export-mzml output.mzduck -o float32.mzML --32 --overwrite
mzduck mzml-mgf input.mzML.gz -o output.mgf.parquet --overwrite
mzduck export-mgf output.mgf.parquet -o output.mgf --overwrite
```

`mzml-mgf` requires an explicit output path, either positionally or through
`-o/--out`. Its single-file Parquet schema stores only second-based
`rt_seconds`; redundant `rt` and `rt_unit` columns are not written. New files
also store dense `spectrum_index` and `mzduck_mgf_schema_version=2`. MGF export
uses a unique scan number when available, otherwise `spectrum_index`; legacy
nine-column files use `source_index` as the fallback. MGF export detects
single-file Parquet from file content, so custom filenames are supported.

Full v4 mzML export preserves mixed representation/polarity, nested scan and precursor structures, chromatograms, typed auxiliary arrays, and raw encoded payload fallbacks. Exported XML is semantically equivalent rather than byte-identical.
