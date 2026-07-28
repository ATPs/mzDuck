# m/z and intensity array precision controls

Date: 2026-07-28 17:46 Asia/Shanghai

## Plan

- release package 0.2.3 without changing schema v3 or v2/v3 read compatibility
- add independent `--mz32/--mz64` and `--inten32/--inten64` controls to `convert` and `mzml-mgf`, defaulting both roles to float32
- apply the selected precision to every successfully decoded numeric m/z/intensity array, preserve source dtype provenance, and leave raw/ASCII/scalar data unchanged
- make MGF Parquet physically expose the selected `FLOAT[]`/`DOUBLE[]` types, record the policies, and teach inspect, validation, and semantic diff about them
- verify all four m/z/intensity combinations, compatibility fixtures, and real full-container file sizes

## Changes

- implemented default float32 physical storage for decoded f32/f64/i32/i64 m/z and intensity arrays across spectrum, chromatogram, auxiliary, MGF-compact, normalized Parquet, ZIP, and MGF Parquet paths
- added keyword-only Python `mz_precision=32` and `intensity_precision=32` conversion options and mutually exclusive CLI flags
- added precision metadata, manifest normalization fields, MGF Parquet KV metadata, inspect fields, diff normalization, and validation checks
- changed single-file MGF Parquet projection so float32 arrays remain `FLOAT[]` instead of being implicitly promoted by DuckDB `COALESCE`

## Verification

- the bundled v3 fixture was regenerated with both array policies set to
  `float32`; the historical `tiny-v2.mzduck` remains unchanged with SHA-256
  `c7f1749685f8c5a66ac672e0f0278c735cb0591ff3bb211e9ff631738eda9f8f`
- on the full 60,030-spectrum profile file
  `PXD010154/1556259.mzML.gz` (122,264,900 bytes), with Parquet V2 and
  intensity rounding enabled, the measured outputs were:

  | m/z | intensity | normalized Parquet | MGF Parquet |
  | --- | --- | ---: | ---: |
  | float32 | float32 | 70,648,067 bytes | 53,726,803 bytes |
  | float32 | float64 | 71,399,114 bytes | 53,681,341 bytes |
  | float64 | float32 | 72,933,803 bytes | 55,670,214 bytes |
  | float64 | float64 | 73,684,818 bytes | 55,624,751 bytes |

- elapsed conversion times (diagnostic only) were 140.03/44.50,
  145.00/46.33, 143.75/45.39, and 139.28/47.95 seconds respectively for the
  normalized/MGF outputs in the same order
- DuckDB inspection confirmed every generated MGF Parquet file exposes the
  selected physical peak array types and records `mzduck_mz_dtype`,
  `mzduck_intensity_dtype`, `mzduck_parquet_version=v2`, and
  `mzduck_round_intensity=true` KV metadata
- final conda-base regression run: `53 passed, 19 warnings in 37.82s`; the
  warnings are existing psims unit/precursor ambiguity warnings and the
  deliberate duplicate-ZIP-member safety test
- `git diff --check` passes, the regenerated v3 fixture validates cleanly, and
  the v0.2.0 schema-v3 fixture extracted from its release tag also validates
  cleanly
