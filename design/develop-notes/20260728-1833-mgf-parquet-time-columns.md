# MGF Parquet time-column simplification

Date: 2026-07-28 18:33 Asia/Shanghai

## Plan

- keep the `mzml-mgf` output path explicit and preserve `source_index`
- remove only the redundant minute-based `rt` and fixed `rt_unit` columns
- retain `rt_seconds` as the sole retention-time field and ensure MGF export
  continues to emit `RTINSECONDS`

## Changes

- changed the single-file MGF Parquet projection to nine columns: scan/source
  identity, precursor fields, title source, `rt_seconds`, and peak arrays
- updated command help and user/design documentation to state the explicit
  output-path requirement and the compact time schema
- updated CLI, Parquet, Python API, and MGF round-trip coverage for the new
  column order and absence of `rt`/`rt_unit`

## Verification

- generated MGF Parquet columns are exactly `scan_number`, `source_index`,
  `precursor_mz`, `precursor_intensity`, `precursor_charge`, `title`,
  `rt_seconds`, `mz_array`, and `intensity_array`; `rt_seconds` is `DOUBLE`
- a generated file exports back to MGF with `RTINSECONDS=90`
- focused CLI/Parquet/export regression: `25 passed, 6 warnings in 21.90s`
- full conda-base regression: `53 passed, 19 warnings in 33.89s`
- `git diff --check` passes
