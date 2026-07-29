# Charge TINYINT normalization and schema v4

## Plan

- Store scalar precursor and selected-ion charges as signed `TINYINT` in every new DuckDB and Parquet output mode.
- Preserve schema-v2/v3 read compatibility by writing the changed physical contract as schema v4.
- Normalize out-of-range scalar charges to `0`, print a warning, record the repair, and keep the spectrum.

## Changes

- Added the schema-v4 contract with `TINYINT` selected-ion and compact-MGF charge columns; new writers now emit schema version 4.
- Added v4 validation, manifest hashing, and DuckDB/Parquet reader support while preserving v2/v3 inputs.
- Centralized scalar charge normalization for full and compact v4 imports, and changed the legacy v2 importer from skipping affected spectra to storing `0` with a warning.
- Added DuckDB, physical Parquet directory/ZIP, and self-describing MGF-Parquet regression coverage; updated export expectations and public documentation.

## Verification

- Targeted conversion checks confirmed v4 DuckDB and Parquet expose `TINYINT` charge fields, normalize an oversized charge to `0`, and retain schema-v3 fixture readability.
- Full pytest regression passed in the base conda environment: `56 passed, 19 warnings`.
- Final focused normalization coverage passed: `5 passed` across DuckDB, Parquet directory/ZIP, and self-describing MGF-Parquet outputs.
