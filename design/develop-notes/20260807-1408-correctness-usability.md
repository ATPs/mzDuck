# mzDuck 0.2.4 correctness and usability

## Plan

- make single-file MGF Parquet titles unambiguous when scan numbers are missing or duplicated, while retaining old nine-column reader compatibility
- validate the full normalized reference graph and manifests for both full and compact profiles
- make optional native-ID indexes complete and use them in the public lookup API
- classify CLI usage failures as exit status 2 without changing content-error status 1
- expose the Parquet conversion workflows at the package top level and add overwrite controls to convenience exports
- remove the unreachable schema-v2 writer cluster while retaining schema-v2 reading and export compatibility
- update package documentation and version to 0.2.4, then run focused regressions, Ruff, and the full conda-base suite

## Compatibility decisions

- mzDuck container writes remain schema v4.
- New MGF Parquet files add `spectrum_index`; old files fall back to `source_index` during MGF title reconstruction.
- Existing incomplete ID indexes remain readable and use the legacy lookup fallback when necessary.
- Schema-v2 and schema-v3 input compatibility remains supported.

## Changes

- bumped the package to 0.2.4 and made `inspect()` return the stored schema
  version, including v4 rather than a hard-coded v3 value
- added MGF Parquet schema version 2 with dense `spectrum_index` and
  `mzduck_mgf_schema_version=2` metadata; MGF titles now prefer a unique scan,
  then fall back to `spectrum_index`, with `source_index` compatibility for
  legacy nine-column files and preservation of complete legacy titles
- expanded normalized validation to cover primary-data cardinality, binary
  array ordinals, structural parameter scopes/ordinals, owner kinds, every
  normalized reference category, and manifest presence/relation sets/row
  counts in full and compact DuckDB and Parquet containers
- made requested ID indexes complete for canonical native IDs, recorded
  `id_index_complete=true`, and retained reconstruction fallback for older
  partial indexes
- introduced internal `UsageError` classification for invalid modes, ranges,
  batch sizes, precisions, compression settings, indexes, and diff tolerances;
  the CLI maps these to status 2 while content failures remain status 1
- promoted both Parquet conversion functions to the top-level API, extended
  top-level MGF export to self-describing MGF Parquet, and added overwrite
  control to both convenience export functions
- removed the unreachable schema-v2 writer implementation and its exclusive
  schemas, constants, helpers, imports, and duplicate legacy CLI help while
  retaining all schema-v2 read, validation, and export adapters and fixtures
- updated README, usage guidance, CLI help, and the main design contract to use
  v4 terminology and `rt_seconds` consistently

## Verification

- focused correctness/API/CLI/Parquet suites: 67 passed, 6 warnings
- focused final validation and API checks: 21 passed, 2 warnings
- final full conda-base suite in tmux: 87 passed, 21 warnings
- Ruff `F401,F811,F821,F841`: passed
- Python compilation and `git diff --check`: passed
- `python -m mzduck --version`: `mzduck 0.2.4`
- bundled schema-v3 and schema-v2 fixtures were unchanged and remained readable
