# mzDuck schema v3 implementation

Date: 2026-07-27 19:28 Asia/Shanghai

## Approved plan

- release schema v3 with package version 0.2.0 and retain read compatibility for real schema-v2 DuckDB files
- replace scan-number identity with dense spectrum/chromatogram indices while keeping nullable, non-unique scan numbers
- preserve mixed representation/polarity, complete scan/precursor/selected-ion/product/chromatogram structures, arbitrary typed arrays, and raw encoded payload fallbacks
- use normalized physical tables, interned array definitions, sparse typed parameter values, exact-or-rule text reconstruction, and a physical MGF table only for the MGF-compact profile
- add manifests for DuckDB and Parquet containers, unified readers, structured import issues, validation, and semantic diff
- retain the existing public Python/CLI workflow, except for the explicitly approved split DuckDB/Parquet compression parameters
- preserve the current bundled v2 database as an immutable historical fixture and generate a new v3 default fixture
- verify compatibility, semantic fidelity, compact size, whole-spectrum reads, and MGF export performance

## Execution checkpoints

1. Capture the v2 fixture and baseline behavior.
2. Add the machine-readable schema, storage relations, manifest, and container readers.
3. Implement the v3 importer, issue modes, filtering, and indexing.
4. Implement canonical/legacy APIs and complete mzML/MGF export.
5. Add validator, semantic diff, fixtures, documentation, and benchmarks.

## Changes made

- Released the machine-readable 15-relation schema-v3 contract and package version 0.2.0.
- Added streaming normalized import for mixed centroid/profile spectra, chromatograms, complete one-to-many scan/precursor structures, typed/ASCII/raw arrays, structured issue policies, selectors, indexes, manifests, and actual DuckDB codec audit metadata.
- Added exact native-ID and exact-or-rule filter-string reconstruction while retaining sparse originals when a rule is not exact.
- Added DuckDB, Parquet-directory, and safe Parquet-ZIP readers with checksummed manifests and omission of empty optional Parquet relations.
- Expanded the API with index/ID lookup, ordered iterators, chromatogram access, nested canonical records, legacy aliases, and ambiguous scan lookup errors.
- Added v3 MGF and semantic mzML export for mixed/profile spectra, nested scans/precursors, chromatograms/products, auxiliary/ASCII arrays, and raw payload passthrough; v3 exports use atomic staging.
- Added `validate` and `diff` text/JSON commands with 0/1/2 exit behavior, exact default values/dtypes, numeric parameter normalization, order-only reports, explicit tolerances, and repair failure semantics.
- Split DuckDB/Parquet compression options and added issue mode, source-index/chromatogram selectors, and repeatable index targets.
- Preserved `tiny-v2.mzduck` byte-for-byte (SHA-256 `c7f1749685f8c5a66ac672e0f0278c735cb0591ff3bb211e9ff631738eda9f8f`) and regenerated `tiny.mzduck` as schema v3.
- Added compatibility, container-safety, validation/diff, mixed/profile/chromatogram, nested structure, auxiliary/ASCII/raw, repair, duplicate-scan, compact-size, and round-trip tests.
- On PRIDE `PXD010154/1556259.mzML.gz` (122,264,900-byte gzip; 55,814 MS2 spectra), full v3 conversion produced a 127,938,560-byte container and validated with zero errors. Fresh-copy MGF-compact output is 93,073,408 bytes with no free blocks, versus 117,714,944 bytes for the locally regenerated same-content v2 baseline.
- After one warm-up, three repeated measurements gave median times of 0.9274 s (v2) and 1.0689 s (v3) for 100 whole-spectrum lookups, a v3/v2 ratio of 1.153. Full MGF export medians were 19.5932 s (v2) and 19.4726 s (v3), a ratio of 0.994. Both satisfy the approved maximum 1.20 regression ratio.
- Final verification used zsh with the conda base environment: `45 passed, 15 warnings`. The regenerated v3 bundled fixture validates with zero issues, and the historical v2 fixture remains byte-identical at SHA-256 `c7f1749685f8c5a66ac672e0f0278c735cb0591ff3bb211e9ff631738eda9f8f`.
