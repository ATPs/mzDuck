# Key Changes

This is the single rolling key-change log for the repository. Append new dated sections to this file instead of creating a new file in this directory.

## 2026-11-24 20:15 Asia/Shanghai

- binary arrays declared with `defaultArrayLength=0` (or a per-array `arrayLength=0` override), a present empty `<binary>`, and `encodedLength=0` are retained as correctly typed empty arrays without an invalid zlib inflate
- MGF compact keeps empty floating m/z/intensity arrays without decoder or dtype errors
- empty or corrupt payloads declared nonempty remain unresolved decoder errors
- added regression cases for accepted zero-length arrays and rejected malformed payloads

## 2026-04-17 19:15 Asia/Shanghai

- `mgf` is physical again and stores the MS2 payload.
- `ms2_spectra` is now detail-only and keyed by `scan_number`.
- `--ms2-mgf-only` now writes only `run_metadata` plus `mgf`.
- empty optional tables are dropped before final output.
- `.mzML.gz` is supported.
- gzip imports now disable pyteomics indexed seeking and use metadata-only pre-scan decoding.
- `mzduck convert` now supports `--parquet` and `--parquet-zip`.
- parquet outputs include only physical relations and omit empty optional relations.
- `TITLE` remains derived and is no longer promised as `mgf.title`.
- DuckDB remains the only format opened by `MzDuckFile.open()` and returned by the Python conversion API.
- compaction runs in a fresh process and falls back to table-copy compaction if `COPY FROM DATABASE` fails on a large run.
- README, `design/design.md`, and the dated design snapshots were updated to describe this architecture.

## 2026-04-17 20:35 Asia/Shanghai

- `README.md` now uses `python` instead of a machine-local interpreter path.
- machine-local PRIDE validation paths were removed from the public README.
- the manual validation section now uses generic example commands.

## 2026-04-20 14:56 Asia/Shanghai

- `docs/usage.md` now matches the v2 schema and mode behavior.
- bundled `mzduck/example_data/tiny.mzduck` was regenerated and is now a v2 file.
- `tests/test_example_data.py` now guards against example-data drift back to v1.
- `README.md` and `design/design.md` now include the April 17 benchmark summary.
- the old April 17 development note now points to this follow-up instead of leaving size analysis as an open caveat.

## 2026-04-20 15:23 Asia/Shanghai

- added `mzduck mzml-mgf` for direct `.mzML` and `.mzML.gz` to single-file MGF parquet export.
- the new output is self-describing and includes derived `title`, `rt_unit`, and `rt_seconds`.
- `convert --parquet` is unchanged and still exports physical relations as-is.
- `mzml-mgf` is CLI-only and does not change the public Python API.
- scan-window filtering is supported on the new command.
- selecting no MS2 spectra now returns a clear `mzml-mgf`-specific error.
- README, usage docs, and `design/design.md` now document the difference between single-file MGF parquet and parquet containers.

## 2026-04-20 16:05 Asia/Shanghai

- `mzduck export-mgf` now accepts self-describing `*.mgf.parquet` input from `mzduck mzml-mgf`.
- parquet input support remains limited to the single-file self-describing schema, not generic parquet containers.
- `mzduck mzml-mgf` now stores only the file-name title source in the parquet `title` column.
- `export-mgf` reconstructs the full per-spectrum TITLE from title source, `scan_number`, and charge.
- older parquet files that already stored full TITLE are still exported correctly.
- docs and design notes now describe the source-only `title` semantics and the new parquet-to-MGF export path.

## 2026-04-21 11:30 Asia/Shanghai

- mzDuck now declares an optional `numpress` extra that installs `pynumpress`.
- README installation docs now explain when `pynumpress` is needed.
- design docs now state that MS-Numpress-compressed mzML requires `pynumpress` to be installed and loadable.

## 2026-04-21 11:37 Asia/Shanghai

- `mzduck mzml-mgf --help` now shows how to convert the generated `.mgf.parquet` file to plain `.mgf`.
- CLI help coverage now checks for the paired `export-mgf` example.
- README, usage docs, and design docs now describe the same `mzml-mgf -> export-mgf` workflow.

## 2026-04-21 11:43 Asia/Shanghai

- consolidated the dated key-change entries in `design/key-changes/` into this single rolling file.
- `AGENTS.md` now directs future key-change updates to append to `design/key-changes/key-changes.md`.
- `design/design.md` now documents the single-file key-change workflow.

## 2026-04-21 11:57 Asia/Shanghai

- malformed precursor charges that do not fit mzDuck's signed `TINYINT` storage are now handled by skipping the affected spectrum instead of aborting conversion.
- the importer prints a stderr warning for each skipped spectrum and records the warning in metadata.
- included-count summary metadata now reflects spectra actually written after any skips.
- regression tests now cover invalid precursor-charge input for `mzml-mgf` and `export-mgf`.

## 2026-04-27 19:06 Asia/Shanghai

- added a small ready-to-use sample dataset under `examples/data/`.
- the new example set includes `tiny.mzML`, `tiny.mzduck`, `tiny.mgf`, `tiny.mzduck.mgf`, and `tiny.mgf.parquet`.
- `tiny.mgf` was generated with `msconvert`, while `tiny.mzduck.mgf` and `tiny.mgf.parquet` were generated with mzDuck commands.
- `examples/README.md` now describes the new example files and their origins.

## 2026-04-27 19:12 Asia/Shanghai

- replaced the temporary `tiny.*` example set under `examples/data/` with a larger `small.*` dataset derived from `/data/p/xiaolong/mzPeak/mzPeak/small.mzML`.
- because the source file was profile data, `msconvert --filter "peakPicking true 1-"` is now used to create the centroid `examples/data/small.mzML` sample.
- `examples/data/` now contains `small.mzML`, `small.mzduck`, `small.mgf`, `small.mzduck.mgf`, and `small.mgf.parquet`.
- `examples/README.md` now documents the `small.*` example set and its approximate scale.

## 2026-07-27 19:28 Asia/Shanghai

- approved implementation of schema v3 and package version 0.2.0
- v3 will use dense entity indices, complete spectrum/chromatogram structures, typed arbitrary arrays, raw payload fallbacks, manifests, validation, and semantic diff
- schema-v2 DuckDB reading remains supported; new writes will use v3 only
- the current bundled v2 database will be retained as a real historical compatibility fixture
- DuckDB and Parquet compression settings will become separate public options

## 2026-07-27 20:57 Asia/Shanghai

- implemented schema v3 and package 0.2.0 end to end: normalized streaming import, mixed/profile spectra and chromatograms, complete nested structures, generic typed/ASCII/raw arrays, structured issues, exact-or-rule text reconstruction, three-container reads, manifests, canonical APIs, MGF/mzML export, validation, and semantic diff
- split DuckDB/Parquet compression controls; added selectors, repeatable indexes, issue modes, and consistent 0/1/2 CLI outcomes
- regenerated the current v3 fixture and preserved `tiny-v2.mzduck` byte-for-byte for compatibility
- added fidelity, container-safety, compatibility, raw-payload, repair, diff, validation, and round-trip tests; a real PRIDE full v3 file validated cleanly and fresh-copy compaction removed unused DuckDB blocks

## 2026-07-27 21:35 Asia/Shanghai

- finalized schema-v3 feature and DuckDB codec metadata, regenerated and validated the bundled v3 fixture, and retained the historical v2 fixture at its original SHA-256
- corrected the schema-v3 README reconstruction and normalized-relation SQL examples
- on PRIDE `PXD010154/1556259.mzML.gz`, the 93,073,408-byte MGF-compact v3 output was smaller than the 117,714,944-byte same-content v2 baseline
- median v3/v2 performance ratios were 1.153 for 100 whole-spectrum lookups and 0.994 for full MGF export, both within the approved 1.20 limit
- final conda-base test result: 45 passed, 15 warnings

## 2026-07-28 11:04 Asia/Shanghai

- package 0.2.1 keeps schema v3 and defaults all Parquet writers to DuckDB Parquet V2 encodings
- decoded floating intensity arrays now default to half-away-from-zero integral values while retaining f32/f64 dtype; scalar intensities and non-finite values remain unchanged
- added paired CLI switches and keyword-only Python options for Parquet V2 and intensity rounding, with manifest, KV metadata, and inspect provenance
- semantic diff recognizes the recorded rounding transform, while validation rejects fractional finite values in containers that claim the rounded policy
- full Parquet mounts now reconstruct the derived `mgf` view in memory, retaining compact physical storage while enabling unified MGF export
- on PRIDE `PXD010154/1556259.mzML.gz`, default V2 + rounded full Parquet output was 70,647,913 bytes versus 125,811,352 bytes for V1 + exact, a 43.8% reduction
- `spectrum_data.parquet` contributed 98.8% of that reduction; size is the acceptance priority and runtime measurements are diagnostic only
- final conda-base verification passed all 48 tests; schema-v2 and pre-0.2.1 schema-v3 data remain readable, and the historical v2 fixture SHA-256 is unchanged

## 2026-07-28 11:40 Asia/Shanghai

- prepared the tested Parquet V2 and rounded-intensity implementation for the `v0.2.1` GitHub release
- confirmed that MGF Parquet keeps the v0.2.0 logical column projection and types; 0.2.1 changes default intensity values, physical Parquet encoding, and provenance KV metadata only

## 2026-07-28 15:26 Asia/Shanghai

- added `mzduck --version` using the installed package version
- expanded top-level `mzduck --help` with workflows, command descriptions, profiles, storage defaults, compatibility rules, exit statuses, and examples
- retained complete option listings and command-specific examples under `mzduck COMMAND --help`
- final conda-base verification passed all 49 tests; the installed CLI reports `mzduck 0.2.1`

## 2026-07-28 17:46 Asia/Shanghai

- package 0.2.3 defaults decoded numeric m/z and intensity arrays to float32 physical storage, independently selectable as float32/float64 through `--mz32/--mz64` and `--inten32/--inten64`
- the policy covers spectrum, chromatogram, and auxiliary arrays, preserves source dtype provenance, and leaves raw/ASCII arrays plus scalar metadata unchanged
- MGF Parquet now exposes real `FLOAT[]`/`DOUBLE[]` peak-array types and records selected dtypes in KV metadata; inspect, validation, and semantic diff recognize the policy
- on full PRIDE `PXD010154/1556259.mzML.gz` with Parquet V2 and intensity rounding, normalized/MGF Parquet sizes were 70,648,067/53,726,803 bytes for float32/float32 and 73,684,818/55,624,751 bytes for float64/float64; output size remains the primary acceptance criterion
- final conda-base regression: 53 passed (19 existing warnings); the retained v2 fixture SHA-256 is unchanged and the v0.2.0 schema-v3 fixture remains valid

## 2026-07-28 18:33 Asia/Shanghai

- `mzduck mzml-mgf` single-file Parquet now omits redundant `rt` and `rt_unit`; `rt_seconds` is the sole retention-time column, while `source_index` remains
- the output path remains mandatory and explicit; help and documentation now state that no default output path is inferred
- `export-mgf` continues to reconstruct `RTINSECONDS` from `rt_seconds`
- conda-base regression passed all 53 tests; generated files have the exact nine-column schema and round-trip to MGF with `RTINSECONDS`

## 2026-07-29 10:33 Asia/Shanghai

- added schema v4 so new DuckDB and Parquet outputs store scalar selected-ion and precursor charges as signed `TINYINT`, while schema-v2 and schema-v3 inputs remain readable
- out-of-range scalar charges now store as `0`, print one stderr warning, retain the spectrum, and record the original/repaired values as a resolved warning issue
- added regression coverage for DuckDB, physical Parquet directory/ZIP, and self-describing MGF-Parquet normalization paths; updated schema and compatibility documentation

## 2026-08-07 14:08 Asia/Shanghai

- approved the mzDuck 0.2.4 correctness and usability implementation
- preserve schema-v2/schema-v3 reading and schema-v4 writes while fixing MGF Parquet identity, validation, indexed lookup, CLI status, and public API consistency
- remove the unreachable schema-v2 writer cluster after confirming it has no package, CLI, test, example, or documented callers
- implemented MGF Parquet schema version 2 with dense fallback identity, legacy nine-column/title compatibility, and canonical `rt_seconds`
- expanded validation across normalized ownership, references, structural ordinals, parameter scopes, array definitions, and full/compact manifests
- made ID indexes complete while preserving old partial-index fallback; added `UsageError` status-2 classification and consistent top-level conversion/export APIs
- removed the obsolete v2 writer cluster and duplicate legacy CLI help while retaining v2 read, validation, export, and fixture compatibility
- released package metadata and documentation as 0.2.4; final conda-base verification passed 87 tests with 21 warnings, Ruff and compilation passed, and historical fixtures were unchanged

## 2026-08-07 15:31 Asia/Shanghai

- fixed review findings by quoting external manifest relation names before SQL interpolation in validation and inspection
- changed Python and CLI MGF export dispatch from filename suffixes to Parquet boundary-magic detection
- added regressions for SQL-like manifest identifiers, extensionless MGF Parquet, and DuckDB containers with misleading `.parquet` suffixes
- final conda-base verification passed 89 tests with 21 warnings; Ruff, compilation, and whitespace checks passed

## 2026-12-11 15:08 Asia/Shanghai

- planned a schema-v4-compatible speed and file-size optimization effort keeping plain `FLOAT[]` arrays directly queryable and Parquet default compression level `6` unchanged (`design/develop-notes/20261211-1508-speed-and-size-optimization-plan.md`)
- recorded baseline benchmarks on PRIDE `PXD010154/1555082.mzML.gz` (`102.2 MB` gzip, `51,669` spectra): full `.mzduck` convert `134.23 s` (`91.94 s` in $O(N^2)$ `resolve_precursor_references`, `40.14 s` in `parse_mzml_entities`) at `100.68 MB`; `mzml-mgf` `27.52 s` at `22.95 MB`; `export-mgf` `6.46 s`; `100` whole-spectrum reads `2.85 s` (DuckDB) / `17.61 s` (Parquet)
- outlined Phase 1 Python/SQL fixes (bulk precursor ref resolution, cached `schema_spec()`, columnar Arrow batching, direct Parquet/`mzml-mgf` streaming, batched `MzDuckFile`/`export-mgf`/`export-mzml`), Phase 2 DuckDB compaction/block-size and mixed MS1+MS2 `filter_string` reconstruction, and Phase 3 RHEL-8-compatible static/pure-Rust `mzduck._native` acceleration

## 2026-12-11 15:40 Asia/Shanghai

- revised the speed/size plan (`design/develop-notes/20261211-1508-speed-and-size-optimization-plan.md`) with a parse profile and size experiments on PRIDE `1555082`
- new speed findings: `etree.QName` tag lookups (7.7M calls), `direct_params`, and per-call `pynumpress` overhead (~60 µs/call, 3.07 s for one file using MS-Numpress linear+zlib) are the main parse hotspots after the O(N²) precursor-reference resolution
- size finding: within plain lossless `FLOAT[]` + Zstd-6, peak storage is already at the floor in both DuckDB (ALPRD/ALP beat every alternative) and Parquet (DuckDB BYTE_STREAM_SPLIT writer beats all PyArrow variants); realistic gains are −5 to −6% for large `.mzduck` (no dead blocks, storage version) and −70 to −78% for small files (16 KiB blocks); 16 KiB blocks inflate large files by 9–34%, so block size must be size-adaptive
- the plan now adds a Phase 0 golden `EXCEPT ALL` equivalence harness and a Phase 3 process-parallel Python parser before the optional Rust accelerator; storage version default (`v1.2.0` vs `latest`) and any lossy/level/type changes are open user decisions
- host hazards recorded: `import pyarrow` before `duckdb` fails (`CXXABI_1.3.15`, system vs conda libstdc++), and `SET zstd_compression_level` is unsupported in DuckDB 1.5.2

## 2026-12-11 16:24 Asia/Shanghai

- implemented plan Phases 0–2 (no schema change; see `design/develop-notes/20261211-1624-speed-size-phase0-2-implementation.md`):
  - bulk in-memory precursor-reference resolution;
  - deferred scalar relations, so the full profile has no post-insert `UPDATE`s;
  - columnar Arrow writer;
  - cached schema spec;
  - cheaper XML tag and param handling;
  - lazy, bit-exact numba MS-Numpress linear/pic decoders;
  - pinned DuckDB storage version `v1.2.0`;
  - 256 MB import checkpoint threshold;
  - 16 KiB blocks for small outputs when smaller;
  - no compaction copy for temporary Parquet/MGF databases
- PRIDE `1555082` single run:
  - full convert 134.2 s → 31.9 s, 100.4 → 95.7 MB;
  - `--parquet` ~137 s → 33.7 s, same bytes;
  - `mzml-mgf` 27.5 s → 21.3 s, byte-identical output
- under parallel load, full convert was 6.5–7.4× faster on three PRIDE runs, and size fell up to −41% (old files carried up to 345 dead blocks from `UPDATE`s); small.mzML fell 5.26 → 1.19 MB
- row-level `EXCEPT ALL` equivalence vs the frozen baseline passed on all outputs, and `mzduck validate` reports 0 issues; pytest: 96 passed (3 new tests)
- new `.mzduck` files need DuckDB ≥ 1.2 to open

## 2026-12-11 16:37 Asia/Shanghai

- fixed singleton Numpress linear decoding, fallback when Numba fails to import, and validation of empty compressed payloads
- preserved independent relation specs while retaining the schema cache
- fixed compaction for quoted filenames and refreshed the output's storage codec metadata after copying
- declared the DuckDB Python 1.2 minimum and verified DuckDB, container Parquet, and MGF Parquet output with 1.2.0
- bundled the upstream Apache-2.0 notice and license for the adapted Numpress code
- passed all 102 tests and verified row-level equivalence and zero validation issues for PRIDE `1555082`

## 2026-12-11 17:06 Asia/Shanghai

- bumped the package and CLI to `0.2.5` and prepared GitHub release notes for the mzML import and DuckDB storage updates

## 2026-12-14 20:25 Asia/Shanghai

- added mantissa-bit rounding of stored m/z and intensity arrays, on by default: `--mz-mantissa-bits 20` (≤ 0.48 ppm) and `--intensity-mantissa-bits 13` (≤ 6.1e-5 relative)
  - half away from zero on the bit pattern, dtype kept
  - `23`/`52` or Python `None` turns it off
- recorded the policy in run metadata, manifest and MGF Parquet KV metadata; `validate` checks it (`mantissa_bits_exceeded`) and `diff` applies it
- MGF Parquet 11–16% smaller on PRIDE PXD042233 runs; bumped to `0.2.6`; tests: 111 passed

## 2026-12-14 20:26 Asia/Shanghai

- Review the import and storage commits since `v0.2.4` and the pending mantissa-rounding changes. Reproduce suspected regressions and run the full test suite after fixes.
- Preserve subnormal peak values and large integral intensities. Reject invalid mantissa counts and validate float arrays with the importer's rounding rules in both profiles.
- Compare compact peak arrays and account for rounding boundaries across bit counts, storage dtypes, and integer intensity policies.
- Passed 121 tests in Conda base and five validation regressions with DuckDB Python 1.2.0. The CLI validated and compared the bundled Parquet conversion successfully.

## 2026-12-14 21:02 Asia/Shanghai

- Prepared the reviewed mantissa-rounding changes for release as `v0.2.6`.
