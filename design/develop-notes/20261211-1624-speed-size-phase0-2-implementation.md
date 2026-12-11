# Speed and size optimization: Phase 0–2 implementation

Date: 2026-12-11 16:24 Asia/Shanghai
Plan: `design/develop-notes/20261211-1508-speed-and-size-optimization-plan.md`

## Scope implemented

From the plan, implemented now: Phase 0 (harness), Phase 1 items 1–6 and 8, and Phase 2 items 1–2. No relation schema change; schema v4 and MGF Parquet v2 are unchanged.

- **Precursor references** (`resolve_precursor_references`): one in-memory pass replaces the per-precursor `UPDATE` (42,684 `UPDATE`s on PRIDE `1555082`). Each precursor's row position is recorded at append time. Ambiguous or missing references keep the raw override and record issues in the same order as before.
- **No post-insert updates.** `RelationWriter` is now columnar. Scalar relations are deferred as in-memory Arrow tables: the native-ID template, precursor references and filter-string decisions rewrite their columns before a single insert. `spectrum_data`, `chromatogram_data` and `auxiliary_arrays` stream in batches. The filter-string rule now uses a grouped `arg_min` join instead of a correlated subquery, and reads the deferred `scans` table through a registered Arrow view.
- **XML traversal:** a cached tag→local-name map replaces `etree.QName`. `direct_params` is cheaper, and the first scan's params are parsed once (previously twice). Param regexes are precompiled. `ArrayDefinitions.intern` uses a tuple key instead of `json.dumps`. `ParamCollector` streams tuples straight into the `entity_params` writer instead of holding all rows until EOF.
- **Schema spec cache:** `schema_v3`/`schema_v4` cache the parsed contract. After review, both `schema_spec()` and `relation_spec()` return private copies.
- **Numpress:** new `mzduck/numpress.py` holds numba ports of `decodeLinear`/`decodePic`. numba is imported lazily on first use; plain zlib bypasses pyteomics. These ports are used only for codecs `pynumpress` supports. On 15,982 synthetic cases and 9,195 real PRIDE payloads there were 0 bit mismatches, and decoding is 5.6× faster. `pynumpress` aborts the process (uncaught C++ `throw`) on truncated payloads; the port raises `ValueError`, which becomes the normal raw fallback.
- **Rounding:** an all-finite fast path for `round_intensity_half_away_from_zero` gives identical results.
- **DuckDB storage:**
  - `storage_compatibility_version='v1.2.0'` is pinned in all writer connections (previously the implicit `v1.0.0+`);
  - `checkpoint_threshold='256MB'` during import;
  - staging databases ≤ 64 MiB are rewritten with 16 KiB blocks and kept only if smaller;
  - temporary databases used by `--parquet` and `mzml-mgf` (`_temporary_output=True`) skip all compaction copies, including the previous unconditional MGF-compact copy.
- `numba` was added to the `numpress` optional extra.

## Not implemented (next)

- Phase 1 item 7 (`pigz` read pipe).
- Phase 2.3 (mixed MS1+MS2 filter-string rule).
- Phase 3 (process-parallel parsing).
- Phase 4 (Rust).
- Phase 5 (read/export batching).
- The `--duckdb-compression-level` crash on DuckDB 1.5.2 is left for the user's separate fix.

The remaining serial cost on `1555082` is mostly per-element Python work: `direct_params` 6.1 s and `local_name` 2.0 s, out of 38 s profiled. Phase 3 is the next large step.

## Verification

- `/data/p/anaconda3/bin/python -m pytest`: 96 passed. Three new tests: bulk/missing/ambiguous precursor references and issue order; pinned storage version with 16 KiB blocks and no dead blocks; bit-exact Numpress decoders.
- `ruff check mzduck`: only the pre-existing E731 in `export_mzml.py`.
- Harness under `/fastIO/mzduck_bench/bench/` (`run.sh`, `equiv.py`). Baseline package frozen at `/fastIO/mzduck_bench/baseline_pkg`.
- `equiv.py` runs `EXCEPT ALL` both ways on every relation and compares `run_metadata` keys and manifest relations/features. It reported EQUIVALENT for `small`, `1555082`, `1554460`, `1554667` (full) and `1555082 --ms2-only`. The only differences are `conversion_timestamp` and `duckdb_storage_codecs`.
- `mzduck validate`: 0 issues on all three PRIDE outputs.
- `mzml-mgf` output is byte-identical. The `--parquet` directory is byte-identical except `run_metadata.parquet` (timestamp).

## Results

Single run, one conversion at a time, PRIDE `1555082.mzML.gz` (102.2 MB gz, 51,669 spectra):

| Command | Before | After | Change |
|---|---|---|---|
| `convert` (full `.mzduck`) | 134.2 s, 100.4 MB | 31.9 s, 95.7 MB | 4.2× faster, −4.7% |
| `convert --parquet` | ~137 s, 68.77 MB | 33.7 s, 68.77 MB | 4.1× faster, same size |
| `mzml-mgf` | 27.5 s, 22.95 MB | 21.3 s, 22.95 MB | 1.3× faster, identical |
| `convert` small.mzML | 0.5–2.5 s, 5.26 MB | 1.1 s, 1.19 MB | −77% |

Nine conversions in parallel (same load for baseline and new):

| File / mode | Before | After |
|---|---|---|
| 1554460 full | 186.9 s, 225.5 MB | 28.9 s, 132.1 MB (6.5×, −41.4%) |
| 1554667 full | 252.6 s, 127.7 MB | 35.4 s, 101.2 MB (7.1×, −20.7%) |
| 1555082 full | 235.9 s, 100.4 MB | 31.9 s, 95.7 MB (7.4×, −4.7%) |
| parquet (three files) | 189–258 s | 33–39 s (5.8–6.7×), size ±5 bytes |
| mgf (three files) | 20.5–29.7 s | 16.1–21.9 s (1.3–1.4×), identical |

The large size drops come from dead space: baseline `1554460` had 345 free blocks out of 860, and `1554667` had 81 out of 487. New outputs have 1 free block. `1555082 --ms2-only`: 47.7 → 36.2 MB (−24%).

## Compatibility note

New `.mzduck` files require DuckDB ≥ 1.2 to open, because the storage version is now `v1.2.0`. Previously they used the implicit `v1.0.0+`. This was the plan's recommended default; the user can switch to `latest` (−0.5% more on large files) by changing `DUCKDB_STORAGE_VERSION`.
