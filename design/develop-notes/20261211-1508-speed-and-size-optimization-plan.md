# Speed and file-size optimization plan (schema-v4 compatible)

Date: 2026-12-11 15:08 Asia/Shanghai
Status: Approved plan, revised 2026-12-11 15:40 with second-pass measurements (sections 3.1, 4–7). Phases 0–2 (except Phase 1 item 7 and Phase 2.3) implemented 2026-12-11 16:24; see `20261211-1624-speed-size-phase0-2-implementation.md`. Phases 3–5 not started.

## 1. Agreed Constraints & User Decisions

- **Zero schema changes**: Preserve schema v4 (`mzduck` DuckDB and Parquet containers) and MGF Parquet schema v2 completely. Existing schema-v2, schema-v3, and schema-v4 readers, validation, semantic diff, and bundled fixtures must remain 100% compatible.
- **Primary file-size targets**: Improve both `.mzduck` (DuckDB) and Parquet / `*.mgf.parquet`, while keeping **both directly queryable as plain `FLOAT[]` arrays** (no opaque binary-encoded peak blobs requiring custom decoders).
- **Rust native accelerator**: Approved (`mzduck._native`), preferring a **static / self-contained build compatible with Red Hat 8 (RHEL 8, glibc 2.28)** servers, with automatic fallback to optimized Python when unavailable.
  - **RHEL 8 packaging constraint**: A Python extension `.so` loaded into a glibc Python process cannot be `musl`-linked; instead, build a PyO3 `abi3-py310` extension using **pure-Rust crates** (no dynamic `libz.so`, `libzstd.so`, or `libstdc++` dependencies — e.g., `flate2` with `zlib-rs` or `miniz_oxide`, `quick-xml`, `base64`, `rayon`, `memchr`, `ryu`, `itoa`) and verify via `ldd` and `objdump -T` that only `libc.so.6` / `libm.so.6` / `libdl.so.2` / `libpthread.so.0` symbols `<= GLIBC_2.28` are required. If the build host glibc is newer than 2.28, build in a RHEL 8 / `manylinux_2_28` container, or ship a fully static `x86_64-unknown-linux-musl` helper binary.
- **Parquet default compression level**: Do NOT change the default `--parquet-compression-level` (keep `6`).
- **No lossy mantissa truncation in this round**: Skip `--intensity-mantissa-bits` and any additional lossy options; keep existing lossless-within-float32 + half-away-from-zero rounded-intensity defaults.
- **Benchmark & test scratch directory**: Use `/fastIO` (e.g., `/fastIO/mzduck_bench`) for temporary benchmark and test outputs. Run multiple independent test/benchmark jobs in parallel where helpful, and benchmark against real PRIDE mzML files in `/data2/pub/proteome/PRIDE/mzML/2019/07/PXD010154/` (e.g., `1555082.mzML.gz`, `1554460.mzML.gz`, `1554667.mzML.gz`).

## 2. Project Understanding & Host Environment Verified

- **Package**: `mzduck` v0.2.4, schema v4 (`mzduck/schemas/v3.json` + `mzduck/schema_v4.py`), Python 3.10+, pytest suite under `tests/` (`/data/p/anaconda3/bin/python -m pytest`).
- **Core architecture**:
  - Normalized schema v4 has 14 physical relations (`run_metadata`, `spectra`, `spectrum_data`, `scans`, `scan_windows`, `chromatograms`, `chromatogram_data`, `precursors`, `selected_ions`, `products`, `array_definitions`, `auxiliary_arrays`, `entity_params`, `import_issues`) plus a derived `mgf` view in full mode, or a physical `mgf` table in `--ms2-mgf-only` compact mode.
  - Ingestion (`mzduck/import_v3.py`, `mzduck/import_mzml.py`, `mzduck/parquet_v3.py`) streams XML with `lxml.etree.iterparse`, base64-decodes and decompresses binary arrays, rounds finite floating intensities half-away-from-zero, casts m/z and intensity arrays to `float32`, batches rows via Arrow into DuckDB, and optionally exports DuckDB tables to Parquet V2 (Zstd level 6).
  - Read/export/QA paths live in `mzduck/file.py`, `mzduck/export_mgf.py`, `mzduck/export_mzml.py`, `mzduck/validation.py`, and `mzduck/diff.py`.
- **Host environment verified**:
  - CPU cores: `nproc = 80`.
  - Python packages (`/data/p/anaconda3/bin/python`): `duckdb 1.5.2`, `pyarrow 24.0.0`, `numpy 2.4.4`, `lxml 6.1.0`, `pandas 3.0.2`, `pynumpress 0.0.9`, `zstandard 0.25.0`, `cython`, `maturin`, `numba` (`isal` and `pyo3` are not preinstalled in the Python environment).
  - Native toolchains: `rustc 1.96.0` (`/data/p/sys/rust/1.96.0/bin/rustc`), `cargo 1.96.0`, `maturin`, `gcc`/`g++ 11.5.0 (Red Hat 11.5.0-15.0.1)`, `/usr/bin/pigz`.
  - Cargo registry cache (`~/.cargo/registry/cache`) already has `flate2-1.1.9`, `itoa-1.0.18`, `memchr-2.8.2`, `rayon-1.12.0`. Verify crates.io connectivity or offline cache with `cargo` directly before selecting exact crate versions (`curl -sI https://crates.io` returned HTTP 403 on bare HEAD, likely User-Agent/HEAD rejection).

## 3. Baseline Measurements & Investigated Findings

### Small sample (`examples/data/small.mzML`: 1.41 MB, 48 spectra, 125,018 peaks)

- Full `.mzduck`: `537.2 ms`, `4,730,880 B` (after `copy_database_fresh`: `4,468,736 B`; with `default_block_size=16384`: `1,634,304 B` [-65%]; with `default_block_size=65536`: `2,240,512 B`).
- Full Parquet dir: `657.3 ms`, `362,425 B` (`spectrum_data.parquet`: `327,364 B`).
- `mgf.parquet`: `192.8 ms`, `97,905 B`.
- `iter_spectra` (48 spectra): `1,042.7 ms` (~22 ms/spectrum).
- `cProfile` showed `schema_v4.schema_spec()` + `copy.deepcopy()` ran 70 times, taking `140 ms` out of `271 ms` profiled conversion time.

### Real PRIDE run (`/data2/pub/proteome/PRIDE/mzML/2019/07/PXD010154/1555082.mzML.gz`)

- Source file: `102,202,773 B` gzip (`362.9 MB` XML), `51,669` spectra (`8,985` MS1 with `9,606,380` peaks + `42,684` MS2 with `4,908,128` peaks = `14,514,508` total peaks; `0` zero-intensity peaks), `1` chromatogram.
- **Full `.mzduck` convert**: **`134.23 s`**, **`100,675,584 B`** (`96.0 MiB`, `384` blocks of `256 KiB`):
  - `resolve_precursor_references`: **`91.94 s`** (68.5% of total runtime — executes one unindexed `UPDATE precursors` per MS2 precursor!).
  - `parse_mzml_entities`: **`40.14 s`**:
    - Raw `gzip.open` read of `362.9 MB` XML: `0.75 s`.
    - Unfiltered `lxml.iterparse` + `etree.QName`: `7.68 s` (tag-filtered `iterparse`: `4.86 s`).
    - Remaining ~32.5 s: Python XML traversal, base64/zlib/rounding, `ArrayDefinitions.intern` (`json.dumps`), per-row dicts, `pa.Table.from_pylist()`.
  - `finalize_filter_string_reconstruction`: `0.13 s` (resulted in `filter_string_encoding='raw'` because the run mixes MS1 `FTMS + p NSI Full ms [360.00-1300.00]` and MS2).
  - `build_initial_metadata`: `0.09 s`, `finalize_text_reconstruction`: `0.08 s`, `finalize_metadata`: `0.06 s`, `storage_codecs`: `0.04 s`.
- **DuckDB `.mzduck` storage breakdown & compaction findings**:
  - `spectrum_data` used `335` blocks (`83.75 MiB`): `mz_f32` (`179` blocks, `ALPRD`), `intensity_f32` (`160` blocks, `ALP`); the 10 all-NULL union columns (`*_f64`, `*_i32`, `*_i64`, `*_ascii`, `*_raw`) still showed `4` blocks each (`Constant`/`RLE`/`Dictionary`).
  - `copy_database_fresh` on full `.mzduck`: `2.03 s`, **`95,694,848 B`** (`-4,980,736 B` / `-4.95%` dead blocks removed).
  - Fresh copy + `storage_compatibility_version='latest'`: `2.00 s`, **`94,908,416 B`** (`-5.77 MB` / `-5.7%`).
  - Fresh copy + `storage_compatibility_version='latest'` + `default_block_size=65536`: `1.99 s`, **`94,646,272 B`** (`-6.03 MB` / `-6.0%`).
  - **DuckDB 1.5.2 bug discovered**: `mzduck/import_v3.py:1228` executes `SET zstd_compression_level = {level}`, which raises `Catalog Error: unrecognized configuration parameter "zstd_compression_level"` in DuckDB 1.5.2. Also DuckDB `ZSTD` only applies to `VARCHAR`/`BLOB` when `storage_compatibility_version='latest'` (or `>= v1.2.0`), never to `FLOAT[]` (which uses `ALPRD`/`ALP`).
- **Full Parquet dir export from `1555082.full.mzduck`**: `3.17 s`, **`68,771,477 B`** total:
  - `spectrum_data.parquet`: **`65,758,056 B`** (`intensity_f32`: `33,929,873 B`, `mz_f32`: `31,825,435 B`, both `BYTE_STREAM_SPLIT + Zstd-6`). All other 12 files combined = `3,013,421 B`.
  - Parquet V2 lossless `FLOAT[]` tuning on `spectrum_data.parquet`:
    - DuckDB V2 `zstd-6`: `65,758,056 B` (`2.38 s`) — already beats PyArrow V2 `zstd-6` at 1 MB (`66,987,903 B`), 8 MB (`65,960,673 B`), and 32 MB (`65,841,205 B`) page sizes.
    - DuckDB V2 `zstd-9`: `65,271,615 B` (`2.59 s`, -0.74%); `zstd-12`: `64,839,096 B` (`4.55 s`, -1.40%). (Keep default level `6` per user decision.)
- **`mzml-mgf` baseline**: **`27.52 s`**, **`22,951,841 B`**.
- **`export-mgf` full (DuckDB) baseline**: **`6.46 s`**.
- **`100 get_spectrum_by_index` baseline**: **`2.85 s`** (DuckDB), **`17.61 s`** (Parquet dir, extrapolated from 10 lookups in `1.76 s`).
- Scratch artifacts currently exist in `/fastIO/mzduck_bench` and can be reused or regenerated during benchmarking.

### 3.1 Second-pass measurements (2026-12-11 15:15–15:40)

All runs used `/data/p/anaconda3/bin/python`, DuckDB 1.5.2, PyArrow 24.0.0, scratch under `/fastIO/mzduck_bench/{exp,prof}`.

**Where parse time goes.** `cProfile` of a full convert of `1555082.mzML.gz`, with `resolve_precursor_references` stubbed out: 62.2 s wall under the profiler, 48.6 s profiled. Top costs:

| Hotspot | Calls | Time (profiled) | Fix |
|---|---|---|---|
| `local_name()` → `etree.QName(el).localname` | 7,688,189 | 7.9 s self | compare `el.tag` against precomputed `"{ns}cvParam"` etc. constants |
| `direct_params()` | 532,422 | 6.4 s self / 9.0 s cum | same tag constants; lazily build dicts; accession→param dict |
| `children()` / `child()` | 687k / 438k | 4.6 s / 4.1 s cum | single pass bucketing children by tag |
| pyteomics/pynumpress decode wrapper | 51,670 | 8.7 s cum | see numpress row below |
| `RelationWriter.append` + `flush` (`from_pylist`) | 449k / 25 | 1.5 s + 4.8 s | columnar buffers |
| `ParamCollector.add_many` | 480,753 | 2.1 s | tuple rows, stream to writer |
| `ArrayDefinitions.intern` (`json.dumps`) | 103,340 | 1.9 s | tuple key |
| `param_by_accession` linear scans | 1,073,825 | 1.9 s | per-element accession dict |
| `parse_first_scan_time` (re-parses scan params) | 51,669 | 1.2 s | reuse parsed scan params |
| gzip inflate (single thread) | — | 1.3 s | overlap via `pigz -dc` pipe or `isal` |
| `round_intensity_half_away_from_zero` | 51,670 | 0.9 s | skip mask/copy when all finite |

**MS-Numpress is a hotspot that was not in the first plan.** This file encodes one primary array with `MS-Numpress linear prediction compression followed by zlib compression`; the other uses plain zlib + 32-bit float. Each `pynumpress` call does a Python import lookup plus a `posix.stat` (51,738 `stat` calls in the profile) and copies element by element into a new NumPy array. Without the profiler, 51,670 `decode_*` calls on ~280-value arrays take **3.07 s**, about 60 µs per call, mostly overhead. Fix: a vectorized or numba numpress-linear/pic/slof decoder in `mzduck`, or the Rust port in Phase 4. It must be bit-identical to `pynumpress` (verify on every PXD010154 file).

**DuckDB `.mzduck` size: the peak arrays are already at the floor for plain `FLOAT[]`.** Measurements are a fresh `COPY FROM DATABASE` of `1555082.full.mzduck`:

| Variant | Bytes | vs fresh default |
|---|---|---|
| fresh default (ALPRD m/z, ALP intensity) | 95,694,848–95,956,992 | — |
| `STORAGE_VERSION 'v1.2.0'` | 95,432,704 | −0.3% |
| `STORAGE_VERSION 'latest'` | 94,908,416 | −0.8% |
| `'latest'` + 64 KiB blocks (first-pass number) | 94,646,272 | −1.1% |
| `'v1.2.0'` + 16 KiB blocks | 128,135,168 | **+34%** |
| `'latest'` + 16 KiB blocks | 104,656,896 | **+9%** |
| `disabled_compression_methods='alprd'` | 110,899,200 | +16% |
| `disabled_compression_methods='alp,alprd'` | 125,841,408 | +31% |

- Storing intensity as `INTEGER[]` (BitPacking) in DuckDB was larger than `FLOAT[]` (ALP): 43.3 MB vs 41.4 MB for the isolated column. All intensities in this run are integral after rounding, but that still doesn't help DuckDB. It is also a schema change, so it is ruled out.
- Full-scan read time is the same (0.20–0.24 s) for every codec variant, so size is the only thing that differs.
- **Small files behave very differently.** For `examples/data/small.mzML`, the direct convert is 4,730,880 B and a fresh copy is 4,468,736 B. `'v1.2.0'` gives 4,206,592; `'latest'` 3,944,448; `'v1.2.0'`+16 KiB 1,191,936; `'latest'`+16 KiB **962,560 (−78%)**. Small runs are dominated by the 14 relations × per-column 256 KiB blocks, not by peak data.
- **Correction to the first plan:** "16 KiB for small, 64 KiB for medium/large" is right for small files, but 16 KiB must never be used for large ones (+9% to +34%). The block size has to be chosen from an estimate of the output size.

**Parquet `spectrum_data` is also at the floor under the current constraints** (lossless float32, `FLOAT[]`, Zstd-6):

| Variant (PyArrow writer, Zstd-6, V2 pages) | Bytes |
|---|---|
| DuckDB writer, current (BYTE_STREAM_SPLIT) | **65,758,056** |
| PyArrow BSS m/z + BSS intensity | 66,803,474 |
| PyArrow, rows sorted MS1-first (BSS/BSS) | 65,655,741 (−0.15%) |
| PyArrow, dictionary intensity | 69,664,434 |
| PyArrow, PLAIN intensity | 73,373,983 |
| PyArrow, PLAIN m/z | 82,266,363 |
| *(schema change, excluded)* `INTEGER[]` intensity, BSS | 63,841,426 (−2.9%) |

- The run has 14,514,508 peaks: 6,451,410 distinct m/z, 843,355 distinct intensities, and 100% integral intensities after rounding, 73% of them < 65,536.
- Nothing lossless and within the constraints gains more than ~0.2%. The remaining Parquet bytes outside `spectrum_data` total ~3.0 MB, of which `spectra.parquet` is 1.54 MB.

**Size levers that need a new user decision (outside the agreed constraints; not planned):**
- Parquet Zstd-9 (−0.7%) or Zstd-12 (−1.4%, +2 s).
- Intensity mantissa truncation. An earlier scratch run (`/fastIO/mzduck_bench/t_drop{8,12,14,16}.parquet`) showed −3.8% / −12% / −12.8% / −19.6%; this needs re-verification before quoting.
- Integer-typed intensity storage (Parquet −2.9%; no DuckDB gain).

**Environment hazards found on this host (they affect benchmarking and users):**
1. `import pyarrow` before `import duckdb` (or before `import mzduck`) fails with `CXXABI_1.3.15 not found`. pyarrow's `libarrow.so` has `RUNPATH=$ORIGIN`, so it loads `/usr/lib64/libstdc++.so.6.0.30`. The duckdb extension needs conda's `/data/p/anaconda3/lib/libstdc++.so.6.0.34`. Benchmark scripts must import `duckdb` first or run with `LD_LIBRARY_PATH=/data/p/anaconda3/lib`. The environment fix (same-channel pyarrow/duckdb) is being handled separately by the user.
   - **Resolved 2026-12-11 16:00.** The conda-forge install (15:40) layered `numpy 1.26.4`, `pyarrow 13.0.0` and `python-duckdb 1.5.5` over the pip packages and broke `import pandas`. The user then removed the conda copies (`mamba remove --force …`, 15:46) and restored the pip set. Each package now has one dist-info (numpy 2.4.4, pyarrow 24.0.0, duckdb 1.5.2, pandas 3.0.2), and every import order works. Root cause: the PyPI `duckdb 1.5.2` wheel needs only `CXXABI_1.3.8`/`GLIBCXX_3.4.22`, which the system libstdc++ (up to `GLIBCXX_3.4.30`) provides. The earlier `CXXABI_1.3.15` failure came from a conda-forge-built `_duckdb` binary that had been installed under pip metadata. Rule: don't install `duckdb`/`python-duckdb` into base from conda-forge. Keep the PyPI wheel, and install the CLI separately as a standalone binary.
2. `SET zstd_compression_level` doesn't exist in DuckDB 1.5.2 (remaining settings: `force_compression`, `disabled_compression_methods`, `zstd_min_string_length`). `--duckdb-compression-level` crashes `convert`, and also `--ms2-mgf-only` via `copy_database_fresh`. The user is fixing this separately; Phase 1 must not conflict with that fix.

## 4. Revised Implementation Plan (ordered by measured payoff per unit risk)

Projected numbers are estimates derived from the profile above; each step must re-measure.

### Phase 0: Benchmark and equivalence harness (do first, ~0.5 day)

- Add a script outside the package (e.g. `examples/bench_convert.py` or under `/fastIO`) that imports `duckdb` first. It should run convert / `--parquet` / `mzml-mgf` / `export-mgf` / 100 indexed reads on `small.mzML`, `1555082`, `1554460`, and `1554667`, report the median of 3 after warm-up, and record output bytes and `pragma_database_size()`.
- **Golden equivalence check**, stronger than `mzduck diff`. For every relation in baseline vs optimized output, run `SELECT * EXCEPT ALL` both ways and require 0 rows. Exclude only `run_metadata` keys that legitimately differ (`created_at`, writer timings, `duckdb_storage_codecs` when storage options change). Zero-schema-change optimizations must be row-identical.
- Save baseline outputs once from the current commit into `/fastIO/mzduck_bench/baseline/`.

### Phase 1: Pure-Python hot-path fixes (target: full convert 134 s → ~20–25 s)

Order by measured payoff:

1. **Bulk precursor-reference resolution** (−92 s). Unchanged from the first plan: resolve in memory while streaming, put the deferred refs in one Arrow-registered `UPDATE … FROM`, and keep the ambiguity/duplicate-ID error semantics. Better still, emit the final `precursor_spectrum_index` at append time when the ref points backwards, which is the common MS2→MS1 case. Then no `UPDATE` touches `precursors` at all and there are no dead blocks (see Phase 2.1).
2. **Tag-constant XML traversal** (est. −12 to −15 s profiled, ~−8 s real). Detect the root namespace once. Precompute `T_CVPARAM = f"{{{ns}}}cvParam"` and similar constants, plus a non-namespaced fallback set. Replace `local_name`/`children`/`child` with `el.tag ==` comparisons and a single pass that buckets children by tag. Pass `tag=` to `iterparse`.
3. **`direct_params` → lightweight records + accession dict** (est. −5 s). Build params once per element as tuples or `__slots__` records, and expose `by_accession` as a dict. Parse the first scan's params once and reuse them in `parse_first_scan_time` and `parse_scans`.
4. **Fast MS-Numpress decode** (−2.5 to −3 s real). Write an in-package `numpress_linear`/`pic`/`slof` decoder, either a numba `@njit` (numba is already installed; keep it an optional dependency with fallback to pynumpress) or the Phase 4 native module. Call `zlib.decompress` directly instead of through the `pyteomics_utils._default_compression_map` lambdas. Bit-exactness test against `pynumpress` on random and real payloads.
5. **Cache `schema_spec()`** (`lru_cache` + return read-only or deep-frozen copies), and **tuple-key `ArrayDefinitions.intern`** (−1.9 s).
6. **Columnar `RelationWriter`** (est. −4 s). Use per-column Python lists for scalars. For `FLOAT[]` columns, append NumPy arrays and build `pa.ListArray.from_arrays(offsets, pa.array(np.concatenate(chunks)))`. Stream `ParamCollector` rows straight into the `entity_params` writer.
7. **Overlap gzip inflate.** When `/usr/bin/pigz` exists, read `.mzML.gz` through a `pigz -dc` subprocess pipe (−~1 s on the critical path). Fall back to `gzip.open`. Compute SHA-256 on the compressed bytes in the same pass (this merges the first plan's single-pass header + SHA-256 item).
8. **Rounding and precision cast fused.** Skip the `isfinite` mask and copy when the array is all-finite (`np.isfinite(a).all()` fast path), then `np.copysign(np.floor(np.abs(a) + 0.5), a, out=…)` in place on the already-owned buffer, then one `astype(float32)`.

Measure after items 1–3 before continuing. If 1–6 reach ≤25 s, Phase 3 (process-parallel parse) has a clear 10× path and Phase 4 Rust becomes optional.

### Phase 2: File-size work (realistic expectation: large runs −5 to −6%, small runs −70 to −78%, Parquet ≤ −1%)

1. **No dead blocks on full `.mzduck`** (−5.0%, 100.68 → ~95.7 MB on 1555082). Do this without paying for a 2 s `copy_database_fresh` on large files:
   - resolve precursor refs at append time (Phase 1.1);
   - decide `native_id_template` from a streaming check. The template is known after the first N spectra and confirmed at the end; write `native_id_override` only for rows that don't match, and fall back to a fresh copy only if the template is rejected late;
   - decide `filter_string_encoding` with a streaming `FilterStringDetector`, keeping overrides in a side buffer until it decides;
   - after this, the only remaining `UPDATE`s should touch `run_metadata`. Verify by comparing `pragma_database_size().used_blocks` against the fresh-copy size.
2. **Size-adaptive DuckDB storage** (requires a decision, see section 5):
   - storage version: recommend pinning `STORAGE_VERSION 'v1.2.0'` as the explicit default (−0.3% large / −6% small; readable by DuckDB ≥ 1.2). Offer `'latest'` (−0.8% / −12%) only behind a flag such as `--duckdb-storage-version latest`, because it raises the minimum reader version to the writer's DuckDB;
   - block size: use 16 KiB when the estimated output is < ~16 MB, otherwise the 256 KiB default. Estimate from decoded peak count × 8 bytes after the parse. The output is written to staging at 256 KiB, then fresh-copied into 16 KiB only for small outputs, where the copy is cheap. Benchmark the crossover on 3–4 file sizes (small.mzML, an MS2-only subset with `--end-index 2000`, 1555082). Never use 16 KiB above the crossover;
   - record the chosen storage version and block size in `run_metadata`/manifest (new metadata keys only, no relation schema change).
   - **Always pass an explicit storage version; never rely on DuckDB's default.** Tested 2026-12-11 with the DuckDB 2.0.1 CLI (amd64): its default `storage_compatibility_version` is `latest`. A database it creates with defaults can't be opened by Python duckdb 1.5.2 (`version number 999, but we can only read versions between 64 and 68`). If mzduck runs on a future duckdb 2.x Python package without pinning, new `.mzduck` files would silently become unreadable by 1.x readers. What does work: 2.0.1 reading 1.5.2-written `.mzduck` (read-only, and read-write without writes leaves the file byte-identical); 2.0.1 writing into an existing 1.5.2 file (the file keeps its storage version and 1.5.2 still reads it); 2.0.1 creating a file with `STORAGE_VERSION 'v1.2.0'`, which 1.5.2 reads. Add a test that the writer's storage version matches what is recorded in `run_metadata`.
3. **Mixed MS1+MS2 `filter_string` reconstruction** (unchanged from the first plan). It saves part of `scans` (`scans.parquet` is 320 KB, `scans` is 6 blocks in DuckDB), which is small on this corpus. Do it last in this phase.
4. **Parquet:** no lossless format work is planned beyond keeping the DuckDB writer, which beats every PyArrow configuration tested. Re-check that the direct-streaming `mzml-mgf`/`--parquet` path from the first plan (Phase 1 item 2 there) still uses the DuckDB `COPY … (FORMAT PARQUET)` writer. Switching to `pyarrow.parquet.ParquetWriter` costs about +1.6% in size.

### Phase 3: Process-parallel parsing in Python (new; target 20–25 s → ~3–5 s on 80 cores)

A lower-risk alternative to Rust for the parser:

- **Producer.** Read the decompressed stream in large chunks and split on `<spectrum ` / `</spectrum>` byte boundaries with `bytes.find`. Pass the header so the workers know the namespace. The serial importer does not expand `referenceableParamGroupRef` today (no references in `import_v3.py`), and the parallel path must keep exactly that behaviour. Emit batches of ~500 raw spectrum byte strings with their source indexes.
- **Workers** (`concurrent.futures.ProcessPoolExecutor`, ordered `map`). Each worker runs `lxml.etree.fromstring` on its batch, runs the Phase-1 parsers, and returns column batches (Arrow IPC buffers, or NumPy arrays + offsets) plus issues and per-entity IDs/refs.
- **Main process.** Append batches in source order, assign dense `spectrum_index` (selection filters run in workers; index assignment runs in the main process), resolve refs, and merge issues in source order. Strict mode raises on the first error in source order, so it stays deterministic.
- **Memory bound:** at most `workers × 2` batches in flight.
- It must produce row-identical output to the serial path (Phase 0 golden check). Keep the serial path behind `--jobs 1`, the default when the input is small.

### Phase 4: Rust native accelerator (only if Phase 3 leaves a clear gap; unchanged constraints)

Keep the first plan's RHEL 8 / pure-Rust / `abi3-py310` / glibc ≤ 2.28 requirements and the `ldd`/`objdump -T` checks. The scope narrows to what Phases 1–3 can't do well:

1. numpress linear/pic/slof + zlib + base64 + rounding + f32 cast in one pass, returning flat buffers + offsets (also usable by the Phase 3 workers);
2. the parallel MGF text formatter (`export-mgf`, 6.5 s → <1 s);
3. a full parallel XML splitter/parser only if Phase 3 measurements show it is still the bottleneck.

### Phase 5: Read, export and diff paths (unchanged from the first plan's item 3)

`MzDuckFile` caching, the `mgf` view without window sorts, batched `iter_spectra` / `export_mzml_v3` / `diff_paths`, Arrow-batched MGF formatting, and a single-pass `export_mzml_v3` header patching. Targets are unchanged: 100 `get_spectrum_by_index` 2.85 s → <0.1 s (DuckDB), 17.6 s → <0.5 s (Parquet). For Parquet, cache one DuckDB connection with the member views registered once, instead of re-scanning per lookup.

### Revised targets (1555082.mzML.gz, 102.2 MB gz, 51,669 spectra)

| Metric | Baseline | After Phase 1 | After Phase 3 | After Phase 4 |
|---|---|---|---|---|
| full `.mzduck` convert | 134.2 s | ~20–25 s | ~4–6 s | ~2–4 s |
| `mzml-mgf` | 27.5 s | ~12–15 s | ~3–4 s | ~1.5–3 s |
| `export-mgf` | 6.5 s | ~3 s (batching) | — | <1 s |
| `.mzduck` size | 100.68 MB | ~95.7 MB (no dead blocks) | — | — |
| `.mzduck` size with `v1.2.0` / `latest` storage | — | 95.4 / 94.9 MB | — | — |
| small.mzML `.mzduck` size | 4.73 MB | 1.19 MB (`v1.2.0`+16 KiB) / 0.96 MB (`latest`+16 KiB) | — | — |
| Parquet dir size | 68.77 MB | ~68.7 MB (no lossless lever) | — | — |

## 5. Open decisions for the user

1. **DuckDB storage version default:** `v1.2.0` (recommended: broad reader compatibility, −0.3% large / −75% small together with 16 KiB blocks) vs `latest` (extra −0.5% large / −5 points small, but files can't be opened by DuckDB older than the writer).
2. **Phase 3 before Phase 4?** Recommended. Process-parallel Python has no packaging risk and likely gets within ~2× of Rust for convert.
3. **Size beyond ~6%** needs relaxing a constraint (Zstd level, lossy intensity, integer intensity type). Nothing is planned until the user decides.

## 6. Verification & Benchmark Protocol for Executing Agent

- Phase 0 harness + golden `EXCEPT ALL` equivalence on `small.mzML`, `1555082`, `1554460`, `1554667`. Use `/fastIO/mzduck_bench`, with independent files in parallel tmux sessions.
- Full test suite: `/data/p/anaconda3/bin/python -m pytest` (and `ruff check` if installed).
- `mzduck/example_data/tiny-v2.mzduck` byte-identical (SHA-256 `c7f1749685f8c5a66ac672e0f0278c735cb0591ff3bb211e9ff631738eda9f8f`); `tiny.mzduck` validates cleanly.
- `mzduck validate` + `mzduck diff` (source mzML vs optimized output) on every benchmark file.
- Numpress decoder: bit-exact vs `pynumpress` for linear/pic/slof on random arrays (including empty, length 1–2, NaN-free extremes) and all real payloads in the benchmark files.
- If the storage version or block size changes: open outputs with the oldest supported DuckDB reader (pin a version for the test, e.g. 1.2.x in a throwaway venv), and record the minimum reader version in `design/design.md`.
- Rust artifacts: `ldd`, `objdump -T | grep GLIBC_` ≤ 2.28.
- Update `design/design.md`, a develop note, and `design/key-changes/key-changes.md` per `AGENTS.md`.

## 7. Known Pitfalls Recorded

- `mzduck/import_v3.py:1228` (`SET zstd_compression_level`) fails on DuckDB 1.5.2; the user is fixing it separately.
- Import order: the earlier `CXXABI_1.3.15` failure came from a conda-forge `_duckdb` binary and is resolved with the PyPI wheel. Before benchmarking, confirm one dist-info each for numpy/pyarrow/pandas/duckdb, and re-baseline if the pyarrow or duckdb versions change.
- DuckDB `ZSTD` never applies to `FLOAT[]` columns and only applies to `VARCHAR`/`BLOB` when `storage_compatibility_version` is `'latest'` (or `>= v1.2.0`). The default ALPRD/ALP float codecs are already the smallest available; don't disable them.
- DuckDB 2.x defaults new databases to `storage_compatibility_version='latest'`, which 1.5.x can't read. Pin the storage version explicitly in every writer path (`convert`, `copy_database_fresh`, staging DBs).
- 16 KiB DuckDB blocks inflate large files by 9–34%. Use them only below a measured size crossover.
- `mgf` view / `export_mgf` must preserve the exact duplicate-scan fallback (`spectrum_index`) and `ORDER BY spectrum_index`. Check whether any test inserts a non-zero starting `precursor_ordinal`/`ion_ordinal` before dropping the `row_number()` window sorting.
- `round_intensity_half_away_from_zero` must keep exact half-away-from-zero semantics (not IEEE round-half-to-even) and leave `NaN`/`Inf` untouched (boundary tests: `0.5`, `1.5`, `-0.5`, …).
- Parallel and native parsers must match the serial Python path 100% on `ms_level`, `representation`, `polarity`, declared-empty `<binary>` arrays (2026-11-24 fix), MS-Numpress arrays, raw fallback payloads, out-of-range `TINYINT` charges, unexpanded `referenceableParamGroupRef` handling, and the issue order and strict-mode first-error behaviour.
