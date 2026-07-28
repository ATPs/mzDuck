# Parquet V2 and rounded intensity optimization

Date: 2026-07-28 11:04 Asia/Shanghai

## Plan

- release package 0.2.1 without changing schema v3 or v2/v3 read compatibility
- default every Parquet writer to DuckDB `PARQUET_VERSION 'V2'`, with an explicit V1 opt-out
- round finite decoded spectrum, chromatogram, and additional floating intensity arrays half away from zero while preserving f32/f64 dtype
- leave NaN/Inf, integer/raw/ASCII arrays, TIC, base-peak intensity, precursor intensity, and other scalar metadata unchanged
- record both policies, make semantic diff understand the declared rounding transform, and validate its invariant
- verify all four V1/V2 and rounded/exact combinations on tests and a real PRIDE file

## Changes made

- added `--parquet-v2/--no-parquet-v2` and `--round-intensity/--no-round-intensity` to applicable CLI commands
- added keyword-only `parquet_v2=True` and `round_intensity=True` conversion options
- centralized half-away-from-zero conversion immediately after successful binary-array decoding
- added run metadata, manifest features/container policy, MGF Parquet KV metadata, inspect fields, diff normalization, and validation
- restored the derived `mgf` view when mounting a full normalized Parquet container, so the unified reader can export MGF without storing a redundant Parquet member
- added regression coverage for dtype preservation, boundary rounding, non-finite values, all intensity-array contexts, opt-outs, Parquet format versions, and corrupted rounded payloads

## Benchmark

On PRIDE `PXD010154/1556259.mzML.gz` (122,264,900 bytes; 60,030 total spectra, including 55,814 MS2 spectra), full normalized Parquet-directory conversions measured:

| Encoding | Intensity | Size (bytes) | Conversion (s) |
| --- | --- | ---: | ---: |
| V1 | exact | 125,811,352 | 127.87 |
| V1 | rounded | 94,967,106 | 128.51 |
| V2 | exact | 99,792,006 | 123.32 |
| V2 | rounded | 70,647,913 | 128.19 |

The default V2 + rounded combination is 43.8% smaller than V1 + exact and is 57.8% of the source gzip size. `spectrum_data.parquet` fell from 121,713,069 to 67,197,122 bytes and accounts for 98.8% of the total reduction, confirming that the gain comes from array encoding rather than metadata differences. With V2 held fixed, rounding reduces the complete container by 29.2%; with rounding held fixed, V2 reduces it by 25.6%.

Runtime is diagnostic rather than an acceptance gate for this optimization. Repeated timings are retained in the benchmark log, while the release decision is driven by the full-container size results above.

Diagnostic median timings for 100 whole-spectrum reads / full MGF export were 30.92 / 20.37 s (V1 exact), 35.01 / 18.52 s (V1 rounded), 27.05 / 20.61 s (V2 exact), and 27.63 / 19.21 s (V2 rounded).

## Final verification

- full conda-base suite: `48 passed, 15 warnings`
- the bundled schema-v2 fixture remains byte-identical at SHA-256 `c7f1749685f8c5a66ac672e0f0278c735cb0591ff3bb211e9ff631738eda9f8f`
- the regenerated current fixture and a schema-v3 fixture extracted from tag `v0.2.0` remain readable
- physical Parquet metadata reports format version 2 by default and version 1 with the opt-out; manifests and rounding metadata agree with all four benchmark combinations
- `git diff --check` passes, and both the installed distribution and imported module report version `0.2.1`
