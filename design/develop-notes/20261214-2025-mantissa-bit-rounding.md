# Mantissa-bit rounding for stored m/z and intensity arrays

Date: 2026-12-14 20:25 Asia/Shanghai

## Plan

- add independent, configurable mantissa-bit rounding for decoded m/z and
  intensity arrays, on by default: m/z 20 bits, intensity 13 bits
- apply it right after the existing dtype conversion, so every writer (mzDuck
  container, Parquet container, MGF Parquet) gets the same policy
- record the policy, check it in `validate`, and account for it in `diff`
- release as 0.2.6

## Changes

- `import_v3.round_float_mantissa(values, bits)`:
  - rounds half away from zero on the float32/float64 bit pattern and keeps the dtype
  - relative error at most 2^-(bits+1)
  - leaves zero, NaN, infinities and values that would overflow unchanged
  - is a no-op at or above the dtype width (23 for float32, 52 for float64), for `None`, and for non-float dtypes
- `normalize_mantissa_bits` accepts 1-52 or `None`.
- `DEFAULT_MZ_MANTISSA_BITS = 20` (≤ 0.48 ppm) and `DEFAULT_INTENSITY_MANTISSA_BITS = 13` (≤ 6.1e-5 relative).
- Python API: `mz_mantissa_bits` / `intensity_mantissa_bits` keyword arguments on
  `from_mzml`, `MzDuckFile.from_mzml`, `convert_mzml_to_mzduck`,
  `convert_mzml_to_parquet` and `convert_mzml_to_mgf_parquet`.
- CLI: `--mz-mantissa-bits N` and `--intensity-mantissa-bits N` on `convert` and `mzml-mgf`.
- Metadata:
  - run metadata `mz_mantissa_bits` / `intensity_mantissa_bits` (`full` when off)
  - manifest normalization fields and features `mz_mantissa_N` / `intensity_mantissa_N`
  - MGF Parquet KV `mzduck_mz_mantissa_bits` / `mzduck_intensity_mantissa_bits`
- Validation: `mantissa_bits_exceeded` for finite values off the declared grid
  (MGF, spectrum, chromatogram and auxiliary arrays).
- Diff: rounds both sides to the coarser declared policy before comparing.
- Integer intensity rounding still runs first; the result stays integral.

## Measurements

PRIDE PXD042233 MGF Parquet (existing files, rewritten with the same writer):

- `3162509`: 16,152,408 → 14,353,053 bytes (−11%)
- `3174547`: 175,161,914 → 147,553,578 bytes (−16%)

The full 7,370-run project (585 GB) was converted on XCLabServer003 with
`mzduck_mantissa.py` from the ProtInsight run folder.

## Tests

- new `tests/test_mantissa_bits.py`:
  - exact-rational reference for float32 at 1, 13, 20 and 22 bits, including halfway ties, powers of two and their neighbours
  - float64 rounding, special values and no-op cases
  - bit-count validation
  - `mzml-mgf` defaults and opt-out
  - container metadata, validation (including a tampered off-grid value) and diff
- updated the KV-metadata expectations in `tests/test_parquet.py`; the exact-intensity fidelity test now turns mantissa rounding off explicitly
- full suite: 111 passed
