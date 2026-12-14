# mzDuck schema v4 design

## Scope and compatibility

mzDuck is a DuckDB-native analysis container for mzML data. The current writer produces files with `schema_version=4`. Readers accept real schema-v2 and schema-v3 DuckDB files through compatibility adapters; schema v1 is not supported. The bundled `tiny.mzduck` remains a schema-v3 compatibility fixture and `tiny-v2.mzduck` is the historical v2 fixture. The obsolete schema-v2 writer and its private helpers have been removed; v2 remains fully supported as a read, validation, and export input.

The CLI exposes the installed package version through `mzduck --version`.
Top-level help documents workflows, profiles, storage defaults, compatibility,
exit statuses, and representative examples; subcommand help remains the source
for complete command-specific options.

The full profile preserves centroid and profile spectra, mixed polarity, chromatograms, multiple scans and scan windows, multiple precursors and selected ions, activation/product data, arbitrary binary arrays, and typed CV/user parameters. The spectrum-only selection modes exclude chromatograms. `--ms2-mgf-only` is intentionally a smaller MGF-native contract rather than a complete mzML archive.

## Identity and units

- `spectrum_index` and `chromatogram_index` are dense, zero-based container identities.
- `source_index` records source order.
- native IDs remain exact through a run-level exact template or per-entity override.
- an optional `id` index contains every non-null canonical spectrum ID and records `id_index_complete=true`; older partial index tables fall back to reconstruction when no indexed match exists.
- `scan_number` is nullable and non-unique. `get_spectrum(scan_number)` raises `AmbiguousLookupError` if more than one spectrum matches.
- retention and chromatogram time values are stored in seconds.
- ion injection time is stored in milliseconds.
- unit conversion retains the source physical dtype where NumPy permits it.

## Physical relations

The full DuckDB profile uses normalized relations:

- `run_metadata`: provenance, feature/profile metadata, source/header fragments, counts, and embedded manifest.
- `spectra` / `spectrum_data`: scalar spectrum metadata and primary arrays.
- `scans` / `scan_windows`: one-to-many acquisition descriptions.
- `chromatograms` / `chromatogram_data`: chromatogram metadata and primary arrays.
- `precursors` / `selected_ions` / `products`: shared spectrum/chromatogram precursor and product model.
- `array_definitions`: interned array type, physical dtype, units, data-processing reference, and raw encoding descriptor.
- `auxiliary_arrays`: arbitrary parallel typed or raw arrays.
- `entity_params`: sparse typed CV/user parameter values with structural scope and ordinals.
- `import_issues`: structured errors, warnings, and deterministic repairs.

`mgf` is a derived view in the full DuckDB profile. It is a physical table only in `mgf-compact`, where the richer normalized relations are intentionally absent. Empty optional relations are omitted from Parquet containers.

## Binary arrays

An empty compressed binary payload is valid only when the effective array
length is explicitly zero (a per-array `arrayLength` overrides the parent
spectrum/chromatogram `defaultArrayLength`), the `<binary>` element exists,
and `encodedLength=0`. mzDuck records a correctly typed empty array without
invoking the decompressor and still validates time-array units. An empty
payload for a nonempty or unknown-length array, or a malformed nonempty stream,
remains an unresolved raw-array decoding error; warn mode preserves its bytes
and strict mode stops.

Supported physical payloads are `f32`, `f64`, `i32`, `i64`, ASCII bytes, and raw bytes. Array definitions are interned so accessions, names, units, source dtype, and encoding metadata are not repeated per entity.

Finite intensity values are rounded half away from zero by default before
precision conversion. Decoded numeric m/z and intensity arrays (f32, f64, i32,
and i64) default to f32 physical storage; `--mz64` and `--inten64` select f64
independently. The policy covers spectrum, chromatogram, and additional arrays
with those roles. Raw/ASCII arrays, unrelated array roles, NaN/Inf, TIC,
base-peak intensity, precursor intensity, and other scalar metadata are not
altered. Source dtype provenance remains in `array_definitions`; physical dtype
records the selected storage. `round_intensity=False` and
`--no-round-intensity` preserve decoded intensity values before the selected
dtype conversion.

After the dtype conversion, finite m/z and intensity values are rounded half
away from zero on the stored bit pattern to `mz_mantissa_bits` (default 20)
and `intensity_mantissa_bits` (default 13) explicit mantissa bits
(`round_float_mantissa`, which keeps the dtype). Subnormal values, zero, NaN,
infinities, and values that would overflow are unchanged. Bit counts at or above
the dtype width (23 for float32, 52 for float64) mean no rounding, as does
`None` in Python. Integral
intensities stay integral: integers below 2^14 already fit in 13 explicit bits
and are unchanged, and larger values round to multiples of a power of two. The policy is stored in run metadata,
the manifest normalization fields and features (`mz_mantissa_20`,
`intensity_mantissa_13`), and MGF Parquet KV metadata. Validation applies the same
rounding rule in the full and compact profiles and reports
`mantissa_bits_exceeded` for values that would change. Semantic diff compares
stored arrays at their declared precision and accounts for midpoint ambiguity
when the bit counts or storage dtypes differ.

If an array cannot be decoded without guessing, mzDuck stores the bytes after base64 decoding but before decompression/interpretation. `raw_encoding_json` identifies this as `base64-decoded-encoded-bytes` and retains the compression accessions and encoded length. A raw fallback is an unresolved content error, so warn mode keeps the container but validation and CLI exit status report failure; strict mode stops at the first error. mzML export puts the stored bytes and encoding descriptors back into a binary data array without interpreting them.

## Import issue policies

- `warn`: preserve as much content as possible, store unresolved issues, and finish the output. CLI exit code is 1 when unresolved errors remain.
- `strict`: stop at the first unresolved content error.
- `repair`: perform only deterministic, lossless structural repairs and record the original value, repaired value, and rule. It never silently guesses.

For example, a declared array length can be repaired from successfully decoded arrays. Scalar precursor and selected-ion charges use signed `TINYINT` storage. An out-of-range charge is set to `0`, prints a stderr warning, and records the original and replacement values in a resolved `import_issues` warning; the spectrum and its arrays are not discarded. Raw mzML charge arrays retain their declared source dtype.

## Text reconstruction and parameters

Native IDs and recognized filter strings use exact-or-rule compression only when a rule reproduces every applicable selected value. Otherwise the original string is stored. Parameters use sparse typed union columns (`bool`, `int`, `float`, `string`, or null). Semantic comparison normalizes equivalent numeric parameter representations; parameter and array order changes are informational, while content changes fail.

## Containers and manifest

All v4 outputs declare schema/profile/writer information and relation row counts in a manifest. DuckDB embeds it in `run_metadata`. Parquet directories and ZIP containers store `mzduck_manifest.json` with member roles, schema hashes, row counts, and SHA-256 checksums. ZIP members use `ZIP_STORED`; readers reject absolute paths, parent traversal, and duplicate members before extraction.

The same `MzDuckFile` API reads DuckDB files, Parquet directories, and Parquet ZIP files. Parquet-backed handles are read-only. Full Parquet containers reconstruct the derived `mgf` compatibility view in memory, so MGF export does not require a redundant physical Parquet member.

`mzduck mzml-mgf` writes a separate self-describing single-file MGF Parquet
artifact. Its required output path is explicit. MGF schema version 2 adds dense
`spectrum_index` to `scan_number`, `source_index`, precursor fields, a title
source, second-based `rt_seconds`, and m/z/intensity arrays, and records
`mzduck_mgf_schema_version=2` in Parquet metadata. It intentionally omits the
redundant `rt` and `rt_unit` columns. `mzduck export-mgf` uses a unique non-null
scan number for title identity, otherwise `spectrum_index`; older nine-column
files fall back to `source_index`, and already-complete titles are retained.
`rt_seconds` is written as `RTINSECONDS`. Python and CLI MGF export identify
single-file Parquet by its boundary magic rather than its filename extension.

## Public API

Canonical records are nested dictionaries containing arrays, scans, precursors, selected ions, products, parameters, and issues. Legacy flat spectrum aliases remain available for common fields and primary arrays. Top-level `to_mgf` accepts mzDuck containers and self-describing MGF Parquet, both export helpers expose overwrite control, and the two Parquet conversion functions are exported through `mzduck.__all__`.

Primary lookup and iteration methods are:

- `get_spectrum_by_index`, `get_spectrum_by_id`, `get_spectrum`, `iter_spectra`
- `get_chromatogram_by_index`, `get_chromatogram_by_id`, `iter_chromatograms`

## Validation and semantic diff

`mzduck validate` checks the schema; dense keys and structural ordinals; exactly one primary-data row per spectrum and chromatogram; scan-window, precursor, selected-ion, product, auxiliary-array, parameter, and array-definition references; valid owner kinds; union payloads and array lengths; parameter unions; declared array precision; manifest presence, declared/actual relation sets, and row counts; stored unresolved issues; and Parquet checksums. Dynamic relation names from external manifests are always treated as quoted SQL identifiers during validation and inspection. Normalized graph checks apply to the full profile; manifest relation and row-count checks cover both full and compact profiles. Schema-v2 files are checked through the read adapter.

`mzduck diff` compares mzML, mzML.gz, or mzDuck inputs after adapting them to the canonical v3 model. Default numeric comparison is exact and array dtype must match. When inputs declare rounding or array precision policies, the untransformed side is normalized with the same rounding-then-precision transform for m/z/intensity arrays; incorrect transformed values still fail. Other arrays remain exact. Explicit `--ppm`, `--atol`, and `--rtol` relax only continuous numeric comparisons. Header XML uses canonical XML comparison. Any recorded repair makes the semantic diff fail. Reports are available as text or versioned JSON with bounded details.

Both commands use exit code 0 for valid/equal, 1 for content invalid/different, and 2 for invalid options and other argument, I/O, or unreadable-input failures. Public option validation uses an internal `UsageError` subtype so content failures remain distinguishable.

## Compression and performance policy

DuckDB and Parquet compression controls are separate. DuckDB defaults to `auto`; Parquet defaults to Zstd level 6 and `PARQUET_VERSION 'V2'`. `parquet_v2=False` and `--no-parquet-v2` select V1 for every Parquet member, including single-file MGF Parquet. Manifests and MGF Parquet KV metadata record the selected policy. Requested indexes are explicit (`spectrum`, `scan`, `id`) and unavailable in Parquet containers.

DuckDB outputs pin `storage_compatibility_version='v1.2.0'`, which readers can open with DuckDB 1.2 or newer. The storage version is visible through `duckdb_databases().tags`. mzDuck requires the DuckDB Python package 1.2 or newer. When a staging database is at most 64 MiB, mzDuck tries a copy with 16 KiB blocks and keeps it if it is smaller. The copy records the storage codecs DuckDB actually used, which can change with block size. Large outputs keep the 256 KiB default. Temporary databases used for Parquet and MGF Parquet export skip the compaction copy.

In the full-profile importer, scalar data relations stay in memory as Arrow tables until finalization has decided native-ID templates, precursor references, and filter-string encoding. DuckDB inserts each finalized relation once. Peak-array relations stream in batches with a 256 MB automatic checkpoint threshold. MS-Numpress linear and positive-integer arrays use Numba ports of the reference decoders when Numba can import. The kernels compile lazily and raise a decode error for corrupted input. mzDuck decodes one-value linear arrays directly, including with zlib wrapping. Other arrays use the `pynumpress` decoder when acceleration is unavailable.

The compact profile must not exceed the same-content v2 container. For storage optimizations, output size is the primary acceptance criterion; read/export timings are reported for context but are not a release gate. Benchmarks must report the exact corpus, profile, precision, warm-up, repeated measurements, output sizes, and environment. Full v3 stores substantially more content than v2, so full-profile size is not compared as though the payload were identical.

The schema-v3 acceptance benchmark used PRIDE `PXD010154/1556259.mzML.gz`
(55,814 MS2 spectra). The fresh-copy MGF-compact v3 container was 93,073,408
bytes versus 117,714,944 bytes for the same-content v2 baseline. After warm-up,
three repeated measurements produced v3/v2 median ratios of 1.153 for 100
whole-spectrum reads and 0.994 for full MGF export.
