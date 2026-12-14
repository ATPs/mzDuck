# mzDuck

mzDuck is a DuckDB-backed storage format, command-line tool, and Python package for mzML data.
It converts `.mzML` and `.mzML.gz` files into a compact relational container that is easy to query with SQL, easy to export to MGF, and able to round-trip back to semantic mzML.

The project is intentionally practical: a single-file primary container, a Python-first install story, direct DuckDB access, sparse exact metadata fallbacks, and export paths that match common downstream workflows.

## Why mzDuck?

- Single-file primary container: the default output is one DuckDB-backed `.mzduck` file.
- Python package and CLI: install with `pip`, run `mzduck ...`, or `import mzduck` directly.
- SQL-native workflow: query normalized spectrum, scan, precursor, chromatogram, parameter, and array relations directly.
- High-fidelity scope: schema v4 supports centroid/profile spectra, mixed polarity, chromatograms, one-to-many structures, and arbitrary binary arrays.
- Practical round-trip story: export MGF or semantic mzML from the same stored file.
- Compact storage: the normalized schema interns repeated definitions, uses exact-or-rule text reconstruction, and keeps a dedicated physical MGF-compact profile.

## mzDuck vs mzPeak

`mzPeak` is a broader file-format prototyping project. It explores multiple Parquet layouts, profile-oriented encodings, chromatograms, and a Rust-first implementation. `mzDuck` takes a narrower path.

| If you care most about... | Why `mzDuck` is often the better fit |
| --- | --- |
| A simple end-user workflow | `mzDuck` is built around one direct task: convert mzML into a compact, queryable file and export it again when needed. |
| Python-first usage | `mzDuck` installs and imports as a normal Python package, with a small public API and a matching CLI. |
| A single-file queryable container | The default output is one DuckDB file instead of an archive containing multiple member files. |
| Straightforward SQL analysis | The full profile exposes `mgf` as a compatibility view; the compact profile stores it as a physical table. |
| MGF-oriented downstream work | `mzDuck` has an explicit MGF-native contract, MGF export, and a single-file self-describing `*.mgf.parquet` mode. |
| mzML fidelity with minimal duplication | Run-level templates plus sparse exact overrides avoid storing repetitive text fields row-by-row. |
| Fewer user-facing encoding decisions | `mzDuck` hides most storage-layout complexity behind a small set of modes and defaults. |

Use `mzDuck` when you want a practical mzML analysis container for Python, SQL, and export workflows.
Use `mzPeak` when you need the broader format R&D surface, profile/chromatogram work, or the Rust-centered ecosystem.

## Current Scope

`mzDuck` currently targets:

- centroid or profile `.mzML` and `.mzML.gz` input, including mixed-polarity runs and chromatograms
- one input run per command invocation
- DuckDB-backed `.mzduck` as the primary container
- optional Parquet directory and Parquet ZIP exports of physical relations
- a single-file self-describing MGF Parquet export for MS2 workflows
- MGF export and semantic mzML export

Important scope notes:

- exported mzML is intended to be semantically faithful, not byte-identical XML
- `MzDuckFile.open()` supports DuckDB, Parquet directories, and Parquet ZIP containers; full Parquet mounts rebuild the derived `mgf` view in memory
- `--ms2-mgf-only` preserves the MGF-native contract only, not the full mzML detail layer

## Installation

### Requirements

- Python 3.10 or newer
- standard runtime dependencies are installed automatically from `pyproject.toml`
- `pynumpress` is only needed when importing mzML files whose binary arrays use MS-Numpress compression; the `numpress` extra also installs `numba`, which decodes MS-Numpress linear and positive-integer arrays about 5x faster with bit-identical results
- mzDuck requires the DuckDB Python package 1.2 or newer. New `.mzduck` files use DuckDB storage version `v1.2.0`.

### Install from source

```bash
python -m pip install .
```

For development:

```bash
python -m pip install -e .
```

Optional Numpress support:

```bash
python -m pip install ".[numpress]"
```

After installation, both of these should work:

```bash
mzduck --help
mzduck --version
python -m mzduck --help
```

## Python Package Usage

`mzDuck` can be used either as a CLI or as an importable Python package.
The public top-level API includes container access, conversion, export,
validation, and semantic diff helpers:

```python
from mzduck import (
    MzDuckFile,
    convert_mzml_to_mgf_parquet,
    convert_mzml_to_parquet,
    diff_paths,
    from_mzml,
    to_mgf,
    to_mzml,
    validate_path,
)
```

### Convert and inspect from Python

```python
from mzduck import from_mzml

handle = from_mzml(
    "input.mzML.gz",
    "output.mzduck",
    overwrite=True,
    compute_sha256=False,
    # Set round_intensity=False when exact fractional intensities are required.
    round_intensity=True,
    # Decoded m/z and intensity arrays default to float32; set either to 64
    # only when the downstream consumer requires float64 storage.
    mz_precision=32,
    intensity_precision=32,
)

try:
    print(handle.inspect())
    spectrum = handle.get_spectrum(1)
    print(spectrum["title"])
    print(spectrum["native_id"])
    print(spectrum["mz"])
    print(spectrum["intensity"])
finally:
    handle.close()
```

### Open an existing file and run SQL

```python
from mzduck import MzDuckFile

with MzDuckFile.open("output.mzduck") as db:
    print(db.metadata()["schema_version"])

    rows = db.query(
        """
        SELECT scan_number, rt_seconds, precursor_mz, precursor_charge
        FROM mgf
        WHERE precursor_mz BETWEEN ? AND ?
        ORDER BY rt_seconds
        """,
        [440.0, 450.0],
    ).fetchall()
    print(rows)
```

### Export from Python

```python
from mzduck import to_mgf, to_mzml

to_mgf("output.mzduck", "output.mgf")
to_mgf("output.mgf.parquet", "from-parquet.mgf", overwrite=True)
to_mzml("output.mzduck", "roundtrip.mzML", overwrite=True)
```

## Quick Start

Convert one file to the default `.mzduck` container:

```bash
mzduck convert input.mzML.gz -o output.mzduck --overwrite
```

Inspect the result:

```bash
mzduck inspect output.mzduck --json
```

Export MGF:

```bash
mzduck export-mgf output.mzduck -o output.mgf --overwrite
```

Export semantic mzML:

```bash
mzduck export-mzml output.mzduck -o roundtrip.mzML --overwrite
```

Create a single-file MGF Parquet artifact:

```bash
mzduck mzml-mgf input.mzML.gz -o output.mgf.parquet --overwrite
```

## Command Overview

`mzduck` provides seven subcommands:

- `convert`: convert one mzML file into `.mzduck`, Parquet directory, or Parquet ZIP
- `mzml-mgf`: convert one mzML file into one self-describing `*.mgf.parquet`
- `export-mgf`: export `.mzduck` or self-describing `*.mgf.parquet` to `.mgf`
- `export-mzml`: export `.mzduck` back to semantic `.mzML`
- `inspect`: print a summary of a `.mzduck` file
- `validate`: validate schema, content relations, issues, manifest, and checksums
- `diff`: semantically compare mzML or mzDuck inputs

Top-level `mzduck --help` summarizes the main workflows, profiles, storage
defaults, compatibility rules, exit statuses, and examples. Use
`mzduck COMMAND --help` for every command-specific option.

## Command Reference

### `mzduck convert`

Convert one `.mzML` or `.mzML.gz` file into a `.mzduck` file or a Parquet-based container.

```bash
mzduck convert input.mzML.gz -o output.mzduck --overwrite
```

Common examples:

```bash
mzduck convert input.mzML -o output.mzduck --overwrite
mzduck convert input.mzML.gz -o output.mzduck --overwrite
mzduck convert input.mzML.gz -o output.parquet.dir --parquet --overwrite
mzduck convert input.mzML.gz -o output.parquet.zip --parquet-zip --overwrite
mzduck convert input.mzML.gz -o output.ms2.mzduck --ms2-only --overwrite
mzduck convert input.mzML.gz -o output.mgf-only.mzduck --ms2-mgf-only --overwrite
mzduck convert input.withMS1.mzML -o output.ms1.mzduck --ms1-only --overwrite
mzduck convert input.withMS1.mzML -o output.window.mzduck --start-scan 1000 --end-scan 2000 --overwrite
```

#### Parameters

| Parameter | Meaning |
| --- | --- |
| `input.mzML[.gz]` | Input mzML file. `.mzML` and `.mzML.gz` are supported. |
| `output` | Positional output path. Use this or `-o/--out`. |
| `-o, --out` | Named output path. Use this or the positional output path. |
| `--overwrite` | Replace an existing output file or folder. |
| `--batch-size` | Number of spectra inserted per batch. Larger values may improve throughput; smaller values may reduce peak memory. Default: `5000`. |
| `--no-sha256` | Skip SHA-256 hashing of the source file in provenance metadata. |
| `--duckdb-compression {auto,zstd,uncompressed}` | DuckDB compression policy. Default: `auto`. |
| `--duckdb-compression-level` | Optional DuckDB Zstandard level. |
| `--parquet-compression {zstd,uncompressed}` | Parquet compression policy. Default: `zstd`. |
| `--parquet-compression-level` | Parquet Zstandard level. Default: `6`. |
| `--parquet-v2`, `--no-parquet-v2` | Enable or disable Parquet V2 encodings for Parquet output. Default: enabled. |
| `--round-intensity`, `--no-round-intensity` | Enable or disable half-away-from-zero rounding of finite intensity-array values before selected dtype conversion. Default: enabled. |
| `--mz32`, `--mz64` | Store all decoded m/z arrays as float32 or float64. Default: `--mz32`. |
| `--inten32`, `--inten64` | Store all decoded intensity arrays as float32 or float64. Default: `--inten32`. |
| `--mz-mantissa-bits N` | Round stored m/z values half away from zero to N explicit mantissa bits (1-52; relative error at most 2^-(N+1)). `23` keeps full float32, `52` full float64. Default: `20` (at most 0.48 ppm). |
| `--intensity-mantissa-bits N` | Round stored intensity values to N explicit mantissa bits, after `--round-intensity`. `23` keeps full float32. Default: `13` (relative error at most 6.1e-5). |
| `--index {spectrum,scan,id}` | Create an index; repeat for multiple targets. |
| `--issue-mode {warn,strict,repair}` | Select content-error handling. Default: `warn`. |
| `--index-scan` | Create the scan-number index. |
| `--index-scan-number` | Deprecated alias for `--index-scan`. |
| `--parquet` | Write one Parquet file per physical relation into an output directory instead of a `.mzduck` file. |
| `--parquet-zip` | Write the same physical Parquet members into one ZIP archive with no ZIP-level compression. |
| `--ms2-mgf-only` | Keep only `run_metadata` and the physical `mgf` table. This is the smallest MS2-focused mode. |
| `--no-ms1` | Skip MS1 spectra in the default mode. |
| `--ms2-only` | Keep only MS2 spectra in the full normalized layout. |
| `--ms1-only` | Keep only MS1 spectra in the full normalized layout. |
| `--start-scan` | Inclusive lower `scan_number` bound for subsetting. |
| `--end-scan` | Inclusive upper `scan_number` bound for subsetting. |
| `--start-index`, `--end-index` | Inclusive source-index bounds. |
| `--no-chromatograms` | Exclude chromatograms in the default mode. |
| `--chromatograms-only` | Exclude spectra and keep chromatograms. |

#### Notes

- Use either the positional output path or `-o/--out`, not both.
- `--parquet` and `--parquet-zip` are mutually exclusive.
- `--ms2-mgf-only`, `--ms2-only`, and `--ms1-only` are mutually exclusive.
- `--no-ms1` cannot be combined with `--ms1-only`.
- `--start-scan` cannot be greater than `--end-scan`.
- In the full profile, `mgf` is a derived compatibility view over normalized v4 relations.
- Intensity rounding changes arrays only. TIC, base-peak intensity, precursor intensity, and other scalar metadata retain their source values.
- m/z and intensity precision applies to spectrum, chromatogram, and auxiliary arrays. Raw/ASCII arrays and unrelated array roles are retained unchanged.

### `mzduck mzml-mgf`

Convert one `.mzML` or `.mzML.gz` file into one self-describing `*.mgf.parquet` file for MGF-style downstream processing.

```bash
mzduck mzml-mgf input.mzML.gz -o output.mgf.parquet --overwrite
```

#### Parameters

| Parameter | Meaning |
| --- | --- |
| `input.mzML[.gz]` | Input mzML file. |
| `output.mgf.parquet` | Required positional output path. Use this or `-o/--out`; no default path is inferred. |
| `-o, --out` | Required named output path. Use this or the positional output path; the supplied path is used as-is. |
| `--overwrite` | Replace an existing output file. |
| `--batch-size` | Number of spectra inserted per batch. Default: `5000`. |
| `--parquet-compression {zstd,uncompressed}` | Compression policy for the Parquet file. Default: `zstd`. |
| `--parquet-compression-level` | Requested Zstandard compression level. Default: `6`. |
| `--parquet-v2`, `--no-parquet-v2` | Enable or disable Parquet V2 encodings. Default: enabled. |
| `--round-intensity`, `--no-round-intensity` | Enable or disable half-away-from-zero intensity-array rounding before selected dtype conversion. Default: enabled. |
| `--mz32`, `--mz64` | Write `mz_array` as `FLOAT[]` or `DOUBLE[]`. Default: `--mz32`. |
| `--inten32`, `--inten64` | Write `intensity_array` as `FLOAT[]` or `DOUBLE[]`. Default: `--inten32`. |
| `--mz-mantissa-bits N` | Round `mz_array` values to N explicit mantissa bits (1-52). `23` keeps full float32. Default: `20`. |
| `--intensity-mantissa-bits N` | Round `intensity_array` values to N explicit mantissa bits (1-52). `23` keeps full float32. Default: `13`. |
| `--start-scan` | Inclusive lower `scan_number` bound. |
| `--end-scan` | Inclusive upper `scan_number` bound. |

#### Notes

- This command writes one Parquet file, not a Parquet container.
- Schema-version 2 MGF Parquet output contains ten columns: `spectrum_index`, `scan_number`, `source_index`, precursor fields, `title`, second-based `rt_seconds`, and the m/z/intensity arrays. It records `mzduck_mgf_schema_version=2` and does not include `rt` or `rt_unit`.
- The stored `title` column contains only the file-name title source. `export-mgf` uses a unique non-null `scan_number` in `TITLE`; missing or duplicated scans fall back to the unique dense `spectrum_index`. Older nine-column files fall back to `source_index`, and already-complete legacy titles are preserved.
- MGF Parquet files use `FLOAT[]` for both peak-array columns by default. Readers that require `DOUBLE[]` should use `--mz64 --inten64`.

### `mzduck export-mgf`

Export spectra from `.mzduck` or self-describing `*.mgf.parquet` to Mascot Generic Format.

```bash
mzduck export-mgf input.mzduck -o output.mgf --overwrite
mzduck export-mgf input.mgf.parquet -o output.mgf --overwrite
```

#### Parameters

| Parameter | Meaning |
| --- | --- |
| `input` | Input `.mzduck` file or self-describing `*.mgf.parquet` file. |
| `output.mgf` | Positional output path. Use this or `-o/--out`. |
| `-o, --out` | Named output path. Use this or the positional output path. |
| `--overwrite` | Replace an existing output file. |

#### Notes

- `.mzduck` export uses the physical `mgf` table and reconstructs `TITLE` from run metadata.
- Parquet input is supported only for the self-describing `*.mgf.parquet` files produced by `mzduck mzml-mgf`.
- Input format detection uses file content, so custom filenames work and a `.parquet` suffix alone does not change how a DuckDB container is opened.

### `mzduck export-mzml`

Export a `.mzduck` file back to semantic mzML using `psims`.

```bash
mzduck export-mzml input.mzduck -o output.mzML --overwrite
```

Precision examples:

```bash
mzduck export-mzml input.mzduck -o output.float32.mzML --32 --overwrite
mzduck export-mzml input.mzduck -o output.float64.mzML --64 --overwrite
mzduck export-mzml input.mzduck -o output.mz64-int32.mzML --mz64 --inten32 --overwrite
mzduck export-mzml input.mzduck -o output.mz32-int64.mzML --mz32 --inten64 --overwrite
```

#### Parameters

| Parameter | Meaning |
| --- | --- |
| `input.mzduck` | Input `.mzduck` file. |
| `output.mzML` | Positional output path. Use this or `-o/--out`. |
| `-o, --out` | Named output path. Use this or the positional output path. |
| `--overwrite` | Replace an existing output file. |
| `--32` | Write both m/z and intensity arrays as 32-bit floats. |
| `--64` | Write both m/z and intensity arrays as 64-bit floats. |
| `--mz32` | Write only m/z arrays as 32-bit floats. |
| `--mz64` | Write only m/z arrays as 64-bit floats. |
| `--inten32` | Write only intensity arrays as 32-bit floats. |
| `--inten64` | Write only intensity arrays as 64-bit floats. |

#### Notes

- `--32` and `--64` cannot be used together.
- `--mz32` and `--mz64` cannot be used together.
- `--inten32` and `--inten64` cannot be used together.
- By default, mzML export keeps the stored or source precision when possible.
- The export is semantic rather than byte-identical XML.

### `mzduck inspect`

Print a summary of counts, ranges, storage metadata, reconstruction policy, and table registry details for a `.mzduck` file.

```bash
mzduck inspect input.mzduck
mzduck inspect input.mzduck --json
```

#### Parameters

| Parameter | Meaning |
| --- | --- |
| `input.mzduck` | Input `.mzduck` file to inspect. |
| `--json` | Print machine-readable JSON instead of plain text. |

## Storage Model

Schema v4 separates spectra and primary arrays, scans and windows, chromatograms and arrays, shared precursors/selected ions/products, interned array definitions, auxiliary arrays, typed parameters, and structured import issues. Full DuckDB files expose `mgf` as a view. `--ms2-mgf-only` stores a physical `mgf` table plus metadata and issues.

Parquet containers include a checksummed `mzduck_manifest.json` and omit empty optional relations. See [design/design.md](design/design.md) for the complete relation and compatibility contract.

## Reconstruction Model

`mzDuck` tries to avoid storing repetitive text fields row-by-row when one exact run-level rule is enough.

### `TITLE`

`TITLE` uses a unique scan number when one exists; otherwise it uses the dense
`spectrum_index` so duplicate or missing scan numbers remain unambiguous:

```text
{mgf_title_source}.{number}.{number}.{precursor_charge}
```

### `native_id` and `spectrum_ref`

If all selected spectra match one exact run-level template, the template is stored once in `run_metadata`.
If not, `mzDuck` stores exact spectrum IDs in `spectra.native_id_override`.
Precursor references use `precursors.precursor_spectrum_index` when they resolve
uniquely and `precursors.spectrum_ref_override` as the exact fallback.

### `filter_string`

Filter-string reconstruction is conservative.
An encoder is accepted only when it reproduces every selected value exactly for that run.
If no exact rule exists, `mzDuck` stores the original strings instead of inventing an approximate rule.

## SQL Examples

### Inspect the MGF-native MS2 payload

```sql
SELECT scan_number, source_index, rt_seconds, precursor_mz, precursor_charge
FROM mgf
ORDER BY source_index;
```

### Join MS2 payload with the detail layer

```sql
SELECT
  m.scan_number,
  m.rt_seconds,
  m.precursor_mz,
  p.precursor_spectrum_index,
  p.collision_energy,
  i.mz AS selected_ion_mz,
  i.charge
FROM mgf AS m
LEFT JOIN precursors AS p
  ON p.owner_kind = 1
 AND p.owner_index = m.spectrum_index
 AND p.precursor_ordinal = 0
LEFT JOIN selected_ions AS i
  ON i.owner_kind = p.owner_kind
 AND i.owner_index = p.owner_index
 AND i.precursor_ordinal = p.precursor_ordinal
 AND i.ion_ordinal = 0
ORDER BY m.source_index;
```

### Build a simple extracted ion chromatogram

```sql
SELECT rt_seconds, SUM(p.intensity) AS xic
FROM (
  SELECT
    rt_seconds,
    UNNEST(mz_array) AS mz,
    UNNEST(intensity_array) AS intensity
  FROM mgf
) AS p
WHERE p.mz BETWEEN 499.5 AND 500.5
GROUP BY rt_seconds
ORDER BY rt_seconds;
```

### Find stored exact text fallbacks

```sql
SELECT s.spectrum_index, s.native_id_override, sc.filter_string_override
FROM spectra AS s
LEFT JOIN scans AS sc
  ON sc.spectrum_index = s.spectrum_index
 AND sc.scan_ordinal = 0
WHERE s.native_id_override IS NOT NULL
   OR sc.filter_string_override IS NOT NULL
ORDER BY s.spectrum_index;
```

## Historical Size Notes

Internal validation during v2 development used representative public PRIDE data, including accession `PXD010154`.
On one benchmark file, a `408.44 MiB` mzML converted to a `90.26 MiB` v2 `.mzduck`, compared with `83.26 MiB` for the matching `mzMLb` file.
Across a fixed 10-file `.mzML.gz` validation set, default DuckDB output averaged `97.2%` of source gzip size, with an observed range of `89.9%` to `102.3%`.

## Examples and Additional Docs

- [docs/usage.md](docs/usage.md): more usage examples
- [examples/README.md](examples/README.md): example scripts
- [mzduck/example_data/README.md](mzduck/example_data/README.md): bundled tiny example data
- [design/design.md](design/design.md): design notes

## Limitations

- schema-v2 and schema-v3 files are read-only compatibility inputs; new writes are schema v4
- Parquet-backed handles are read-only
- `mzduck export-mzml` aims for semantic fidelity, not source XML identity

## License

`mzDuck` is distributed under the terms of the [LICENSE](LICENSE) file.
