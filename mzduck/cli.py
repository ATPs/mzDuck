"""Command line interface for mzDuck."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import duckdb

from . import __version__
from .export_mgf import export_mgf_parquet
from .diff import diff_paths, format_diff_text
from .file import MzDuckFile
from .import_mzml import convert_mzml_to_mgf_parquet, convert_mzml_to_parquet
from .validation import format_validation_text, validate_path


class HelpFormatter(argparse.RawDescriptionHelpFormatter, argparse.ArgumentDefaultsHelpFormatter):
    """Keep examples readable while still showing defaults."""


MAIN_DESCRIPTION = """\
mzDuck stores centroid mzML spectra in a compact relational container.

The default container is DuckDB-backed `.mzduck`, but `mzduck convert` can also
write physical tables as Parquet files in a folder or in an uncompressed zip,
and `mzduck mzml-mgf` can write one self-describing single-file MGF parquet.
The v2 layout stores MS2 payload in a physical `mgf` table, keeps richer mzML
detail in `ms2_spectra` when requested, stores sparse exact fallbacks only when
reconstruction is not exact, and writes DuckDB output through a fresh-file
compact-copy step so the final file stays small.
"""


MAIN_EPILOG = """\
Layout:
  run_metadata
    run-level provenance, header fragments, templates, filter-string policy,
    counts, table registry, `container_format`, and `source_compression`.
  mgf
    physical MS2 payload table. It stores scan_number, source order, RT,
    precursor payload, and peak arrays.
  ms1_spectra
    physical MS1 spectra plus arrays when MS1 is included.
  ms2_spectra
    physical MS2 detail-only table keyed by scan_number. It stores mzML detail
    that is not part of the MGF-native payload.
  spectrum_text_overrides
    sparse exact text fallbacks for native_id, spectrum_ref, and filter_string.
    Empty optional tables are omitted from final output.
  spectrum_extra_params
    mzML params not covered by typed columns, grouped by scope.
    Empty optional tables are omitted from final output.

Reconstructed vs stored fields:
  TITLE is always derived from run metadata plus scan_number/charge.
  native_id and spectrum_ref use run-level templates when exact; otherwise
  mzDuck stores only the original rows that need exact fallback.
  filter_string uses per-run encoder detection. An encoder is accepted only
  when it reproduces every selected spectrum exactly. If not, mzDuck stores the
  original strings instead of inventing an approximate rule.
  In `--ms2-mgf-only`, only the MGF-native payload is stored. That mode keeps
  `run_metadata` plus physical `mgf` and intentionally omits richer mzML
  detail tables.

Compaction:
  mzDuck writes DuckDB output to a staging database and then copies into a
  fresh final file. Parquet output modes export only physical relations that
  are actually present, and empty optional tables are omitted there too.

Round-trip scope:
  mzDuck targets semantic round-trip for supported centroid mzML content.
  Exported mzML is not expected to be byte-identical XML, but typed fields,
  templates, exact text overrides, and stored extra params are used to keep the
  reconstructed spectra faithful to the source run when detail tables are
  present. `--ms2-mgf-only` preserves the MGF-native contract, not full mzML
  detail.

Examples:
  mzduck convert input.mzML -o output.mzduck --overwrite
  mzduck convert input.mzML.gz -o output.mzduck --overwrite
  mzduck convert input.mzML.gz -o out-dir --parquet --overwrite
  mzduck convert input.mzML.gz -o out.parquet.zip --parquet-zip --overwrite
  mzduck convert input.withMS1.mzML -o output.mzduck --index-scan
  mzduck convert input.mzML -o output.mzduck --ms2-mgf-only --start-scan 100 --end-scan 500
  mzduck convert input.withMS1.mzML -o ms1-only.mzduck --ms1-only
  mzduck convert input.withMS1.mzML -o ms2-only.mzduck --ms2-only
  mzduck convert mzduck/example_data/tiny.mzML -o /tmp/tiny.mzduck --batch-size 1 --no-sha256
  mzduck mzml-mgf input.mzML.gz -o output.mgf.parquet --overwrite
  mzduck inspect /tmp/tiny.mzduck --json
  mzduck export-mgf /tmp/tiny.mzduck -o /tmp/tiny.mgf --overwrite
  mzduck export-mzml /tmp/tiny.mzduck -o /tmp/tiny.mzML --mz64 --inten32 --overwrite
  mzduck export-mzml /tmp/tiny.mzduck -o /tmp/tiny.float32.mzML --32 --overwrite

Output paths:
  Commands that write files accept either a positional output path or -o/--out.
  For example, these are equivalent:
    mzduck convert input.mzML output.mzduck
    mzduck convert input.mzML -o output.mzduck

mzML precision flags for export-mzml:
  --32       write both m/z and intensity binary arrays as 32-bit floats
  --64       write both m/z and intensity binary arrays as 64-bit floats
  --mz32     write only m/z arrays as 32-bit floats
  --mz64     write only m/z arrays as 64-bit floats
  --inten32  write only intensity arrays as 32-bit floats
  --inten64  write only intensity arrays as 64-bit floats

Defaults:
  Default convert mode keeps physical `mgf`, detail `ms2_spectra`, MS1 when
  present, MSn when present, run_metadata, and non-empty fallback tables.
  --ms2-only keeps `run_metadata`, physical `mgf`, detail `ms2_spectra`, and
  any non-empty fallback tables.
  --ms2-mgf-only keeps only `run_metadata` and physical `mgf`.
  --index-scan creates `idx_mgf_scan_number` on `mgf(scan_number)` so exact
  scan lookups stay fast.
  mzml-mgf writes a single self-describing parquet file that includes the MGF
  payload plus derived `title` and second-based `rt_seconds`. In that parquet,
  `title` stores the file-name title source, and export-mgf reconstructs the
  full per-spectrum TITLE from title + scan_number + charge.
  mzDuck stores peak arrays in the source dtype where possible.
  mzML export defaults to the stored/source dtype unless precision flags are used.
"""

# Schema-v3 summary shown by the top-level help. Detailed relation semantics live
# in design/design.md and are intentionally not duplicated in every subcommand.
MAIN_DESCRIPTION = """\
mzDuck converts mzML mass-spectrometry data into compact, queryable DuckDB or
Parquet containers and exports stored data back to MGF or semantic mzML.

The full profile preserves centroid/profile spectra, mixed polarity,
chromatograms, nested precursor/scan structures, arbitrary typed arrays, and
raw encoded fallbacks. New output uses schema v4; historical schema-v2 and
schema-v3 DuckDB
files remain readable through the compatibility adapter.
"""

MAIN_EPILOG = """\
Core workflows:
  Convert mzML to the default single-file DuckDB container:
    mzduck convert input.mzML.gz -o output.mzduck --overwrite

  Write normalized Parquet as a directory or ZIP container:
    mzduck convert input.mzML.gz -o parquet-dir --parquet --overwrite
    mzduck convert input.mzML.gz -o parquet.zip --parquet-zip --overwrite

  Create and later export a self-describing single-file MGF Parquet artifact:
    mzduck mzml-mgf input.mzML.gz -o output.mgf.parquet --overwrite
    mzduck export-mgf output.mgf.parquet -o output.mgf --overwrite

Commands:
  convert      mzML/mzML.gz -> .mzduck, Parquet directory, or Parquet ZIP
  mzml-mgf     mzML/mzML.gz -> self-describing single-file .mgf.parquet
  export-mgf   .mzduck or .mgf.parquet -> Mascot Generic Format
  export-mzml  full mzDuck container -> semantic mzML
  inspect      show schema, profile, counts, ranges, and storage policies
  validate     check schema, relations, arrays, manifests, and checksums
  diff         semantically compare mzML, mzML.gz, or mzDuck inputs

Profiles and fidelity:
  The default full profile preserves spectra, chromatograms, nested structures,
  parameters, and typed or raw arrays. Its `mgf` relation is a derived view.
  --ms2-mgf-only stores a physical MGF table and intentionally omits the full
  mzML detail model. mzML export is semantically faithful, not byte-identical.

Storage defaults:
  DuckDB output uses automatic compression. Parquet output uses Zstd level 6
  and Parquet V2 encodings. Decoded m/z and intensity arrays default to
  float32; use --mz64 and/or --inten64 to retain 64-bit floating storage.
  Finite intensity values are rounded half away from zero before conversion.
  Use --no-parquet-v2 or --no-round-intensity when those policies are unwanted.
  TIC, base-peak intensity, precursor intensity, and other scalar metadata are
  not rounded.

Compatibility and safety:
  Readers accept schema-v2 DuckDB plus schema-v3/schema-v4 DuckDB and Parquet containers.
  Parquet directory and ZIP handles are read-only. Validation and diff expose
  stored import issues; raw undecodable arrays are retained without guessing.

Exit status:
  0  success, valid container, or semantically equal inputs
  1  content issues, invalid container, or semantic differences
  2  arguments, I/O, permissions, or unreadable input errors

Examples:
  mzduck convert input.mzML -o output.mzduck --overwrite
  mzduck convert input.mzML -o output.64.mzduck --mz64 --inten64 --overwrite
  mzduck convert input.mzML -o exact.mzduck --no-round-intensity --overwrite
  mzduck convert input.mzML -o mgf-only.mzduck --ms2-mgf-only --overwrite
  mzduck validate output.mzduck --json
  mzduck diff input.mzML output.mzduck
  mzduck inspect output.mzduck --json
  mzduck export-mgf output.mzduck -o output.mgf --overwrite
  mzduck export-mzml output.mzduck -o output.mzML --mz64 --inten32 --overwrite

Run `mzduck COMMAND --help` for every option and command-specific examples.
"""


def build_parser():
    parser = argparse.ArgumentParser(
        prog="mzduck",
        formatter_class=HelpFormatter,
        description=MAIN_DESCRIPTION,
        epilog=MAIN_EPILOG,
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
        help="show the installed mzDuck version and exit",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    convert = subparsers.add_parser(
        "convert",
        help="convert mzML to mzDuck or Parquet",
        formatter_class=HelpFormatter,
        description="Convert one mzML or mzML.gz file into schema-v4 DuckDB or Parquet output.",
        epilog="""\
Examples:
  mzduck convert input.mzML -o output.mzduck --overwrite
  mzduck convert input.mzML.gz -o output.mzduck --overwrite
  mzduck convert input.withMS1.mzML -o output.mzduck --index-scan
  mzduck convert input.mzML -o mgf-only.mzduck --ms2-mgf-only --overwrite
  mzduck convert input.mzML.gz -o out-dir --parquet --overwrite
  mzduck convert input.mzML.gz -o out.parquet.zip --parquet-zip --overwrite
  mzduck convert input.withMS1.mzML -o no-ms1.mzduck --no-ms1
  mzduck convert input.withMS1.mzML -o scan-window.mzduck --start-scan 1000 --end-scan 2000
  mzduck convert mzduck/example_data/tiny.mzML /tmp/tiny.mzduck --batch-size 1 --no-sha256

Table modes:
  default         full normalized spectra and chromatograms; mgf is a view
  --ms2-mgf-only  physical MGF payload plus metadata and import issues
  --ms2-only      full normalized relations restricted to MS2 spectra
  --ms1-only      full normalized relations restricted to MS1 spectra
  --chromatograms-only
                  full normalized relations restricted to chromatograms

Container modes:
  default         write one DuckDB-backed .mzduck file
  --parquet       write one parquet file per physical relation into a folder
  --parquet-zip   write the same parquet members into one zip file with no
                  zip-level compression
""",
    )
    convert.add_argument("input_mzml", metavar="input.mzML[.gz]")
    convert.add_argument("output_mzduck", nargs="?", metavar="output")
    convert.add_argument("-o", "--out", dest="out", metavar="output")
    convert.add_argument("--overwrite", action="store_true", help="replace an existing output file or folder")
    convert.add_argument("--batch-size", type=int, default=5000, help="number of spectra per insert batch")
    convert.add_argument("--no-sha256", action="store_true", help="skip source file SHA-256 hashing")
    convert.add_argument(
        "--duckdb-compression",
        choices=["zstd", "auto", "uncompressed"],
        default="auto",
        help="compression policy for DuckDB output",
    )
    convert.add_argument(
        "--duckdb-compression-level",
        type=int,
        help="requested zstd compression level for DuckDB output",
    )
    convert.add_argument(
        "--parquet-compression",
        choices=["zstd", "uncompressed"],
        default="zstd",
        help="compression policy for Parquet members",
    )
    convert.add_argument(
        "--parquet-compression-level",
        type=int,
        default=6,
        help="requested zstd compression level for Parquet members",
    )
    convert.add_argument(
        "--parquet-v2",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="use Parquet V2 encodings for Parquet outputs",
    )
    convert.add_argument(
        "--round-intensity",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="round finite intensity-array values half away from zero before selected dtype conversion",
    )
    add_array_precision_arguments(convert)
    convert.add_argument(
        "--index-scan-number",
        action="store_true",
        help="deprecated alias for --index-scan",
    )
    convert.add_argument(
        "--index-scan",
        action="store_true",
        help="create idx_mgf_scan_number on physical mgf(scan_number)",
    )
    convert.add_argument(
        "--index",
        action="append",
        choices=["spectrum", "scan", "id"],
        default=[],
        help="create an index; repeat for multiple targets",
    )
    convert.add_argument(
        "--issue-mode",
        choices=["warn", "strict", "repair"],
        default="warn",
        help="handling policy for content errors",
    )
    container = convert.add_argument_group("container selection")
    container.add_argument(
        "--parquet",
        action="store_true",
        help="write one parquet file per physical relation into an output folder",
    )
    container.add_argument(
        "--parquet-zip",
        action="store_true",
        help="write parquet members into one uncompressed zip archive",
    )
    mode = convert.add_argument_group("table selection")
    mode.add_argument(
        "--ms2-mgf-only",
        action="store_true",
        help="build an MS2-only compact file with run_metadata plus physical mgf only",
    )
    mode.add_argument(
        "--no-ms1",
        action="store_true",
        help="skip MS1 spectra in default mode",
    )
    mode.add_argument(
        "--ms2-only",
        action="store_true",
        help="keep only MS2 spectra in the full normalized profile",
    )
    mode.add_argument(
        "--ms1-only",
        action="store_true",
        help="keep only MS1 spectra in the full normalized profile",
    )
    mode.add_argument(
        "--start-scan",
        type=int,
        help="inclusive lower scan_number bound",
    )
    mode.add_argument(
        "--end-scan",
        type=int,
        help="inclusive upper scan_number bound",
    )
    mode.add_argument("--start-index", type=int, help="inclusive lower source index bound")
    mode.add_argument("--end-index", type=int, help="inclusive upper source index bound")
    mode.add_argument("--no-chromatograms", action="store_true", help="exclude chromatograms")
    mode.add_argument("--chromatograms-only", action="store_true", help="exclude spectra and keep chromatograms")

    mzml_mgf = subparsers.add_parser(
        "mzml-mgf",
        help="convert mzML to a single self-describing MGF parquet file",
        formatter_class=HelpFormatter,
        description=(
            "Convert one mzML or mzML.gz file into one self-describing "
            "MGF parquet file."
        ),
        epilog="""\
Examples:
  mzduck mzml-mgf input.mzML -o output.mgf.parquet --overwrite
  mzduck mzml-mgf input.mzML.gz -o output.mgf.parquet --overwrite
  mzduck mzml-mgf input.withMS1.mzML -o window.mgf.parquet --start-scan 1000 --end-scan 2000
  mzduck export-mgf output.mgf.parquet -o output.mgf --overwrite

Notes:
  This command writes one parquet file, not a parquet container. The output
  includes the physical MGF payload columns plus derived `title` and
  second-based `rt_seconds`. Specify the output path with the positional
  argument or -o/--out; no default output path is inferred. The `title` column
  stores the file-name title source only;
  export-mgf reconstructs the full per-spectrum TITLE from title,
  scan_number, and charge, so no separate run_metadata file is needed.
  `mzduck convert --parquet` still writes physical relations as-is.
""",
    )
    mzml_mgf.add_argument("input_mzml", metavar="input.mzML[.gz]")
    mzml_mgf.add_argument("output_mgf_parquet", nargs="?", metavar="output.mgf.parquet")
    mzml_mgf.add_argument("-o", "--out", dest="out", metavar="output.mgf.parquet")
    mzml_mgf.add_argument(
        "--overwrite",
        action="store_true",
        help="replace an existing output file",
    )
    mzml_mgf.add_argument(
        "--batch-size",
        type=int,
        default=5000,
        help="number of spectra per insert batch",
    )
    mzml_mgf.add_argument(
        "--parquet-compression",
        choices=["zstd", "uncompressed"],
        default="zstd",
        help="compression policy for the output parquet file",
    )
    mzml_mgf.add_argument(
        "--parquet-compression-level",
        type=int,
        default=6,
        help="requested zstd compression level when zstd is used",
    )
    mzml_mgf.add_argument(
        "--parquet-v2",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="use Parquet V2 encodings",
    )
    mzml_mgf.add_argument(
        "--round-intensity",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="round finite intensity-array values half away from zero before selected dtype conversion",
    )
    add_array_precision_arguments(mzml_mgf)
    mzml_mgf.add_argument(
        "--start-scan",
        type=int,
        help="inclusive lower scan_number bound",
    )
    mzml_mgf.add_argument(
        "--end-scan",
        type=int,
        help="inclusive upper scan_number bound",
    )

    export_mgf = subparsers.add_parser(
        "export-mgf",
        help="export mzDuck or self-describing MGF parquet to MGF",
        formatter_class=HelpFormatter,
        description=(
            "Export spectra from a .mzduck file or self-describing .mgf.parquet "
            "file to Mascot Generic Format."
        ),
        epilog="""\
Examples:
  mzduck export-mgf input.mzduck -o output.mgf --overwrite
  mzduck export-mgf input.mgf.parquet -o output.mgf --overwrite
  mzduck export-mgf mzduck/example_data/tiny.mzduck /tmp/tiny.mgf

Notes:
  `.mzduck` input uses the stored physical mgf table and reconstructs TITLE
  from run metadata plus scan_number/charge.
  `.mgf.parquet` input is supported only for the self-describing parquet files
  produced by `mzduck mzml-mgf`, where `title` stores only the title source.
""",
    )
    export_mgf.add_argument("input_source", metavar="input")
    export_mgf.add_argument("output_mgf", nargs="?", metavar="output.mgf")
    export_mgf.add_argument("-o", "--out", dest="out", metavar="output.mgf")
    export_mgf.add_argument("--overwrite", action="store_true", help="replace an existing output file")

    export_mzml = subparsers.add_parser(
        "export-mzml",
        help="export mzDuck to mzML",
        formatter_class=HelpFormatter,
        description=(
            "Export spectra from a .mzduck file to semantic mzML with psims, "
            "using typed columns plus exact fallback metadata when needed."
        ),
        epilog="""\
Examples:
  mzduck export-mzml input.mzduck -o output.mzML --overwrite
  mzduck export-mzml input.mzduck -o output.float32.mzML --32
  mzduck export-mzml input.mzduck -o output.mz64-int32.mzML --mz64 --inten32
  mzduck export-mzml input.mzduck -o output.mz32-int64.mzML --mz32 --inten64

Notes:
  native_id, spectrum_ref, and filter_string may be reconstructed from
  templates/encoders or taken from exact stored overrides when no exact rule
  exists for that file. In `--ms2-mgf-only`, export uses the physical mgf
  payload and whatever run-level reconstruction metadata is still available.
""",
    )
    export_mzml.add_argument("input_mzduck", metavar="input.mzduck")
    export_mzml.add_argument("output_mzml", nargs="?", metavar="output.mzML")
    export_mzml.add_argument("-o", "--out", dest="out", metavar="output.mzML")
    export_mzml.add_argument("--overwrite", action="store_true", help="replace an existing output file")
    add_precision_arguments(export_mzml)

    inspect = subparsers.add_parser(
        "inspect",
        help="summarize an mzDuck file",
        formatter_class=HelpFormatter,
        description=(
            "Print counts, ranges, storage metadata, reconstruction policy, and "
            "table registry details for a .mzduck file."
        ),
        epilog="""\
Examples:
  mzduck inspect input.mzduck
  mzduck inspect input.mzduck --json

Notes:
  v2 stores summary counts in run_metadata instead of a physical
  spectrum_summary table. It also omits empty optional tables from the final
  file, so inspect reports only the physical relations that actually remain.
""",
    )
    inspect.add_argument("input_mzduck", metavar="input.mzduck")
    inspect.add_argument("--json", action="store_true", help="write machine-readable JSON")

    validate = subparsers.add_parser("validate", help="validate an mzDuck container")
    validate.add_argument("input", metavar="input")
    validate.add_argument("--json", action="store_true", help="write machine-readable JSON")
    validate.add_argument("--no-checksums", action="store_true", help="skip Parquet member SHA-256 checks")
    validate.add_argument("--max-issues", type=int, default=100, help="maximum issue details to report")

    diff = subparsers.add_parser("diff", help="semantically compare mzML or mzDuck inputs")
    diff.add_argument("left")
    diff.add_argument("right")
    diff.add_argument("--ppm", type=float, help="relative tolerance in parts per million")
    diff.add_argument("--atol", type=float, help="absolute numeric tolerance")
    diff.add_argument("--rtol", type=float, help="relative numeric tolerance")
    diff.add_argument("--json", action="store_true", help="write machine-readable JSON")
    diff.add_argument("--max-issues", type=int, default=100, help="maximum issue details to report")
    return parser


def add_precision_arguments(parser):
    group = parser.add_argument_group("mzML binary array precision")
    group.add_argument("--32", dest="precision32", action="store_true", help="write m/z and intensity as 32-bit floats")
    group.add_argument("--64", dest="precision64", action="store_true", help="write m/z and intensity as 64-bit floats")
    group.add_argument("--mz32", action="store_true", help="write m/z arrays as 32-bit floats")
    group.add_argument("--mz64", action="store_true", help="write m/z arrays as 64-bit floats")
    group.add_argument("--inten32", action="store_true", help="write intensity arrays as 32-bit floats")
    group.add_argument("--inten64", action="store_true", help="write intensity arrays as 64-bit floats")


def add_array_precision_arguments(parser):
    group = parser.add_argument_group("stored m/z and intensity array precision")
    mz = group.add_mutually_exclusive_group()
    mz.add_argument(
        "--mz32",
        dest="mz_precision",
        action="store_const",
        const=32,
        default=32,
        help="store decoded m/z arrays as 32-bit floats",
    )
    mz.add_argument(
        "--mz64",
        dest="mz_precision",
        action="store_const",
        const=64,
        help="store decoded m/z arrays as 64-bit floats",
    )
    intensity = group.add_mutually_exclusive_group()
    intensity.add_argument(
        "--inten32",
        dest="intensity_precision",
        action="store_const",
        const=32,
        default=32,
        help="store decoded intensity arrays as 32-bit floats",
    )
    intensity.add_argument(
        "--inten64",
        dest="intensity_precision",
        action="store_const",
        const=64,
        help="store decoded intensity arrays as 64-bit floats",
    )


def resolve_output(args, positional_name, parser):
    positional = getattr(args, positional_name)
    option = getattr(args, "out", None)
    if positional and option:
        parser.error("provide the output path either positionally or with -o/--out, not both")
    output = option or positional
    if output is None:
        parser.error("missing output path; provide one positionally or with -o/--out")
    return output


def resolve_precision(args, parser):
    if args.precision32 and args.precision64:
        parser.error("--32 and --64 cannot be used together")
    if args.mz32 and args.mz64:
        parser.error("--mz32 and --mz64 cannot be used together")
    if args.inten32 and args.inten64:
        parser.error("--inten32 and --inten64 cannot be used together")

    mz_precision = None
    intensity_precision = None
    if args.precision32:
        mz_precision = 32
        intensity_precision = 32
    if args.precision64:
        mz_precision = 64
        intensity_precision = 64
    if args.mz32:
        mz_precision = 32
    if args.mz64:
        mz_precision = 64
    if args.inten32:
        intensity_precision = 32
    if args.inten64:
        intensity_precision = 64
    return mz_precision, intensity_precision


def print_import_issues(handle):
    try:
        rows = handle.conn.execute(
            "SELECT code, message FROM import_issues WHERE NOT resolved ORDER BY issue_index"
        ).fetchall()
    except Exception:
        return
    for code, message in rows:
        print(f"mzduck issue: {code}: {message}", file=sys.stderr)


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "convert":
            if args.parquet and args.parquet_zip:
                parser.error("--parquet and --parquet-zip cannot be used together")
            output = resolve_output(args, "output_mzduck", parser)
            if args.parquet or args.parquet_zip:
                convert_mzml_to_parquet(
                    args.input_mzml,
                    output,
                    overwrite=args.overwrite,
                    batch_size=args.batch_size,
                    parquet_compression=args.parquet_compression,
                    parquet_compression_level=args.parquet_compression_level,
                    parquet_v2=args.parquet_v2,
                    round_intensity=args.round_intensity,
                    mz_precision=args.mz_precision,
                    intensity_precision=args.intensity_precision,
                    index=args.index,
                    index_scan=args.index_scan,
                    index_scan_number=args.index_scan_number,
                    compute_sha256=not args.no_sha256,
                    ms2_mgf_only=args.ms2_mgf_only,
                    no_ms1=args.no_ms1,
                    ms2_only=args.ms2_only,
                    ms1_only=args.ms1_only,
                    start_scan=args.start_scan,
                    end_scan=args.end_scan,
                    start_index=args.start_index,
                    end_index=args.end_index,
                    no_chromatograms=args.no_chromatograms,
                    chromatograms_only=args.chromatograms_only,
                    issue_mode=args.issue_mode,
                    zip_output=args.parquet_zip,
                )
            else:
                handle = MzDuckFile.from_mzml(
                    args.input_mzml,
                    output,
                    overwrite=args.overwrite,
                    batch_size=args.batch_size,
                    duckdb_compression=args.duckdb_compression,
                    duckdb_compression_level=args.duckdb_compression_level,
                    index=args.index,
                    index_scan=args.index_scan,
                    index_scan_number=args.index_scan_number,
                    compute_sha256=not args.no_sha256,
                    ms2_mgf_only=args.ms2_mgf_only,
                    no_ms1=args.no_ms1,
                    ms2_only=args.ms2_only,
                    ms1_only=args.ms1_only,
                    start_scan=args.start_scan,
                    end_scan=args.end_scan,
                    start_index=args.start_index,
                    end_index=args.end_index,
                    no_chromatograms=args.no_chromatograms,
                    chromatograms_only=args.chromatograms_only,
                    issue_mode=args.issue_mode,
                    round_intensity=args.round_intensity,
                    mz_precision=args.mz_precision,
                    intensity_precision=args.intensity_precision,
                )
                unresolved = int(handle.metadata().get("unresolved_error_count") or 0)
                print_import_issues(handle)
                handle.close()
                if unresolved:
                    return 1
            if args.parquet or args.parquet_zip:
                with MzDuckFile.open(output, read_only=True) as handle:
                    print_import_issues(handle)
                    if int(handle.metadata().get("unresolved_error_count") or 0):
                        return 1
            return 0
        if args.command == "mzml-mgf":
            output = resolve_output(args, "output_mgf_parquet", parser)
            _, unresolved, issue_messages = convert_mzml_to_mgf_parquet(
                args.input_mzml,
                output,
                overwrite=args.overwrite,
                batch_size=args.batch_size,
                compression=args.parquet_compression,
                compression_level=args.parquet_compression_level,
                parquet_v2=args.parquet_v2,
                round_intensity=args.round_intensity,
                mz_precision=args.mz_precision,
                intensity_precision=args.intensity_precision,
                start_scan=args.start_scan,
                end_scan=args.end_scan,
                _return_issue_count=True,
            )
            for code, message in issue_messages:
                print(f"mzduck issue: {code}: {message}", file=sys.stderr)
            return 1 if unresolved else 0
        if args.command == "export-mgf":
            output = resolve_output(args, "output_mgf", parser)
            input_path = Path(args.input_source)
            if input_path.name.lower().endswith(".parquet"):
                export_mgf_parquet(
                    input_path,
                    output,
                    overwrite=args.overwrite,
                )
            else:
                with MzDuckFile.open(input_path, read_only=True) as handle:
                    handle.to_mgf(output, overwrite=args.overwrite)
            return 0
        if args.command == "export-mzml":
            output = resolve_output(args, "output_mzml", parser)
            mz_precision, intensity_precision = resolve_precision(args, parser)
            with MzDuckFile.open(args.input_mzduck, read_only=True) as handle:
                handle.to_mzml(
                    output,
                    overwrite=args.overwrite,
                    mz_precision=mz_precision,
                    intensity_precision=intensity_precision,
                )
            return 0
        if args.command == "inspect":
            with MzDuckFile.open(args.input_mzduck, read_only=True) as handle:
                summary = handle.inspect()
            if args.json:
                print(json.dumps(summary, indent=2, sort_keys=True))
            else:
                for key, value in summary.items():
                    print(f"{key}: {value}")
            return 0
        if args.command == "validate":
            report = validate_path(
                args.input,
                verify_checksums=not args.no_checksums,
                max_issues=args.max_issues,
            )
            print(json.dumps(report.as_dict(), indent=2, sort_keys=True) if args.json else format_validation_text(report))
            if any(issue.code == "unreadable_container" for issue in report.issues):
                return 2
            return 0 if report.valid else 1
        if args.command == "diff":
            report = diff_paths(
                args.left,
                args.right,
                ppm=args.ppm,
                atol=args.atol,
                rtol=args.rtol,
                max_issues=args.max_issues,
            )
            print(json.dumps(report.as_dict(), indent=2, sort_keys=True) if args.json else format_diff_text(report))
            return 0 if report.equal else 1
    except (FileNotFoundError, PermissionError, OSError, duckdb.Error) as exc:
        print(f"mzduck: error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"mzduck: error: {exc}", file=sys.stderr)
        return 1
    parser.error(f"Unhandled command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
