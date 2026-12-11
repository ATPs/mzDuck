# Declared empty zlib arrays

## Plan

Handle zero-element mzML binary arrays without invoking zlib when the parent
explicitly declares `defaultArrayLength=0`, the binary element is present, and
`encodedLength=0`. Keep typed empty arrays for MGF compact mode. Preserve
unresolved decoder errors for empty, missing, or corrupt payloads declared
nonempty.

## Change

`parse_binary_arrays` now receives its spectrum/chromatogram's declared array
length. A per-array `arrayLength` attribute takes precedence when supplied.
Only an empty payload with an explicit effective zero length bypasses
decompression; mzDuck creates the declared typed empty value and still applies
time-unit validation. All other streams use the existing decoder and error path.

Regression coverage exercises empty float m/z/intensity arrays in MGF compact
mode and rejects empty/corrupt zlib payloads with positive or conflicting array
length declarations.

## Validation

The empty-array regressions passed in the full test suite on 2026-12-11.
