# Detailed CLI help and version output

Date: 2026-07-28 15:26 Asia/Shanghai

## Plan

- add a top-level `mzduck --version` action sourced from the package version
- expand `mzduck --help` with workflows, command purposes, profiles, storage defaults, compatibility, exit statuses, and representative examples
- retain command-specific option details under `mzduck COMMAND --help`
- add focused CLI regression tests and update user-facing and design documentation

## Changes

- added `mzduck --version`, currently printing `mzduck 0.2.1`
- replaced the brief schema-v3 top-level summary with an operational CLI guide
- documented the help/version discovery paths in README, usage, and the main design document

## Verification

- installed CLI: `mzduck --version` prints `mzduck 0.2.1`
- top-level help renders 83 lines and retains the established examples and precision-option references
- focused CLI suite: `7 passed, 2 warnings`
- full conda-base suite: `49 passed, 15 warnings`
- `git diff --check` passes
