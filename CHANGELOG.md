# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). This project uses
calendar versioning (`YYYY.MM.N`) rather than semantic versioning.

Release sections are generated from the commit messages (`git-cliff`, rules in
[FAST-HEP/.github](https://github.com/FAST-HEP/.github/blob/main/docs/commit-convention.md)) when a
release is prepared. Do not edit them by hand, and do not add entries under `## [Unreleased]`: it
stays empty.

## [Unreleased]

## [2026.12.2] - 2026-12-16

### Added

- **Breaking**: **hist**: Complete hep.hist params in a compile.node hook (2026-12-15)
- **Breaking**: **hooks**: Move the GPU execution modifiers to modify hooks (2026-12-15)

### Fixed

- **hooks**: Pass tuples to the GPU hook params in the manual tests (2026-12-15)

## [2026.12.1] - 2026-12-11

### Added

- **products**: Save and load histograms as data-only JSON (2026-11-26)
- **products**: Register histogram and cutflow persistence capabilities (2026-11-26)
- **sinks**: Root_tree writes ZSTD level 5 by default and accepts lzma (2026-11-18)
- **Breaking**: **specs**: Declare the execution scope of transforms without an event stream (2026-11-24)

### Changed

- **Breaking**: **imports**: Follow flow's moves of the dependency rules and the expression evaluator (2026-12-04)
- **Breaking**: **operations**: Return a plain event stream from di_object_mass and match_l1t_jets (2026-11-05)
- **Breaking**: **persistence**: Store histograms and cutflows through flow's payload helper (2026-12-09)
- **products**: Materialize histograms and cutflows through the flow recipe (2026-12-10)
- **Breaking**: **profiles**: Drop payload_roles and fidelity from the persistence capabilities (2026-12-09)
- **records**: Take branch_to_segments and get_field_by_branch from flow (2026-12-04)
- **Breaking**: **sinks**: Stop setting the artifact format on results (2026-11-26)
- **Breaking**: **weights**: Return a plain event stream from lookup_csv and pdf_envelope (2026-11-05)

### Removed

- **Breaking**: **operations**: Drop the unused legacy param from five operation specs (2026-11-05)
- **Breaking**: **runtime**: Remove the legacy data envelope helpers (2026-11-05)

### Fixed

- **cutflow**: Keep merged datasets when a cutflow without a dataset key follows (2026-12-10)
- **hist**: Leave the plan's axis params unchanged (2026-11-27)
- **products**: Keep histogram labels and refuse what JSON would change (2026-11-26)
- **recoil**: Use the MET itself as the recoil without visible objects (2026-11-11)
- **Breaking**: **sinks**: Leave the location, size and checksum of a written ROOT file to Flow (2026-11-25)

## [2026.11.1] - 2026-11-02

### Added

- The `root_tree` writer accepts `shared_counters: true` (TTree only). The jagged branches
  `<collection>_<attribute>` with the same lengths then share one counter `n<collection>`, as the
  legacy skims do, instead of every branch getting its own `n<branch>`.

## [2026.10.2] - 2026-10-27

### Fixed

- Cutflow merging across three or more datasets no longer collapses most datasets into a single
  `"default"` bucket with zeroed stats. `merge_cutflow_products` only correctly read a raw
  single-dataset dict's `"dataset"`/`"cuts"` fields; once hepflow's runtime folds per-dataset
  results into the global cutflow pairwise, the second fold onward combines an already-canonical
  multi-dataset graph (no top-level `"dataset"`/`"cuts"`) with a new raw dict, and only the newest
  dataset survived. Affects any workflow with partitioned/chunked execution across 3+ datasets
  (for example `fasthep-workshop`'s `99-extras/partitioned-root-skim` tutorial).

## [2026.10.1] - 2026-10-26

### Fixed

- `hep.choose` now registers all declared output fields as products, not just the ones a branch
  actually writes.
- Selection: cutflow masks are now combined explicitly instead of relying on implicit combination.

## [2026.08.2] - 2026-08-25

### Added

- `hep.choose` operation for conditional branch selection.
- Dtype casting support in `hep.define`.
- `combine` options for cutflow and histogram operations, so multiple inputs can be merged in one
  step.
- Artifact tracking for the ROOT file writer, recording the files it produces.
- Existing producers can now have an explicit output boundary specified.

### Changed

- `hep.define` and `op.project_fields` support matrix expansion; `project_fields` also gained file
  mapping for its `aliases` parameter.
- `select_objects` now allows missing fields among declared outputs instead of requiring all of
  them to be present.
- Cutflow event-mask handling and error messages improved.
