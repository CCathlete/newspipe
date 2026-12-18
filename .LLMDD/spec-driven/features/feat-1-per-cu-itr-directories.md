# feat-1: Per-CU ITR directories with enforced components

- Status: Implemented
- Created: 2026-10-09
- Feature ID: feat-1-per-cu-itr-directories

## Synopsis

Motivation: the current compiler emits one flat `<id>.itr` frame per CU plus
global `ARCH.itr`/`LEGEND.itr`. That single frame mixes concerns (which DTR
area is affected, what the CU must build, how to build it, how to verify
it), so Coders improvise structure and the compiler cannot reject
under-specified CUs.

This feature gives every CU its own subdirectory in the ITR folder with four
enforced components, adds a root-level `SYNOPSIS.itr`, and makes compilation
fail with a relevant error when any rule is not met.

Scope: `itr-compiler` enforcement rules and ITR layout only. Per-CU
overrides of global files are created manually by the Advisor and are
explicitly NOT compiler-enforced.

## Implementation status

Implemented. Waves 1–4 done, 0 escalations; implementing commit `de32e82`
(`feat(feat-1): per-CU ITR directories`), ITR directory
`.LLMDD/ITRS/feat-1-per-cu-itr-directories/`. Verified: `sbt test` 87/87
(21 suites); live-binary probes for T1 (folders + SYNOPSIS, no blobs),
T2 (missing components fail naming CU + pieces), T3/T7 (missing summary
fails), legacy compat (in-folder blob, root clean); cross-layer import
audit clean. E2E verify green.

## Acceptance criteria

1. Compiled ITR directory contains one subdirectory per regular CU, named
   after the CU id (e.g. `cu-001/`).
2. Each CU subdirectory contains `COORDINATES.itr` stating the DTR area
   affected by the CU; a CU may reference an area that does not exist yet,
   which means the CU creates it.
3. Each CU subdirectory contains `REQUIREMENTS.itr` stating what part of the
   feature implementation this CU adds.
4. Each CU subdirectory contains `IMPLEMENTATION_STEPS.itr` with the actual
   code change/creation instructions for the Coder, divided into steps; this
   file is gitignored.
5. Each CU subdirectory contains `ACCEPTANCE.itr` with per-CU acceptance
   criteria and per-CU acceptance (including regression) tests.
6. A Coder that does not meet its CU acceptance tests retries until reaching
   `MAX_ATTEMPTS` (defined in root `SYNOPSIS.itr`) before escalating to the
   code lead.
7. `ARCH.itr` and all other existing global ITR components stay in the ITR
   folder root and apply to all CUs.
8. A CU may carry a manually created per-CU override file (written by the
   Advisor into the CU folder); the compiler must accept it without
   enforcing its content.
9. The ITR root contains `SYNOPSIS.itr` naming which features this ITR
   implements, defining the `MAX_ATTEMPTS` retry parameter, and carrying
   an implementation summary stating what the ITR builds.
10. Compilation fails with a relevant error message when any of criteria
    1–5, 7, 9, or 11 is not met (missing component, missing subdirectory,
    missing `SYNOPSIS.itr`/`MAX_ATTEMPTS`/implementation summary, stray
    flat frame).
11. The writer emits no per-CU `.itr` blob for a CU carrying components —
    only its four component files. A component-less legacy CU keeps exactly
    one `<cu-id>.itr` frame inside its own folder. No `.itr` file for a
    regular CU ever lands at the ITR root; root holds globals
    (`ARCH.itr`, `LEGEND.itr`, `SYNOPSIS.itr`) only.

## Tests

Executable tests proving each criterion (Advisor-written, run by the code
lead in E2E verify):

- `T1` (criteria 1–5, 9, 11): compile a batch with `arch`, `legend`, and two
  regular CUs via `.LLMDD/tools/itr-compiler --compile --json-content
  <batch> --out-folder <itr>/`; assert `<itr>/cu-<id>/` exists per CU and
  each holds `COORDINATES.itr`, `REQUIREMENTS.itr`,
  `IMPLEMENTATION_STEPS.itr`, `ACCEPTANCE.itr`, and `<itr>/SYNOPSIS.itr`
  exists with a `MAX_ATTEMPTS` entry. Command: `test -f` checks + `grep
  MAX_ATTEMPTS <itr>/SYNOPSIS.itr`. Also assert no `<itr>/cu-<id>.itr`
  flat files and no `cu-<id>/cu-<id>.itr` blobs exist for
  component-carrying CUs.
- `T2` (criterion 10, missing component): compile a batch whose CU content
  omits one required component; assert exit code is non-zero and stderr
  names the missing component.
- `T3` (criterion 10, missing SYNOPSIS data): compile without
  `MAX_ATTEMPTS` defined; assert non-zero exit naming `MAX_ATTEMPTS`.
- `T4` (criterion 8): place a hand-written override file in a CU folder,
  recompile with `--force`; assert exit 0 and the override file is
  preserved byte-for-byte.
- `T5` (criterion 4): assert `IMPLEMENTATION_STEPS.itr` is ignored by git
  (`git check-ignore <itr>/cu-001/IMPLEMENTATION_STEPS.itr` exits 0).
- `T6` (criteria 2, 6): compile a CU whose coordinates reference a
  not-yet-existing DTR area (assert exit 0 — creation semantics); and a
  runner-level test asserting the retry-then-escalate behavior honors
  `MAX_ATTEMPTS` from `SYNOPSIS.itr`.
- `T7` (criteria 9–10): compile with the implementation summary missing or
  empty in the synopsis data; assert non-zero exit naming the summary.

## Phase fix-compiler-parsing-and-layout: Fix compiler parsing and layout

- Status: In Progress
- Phase ID: fix-compiler-parsing-and-layout

### Synopsis

Motivation: two open bugs break the normal Advisor → compile path through
`itr-compiler`. Bug-1 (`bug-1-json-batch-key-order-rejected`) rejects valid
JSON batches whose object keys are not in one hard-coded order, misreporting
them as missing ARCH/LEGEND. Bug-2
(`bug-2-flat-cu-itr-instead-of-folder`) emits one `cu-<id>/cu-<id>.itr` blob
per regular CU even when the CU content carries the four required sections,
instead of the `cu-<id>/` folder with `COORDINATES.itr`,
`REQUIREMENTS.itr`, `IMPLEMENTATION_STEPS.itr`, `ACCEPTANCE.itr` that feat-1
specifies. Together they mean a freshly compiled feat-1 `batch.json` no
longer reproduces its own checked-in ITR, and any batch round-tripped
through key-reordering JSON tooling fails with a misleading error. This
feature fixes parser, splitter, and enforcement paths so the documented
batch shapes compile to the documented layout. (Bare section labels without
trailing colons are bug-3's scope, handled by
`fix-3-accept-bare-label-aliases`.)

Scope: `itr-compiler` batch parsing (`JSONFormat`, plus `YAMLFormat` if it
shares the ordering assumption), CU emission (`FileSystem.write` /
component splitting), and enforcement of the flat-CU fix. In:
key-order-independent parsing, inline-section → components splitting, writer
branch coverage via the real batch-file path, and a hard fail naming the CU
and missing component(s) whenever a regular CU would otherwise land as a
flat/single-file blob. Out: `dtr-builder`, `run-waves`, skill-doc rewrites
except where the batch format itself changes.

Fixes bug(s): bug-1, bug-2, bug-3

### Implementation status

In Progress. Waves 1–3 merged in commit `078c65b`
(`Fix: itr-compiler batch parsing + CU layout (fix-2, waves 1-3
consolidated)`); ITR directory
`.LLMDD/ITRS/fix-2-fix-compiler-parsing-and-layout/`. Intended to
close `bug-1-json-batch-key-order-rejected` and
`bug-2-flat-cu-itr-instead-of-folder` once E2E verify is green.

### Acceptance criteria

1. A JSON batch with CU object keys in any order (e.g. `content` first, or
   alphabetical via `sort_keys`) compiles with exit 0 when `arch` and
   `legend` are present with valid values.
2. Batches with byte-identical values but different key orders parse to equal
   `CUBatch` results (no order-dependent drops).
3. A regular CU whose `content` carries the four labeled sections
   (`REQUIREMENTS` / `COORDINATES` / `IMPLEMENTATION_STEPS` / `ACCEPTANCE`)
   compiles to a `cu-<id>/` folder holding `COORDINATES.itr`,
   `REQUIREMENTS.itr`, `IMPLEMENTATION_STEPS.itr`, `ACCEPTANCE.itr`, with no
   `cu-<id>/cu-<id>.itr` blob.
4. Recompiling `.LLMDD/ITRS/feat-1-per-cu-itr-directories/batch.json` into an
   empty folder reproduces the checked-in layout: four component files per
   `cu-001`…`cu-005`, root `ARCH.itr`/`LEGEND.itr`, no per-CU blobs.
5. No regular-CU `.itr` file ever lands at the ITR root; root holds globals
   (`ARCH.itr`, `LEGEND.itr`, `SYNOPSIS.itr`) only.
6. A genuinely component-less legacy CU (no sections, no `components` object)
   keeps exactly one `<cu-id>.itr` frame inside its own folder (feat-1
   criterion 11 preserved).
7. Enforcement: compilation of a new-schema batch fails with non-zero exit
   and names the offending CU id plus the missing component section(s) when
   any regular CU omits one or more of the four required sections; no flat
   `cu-<id>.itr` blob (at root or inside the CU folder) is left behind for
   the offending CU.
8. `sbt test` stays green (no regressions in existing parser/writer suites).

### Tests

- `T1` (criteria 1–2, bug-1 repro): parse/compile the two minimal batches
  from bug-1 (`content`-first vs `cu-id`-first, identical values) via
  `.LLMDD/tools/itr-compiler --compile --json-content <batch> --out-folder
  <tmp>/`; assert exit 0 and `Compiled 3 CU(s)` for both, plus a new
  `sbt "testOnly *JSONFormat* -- -z key-order"` unit test asserting equal
  `CUBatch` results across key orders.
- `T2` (criterion 3, bug-2 minimal repro): compile `/tmp/batch_inline.json`
  from bug-2; assert `test -f <out>/cu-001/COORDINATES.itr`,
  `REQUIREMENTS.itr`, `IMPLEMENTATION_STEPS.itr`, `ACCEPTANCE.itr` and `test
  ! -e <out>/cu-001/cu-001.itr` plus `test ! -e <out>/cu-001.itr`.
- `T3` (criterion 4): `rm -rf /tmp/itr_repro_feat1 &&
  .LLMDD/tools/itr-compiler --compile --json-content
  .LLMDD/ITRS/feat-1-per-cu-itr-directories/batch.json --out-folder
  /tmp/itr_repro_feat1`; assert per-CU four-file layout for `cu-001`…`cu-005`
  with `find /tmp/itr_repro_feat1 -name "cu-*.itr" | wc -l` equal to 0 and
  `find /tmp/itr_repro_feat1 -name "*.itr" -maxdepth 1` showing globals only.
- `T4` (criteria 5–6): compile a legacy component-less batch; assert
  `<out>/cu-old/cu-old.itr` exists, `<out>/cu-old.itr` does not, and no
  component files are emitted for it.
- `T5` (criterion 8): `sbt test` from `itr-compiler/`; expected all suites
  green.
- `T6` (criterion 7, flat-CU enforcement): compile a new-schema batch whose
  regular CU omits one required section (e.g. no `ACCEPTANCE`); assert
  non-zero exit, stderr names the CU id and the missing section, and no
  `<out>/cu-<id>.itr` flat file nor `<out>/cu-<id>/cu-<id>.itr` blob exists
  for the offending CU.

## Phase fix-accept-bare-label-aliases: Accept bare label aliases

- Status: Proposed
- Phase ID: fix-accept-bare-label-aliases

### Synopsis

Motivation: bug-3 (`bug-3-silent-blob-on-bare-section-labels`) — a batch
whose CU `content` carries the four sections with bare labels
(`REQUIREMENTS` without trailing colon) compiles with exit 0 into a silent
legacy blob (`cu-<id>/cu-<id>.itr`), with no warning that the sections were
unrecognized, while the partially-bare case fails loudly. The `compile-itr`
skill's "CU content bar" names the sections without showing the colon
requirement, so Advisor-drafted batches naturally use bare labels and go
green into the wrong layout. Per Designer decision, the fix accepts bare
labels as aliases (rather than failing them).

Scope: `itr-compiler` inline-section splitting (`JSONFormat.splitInlineSections`
plus the shared `CU.sectionLabels` it matches against) and the validation
agreement over the same label set. In: bare labels split into components
exactly like colon labels (colon forms keep match priority), mixed
bare/colon batches split fully, partial-label batches keep failing loudly
naming CU id + missing sections. Out: `FileSystem.write` branches,
`Compile` orchestration, `YAMLFormat` (its inline splitting is a separate
documented follow-up), `dtr-builder`, `run-waves`, skill-doc rewrites except
where the batch format itself changes.

Fixes bug(s): bug-3

### Implementation status

Proposed. No CUs assigned, no fix merged. Intended to close
`bug-3-silent-blob-on-bare-section-labels` once waves are done and E2E
verify is green. ITR directory
`.LLMDD/ITRS/fix-3-accept-bare-label-aliases/`.

### Acceptance criteria

1. A regular CU whose `content` carries the four sections with bare labels
   compiles with exit 0 to a `cu-<id>/` folder holding `COORDINATES.itr`,
   `REQUIREMENTS.itr`, `IMPLEMENTATION_STEPS.itr`, `ACCEPTANCE.itr`, with no
   `cu-<id>/cu-<id>.itr` blob.
2. Mixed batches (some sections bare, some colon) split fully to the same
   four-file folder; colon-label behavior is unchanged.
3. A partially-labeled CU (fewer than four recognizable sections, bare or
   colon) in a new-schema batch still fails with non-zero exit naming the CU
   id plus the missing section(s); no blob left behind.
4. `sbt test` stays green (no regressions in existing parser/writer suites).

### Tests

- `T1` (criterion 1, bug-3 repro 1): compile the all-bare batch from bug-3
  via `.LLMDD/tools/itr-compiler --compile --json-content <batch>
  --out-folder <tmp>/`; assert exit 0 and
  `<out>/cu-001/{COORDINATES,REQUIREMENTS,IMPLEMENTATION_STEPS,ACCEPTANCE}.itr`
  exist with no `<out>/cu-001/cu-001.itr` blob.
- `T2` (criterion 2, bug-3 repro 2 + mixed): the all-colon batch stays green
  with four component files; a mixed bare/colon batch yields the same
  four-file folder.
- `T3` (criterion 3): a batch whose CU carries only two sections fails
  non-zero, stderr names the CU id and the two missing sections, no blob
  exists for the offender.
- `T4` (criterion 4): `sbt test` from `itr-compiler/`; expected all suites
  green — including a new parser-level test over bare-label batches
  asserting four populated components.
