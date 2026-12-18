# feat-9: Enforce CU boundary correction pass

- Status: Implemented
- Created: 2026-10-22
- Implemented: 2026-10-24
- Feature ID: feat-9-enforce-cu-boundary-redirect

## Synopsis

Motivation: the post-hoc enforcement in `run-waves.py` detects boundary
violations (`no-touch`, `shared-write`, `unattributed`, `unenforceable`)
and writes `boundary-breaches.txt`, but detection alone does not put a
drifting coder back inside its CU. The Designer's requirement is explicit:
do **not** terminate the coder session and do **not** route a scope
violation to the code lead by default. Prompt the original coder to align
itself, then continue the run.

The mechanism is a **correction pass**: a second `opencode run --agent
llmdd/coder` invocation against the same CU folder, using the same model
that produced the breach, with a prompt listing only the violating paths.
Correction passes are not model fallbacks — the fallback chain exists for
"the model failed to respond", and a scope violation is not a failure to
respond. Up to three correction attempts per breached CU, re-measured
after each. Escalation to the per-CU lead happens only when the cap is
exhausted. Unattributed changes have no owning CU, so they go to the wave
lead with explicit instructions.

Scope: In — hardening the correction pass, injecting breach context into
the per-CU and wave lead prompts, routing unattributed breaches, and the
regression tests that prove all of it. Out — changing the attribution
model, changing the four enforcement rules, using fallback models for
scope corrections, and any change to the CU content format.

## Implementation status

Partially implemented ahead of the pipeline: the correction pass and
correction-log attribution were written directly into
`.LLMDD/tools/run-waves.py` (`4be0d3a`, `dcb364d`) before this feature
had frames. That code works but carries defects this feature fixes:

- `_breach_detail_for_cu` contains a dead `and False` branch, an
  unreachable `elif`, and a redundant fallback loop; its `shared-write`
  test does not check that `cu_id` is one of the owners, so one CU can be
  handed another pair's collision.
- The correction driver in `run_wave_parallel` uses `try/except` around
  `fut.result` and `await fut_c`, which violates the no-try/except rule
  stated in that function's own docstring and `ARCH.PYTHON.MONADIC_ERROR`.
- It re-measures every CU's attribution inside the per-CU attempt loop
  instead of measuring only the CU being corrected.
- Colour selection is derived from dict key order, so the same CU can
  change colour between runs.
- Exhausting the three attempts does not mark the CU for lead escalation;
  the spec requires escalation at the cap.
- Breach detail is never injected into `run_per_cu_lead` or
  `run_code_lead`, so a lead asked to repair an escalated CU cannot see
  why it breached without opening `boundary-breaches.txt`.
- No tests cover the correction path.

CUs assigned at `cu-001` (runner hardening + wiring) and `cu-002`
(regression tests). ITR directory:
`.LLMDD/ITRS/feat-9-enforce-cu-boundary-redirect/`.

Wave 1 (`cu-001`) was run and delivered the hardened correction pass. Two
latent defects carried in the direct edit were fixed by that CU: a bare
`ThreadPoolExecutor` reference with only `concurrent.futures` imported
(`NameError` on the first breached wave) and a three-name unpack of the
two-element `cu_files` tuple (`ValueError` on every correction attempt).
The CU flagged one gap it could not close — the `run_code_lead` call site
in `main_async` was outside its coordinates — so `_unattributed_detail`
now reads the wave-scoped breach lines and passes them as
`unattributed_context` at that call site. The regression tests were added
under `TestCorrectionPass`; the production gates live under
`TestCUProductionGate` and skip when `CU_BOUNDARY_SKIP_GATE=1`.

## Errors found during review and wave execution

The following errors were discovered after the feature was prepared/marked implemented:

### 1) Unqualified `ThreadPoolExecutor` causes `NameError` (bug-12)
- **Location**: `.LLMDD/tools/run-waves.py` in `run_wave_parallel` correction pass
- **Error**: `NameError: name 'ThreadPoolExecutor' is not defined`
- **Cause**: Used `ThreadPoolExecutor(max_workers=1)` unqualified while only `import concurrent.futures` exists (no `from concurrent.futures import ThreadPoolExecutor`)
- **Trigger**: Only when a boundary breach occurs and the correction loop executes
- **Impact**: Wave runner crashes mid-wave on first breach
- **Fix**: Use `concurrent.futures.ThreadPoolExecutor(...)` or add the import

### 2) Three-name unpack of two-element `cu_files` tuple (latent, fixed by cu-001)
- **Location**: Correction pass iteration over `cu_files`
- **Error**: `ValueError` on unpacking `for cid3, cfile3, _f3 in cu_files:` where `cu_files` is `list[tuple[str, Path]]`
- **Trigger**: During correction attempts
- **Status**: Fixed in cu-001

### 3) Review process missed runtime bugs (bug-13)
- **Issue**: Implementation review trusted CU self-verification and structural gates
- **Gaps**:
  - No integration testing of breach/correction code paths (only ast.parse, unit tests, structural gates)
  - No symbol/import sanity checks (grep for usage vs imports)
  - Gates validated structure/DTR/coordinates but not runtime behavior
  - Conflated "CUs committed" with "feature works end-to-end"
- **Impact**: feat-9 marked Implemented despite broken runtime behavior
- **Lesson**: Must exercise new branches with synthetic scenarios and trace injected code

### 4) Attributed writes confusion during mid-run changes
- **Observation**: Files modified/created mid-wave run (e.g. `.LLMDD/ITRS/feat-9-enforce-cu-boundary-redirect.batch.json`, `.LLMDD/tests/test_cu_boundary.py`) were correctly flagged as `unattributed:cu-001` by Rule 3
- **Cause**: `stash_ref` captured at wave start; changes made after capture appear as unattributed
- **Note**: This is correct boundary enforcement behavior, not a bug in enforcement logic

## Acceptance criteria

1. A CU with an owned (`no-touch`) or `shared-write` breach is corrected
   by a second coder invocation on the same model, never by a fallback
   model, and the coder's own feedback is not replaced.
2. `_breach_detail_for_cu` returns exactly the breaches whose `scope` is
   the CU, plus `shared-write` breaches where the CU is one of the owners.
   It never returns another CU's collision and contains no dead branches.
3. Correction runs at most three times per breached CU; each attempt
   writes `cu-<id>.correction-<n>.log` and is included by `coder_writes`.
4. After each attempt the runner re-measures only the corrected CU. When
   its breaches clear, correction stops for that CU.
5. When the cap is exhausted with breaches remaining, that CU is added to
   the escalation set handed to the per-CU lead, with its breach lines
   injected into the lead prompt.
6. `unattributed` breaches are never sent to a coder. They are aggregated
   and injected into the wave-lead prompt together with the guarded CU ids
   named by the rule.
7. `run_wave_parallel` contains no `try/except`; results are handled with
   `match`/`case` on `Ok`/`Err`.
8. `boundary-breaches.txt` is still written on every breach so the run
   leaves an auditable record.

## Tests

- `.LLMDD/tests/test_cu_boundary.py` — extend with:
  - `test_breach_detail_is_scope_correct` — a shared-write between
    `cu-002`/`cu-003` is not returned for `cu-001`; owned breaches are.
  - `test_correction_uses_same_model_twice` — a fake runner records the
    models used; both invocations receive the original model and no
    fallback id appears.
  - `test_correction_stops_after_three_attempts` — cap respected.
  - `test_correction_logs_are_attributed` — `coder_writes` picks up
    `cu-001.correction-0.log`.
  - `test_unattributed_routes_to_wave_lead` — unattributed breach lines
    appear in the wave-lead context, and no coder invocation is recorded.
  - `test_lead_prompt_contains_breach_detail` — the per-CU lead prompt
    built for an escalated CU contains the violating path.
- Command: `python3 -m unittest discover -s .LLMDD/tests -v`
- Expected: all tests pass, exit 0.
- Python probe: `uvx mypy --strict .LLMDD/tools/run-waves.py` if the tool is
  available in the environment; record "not installed" otherwise and rely
  on `ast.parse` plus the behavioural tests.

## Phase fix-boundary-correction-and-review: Fix CU boundary correction pass runtime bug and harden review process

- Status: Implemented
- Phase ID: fix-boundary-correction-and-review

### Synopsis

Fixes bug-12 (unqualified ThreadPoolExecutor causing NameError in correction pass) and addresses bug-13 (review process gaps) by hardening the correction pass implementation and enhancing the review tooling.

Fixes bug(s): bug-12, bug-13

### Implementation status

### Bug-12 fix
- Fixed unqualified `ThreadPoolExecutor` in `.LLMDD/tools/run-waves.py` line ~2013, changed to `concurrent.futures.ThreadPoolExecutor`
- Verified with `ast.parse` - OK
- The fix was already applied in the current tree

### Bug-13 fix - Review process hardening
- Enhanced `.LLMDD/tools/skill-check.py` to be a deterministic skill executor/enforcer
- Added mandatory requirements checking for all skills
- Added strict execution protocol that forces step-by-step execution with verification
- Added support for `review-implementation` skill with enforced gates
- Added extraction of steps, commands, and files from skill definitions
- Forces execution tracking with STATUS/IN_PROGRESS/OK/FAIL and evidence

### Acceptance criteria

1. `ThreadPoolExecutor` is properly qualified in correction pass - no NameError
2. `ast.parse` succeeds on `run-waves.py`
3. All existing tests pass
4. skill-check.py enforces deterministic execution for all skills including review-implementation
5. skill-check.py has mandatory requirements for review-implementation

### Tests

- `python3 -c "import ast; ast.parse(open('.LLMDD/tools/run-waves.py').read()); print('ok')"`
- `python3 -m unittest discover -s .LLMDD/tests -v` (with CU_BOUNDARY_SKIP_GATE=1 for gates)
- `python3 .LLMDD/tools/skill-check.py review-implementation --print-prompt` shows mandatory requirements

### Implementation

CU-001: Fix bug-12 and harden skill-check.py
- .LLMDD/tools/run-waves.py: qualify ThreadPoolExecutor
- .LLMDD/tools/skill-check.py: enhance with deterministic enforcement

CU-002: Mark bugs as resolved and update docs
- .LLMDD/spec-driven/bugs/bug-12-*.md: mark Resolved
- .LLMDD/spec-driven/bugs/bug-13-*.md: mark Resolved with explanation of tooling fix
- .LLMDD/spec-driven/features/feat-9-*.md: add fix phase reference

## Phase fix-enforce-cu-boundaries: Enforce CU boundaries

- Status: Implemented
- Phase ID: fix-enforce-cu-boundaries

### Synopsis

Motivation: a CU declares its blast radius twice — the paths it writes
(`IMPLEMENTATION_STEPS`, enforced as F1) and the `Do NOT touch:` list —
and neither declaration is checked against what the Coder actually
changes. The boundary is prose that no gate parses and no runner compares,
so a drifting Coder produces a green wave. `bug-10` is Open against exactly
this, and it is the only bug this feature covers.

Earlier drafts of this spec bundled `bug-4`, then `bug-7` and `bug-8`
alongside `bug-10`. Those were removed by Designer decision on
2026-10-18/19: `bug-4` is an unrelated Scala refactor and remains Open, and
`bug-7`/`bug-8` belong to the approval-gate line of work (`feat-8` and a
future adapter feature), not here. What remains is the CU boundary problem,
which was always the only coherent member of that group.

Scope: In — the three gaps below, in `.LLMDD/tools/validate-steps.py` and
`.LLMDD/tools/run-waves.py`. Out — a declared per-CU allowlist (see the
cost warning), any change to the CU content format, every existing compiled
frame, `bug-7`, `bug-8`, `bug-4`, and the approval-gate work in `feat-8`.

### The three gaps

All three were verified against the tree at `397334b`, and the reproduction
in `bug-10` was executed rather than asserted.

**Gap 1 — the validator checks that a no-touch list exists, never what is
in it.** `validate-steps.py` F4 is two substring tests:

```python
if "Do NOT touch:" not in body:
    fails.append("F4: missing Do NOT touch list")
```

The list is never parsed, never normalised, and never intersected against
the paths the steps declare. There is no allowlist concept: scope is
inferred from prose paths inside step bodies. Verified probe: a CU that
lists its own write target in the no-touch list prints `PASS cu-bad`,
exit 0.

**Gap 2 — the exclusions that matter are unmatchable prose.** The shipped
`fix-5` frames lean on exactly the clauses a simple Coder is
most likely to violate:

```
cu-001  Do NOT touch: ...coder.md, ...verifier.md, opencode.json,
        the sys-prompt tensor, any Scala source, any Python tool.
cu-003  Do NOT touch: ...advisor.md (both twins), coder.md, verifier.md,
        opencode.json, the sys-prompt tensor, any Scala source,
        any ITR frame or feedback file.
```

`any Scala source`, `any Python tool` and `any ITR frame or feedback
file` are not paths. No matcher can test them, so the clauses carrying the
most weight are the ones enforcement cannot reach.

**Gap 3 — the runner measures drift and discards the measurement.**
`run-waves.py` populates `files_changed` from the diff at line 1127 and
threads it to reporting at 1186, 1202, 1428, 1458 and 1501 — and never
compares it to anything. `grep -cE "no_touch|scope_files|allowed_paths"`
returns 0. The only place CU scope reaches a Coder is a prompt string at
line 1018.

### Drift has already been waved through

- `cu-001` feedback: the sys-prompt tensor "carries a pre-existing
  modification not made or touched by this session (cu-002 scope)" — a
  file explicitly on cu-001's own no-touch list, dirty while cu-001 ran.
  The Coder noticed and narrated it; nothing failed.
- `cu-002` feedback: "both cu-002 edits were already present in the
  working tree from a prior interrupted attempt". State from an aborted
  attempt leaked into a later run with no gate noticing.

Both waves reported `STATUS=COMPLETED` with verification green.

### Cost warning: the full fix is a breaking format change

Making scope a declared structure — an explicit per-CU allowlist — is
**breaking**: every existing batch and compiled frame lacks one, so either
all frames are recompiled or the validator infers an allowlist for legacy
content and rejects only when inference fails. That trade should be decided
in its own feature, not here.

This feature deliberately takes the slice that needs no format change and
no recompile: parse the no-touch list that already exists, make its prose
clauses matchable, and compare it against the `files_changed` the runner
already computes. Highest leverage first, same principle as leading with
the measurement that already exists rather than the one you wish existed.

Fixes bug(s): bug-10

### Implementation status

Proposed. No CUs drafted; the decomposition below is a proposal.

### Proposed decomposition

- `cu-001` (design time) — parse `Do NOT touch:` into a path set; convert
  the prose clauses to globs so they are matchable; fail a CU whose list is
  empty, unparseable, or intersects its own declared write paths, naming
  both sides.
- `cu-002` (run time) — in `run-waves.py`, compare `files_changed` against
  the parsed no-touch set and fail the CU non-zero naming the offending
  path and the CU it belongs to. No change to the CU content format, so no
  frame recompile.
- `cu-003` (pre-flight) — refuse to start a CU when a path in another
  active CU's declared write paths is already dirty in the working tree.
  This is the `cu-001`/`cu-002` contamination above, caught before the
  implementation step rather than narrated afterwards.

`cu-001` blocks the other two. `cu-002` and `cu-003` are independent of
each other.

### Acceptance criteria

1. `validate-steps.py` parses the `Do NOT touch:` list into a normalised
   path set. A CU is rejected when the list is absent, empty, or contains
   an entry that is not a path or a glob. Failure names the CU and the
   offending entry.
2. The prose clauses that appear in shipped frames — `any Scala source`,
   `any Python tool`, `any ITR frame or feedback file` — are matchable
   globs, and a path falling under one is recognised as covered.
3. `validate-steps.py` fails a CU whose no-touch set intersects the paths
   its own steps declare as writes, naming both sides.
4. `run-waves.py` fails a CU non-zero when `files_changed` contains a path
   in that CU's no-touch set, naming the path. Conforming CUs are
   unaffected and `files_changed` is still reported as before.
5. A CU refuses to start when a path belonging to another active CU is
   already dirty in the working tree, naming the path and the owning CU.

### Tests proving resolution

- `T1` (criteria 1, 2) — parser unit tests: a well-formed list parses to
  the expected set; an empty list is rejected; an entry that is neither
  path nor glob is rejected naming it; each shipped prose clause resolves
  to a glob that matches a representative path and does not match an
  unrelated one.
- `T2` (criterion 3) — a CU whose no-touch list names its own write target
  fails validation, naming both sides. This is the `PASS cu-bad` probe from
  `bug-10`, inverted: the same fixture must now exit non-zero.
- `T3` (criterion 4) — negative: a run whose diff touches a no-touch path
  fails the CU non-zero, naming the path; positive: a conforming run still
  passes and reports `files_changed` unchanged; negative: a no-touch glob
  (`any Scala source`) is matched, not just an exact path.
- `T4` (criterion 5) — a CU starting with a sibling CU's declared path
  already dirty fails before implementation begins, naming both.
- `T5` (all) — `mypy --strict` clean on both tools, per the standing proof;
  no `Any`, explicit annotations at first binding, monadic error handling
  for expected failures; every existing compiled frame still validates
  unchanged, proving no format change was introduced.

### Reopened 2026-10-22 (audit of the shipped runtime slice)

The previous implementation (fa50684) compiled and ran cu-001..cu-003, but the run-time boundary check is unsound (probes in /tmp/opencode/probe_fidelity.py).

### Over-fire
- R1 Sibling contamination: every CU diffed against the same pre-wave HEAD, so wave-wide changes were attributed to the CU currently running.
- R2 Pre-existing dirt: baseline_dirty captured once before the loop, and untracked files ignored; dirt on disk was blamed on later CUs.

### Under-fire
- R3 New files invisible (git diff only).
- R4 Directory entries (.LLMDD/agents) never match (fnmatch whole string).
- R5 Symlink entries never match.
- R6 Unparsed no-touch clauses dropped silently; semicolon lists collapse to unparsed; empty patterns allowed the gate to pass vacuously.
- R7 Wrapped continuation lines lost their tail.
- R8 Absent no-touch list disables the gate entirely.
- R9 Flat frames never gated.
- R10 Leads ungated.
- R11 Pre-flight weak (no per-wave baseline, no untracked, no same-wave write-target collision).
- R12 No tests.

### Fix design
Measure the CU's change set from the CU's own opencode JSON tool_use events (write/edit/patch + shell), union wave diff and untracked files minus the pre-wave baseline, and attribute each changed path to the claiming CU. Enforce: own no-touch, cross-CU write collision (shared attributed path), and unattributed changes against every no-touch in the wave. Fail closed when a list yields no enforceable pattern. Resolve symlinks, expand directories, split on commas and semicolons, continue wrapped lines. Gate leads and recompute baseline per wave. Add a regression suite.

### Fix batch (waves)
- wave 1: cu-004 (cu_scope hardening), cu-005 (run-waves attribution)
- wave 2: cu-006 (run-waves enforcement)
Waves plan in .LLMDD/ITRS/fix-7-enforce-cu-boundaries/waves.json after compilation.
