---
name: create-story
description: Create one implementation or fix phase as a user-story section inside an existing feature specfile. Uses @hypothesize for the validated synopsis and DTR coordinates, then runs .LLMDD/tools/create-story.py. Use when a feature needs another implementation or fix phase written before CU drafting.
---

# create-story

Adds one implementation or fix phase to an existing spec file under
`.LLMDD/spec-driven/features/`. Invoked as `@create-story <feature-id>
<phase-name>`, where `<feature-id>` is the parent spec's stem and
`<phase-name>` is a kebab-case phase id. The phase is appended as a Markdown
section inside the parent specfile — never as a separate spec — and ends at
the recorded section; CU drafting, ITR compilation and waves remain with
`@prepare-implementation`.

## When to use

- The Designer has explicitly requested a new phase/story section inside an existing feature spec.
- A feature already exists and needs a distinct implementation phase.
- A fix phase in the feature spec where the bug was discovered; it must
  reference the bug id(s) it fixes and its synopsis must be validated.
- Not for creating a new feature or bug spec (`@feature`, `@bug`), drafting
  CUs, compiling ITR, or running waves.
- Do not create a new story phase unless the Designer explicitly asks for it; by default continue on the existing user story/phase and update that same spec section until it is implemented.
- A fix is an iteration of its story. Record a fix by updating the existing phase section instead of creating a new fix phase, unless the Designer explicitly asks for a separate phase.
- The Designer/Advisor creates user stories. When a board is provided, create or link the User Story work item with the full section detail (status, user story, synopsis, DTR coordinates, acceptance criteria, tests with Passed/Failed evidence, edge-case table, merge/fix notes) — not a title-only stub.

## Inputs and tool contract

### Append mode (new phase, explicit Designer request only)

The Advisor supplies a JSON story payload at
`/tmp/opencode/create-story-<phase-name>.json` (scratch path, never committed):

```json
{
  "phase": "impl-phase-1",
  "title": "Implement <capability>",
  "status": "Proposed",
  "user_story": {
    "role": "<who benefits>",
    "capability": "<what they want>",
    "benefit": "<why>"
  },
  "synopsis": "<validated implementation synopsis from @hypothesize>",
  "fixes_bugs": [],
  "dtr_coordinates": ["TYPE.<name>", "NEW:CODEX.<file>:<symbol>"],
  "acceptance_criteria": ["<testable condition>"],
  "tests": ["<executable command plus expected result>"],
  "edge_cases": ["<edge case and how it is covered>"]
}
```

- `status` is one of `Proposed`, `In Progress`, `Implemented`; a new phase
  starts at `Proposed`.
- `fixes_bugs` lists the bug ids a fix phase resolves (e.g.
  `bug-14-run-waves-phantom-needs-attention`); empty for an ordinary
  implementation phase. A non-empty list is rendered into the phase as
  `Fixes bug(s): ...`. Never create a `bugfix-feature` specfile for a fix.
- `dtr_coordinates` entries are exact keys from the baseline DTR. Prefix a
  key with `NEW:` only when it is absent from the DTR, which denotes a
  creation coordinate. Never hand-edit a DTR.
- Acceptance criteria and tests are one-to-one where possible; Python work
  includes a `uvx mypy --strict <touched-files>` zero-error test.

The tool is invoked as:

```sh
python3 .LLMDD/tools/create-story.py --spec .LLMDD/spec-driven/features/<feature-id>.md --story /tmp/opencode/create-story-<phase-name>.json --dtr .LLMDD/DTRS/<subject>/<app>.dtr --verdict .LLMDD/ITRS/<subject>/hypothesis-verification.txt --dry-run
```

Omit `--dry-run` to append the section to the parent spec. Exit 0 is success,
1 is validation failure (no write), 2 is usage error. The tool refuses to
overwrite an existing phase id.

### Merge mode (collapse accidentally separate stories)

When stories were created separately by mistake, merge them instead of keeping
parallel stories:

```sh
python3 .LLMDD/tools/create-story.py --spec .LLMDD/spec-driven/features/<feature-id>.md --merge <source-phase>[,<source-phase>...] --into <target-phase> --reason "<one sentence>" --dry-run
```

- `--merge` lists one or more source phase ids to remove; `--into` names the
  target phase that remains.
- The tool moves source acceptance criteria, tests (with Passed/Failed
  evidence), edge-case rows, and notes into the target section, deduplicates
  identical rows, and records a `### Merge note` line with the reason.
- No DTR/verdict is required for merge mode because no new implementation claim
  is introduced; the merge only consolidates existing story records.
- `--dry-run` prints the resulting spec; without it the tool rewrites the spec
  in place. Exit 1 on missing phase ids, duplicate target/source, or malformed
  sections; exit 2 on usage errors.

## Procedure (stop on first red gate)

1. Confirm the parent spec exists at
   `.LLMDD/spec-driven/features/<feature-id>.md`, read its current sections,
   and pick a new kebab-case `<phase-name>` that is not already a phase
   heading.

2. Reuse the baseline DTR at `.LLMDD/DTRS/<subject>/<app>.dtr`, or build it
   with `.LLMDD/tools/dtr-builder --out <path> --root <source-subtree>`
   when it is missing or stale, exactly as `@hypothesize` requires. Never
   hand-edit the DTR.

3. Delegate the implementation synopsis to `@hypothesize <phase-name>` in
   `validation` mode. The hypothesis statement uses the template
   `The proposed change at <coordinates> satisfies <claim> without violating <constraint>.`
   A `RED_LIGHT` or `ADVISOR_ACTION_REQUIRED` verdict revises the hypothesis
   or DTR at the named coordinates and re-runs the engine; proceed only on
   `GREEN_LIGHT`, recorded in
   `.LLMDD/ITRS/<phase-name>/hypothesis-verification.txt`.

4. Draft `/tmp/opencode/create-story-<phase-name>.json` from the green-light
   hypothesis: user story, `Proposed` status, synopsis that states the
   validated claim, its `fixes_bugs` list, exact DTR coordinates (`NEW:` for
   creation coordinates), numbered acceptance criteria, executable tests and
   edge cases.
   Tests must prove their paired criteria and each test entry records
   `Passed` or `Failed` with the observed evidence; Python work includes the
   mypy strict probe. Edge cases are a Markdown table with columns
   `| Edge case | Handled? | How |` and one row per case.

5. Run the tool with `--dry-run` and inspect the rendered section. It must
   show `## Phase <phase-name>: <title>`, Status, User story, a `Fixes bug(s)`
   line when `fixes_bugs` is non-empty, Synopsis with
   Suggested implementation DTR coordinates, Acceptance criteria, Tests and a
   `### Edge cases` table. A validation failure returns to step 4; never bypass the
   tool.

6. Run the tool without `--dry-run` to append the section to the parent spec.
   The tool writes only that spec; no other spec, tool, ITR or wave file is
   touched.

7. Verify with `git -C .LLMDD diff -- .LLMDD/spec-driven/features/<feature-id>.md`
   after pulling the child repo if it has a remote: the diff must be an
   appended section only, with no edits to existing sections and no duplicate
   phase id.

8. Report the appended section path and the `@hypothesize` verdict, then stop.
   Do not draft a batch CU, compile ITR, plan or dry-run waves, write
   `run-waves.txt`, or execute the operational wave command.

## Skill validation

Before using this skill, run the deterministic validator:

```bash
python3 .LLMDD/tools/skill-check.py create-story --print-prompt
```

Execute every step from that prompt in order and report a checklist at the end.

## Stop boundary

End at the appended phase section. Everything after a story — CU drafting,
`itr-compiler`, waves and E2E verification — belongs to
`@prepare-implementation` and `@review-implementation`.

## Book tracking (MANDATORY)

`.LLMDD` artifacts are committed in the `.LLMDD` child repo
(`git -C .LLMDD ...`), never in the parent repo. Pull the child repo first
if it has a remote (`git -C .LLMDD remote` non-empty →
`git -C .LLMDD pull --rebase`); only then commit.

Before committing in either repo, if the current repo is `llm-driven-design` and `~/Repos/llmdd-book` exists:
1. Add a summary of changes to the llmdd-book (typically a new subsection under the current-version section of `docs/building-llm-driven-design.md`)
2. `git -C ~/Repos/llmdd-book add docs/building-llm-driven-design.md`
3. `git -C ~/Repos/llmdd-book commit -m "docs: <summary>"`
4. Never push from any repo
