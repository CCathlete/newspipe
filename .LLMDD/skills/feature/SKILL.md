---
name: feature
description: Create a new spec-driven feature file under .LLMDD/spec-driven/features/ with a serial feat-<n>-<name> id allocated by .LLMDD/tools/next-spec-id.py and unique per repository across branches, motivation synopsis, implementation status, acceptance criteria and tests. Use whenever a new feature is scoped in LLMDD v9. Fixes are story phases in the feature where the bug was discovered, never separate specfiles.
---

# feature

Creates one Markdown spec per feature. Features (not ad-hoc tasks) are the
development steps in LLMDD v9 — each feature flows through Advisor design,
`compile-itr`, and `run-waves`.

Do not create a new feature spec unless the Designer explicitly asks for it; by default continue on the existing user story/phase and update that same spec section until it is implemented.

Assume the product owner/Designer creates the Feature work item in the board manually. This skill records/links the spec; it does not create the board Feature by default. If a board is provided, link the spec to that existing Feature work item and record its key/URL.

A fix is an iteration of its story. Do not create a bugfix-feature specfile or a separate fix spec: a fix belongs as a story phase (or an update to the existing phase) inside the feature specfile where the bug was discovered, and must list the bug id(s) it fixes.

## Naming

`feat-<n>-<short-name>.md`, for example `feat-6-add-dtr-pointer.md`.

- `<n>` comes from the allocator, never from a directory scan. Run
  `python3 .LLMDD/tools/next-spec-id.py --kind feature` from the repo root
  and use the id it prints. The tool reads the counter and every git ref, so
  two branches never receive the same serial. Never reuse a number. There is
  no `bugfix-feature` kind; fixes are phases in this specfile.
- `<short-name>` is kebab-case, imperative, at most six words.

Bugs keep their own `bug-<n>-*` specfiles and remain children of the story
where they were found; only the fix is recorded here as a story phase.

## File location

`.LLMDD/spec-driven/features/feat-<n>-<short-name>.md`. Fixes do not get a
separate specfile; they become story-phase sections inside this file.

## Template

```markdown
# feat-<n>: <Title>

- Status: Proposed | In Progress | Implemented
- Created: <YYYY-MM-DD>
- Feature ID: feat-<n>-<short-name>

## Motivation

Why this feature exists, what problem it solves, who it serves.

## Synopsis

Scope: what is in and out. Product-level summary only; no implementation details.

## Requirements

Numbered product requirements / desired behavior and constraints. State what
must be true, not how to build it. No implementation details (no file paths,
classes, functions, commands, "implemented by", code shape). Anything actually
implemented or describing implementation belongs in a user-story phase section.

## Acceptance criteria

Numbered, testable conditions that must hold for the feature to count as
done (e.g. `1. dtr-builder emits TYPE entries for nested classes`). Each
criterion maps to requirements and is proven by global tests/edge cases below.

## Tests

Global executable tests proving each acceptance criterion (feature-level, not
per-implementation-step). Use a table:

| Test | Expected | Passed/Failed |
|---|---|---|
| `<command or check>` | `<observable result>` | `Pending` / `Passed — <evidence>` / `Failed — <evidence>` |

For Python implementation work, include a `uvx mypy --strict <touched-files>`
zero-error probe. Annotation presence does not imply type agreement.

## Edge cases

Global edge cases that could break the acceptance criteria. Use a table:

| Edge case | Handled? | How |
|---|---|---|
| `<case>` | `Yes` / `No` / `Planned` | One clear, human-readable sentence. |

## Implementation status

Whether the feature is implemented or not. Move Proposed → In Progress when
CUs are assigned, → Implemented when all waves are done and E2E verify is
green. Record only status, implementing commit(s), and ITR directory here;
implementation details go in user-story phase sections.
```

## Rules

- One file per feature; never bundle two features in one spec.
- Status is a single value from the allowed set — keep it current; a stale
  status is a spec bug.
- Feature spec must include `## Motivation`, `## Synopsis`, `## Requirements`,
  `## Acceptance criteria`, `## Tests`, and `## Edge cases`. Missing any of these
  is a spec defect.
- Motivation/synopsis/requirements/acceptance criteria describe product intent
  and behavior/constraints, not implementation. File paths, code structures,
  commands-as-implementation, "implemented by", and actual implementation notes
  belong in user-story phase sections, not in the feature description.
- Acceptance criteria must be verifiable by the listed global tests and edge
  cases, one-to-one where possible.
- Tests and edge cases are global feature-level proof; per-change/per-fix test
  evidence belongs in the relevant user-story phase section.
- Python features must list the `mypy --strict` zero-error probe among their
  tests (see Tests); a Python feature without it is under-tested.
- The feature ID (serial int) is assigned at creation and never changes,
  even if the title is reworded.
- A fix is a user-story phase section inside this feature specfile — the one
  that owns the story where the bug was discovered. Never create a
  `bugfix-feature-*` specfile. The fix phase section lists the fixed bug
  ID(s) (e.g. `bug-1-...`); linkage flows fix → bugs only. The bug keeps its
  own specfile with a parent-story field and its work-item link.

## Output

The new spec file. Design discussion continues against it; implementation
starts only after the Designer approves the criteria and tests.


## Skill validation

Before creating the spec, run the deterministic validator to ensure all steps are followed:

```bash
python3 .LLMDD/tools/skill-check.py feature --print-prompt
```

The Advisor must execute every step from that prompt in order and report a checklist at the end.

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
