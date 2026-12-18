# LLM-Driven Design (LLMDD)

This project explores AI-assisted software design through structured system
tensors. Every design decision, architecture constraint, and implementation
step is encoded in `.itr` (implementation tensor) files under `.LLMDD/` and `itr-buffer/`.

## The Triad

Every development task is a team of four:

| Role     | Who             | Responsibility |
|----------|-----------------|----------------|
| Designer | Human           | Obtains baseline DTR, brainstorms, approves CU content, runs itr-compiler, assigns CUs |
| Advisor  | AI agent        | Analyzes baseline DTR, discusses design, drafts CU content |
| Coder    | AI agent        | Receives compiled CU frames, implements in order, writes per-CU feedback |
| Code Lead | VER | AI agent | Monitors Coder feedback, handles ESCALATION status, picks up escalations, runs e2e tests, repairs cross-CU issues |

The Designer opens an **Advisor session** for design work, a **Coder session** for implementation, and a **Verifier session** for verification and e2e testing. See `.opencode/agents/advisor.md`, `.opencode/agents/coder.md`, and `.opencode/agents/verifier.md`.

## Workflow

The LLMDD pipeline is defined in `.LLMDD/prompts/llm-driven-design-sys-prompt.itr.md`:

1. **Obtain Baseline** — Designer runs `dtr-builder` to produce a baseline DTR (extract from existing code or --create-baseline for greenfield)
2. **Analyze & Decompose** — Advisor analyzes the DTR and brainstorms with Designer, decomposing work into Computational Units (CUs)
3. **Draft CU Content** — On green light, Advisor drafts CU content (JSON/YAML format) with CU-ID, DTR coordinates, and implementation content
4. **Compile ITR** — Designer runs `itr-compiler` to compile CU content + baseline DTR into per-CU `.itr` frame files
5. **Implement** — Coder receives compiled CU frames, implements in dependency order, writes per-CU feedback, and commits
6. **Verify** — Code lead monitors feedback, picks up ESCALATION items
7. **E2E Verify** — Code lead runs e2e tests, repairs until convergence
8. **Iterate** — Re-scan with dtr-builder, repeat

## Architecture rules

- Hexagonal architecture, dependency injection, dependency inversion
- No cross-layer dependencies
- Port flow: outbound → inbound
- Layer order: domain > application > infrastructure > control

## Python discipline (Python implementation code)

- Every variable must be declared with an explicit type annotation at
  first binding before its value is defined (`name: Type = value` or
  `name: Type` then `name = value`) — MUST, CRITICAL/HARD_FAIL (TypeVar definitions stay bare — annotating them is a linter error)
- `typing.Any` (and bare `dict`/`list`/`tuple`/`set`) forbidden — define
  unambiguous custom types (`NewType`, dataclass, `Enum`, `Literal`,
  `Union`, `TypeAlias`, `Protocol`) — MUST, CRITICAL/HARD_FAIL
- Slotted, frozen dataclasses (`@dataclass(slots=True, frozen=True)`)
  preferred over plain/mutable classes — SHOULD, MAJOR by default
- Monadic containers (`Result[T,E]`/`Either`/`Option`-style, `Optional`
  chaining) preferred over `try-except` for expected/domain failures;
  `try-except` only for truly exceptional boundary errors — SHOULD,
  MAJOR by default

## Knowledge base

Project-specific knowledge is stored in `.opencode/instructions/`:
- `memory.md` — persistent session context
- `architecture.md` — triad, pipeline, constraints, tensor format
- `.LLMDD/instructions/git.md` — git rules: pull the `.LLMDD` child repo before every commit when it has a remote

## OpenCode agents

Four primary agents are defined in `.opencode/agents/`:

- **advisor** — design partner; reads only, never edits; thinks and drafts
- **coder** — implementation engine; reads and writes, never designs
- **verifier** — code lead; monitors feedback, picks up escalations, runs e2e tests; smarter model

Use `opencode --agent advisor` or `opencode --agent coder` to start a
session in the respective role. Use `opencode --agent verifier` for
verification and e2e testing sessions.

## Source of truth

The master specification is `.LLMDD/prompts/llm-driven-design-sys-prompt.itr.md`.
The `.opencode/agents/` files are convenience wrappers. Any agent or chat
assistant that reads the system tensor at session start understands the LLMDD
standard.

## Pre-push hook

A global pre-push hook blocks AI assistants from pushing to remote (installed
at `~/.config/git/hooks/pre-push`). Only interactive terminal users may push.

The Designer pushes the parent with `git push --no-recurse-submodules <remote>
<branch>`. Parent pushes must not recurse into `.LLMDD`: that repo has only
`main`, and recursion would try to push it to a branch named after the parent
branch. Push `.LLMDD` separately with `git -C .LLMDD push origin main` when it
has a remote. See `.LLMDD/instructions/git.md`.

## Scope rule

Unless the Designer explicitly requests it, Advisor, Coder and Verifier must
not open a new feature, bug, or user-story phase. Continue on the existing
user story/phase and update that same story until it is implemented. A bug
keeps its own specfile as a child of the story where it was found; a fix is a
story phase inside that parent feature spec and references the bug id(s) it
resolves. There is no bugfix-feature spec kind.

## Commit protocol

`.LLMDD/` is its own git repository — a child repo nested in this one.
Every `.LLMDD` artifact is committed to the child repo, never to the parent:

1. Before committing any `.LLMDD` artifact, pull the child repo if it has a
   remote: when `git -C .LLMDD remote` prints a remote, run
   `git -C .LLMDD pull --rebase` first; with no remote, skip the pull.
2. Commit `.LLMDD` changes in the child repo: `git -C .LLMDD add <paths>`
   then `git -C .LLMDD commit -m "<message>"`. Never stage or commit
   `.LLMDD/` paths in the parent repo.
3. Commit changes outside `.LLMDD/` in the parent repo with its usual
   `git add` / `git commit`.
4. Every commit in either repo must be accompanied by a summary of the
   changes tracked in the `~/Repos/llmdd-book` repo — typically a new
   subsection under the current-version section of
   `docs/building-llm-driven-design.md` (workspace, skills, features, ITR
   layout, lessons learned). Commit it separately with a `docs:` message:
   `git -C ~/Repos/llmdd-book add docs/building-llm-driven-design.md`
   `git -C ~/Repos/llmdd-book commit -m "docs: <summary>"`
5. Never push from any repo — the Designer pushes.
