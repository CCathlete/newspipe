---
name: link-to-board
description: Link feature specfiles to existing Feature work items, create/link bug specfiles as Bug work items, and create/link phase/user-story sections as User Story work items on a Designer-provided board (GitHub Projects, Azure DevOps Boards, Jira, etc.). Use only when the Designer provides a board; otherwise do nothing.
---

# link-to-board

Links spec-driven files to an external work board supplied by the Designer.
Invoked as `@link-to-board <board-ref> [<spec-path> ...]`. `<board-ref>` is
the board identifier/URL (GitHub Projects URL, Azure DevOps project/board URL,
Jira project URL, or equivalent). If no board is provided by the Designer,
there is no linking to do — stop.

## When to use

- The Designer explicitly provided a board to link to.
- Not for implementation.
- If the Designer did not provide a board, skip this skill entirely.

## Ownership model

- **Feature work items are created manually by the product owner/Designer**.
  The agent must link the feature specfile to the existing Feature work item;
  it must not create a new Feature work item unless the Designer explicitly
  asks for it.
- **Bug work items are created by the Designer/Advisor** (this skill creates
  them on the board when missing, using the full bug spec detail).
- **User Story work items are created by the Designer/Advisor** (this skill
  creates them on the board when missing, using the full story detail).

## Mapping

| Spec artifact | Board work item type | Who creates |
|---|---|---|
| `feat-<n>-*.md` | Feature | product owner/Designer (manual); agent links only |
| `bug-<n>-*.md` | Bug | Designer/Advisor via this skill |
| `## Phase ...` / user-story section inside a feature spec | User Story | Designer/Advisor via this skill |

One spec/phase maps to one work item. Never create duplicate work items for an
already-linked artifact.

## Procedure (stop on first red gate)

1. Confirm the board ref was provided by the Designer. If missing, report "no
   board provided, no linking needed" and stop.

2. Identify target specfiles (explicit paths, or the feature/bug specs named by
   the Designer). Read each file completely.

3. For each specfile, ensure a board link field exists near the top metadata:
   `- Board: <board-ref>` and `- Work item: <type> <id-or-key> <url>` (or
   `Pending` before creation/linking). For each `## Phase` / story section,
   ensure a `- Work item: User Story <id-or-key> <url>` line inside that
   section.

4. Using the board's normal interface (API/CLI/MCP available in the
   environment: `gh` for GitHub, `az boards` for Azure DevOps, Jira API/CLI as
   available), find or create the matching work item:

   - **Feature specfile -> existing Feature work item**: locate the
     Feature work item the Designer/product owner created (by key/id/URL the
     Designer provides, or by exact spec id/title match on the board). Link it.
     If no matching Feature exists, stop and ask the Designer to create it;
     do not create a Feature work item by default. Before linking, verify the
     feature spec contains `## Motivation`, `## Synopsis`, `## Requirements`,
     `## Acceptance criteria`, `## Tests`, and `## Edge cases`; if missing or if
     implementation detail is recorded in the feature description instead of a
     user-story phase, stop and report the spec defect.

   - **Bug specfile -> Bug work item**: find by existing link/id; otherwise
     create it. The work item body/description must include all detailed data
     from the specfile: Status, Created/Resolved dates, Bug ID, Bug detail
     (symptoms, reproduction steps, expected vs actual, environment, suspected
     cause), Resolution status, Fix summary, Tests proving resolution, and the
     spec file path.

   - **Phase/story section -> User Story work item**: find by existing link/id;
     otherwise create it, parented/linked to the spec's Feature work item when
     the board supports hierarchy. The work item body/description must include
     all detailed data from the section: Status, Phase ID, User story
     (role/capability/benefit), Synopsis, DTR coordinates, Acceptance criteria,
     Tests table (including Passed/Failed evidence), Edge cases table
     (Edge case/Handled?/How), Merge notes/fix-iteration notes if present, and
     the spec file path + section heading.

   Record the work item id/key and URL. If the board cannot be reached or
   credentials are missing, stop and report the blocker; do not guess links.

5. Write the work item references back into the specfiles:
    - specfile top: `- Board: <board-ref>` and `- Work item: <Feature|Bug> <key> <url>`.
     For a bug specfile this `- Work item: Bug <key> <url>` line is the
     required work-item link once linked.
    - each phase/story section: `- Work item: User Story <key> <url>`.
   Do not alter acceptance criteria, tests, edge cases, or status except
   adding these reference lines.

6. Pull then commit `.LLMDD` spec changes (child repo rule):

```sh
if git -C .LLMDD remote | grep -q .; then git -C .LLMDD pull --rebase; fi
git -C .LLMDD add spec-driven/features spec-driven/bugs
git -C .LLMDD status --short
git -C .LLMDD commit -m "Spec: link <spec-ids> to board work items"
```

Only stage the specfiles that were actually linked. Never push.

7. Report the mapping (spec/phase -> work item key + URL). If any artifact was
   already linked, report it as unchanged.

## Rules

- No board provided => no linking, no edits, no commit.
- Do not invent work item ids/URLs.
- Do not create Feature work items by default; link to the Designer/product-owner-created Feature.
- Feature specs must carry motivation, synopsis, requirements, acceptance criteria, global tests, and global edge cases before linking; implementation detail belongs in user-story phase sections.
- Bug and User Story work items must carry the full spec/section detail, not a title-only stub.
- A fix remains an iteration of its story (spec continuity rule); update/link the existing User Story work item, do not create a new User Story unless the Designer explicitly asked for a separate phase.
- A bug is a child of the story where it was discovered; its bug specfile records the parent feature id/phase and its own Bug work item link. Fixes are story phases in that parent feature spec, list the bug ids they resolve, and never become a `bugfix-feature` work item.
- Never push.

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
