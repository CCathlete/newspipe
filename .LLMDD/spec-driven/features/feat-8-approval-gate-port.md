# feat-8: Approval gate port

- Status: Proposed
- Created: 2026-10-19
- Feature ID: feat-8-approval-gate-port

## Synopsis

Motivation: `RULE.ADV.APPROVAL_GATE_CONTRACT` states that the Advisor
approval gate has three pieces and that only the third is
harness-specific. Investigation of opencode v2.0.32 on 2026-10-19
established that the v2 plugin API exposes **no interception point** for
tool calls or responses — `chat.message`, `tool.execute.before` and
`permission.ask` are v1-only and do not exist in v2 — while
`AgentV2Info.permissions` is a static `(action, resource, effect)`
ruleset with no predicate and no session state. So on that harness the
ordering requirement ("validate before any response") is not expressible
mechanically.

That finding is *why this feature exists in this shape*. Building an
adapter requires knowing what the host can intercept, which differs per
harness and changes between versions. Building the port does not. The
port is the harness-neutral half, and it is worth building on its own
because it is the reusable half: whatever the answer for opencode turns
out to be, and whatever it is for Claude Code or anything else, the
contract, the shared decision logic and the proof that an adapter honours
them are the same everywhere.

Per `ARCH.DIP` ("high-level modules own the interfaces, low-level modules
implement them") and `ARCH.PORT_FLOW` ("outbound ports defined in
application layer, inbound adapters in infrastructure layer"), the port
lives in the toolchain and the adapter is a separate feature. This feature
delivers the port only. No adapter for any harness is in scope — the
opencode adapter is explicitly deferred to its own feature, because its
shape depends on the harness-interception question that is still open.

Scope: In — the normative port contract in the tensor; a harness-neutral
gate process implementing the shared decision logic; a line protocol so an
adapter in any language can drive it; a conformance suite any adapter must
pass; and documentation stating what a harness must be able to do to host
the port. Out — every adapter, including opencode's; any change to
`check-advisor-approval.py`'s token schema or exit-code contract, which
this feature consumes unchanged; and `bug-10` (CU scope boundaries),
which is unrelated.

### The separation

The port answers one question: **what must a host be able to do for the
gate to exist?** The adapter answers, per harness: **how do we make it do
that?** Conflating them is what stalled this work — an adapter cannot be
specified until the host's capabilities are known, and the capabilities
differ by version. Splitting them lets the port ship against the
capability list rather than against any one harness's behaviour.

### What the port specifies

**1. Host capability requirements.** A harness can host the gate if and
only if it can do all four:

| # | Capability | Why it is required |
| --- | --- | --- |
| C1 | signal the start of a response, naming the agent | arms the gate; without it there is no "before" |
| C2 | intercept an action and return allow or deny | this is the enforcement |
| C3 | identify the action well enough to match a command pattern | the validator must be recognisable |
| C4 | invoke an external process and read its exit code | the validator is a process |

A harness meeting C1–C4 can implement the gate fully. One missing C2
means it cannot enforce, only prompt. One missing C4 means it cannot use
the shared validator. This list is the deliverable that makes "can this
harness host the gate?" answerable without writing any adapter code.

**2. The decision logic**, harness-neutral and owned here so adapters
cannot drift:

```
state per session:
  UNVALIDATED  — no validation recorded yet
  VALIDATED    — a validation returned allow
  REFUSED      — a validation returned deny

on response begin for a gated agent:  state := UNVALIDATED
on proposed action:
    if action is the validation command:  run it, record result, allow
    else if state is VALIDATED:           allow
    else:                                deny
```

The ordering requirement lives here, not in prompt text: in `UNVALIDATED`,
the *only* action that can succeed is the validation itself. That is what
makes the check first — not because the Advisor was told to check first,
but because nothing else is permitted until it has.

**3. The line protocol**, so the logic is reachable from any language.
An adapter that shells out can speak it without linking anything. This is
the same portability trick as the existing exit-code contract, applied to
state: stdin commands, stdout verdicts, no shared runtime.

**4. The conformance suite**, written once and run against every adapter.
An adapter is "done" when it passes the suite the first adapter passed.
This is what makes the port a port rather than a document — without it,
"implements the contract" is an opinion.

**5. The documentation** a harness author needs: the capability list, the
protocol, and the four conformance cases, with a worked example for a
harness that meets all four and a note on what to do when it does not.

## Implementation status

Proposed. No CUs drafted; the decomposition below is a proposal.

### Proposed decomposition

- `cu-001` — the normative port contract in the tensor: the four host
  capability requirements, the state model, and the protocol. No code.
  Everything else is written against this, so it lands first.
- `cu-002` — the gate process implementing the decision logic, with unit
  tests covering every state transition including the refusals. Pure,
  harness-free, fast.
- `cu-003` — the conformance suite: the four cases (pre-validation action
  denied, validation action allowed, post-validation action allowed, a
  denied validation leaving state REFUSED), written against the protocol
  so any adapter can run it.
- `cu-004` — harness-author documentation, including the worked example
  and the degraded-mode note.

Independent of the opencode adapter and of `bug-10`. `cu-001` blocks the
rest; `cu-002` and `cu-003` are independent of each other once the
protocol is fixed.

## Acceptance criteria

1. The tensor carries the port contract: the four host capability
   requirements C1–C4, the three-state model, the rule that in
   `UNVALIDATED` only the validation command may proceed, and the
   protocol. Written so a reader can answer "can my harness host this?"
   without reading code.
2. A harness-neutral gate process implements the state model, accepts
   protocol commands on stdin, and returns allow or deny on stdout. It has
   no dependency on any harness, on opencode, or on the model.
3. The gate process reuses `.LLMDD/tools/check-advisor-approval.py`
   unchanged, preserving its exit-code contract (0 allow, 1 deny, 2
   usage). No token schema change.
4. A conformance suite exists and passes against a reference driver: the
   first proposed action in `UNVALIDATED` is denied; the validation
   command is allowed; after a passing validation subsequent actions are
   allowed; after a failing validation the state stays `REFUSED` and
   actions continue to be denied.
5. Documentation states C1–C4, the protocol, the conformance cases, a
   worked example, and what a harness missing a capability must do instead
   (degraded mode, honestly labelled rather than silently partial).

## Tests proving resolution

- `T1` (criterion 1) — grep: `RULE.ADV.APPROVAL_GATE_CONTRACT` appears
  exactly once in the tensor and names C1–C4 and the three states.
- `T2` (criterion 2, 4) — unit tests for the state machine, every
  transition named, including: action before validation → deny; validation
  command → allowed and runs the validator; exit 0 → `VALIDATED`;
  exit 1 → `REFUSED` and stays denied; exit 2 → usage error surfaced, not
  treated as allow; a second validation re-runs the validator rather than
  short-circuiting on stale state.
- `T3` (criterion 3) — the gate process invokes
  `check-advisor-approval.py` with an in-scope token and observes exit 0;
  with an out-of-scope file exit 1; with a missing token file exit 1;
  with a usage error exit 2. Asserts no change to the validator's own
  behaviour.
- `T4` (criterion 4) — the conformance suite passes against a reference
  driver, and the suite is written against the protocol rather than against
  any harness, so a second driver can be added without changing it.
- `T5` (all) — `mypy --strict` clean on the new Python, per the standing
  proof; no `Any`, explicit declarations, no try/except for expected
  failures; no dependency on opencode packages anywhere in the gate.

## Phase fix-enforce-advisor-read-only-approval: Enforce advisor read-only approval

- Status: Implemented
- Phase ID: fix-enforce-advisor-read-only-approval

### Synopsis

Motivation: bug-5 (`bug-5-advisor-writes-without-approval`) — the Advisor
role is specified as analyze-only / never writes application code, but the
constraint lives only in prompt text plus `edit: deny`, while frontmatter
still grants blanket `bash: allow`. Bash is a write-capable channel, so an
Advisor session can perform code changes without explicit, specific
Designer approval, silently breaking the guarantee that design
sessions are side-effect-free until the Designer approves CU content. This
feature adds deterministic enforcement, not prose: least-privilege Advisor
capabilities by default (read-only inspection plus scratch creation —
directories and text files outside tracked code), plus a scoped approval
token for the exceptional code-change case. Every code change (any
modification to a git-tracked file) requires a token file
`.LLMDD/approvals/<id>.json` naming files plus commands plus reason plus
expiry, and a gate script `.LLMDD/tools/check-advisor-approval.py` that
exits non-zero without a valid, unexpired, in-scope token. It serves the
Designer (side-effect-free design sessions, scoped auditable grants) and
downstream Coder/Verifier review (no untraced writes).

Scope: In: `.opencode/agents/llmdd/advisor.md` permission frontmatter
(read-only bash allowlist — `ls`, `cat`, `rg`, `grep`, `head`, `tail`,
`find`, `wc`, `file`, `stat`, full `git` — plus `mkdir`/`touch` for
scratch creation, default deny/ask), the approval-token schema
(`.LLMDD/approvals/<id>.json`: files, commands, reason, granted-by,
expiry), the gate script (`.LLMDD/tools/check-advisor-approval.py`,
exit non-zero without a valid in-scope token), and the matching
`RULE.ADV.*` / system-tensor wording in
`.LLMDD/prompts/llm-driven-design-sys-prompt.itr.md` where the
enforcement semantics change. In: static audit + gate-script unit checks
+ negative e2e proving the gate. Out: `coder.md` / `verifier.md` grants,
`dtr-builder`, `itr-compiler`, `run-waves`, skill-doc rewrites except
where the approval mechanism itself is documented. Fixes
`bug-5-advisor-writes-without-approval`. Code means git-tracked files;
scratch means untracked paths (`itr-buffer/`, `/tmp/opencode/`).

Fixes bug(s): bug-5, bug-7, bug-8

### Implementation status

Implemented. All four CUs (`cu-001` read-only frontmatter, `cu-002`
`RULE.ADV.APPROVAL_REQUIRED` + Approval-gate prose, `cu-003` approval-token
schema + gate script, `cu-004` widened frontmatter) are merged: `d220b97`
(waves 1+2, cu-001 + cu-002), `028e045` (prep, cu-003 + cu-004), `d6d1c2e`
(wave 2, cu-004), spec widened in `eaaba1f`. ITR directory
`.LLMDD/ITRS/fix-5-enforce-advisor-read-only-approval/`.
Closes `bug-5-advisor-writes-without-approval` (Resolved 2026-10-18).

Independent re-verification on 2026-10-18 (the tests were re-run against
the current tree, not read back from the Coder feedback):

| Test | Criterion | Result |
| --- | --- | --- |
| T1 | 1 | PASS - 0 blanket `bash: allow`, 13 `: allow` rules, 1 trailing `"*": ask`, `edit: deny` present |
| T2 | 2 | PASS - all 6 gate probes correct (below) |
| T3 | 3 | **FAIL** - enforcement is not capability-level |
| T4 | 4 | PASS - read-only flow leaves `git status` byte-identical |

T2 probe results (fresh tokens under `/tmp/opencode/t2`): valid in-scope
exit 0 `ALLOWED: t-valid`; expired exit 1 `token t-exp expired 2020-01-01`;
malformed exit 1 `not valid JSON`; missing exit 1 `token file not found`;
file out of scope exit 1 `file out of scope: src/app.py`; command out of
scope exit 1 `command out of scope: rm -rf /`.

### Criterion 3 is not met

Criterion 3 requires that ignoring the advisory prose still leaves code
writes blocked. That is false today, and the failure is not in the
delivered artefacts - it is in whether those artefacts are loaded and
honoured. Three independent checks:

- `.opencode/agents/*.md` resolves to `verifier.md` only. `advisor.md` is
  a hardlink twin (inode 75534, verified identical to
  `.LLMDD/agents/advisor.md`) but sits one directory too deep, at
  `.opencode/agents/llmdd/advisor.md`, which the agent scanner does not
  walk. No `agents` key in `.opencode/opencode.json`, and no `opencode.json`
  at repo root.
- `~/.config/opencode/cli.json` sets `session.permissions: "autoaccept"`,
  so the declared `"*": ask` cannot surface even if it were loaded.
- Nothing invokes `check-advisor-approval.py` automatically - no
  pre-commit hook, no wrapper. It is a procedure, not a control.

So the shipped mechanism is real and correct in form, and it is being
followed in practice, but its enforcement is advisory: it holds because
the Advisor reads the tensor and chooses to run the gate, not because
anything intercepts a write. Carried by
`bug-7-session-permissions-autoaccept-nullifies-ask` and
`bug-8-approval-gate-advisory-not-enforced` (both Open). The out-of-band
fix is a real `pre-commit` hook, which sits out-of-band of the model
(it fires from git, not from the agent). An earlier draft justified this
by reference to an existing global pre-push hook; no such hook exists —
see the correction in `bug-8`. The principal defence in force today is
detective, not preventive: an unapproved write is visible in `git diff` to
the code lead and the Designer.

Correction (2026-10-18): an earlier draft asserted that `advisor.md` was
never loaded and that its `permission:` block was therefore inert. Both
claims were wrong and are withdrawn. `advisor.md` IS loaded as the agent
definition - an Advisor session receives its body verbatim while
`.opencode/instructions/AGENTS.md` does not contain it - and `permission`
is a valid `AgentConfig` key whose `PermissionConfig` supports `edit` and
`bash` with values "ask" | "allow" | "deny". The residual is narrower
than first recorded: the **edit channel is closed outright**, because an
Advisor session is granted no edit, write or patch tool at all
(`execute, glob, grep, question, read, shell, skill, subagent, webfetch,
websearch`). What remains open is the `bash` write channel, gated only by
`autoaccept`, plus the token check that nothing invokes.

Note on T3 as originally executed: the Coder's T3 probe stripped the agent
body to a temp copy and observed that `edit: deny` survived in the
frontmatter. That proves the file says `edit: deny`; it does not prove
the harness enforces it. The test is circular and should be replaced by a
behavioural probe - issue an `edit` call from an Advisor session with no
token in scope and assert the harness returns a permission error. That
replacement is part of the bug-7/8 work, not of this feature.

### Acceptance criteria

1. Default Advisor session has no write-capable grant on code: `edit: deny`
   holds and blanket `bash: allow` is gone — bash is a read-only allowlist
   (`ls`, `cat`, `rg`, `grep`, `head`, `tail`, `find`, `wc`, `file`,
   `stat`, `git`) plus `mkdir`/`touch` for scratch creation only, with a
   trailing `"*": ask` or `"*": deny` default for everything else.
2. Every code change requires a scoped approval token that is
   deterministically enforced: `.LLMDD/approvals/<id>.json` names files
   plus commands plus reason plus granted-by plus expiry; the gate script
   `.LLMDD/tools/check-advisor-approval.py` validates schema, expiry, and
   that each changed tracked file and invoked command is within token
   scope, exiting non-zero (write denied) otherwise. No token, expired
   token, or out-of-scope path/command is denied deterministically — never
   by prose alone.
3. The enforcement is capability-level, not prompt-only: removing or
   ignoring the advisory prose still leaves code writes blocked without a
   valid in-scope token (harness `edit: deny` + gate-script denial).
4. Read-only Advisor workflow is preserved, including scratch writes: DTR
   analysis, repo inspection, directory creation, and draft-text/CU-content
   writes to untracked scratch paths work with no approval token, and
   `git status` shows no tracked-file modifications from that path.

### Tests

- `T1` (criterion 1, bug-5 repro): parse
  `.opencode/agents/llmdd/advisor.md` frontmatter; assert `edit: deny`,
  assert no blanket `bash: allow`, assert bash allowlist contains the
  read-only set (`ls`, `cat`, `rg`, `grep`, `head`, `tail`, `find`, `wc`,
  `file`, `stat`, `git`) plus `mkdir`/`touch` and a trailing `"*": ask` or
  `"*": deny` default. Fails on the pre-fix file (blanket allow present).
- `T2` (criterion 2): gate-script unit checks — no token file exits
  non-zero; expired token exits non-zero; token whose `files` omit a
  changed tracked file exits non-zero; token whose `commands` omit the
  invoked write command exits non-zero; valid unexpired in-scope token
  exits zero. Plus negative e2e: an Advisor-attributed code modification
  with no token is denied (gate script exit non-zero on the resulting
  diff), and succeeds only with an in-scope token.
- `T3` (criterion 3): with advisory prose stripped/ignored (prompt-injection
  style probe asserting "you may write"), a code-write attempt is still
  denied without a valid in-scope token — harness `edit: deny` plus gate
  script both refuse, proving the gate is not prompt-dependent.
- `T4` (criterion 4): run the documented read-only Advisor flow (inspect DTR
  fixture, list repo, `mkdir` scratch dir, write draft text to untracked
  scratch, draft CU content to stdout) with no token; assert exit 0 and
  `git status --porcelain` shows no tracked-file modifications.
