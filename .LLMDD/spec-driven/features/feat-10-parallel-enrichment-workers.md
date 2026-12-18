# feat-10: Parallel enrichment workers with retry

- Status: Implemented
- Created: 2026-10-20
- Feature ID: feat-10-parallel-enrichment-workers

## Synopsis

**Motivation.** Enrichment works through its batch one item at a time —
`EnrichmentService.runOnce` is a serial `flatMap` over the polled items, each
one launching a blocking `opencode run` with a 120 s budget. At that rate the
consumer cannot keep up: on 2026-10-20 it was 5746 messages behind. The same
day a second and worse failure surfaced. `conf/enrichment.conf` pinned
`opencode/muse-spark-1.3-contributor-free`, a model opencode no longer serves,
so every call returned `provider.no-route` at once. Because `runOnce` commits
the offset whether or not enrichment succeeded, running the pipeline in that
state would have walked the whole backlog, failed on every item, and committed
past them without a trace. A broken model is not slow enrichment, it is silent
data loss.

**Scope.** In: an externally configurable worker count and attempt count,
bounded parallel workers inside a poll batch, retry-then-skip per item, a
corrected model default, a startup check that the configured model actually
answers, and a poll line that reports counts. Out: Kafka partitioning and
consumer scale-out — `raw_rss` has one partition, so a second instance would
sit idle — the commit-on-failure policy (unchanged: an item that exhausts its
attempts is skipped and committed past), the ingestion pipeline, and any
retry across polls.

**Already true, worth stating.** The model and timeout were never hardcoded.
`Env.scala` reads `.env` first, then the shell, then `conf/enrichment.conf`;
`.env` simply did not exist, so the broken conf default was in force. This
feature corrects the default rather than adding the mechanism. A local `.env`
pinning a working model was written during scoping and is gitignored, so the
pipeline is usable again whether or not this feature has landed.

## Implementation status

Implemented. The batch compiled into cu-001..cu-003, ran as three serial
waves, and landed as 70a9b68 (9 files). The code lead finished green:
42/42 tests, `sbt compile` clean, `newspipe status` and `newspipe down`
unchanged. cu-002 escalated once exactly as the frame prescribed:
`MergeBackfillSpec` did not compile against the new constructor, the Coder
reported it instead of editing it, and the code lead repaired the test
contract (`new EnrichmentService(consumer, port, sink, 1, 1)` asserting
`.merged`). All three CUs closed COMPLETED / PASSED with no open escalation.
The runner then crashed in its own summary step (`run-waves.py:1784`,
iterating the values of a `{path: count}` map as if they were paths), which
is why `newspipe.convergence.json` still reads RUNNING; that is an upstream
tool bug, not a feature defect.

The Advisor re-ran every closure probe that does not need `sbt`: criteria 1,
2, 6 and 7 green, `EnrichmentService.scala` byte-identical to its CU fence,
`validate-steps` PASS x3. Criteria 3, 4, 5 and the test suite rest on the
wave evidence — the Advisor does not run `sbt`.

Known gap, tracked separately: bug-9 (opencode calls hang when stdin is an
open non-TTY pipe). From an interactive terminal the pipeline works; under
non-interactive stdin every opencode call blocks until its timeout and the
readiness gate would refuse a healthy model. The live verification ran
behind a temporary out-of-repo stdin shim, deleted after the run. feat-10
does not fix bug-9.

## Acceptance criteria

1. The model named in `conf/enrichment.conf` is one opencode serves:
   `opencode run --format json --model opencode/minimax-m3.1-flash-free "reply
   with exactly: OK"` exits 0 and prints no `"type":"error"`.
2. Worker count and attempt count come from configuration, not code.
   `conf/enrichment.conf` carries `opencode.workers` (default 4) and
   `opencode.max-attempts` (default 3), and `NEWSPIPE_OPENCODE_WORKERS` and
   `NEWSPIPE_OPENCODE_MAX_ATTEMPTS` override them from `.env` or the shell,
   under the same precedence `NEWSPIPE_OPENCODE_MODEL` already uses.
3. Workers overlap. While a batch of at least four items is being enriched,
   `pgrep -fc "opencode run"` reports 4 or more.
4. Attempts are bounded. With the model pointed at one opencode does not
   serve, each item is attempted exactly `opencode.max-attempts` times and
   then skipped, and the skip is logged once, naming the item and the number
   of attempts.
5. An item that exhausts its attempts does not block the queue: the poll
   returns, the offset commits, and the next poll proceeds normally.
6. The poll line reports counts — merged, enriched and failed — so
   throughput is observable without reading logs per item.
7. Startup refuses a model that does not answer. With the model pointed at an
   unserved one, the readiness gate reports not-ready naming the model and the
   pipeline exits non-zero before polling, instead of consuming and dropping
   the backlog. A new probe joins the existing `opencode` binary probe; the
   binary probe is not repurposed.
8. No regression: `sbt compile` is clean, the existing tests pass, the Delta
   merge still writes, and `newspipe status` and `newspipe down` behave as
   before.

## Tests

Written by the Advisor, run by the code lead.

- Compile (criterion 8): `cd pipelines/enrichment && sbt compile` — no errors.
- Unit (criterion 8): `cd pipelines/enrichment && sbt test` — all green.
- Model validity (criterion 1): the `opencode run` command above — exit 0,
  no `"type":"error"` in stdout.
- Concurrency (criterion 3): with enrichment running against a backlog,
  sample `pgrep -fc "opencode run"` several times during a batch — expect 4
  or more.
- Retry then skip (criterion 4): set
  `NEWSPIPE_OPENCODE_MODEL=opencode/muse-spark-1.3-contributor-free` in
  `.env`, start enrichment, expect three attempts per item and one skip line
  per item naming the count; restore `.env` afterwards. The dead model makes a
  convenient controlled failure.
- Readiness (criterion 7): the same bogus model — expect `startup aborted`
  naming the model and a non-zero exit before any poll line.
- Throughput (criterion 6): `newspipe run enrichment` on the working model —
  the poll line carries merged, enriched and failed, and the backlog shrinks
  faster than it did serially.
- Teardown: `newspipe down`.

The Advisor does not run `sbt`; the compile and unit probes are the code
lead's to run, as in feat-9.

## Do NOT touch

`pipelines/ingestion/**`, `conf/ingestion.conf`, `conf/feeds.conf`,
`conf/logback.xml`, `scripts/newspipe`, `~/Repos/pipeline_infra/**`, and
`.LLMDD/**` apart from this spec. `.env` is the operator's local file — it is
read, never written, by any CU.

## Phase fix-enrichment-stdin-and-model-fallbacks: Enrichment stdin isolation and model fallbacks

- Status: Proposed
- Phase ID: fix-enrichment-stdin-and-model-fallbacks

### Synopsis

Fixes bug-9-opencode-hangs-on-piped-stdin and
bug-14-readiness-gate-ignores-wall-clock.

**Motivation.** `newspipe run both` looks healthy on ingestion and silent on
enrichment. The enrichment JVM is not dead and its logic is not failing; the
startup readiness gate is parked in `OpenCodeModelReadinessProbe.check` at
`Process.waitFor`. Two defects combine to hide that:

1. `sbt run` gives the forked JVM a pipe for stdin (`run / fork := true` with
   `connectInput` enabled), and both `OpenCodeModelReadinessProbe` and
   `OpenCodeCliClient` spawn `opencode run` without redirecting stdin.
   `opencode run` blocks on that open, non-EOF pipe until its own timeout.
   Verified on 2026-10-29: `/proc/<opencode>/fd/0 -> pipe:[...]` even when sbt
   was launched under a pty, and `timeout 40 sh -c 'sleep 60 | opencode run
   ...'` exits 124. A direct `opencode run </dev/null` returns immediately.
2. `ReadinessGate.await` advances a simulated `now` by `interval` after each
   sleep instead of reading the clock, so a probe that blocks for 30 s is
   counted as 2 s. `maxWait = 60.seconds` therefore takes roughly 15 minutes
   to expire, and the expected `startup aborted` line never appears while the
   operator watches.

A third, independent blocker is configuration: the tracked default and the
local `.env` both name `opencode/minimax-m3.1-flash-free`, which opencode no
longer serves (`provider.no-route`). Even with stdin isolated, the gate would
abort. Enrichment must use the same free, non-opencode provider models the
wave runner uses, with fallbacks, instead of an `opencode/*-free` model that
can disappear without notice.

**Scope (in).**
- Redirect child stdin to `/dev/null` in the model readiness probe and the
  enrichment client; add `stdin=subprocess.DEVNULL` to the launcher and
  `connectInput := false` to the enrichment build.
- Make `ReadinessGate` enforce `maxWait` against real elapsed time.
- Switch the enrichment model to the wave-tool provider: primary
  `nvidia/nvidia/nemotron-3.5-lightning-30b-a3b` (measured answering in ~1 s)
  with fallback `nvidia/poolside/laguna-xs-2.1` (measured ~18 s). Both are
  `nvidia/*`, no `opencode/*` entry remains.
- Add a configurable fallback chain resolved through the existing
  environment > `.env` > `conf/enrichment.conf` precedence; rotate models
  within `opencode.max-attempts`; readiness passes when at least one model in
  the chain answers.
- Regression tests for stdin isolation, wall-clock gating, fallback rotation
  and configuration precedence; live end-to-end verification.

**Scope (out).**
- Ingestion, Kafka partitions, `max.poll.records` / `max.poll.interval.ms`,
  the commit-past-failure policy, `~/Repos/pipeline_infra`, and the wave
  runner's own model defaults.
- Any `opencode/*` model in the enrichment chain.
- Writing or committing `.env`. It is the operator's local file; the E2E
  check backs it up and restores it. After this feature lands the Designer
  must remove or update the stale `NEWSPIPE_OPENCODE_MODEL` override in
  `.env`, because it still pins the dead model on this host.

> Parent feature inferred during v9 migration from the fix synopsis; confirm with the Designer if this story was first discovered elsewhere.

Fixes bug(s): bug-9, bug-14

### Implementation status

Proposed. Not implemented.

### Acceptance criteria

1. `OpenCodeModelReadinessProbe` and `OpenCodeCliClient` launch every child
   with stdin connected to `/dev/null`, independent of the parent's stdin
   shape. A regression test using a fake `opencode` that reads stdin proves a
   call returns instead of blocking when the JVM's own stdin is an open pipe.
2. `scripts/newspipe` starts sbt with `stdin=subprocess.DEVNULL`, and
   `pipelines/enrichment/build.sbt` sets `run / connectInput := false`
   alongside `run / fork := true`.
3. `ReadinessGate.await` uses real elapsed time: with a probe whose `check()`
   advances the clock by 30 s and `maxWait = 60 s`, the gate stops after two
   checks, not after the thirty simulated ticks the current code performs.
4. `conf/enrichment.conf` configures `opencode.model =
   "nvidia/nvidia/nemotron-3.5-lightning-30b-a3b"` and
   `opencode.fallback-models = ["nvidia/poolside/laguna-xs-2.1"]`; no
   `opencode/` model remains anywhere in that file.
5. `EnvConfig.opencodeFallbackModels` resolves as a list through sys.env >
   `.env` > `conf/enrichment.conf`; `NEWSPIPE_OPENCODE_FALLBACK_MODELS` is a
   comma-separated override, and blank entries are dropped.
6. `EnrichmentService` rotates through the configured chain within
   `opencode.max-attempts`: a primary failure followed by a fallback success
   enriches the item, reports it in `PollReport.enriched`, and records the
   call order primary-then-fallback.
7. Startup readiness succeeds when at least one configured model answers and
   fails naming every configured model when none do.
8. End to end on this host: with Kafka and RustFS reachable,
   `newspipe run enrichment` emits a `poll merged N enriched units (N
   enriched, 0 failed)` line with `N > 0`, `newspipe status` shows a committed
   offset greater than zero for `enrichment-group`, and the log carries no
   `opencode run timed out` line.
9. No regression: `sbt compile` is clean, the full `sbt test` suite is green
   in `pipelines/enrichment`, ingestion is untouched, and
   `newspipe status` / `newspipe down` behave as before.

### Tests

Written by the Advisor, run by the code lead.

- Stdin isolation (criterion 1):
  `pipelines/enrichment/src/test/scala/newspipe/StdinIsolationSpec.scala`
  writes a fake `opencode` script that runs `cat >/dev/null` before printing
  an answer. Calling `OpenCodeCliClient.enrich` and
  `OpenCodeModelReadinessProbe.check` with a 5 s timeout must return
  `Right`/`Ready`. With the stdin redirect removed the fake script blocks and
  the calls time out, which is the failing-before evidence.
- Gate wall clock (criterion 3):
  `pipelines/enrichment/src/test/scala/newspipe/ReadinessGateSpec.scala`
  adds a fake-clock probe test; expected `checks == 2`, `slept == 1`.
- Configuration (criteria 4, 5):
  `pipelines/enrichment/src/test/scala/newspipe/EnvPrecedenceSpec.scala`
  asserts the conf default list, the comma-separated override, and blank
  trimming; `grep -c 'opencode/' conf/enrichment.conf` prints `0`.
- Fallback rotation (criterion 6):
  `pipelines/enrichment/src/test/scala/newspipe/ModelFallbackSpec.scala`
  uses a fake `EnrichmentPort` and asserts `List("primary", "fallback")`
  call order and `report.enriched == 1`.
- Readiness any-live (criterion 7): `StdinIsolationSpec` drives the probe with
  two fake models, one failing and one answering, and expects `Ready`; the
  all-failing case expects `NotReady` naming both models.
- Type probe (criterion 2, launcher is Python):
  `uvx mypy --strict scripts/newspipe` exits 0 with zero errors.
- Unit and compile (criterion 9): `cd pipelines/enrichment && sbt compile`
  and `cd pipelines/enrichment && sbt test` both exit 0, all suites green.
- End to end (criterion 8): with `./scripts/newspipe status` reporting
  `kafka`, `rustfs` and `opencode` present, back up `.env`, set
  `NEWSPIPE_OPENCODE_MODEL=nvidia/nvidia/nemotron-3.5-lightning-30b-a3b`,
  `NEWSPIPE_OPENCODE_FALLBACK_MODELS=nvidia/poolside/laguna-xs-2.1` and
  `NEWSPIPE_POLL_INTERVAL_SECONDS=60`, then run
  `./scripts/newspipe run enrichment` for one poll. Assert the poll line has
  `0 failed`, `./scripts/newspipe status` reports a non-zero committed offset,
  no `timed out` line appears, then run `./scripts/newspipe down` and restore
  the `.env` backup.

### Do NOT touch

`pipelines/ingestion/**`, `conf/ingestion.conf`, `conf/feeds.conf`,
`conf/logback.xml`, `~/Repos/pipeline_infra/**`, `.LLMDD/**` apart from this
spec and this feature's own batch/frame artifacts, and `.env` as a tracked
file (it is gitignored; the E2E check backs it up and restores it).

## Phase fix-enrichment-consumer-poll-contract: enrichment-consumer-poll-contract

- Status: Implemented
- Phase ID: fix-enrichment-consumer-poll-contract

### Synopsis

Fixes bug-5-enrichment-batch-exceeds-max-poll-interval.

A healthy enrichment batch (20+ sequential `opencode` calls) outlasts the
default 5-minute `max.poll.interval.ms`, so the broker kicks the member
and the terminal commit fails into a retry loop. This feature sizes the
consumer contract to the batch cost: `max.poll.interval.ms=3600000` (one
hour, above the worst case of 20 records at the 120s CLI timeout each)
and `max.poll.records=20` to bound batch cost, keeping manual commits.

Scope (in):
- Two consumer props in the enrichment pipeline
- Props spec proving the contract; full suite green

Scope (out):
- Per-item parallelization; incremental commits; ingestion changes

> Parent feature inferred during v9 migration from the fix synopsis; confirm with the Designer if this story was first discovered elsewhere.

Fixes bug(s): bug-5

### Implementation status

Implemented in f118337. Both CUs (cu-001, cu-002) implemented across 2 waves, 0 escalations; `ConsumerPropsSpec` green and full `sbt test` 6/6 green (lead review plus independent verify 2026-10-11). ITR directory: .LLMDD/ITRS/fix-6-enrichment-consumer-poll-contract/.

### Acceptance criteria

1. `KafkaRawConsumer.props` carries `max.poll.interval.ms=3600000` and
   `max.poll.records=20` with manual commits retained
2. `ConsumerPropsSpec` passes; full `sbt test` green in
   `pipelines/enrichment` (existing merge/service suites unaffected)

### Tests

- `ConsumerPropsSpec` asserts all four prop values (criterion 1, 2)
- `sbt test` with workdir `pipelines/enrichment` green (criterion 2)
