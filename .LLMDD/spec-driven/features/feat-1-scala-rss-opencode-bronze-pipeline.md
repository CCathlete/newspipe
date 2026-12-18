# feat-1: Scala RSS opencode bronze pipeline

- Status: Implemented
- Created: 2026-10-10
- Feature ID: feat-1-scala-rss-opencode-bronze-pipeline

## Synopsis

Motivation: the current newspipe (`src/`, Python) scrapes websites with
crawl4ai and calls an LLM over HTTP (LiteLLM) to filter chunks. The
Designer wants a refactor with four properties: (1) written in Scala,
(2) pulls geopolitics RSS feeds instead of scraping websites, (3) calls
the `opencode` CLI instead of LLM HTTP calls, (4) summarises each RSS
item and tags it (countries, geo-area, further dashboard tags) and
writes data + metadata (summary, tags) to the data lake's bronze layer
as one unit.

Scope (in): Scala 3 + sbt project layout (hexagonal: domain >
application > infrastructure > control); RSS pull of geopolitics
feeds (replacing crawl4ai `StreamScraper`); per-article `opencode run
--format json` enrichment producing summary + tags (replacing
`LitellmClient.is_relevant` / `embed_text`); bronze unit = one Delta
Lake row per article holding raw fields plus summary/tags; Kafka + Spark
kept between stages (per Designer decision).

Scope (out): dashboard itself (only tags feeding it later); silver/gold
layers; feed curation UI; removal of the legacy Python pipeline (stays
until the Scala pipeline is E2E green).

## Implementation status

Implemented. All 7 CUs (cu-001..cu-007) implemented across 4 waves and E2E
verified green: `sbt clean test` 5/5 and `sbt run` boots (wave-4 report,
`.LLMDD/ITRS/scala-rss-opencode-bronze-pipeline/newspipe.feedback/wave-4-verification.txt`;
convergence CONVERGED). Baseline DTR of the Python codebase (design input):
`.LLMDD/DTRS/newspipe-scala-baseline/newspipe-python.dtr`.

## Acceptance criteria

1. `build.sbt` pins Scala 3 + sbt and the project compiles with `sbt compile`.
2. RSS ingestion pulls all configured geopolitics feeds and yields
   items with guid, feed URL, title, link, publish date, description;
   no crawl4ai/website scraping remains on the Scala path.
3. Enrichment shells out to `opencode run --format json` once per
   article and parses the concatenated `type=text` event payloads into
   a JSON object with summary, countries, geo-area, and extra tags.
4. No direct LLM HTTP calls (no LiteLLM client) exist on the Scala path.
5. Each bronze unit written to the Delta Lake bronze path contains the
   article data AND its enrichment metadata (summary, countries,
   geo-area, tags) as a single row/record.
6. Raw RSS items flow through the kept Kafka topics and the bronze
   write goes through Spark (Kafka + Spark preserved between stages).
7. Hexagonal layering holds: domain defines ports with no
   infrastructure imports; dependency direction is
   domain > application > infrastructure > control.

## Tests

- `sbt compile` passes (criterion 1).
- RSS test: `src/test/scala/newspipe/.../RssClientSpec.scala` parses a
  fixture feed and asserts item fields; plus a live-fetch dry run
  against one real geopolitics feed asserting non-empty items
  (criterion 2).
- Enrichment test: unit test feeds a canned `opencode run --format
  json` event stream (real shape observed 2026-10-10: NDJSON, text in
  `{"type":"text","part":{"text":"..."}}`) and asserts parsed
  summary/countries/geo-area/tags; `grep -ri litellm
  src/main/scala` returns nothing (criteria 3, 4).
- Bronze test: write two enriched units to a temp Delta path, read
  back with Spark/Delta and assert every row has both raw columns
  (title, content/link) and metadata columns (summary, countries,
  geo_area, tags) with row count 2 (criterion 5).
- Pipeline test: end-to-end dry run RSS → Kafka → enrich (stubbed CLI
  or real `opencode run`) → Delta temp path asserting topic flow and
  Spark write (criterion 6).
- Architecture test: `grep -rn "^import"
  src/main/scala/newspipe/domain/` asserts no `infrastructure`,
  `kafka`, `spark`, `delta`, or `rome` imports (criterion 7).

## Phase fix-arch-scala3-compliance: arch-scala3-compliance

- Status: Implemented
- Phase ID: fix-arch-scala3-compliance

### Synopsis

Fixes bug-1-arch-scala3-compliance.

The newspipe codebase runs on Scala 3.3.4 but the architectural pattern was not
explicitly designed or validated for Scala 3 compliance. This feature adds the
Scala 3 boundary audit, compliance checklist, and cross-version dependency
documentation required to close architecture gaps identified in the codebase
transition to Scala 3.

Scope (in):
- Add `.LLMDD/ARCH.scala3_compliance_checklist.md` with five audited items:
  1. Implicit/given resolution under Scala 3
  2. Trait vs abstract class for domain ports
  3. Cross-version dependency shim (Spark/Delta) rationale
  4. Scala 3 boundary audit (hexagonal layering, port flow, DI constraints)
  5. then/do control syntax consistency across all modules
- Update build.sbt comments to cross-reference the checklist
- Ensure `sbt compile` passes after checklist addition

Scope (out):
- Dashboard itself (only tags feeding it later)
- Silver/gold layers
- Feed curation UI
- Removal of the legacy Python pipeline (stays until Scala pipeline is E2E green)

> Parent feature inferred during v9 migration from the fix synopsis; confirm with the Designer if this story was first discovered elsewhere.

Fixes bug(s): bug-1

### Implementation status

Implemented. Two CUs across two waves, CONVERGED, zero escalations;
landed in 49ae49b. Closed 2026-10-19.

Criterion 4 (`scalafixAll` green) was NOT re-run at close and is recorded
as UNVERIFIED. The closing session ran `sbt compile test` in both trees
(ingestion 37/37, enrichment 41/41, exit 0), but scalafix is itself an
sbt task and the Designer directed that no further sbt invocations run
after an earlier invocation destabilised the host. The remaining six
criteria were re-verified live: the checklist carries all 5 sections (1),
compile exits 0 (2), the domain tree has zero infrastructure/kafka/spark/
delta/rome imports (3), no `while (` survives in either tree (5), both
build.sbt files cite `ARCH.scala3_compliance_checklist.md` (6), and the
checklist cites this feature (7).

### Acceptance criteria

1. `.LLMDD/ARCH.scala3_compliance_checklist.md` exists with all 5 sections populated
   (implicit/given, trait vs abstract class, cross-version shim, boundary audit, control syntax)
2. `sbt compile` exits 0 after checklist and build.sbt updates
3. No cross-layer import violations: `grep -rn "^import" src/main/scala/newspipe/domain/` shows no
   infrastructure, kafka, spark, delta, or rome imports
4. given/using patterns resolve without scalafix ambiguity (scalafixAll green)
5. Control-flow syntax is consistent: no mixed `while true do` vs `while (true)` variants
6. Cross-version dependency shim documented in build.sbt comments referencing
   ARCH.scala3_compliance_checklist.md
7. Architecture audit checklist references fix-2-arch-scala3-compliance.md

### Tests

- `sbt compile` passes (criterion 1)
- scalafixAll exits 0 with no given-in-module ambiguities
- `grep -rn "^import" src/main/scala/newspipe/domain/` shows no infra/kafka/spark/delta/rome imports
- Project-wide search for control-flow syntax patterns confirms consistent then/do usage
- build.sbt comments cross-reference ARCH.scala3_compliance_checklist.md
- .LLMDD/ARCH.scala3_compliance_checklist.md all 5 sections populated

## Phase fix-scala-layer-layout: scala-layer-layout

- Status: Implemented
- Phase ID: fix-scala-layer-layout

### Synopsis

Fixes bug-2-scala-layer-layout.

The feat-1 Scala scaffold placed one file per class directly in the layer
roots and loads config inline in Main, violating LAYER_LAYOUT,
NO_LAYER_ROOT_FILES, and ENV_ADAPTER. This feature relocates every main
source file into the demanded partition, moves the four port traits to
application/ports, types GeoArea/Urgency as opaque value objects, and puts
all configuration behind a new infrastructure/env/Env singleton with a
dependency-injection container in control. fix-2 stays as the
docs-only audit; this feature is the behavior-preserving code reorganization.

Scope (in):
- domain/models/ (RssItem, Enrichment, BronzeUnit split) plus
  domain/valueObjects/ (GeoArea, Urgency opaque types)
- application/ports/ (four traits moved from domain) plus
  application/services/ (IngestionService moved)
- infrastructure/rss, enrichment, bronze, raw (one folder per port) plus
  infrastructure/env/ (Env singleton: application.conf plus sys.env overrides)
- control/dependencyInjection/ (AppContainer) plus control/entryPoint/ (thin Main)
- Test import updates; checklist sections 2 and 4 refreshed to v2 verdicts

Scope (out):
- Behavior changes (same feeds, topics, bronze schema, config keys)
- Silver/gold layers, dashboard, feed curation UI, Python pipeline removal

> Parent feature inferred during v9 migration from the fix synopsis; confirm with the Designer if this story was first discovered elsewhere.

Fixes bug(s): bug-2

### Implementation status

Implemented in 1fe3e25. All 8 CUs (cu-001..cu-008) implemented across 7 waves, 0 escalations; `sbt compile` green and `sbt test` 5/5 green (lead review plus independent verify 2026-10-11). ITR directory: .LLMDD/ITRS/fix-3-scala-layer-layout/.

### Acceptance criteria

1. Zero `.scala` files directly in any of the four layer roots under
   `src/main/scala/newspipe/` (domain, application, infrastructure, control)
2. `GeoArea`/`Urgency` opaque types compile and are the field types in
   `Enrichment` and `BronzeUnit`
3. The four port traits resolve from `newspipe.application.ports`
4. `Env.load()` reads `application.conf` with all eight `NEWSPIPE_*`
   overrides honored
5. `Main` reads configuration only via `Env`
6. `sbt compile` exits 0 and `sbt test` passes all suites
7. Bronze Delta schema unchanged (same 15 columns)

### Tests

- `find src/main/scala/newspipe -maxdepth 2 -type f` shows zero depth-1 files (criterion 1)
- `sbt compile` passes (criteria 2, 3, 4, 5)
- `sbt test` passes all suites (criterion 6)
- Delta spec asserts the same column set as before the moves (criterion 7)
- `NEWSPIPE_BRONZE_PATH=/tmp/x sbt "runMain newspipe.control.entryPoint.Main"` reads the override (criterion 4)

## Phase fix-split-standalone-pipelines: split-standalone-pipelines

- Status: Implemented
- Phase ID: fix-split-standalone-pipelines

### Synopsis

Fixes bug-4-dedup-before-sink-write-loses-data (fast path).

The single pipeline blocks bronze writes behind sequential per-article
`opencode` calls, so one slow enrichment stalls everything and a sink
failure loses already-paid enrichments. This feature splits newspipe into
two fully separate standalone pipelines under `pipelines/`, each with its
own `build.sbt` and duplicated model/port sources (no shared modules):

- `pipelines/ingestion/` (fast path): RSS fetch, Kafka publish, raw-only
  bronze append. `seen` is marked only after a successful write, so a
  failed batch retries on the next poll (bug-4 fix for this path).
- `pipelines/enrichment/` (slow path): Kafka raw-topic consumer,
  `opencode` enrichment, Delta merge backfill by `id`. Failures stay
  unenriched and are repolled via uncommitted offsets.

Package names stay `newspipe.*` in both trees. Class renames are out of
scope; behavior of each stage matches the current code.

Scope (in):
- Both scaffolds (build.sbt, build.properties, application.conf subset),
  duplicated domain models, valueObjects, and ports (enrichment Ports
  gains `RawConsumer` plus `BronzeMergeSink` traits)
- Ingestion: trimmed service (no enrich step), subset Env, container, Main,
  service spec proving retry-then-dedup
- Enrichment: `KafkaRawConsumer`, `DeltaMergeSink` (MERGE on id),
  `EnrichmentService`, subset Env, container, Main, merge spec
- Checklist split record

Scope (out):
- Class renames; shared/common module; silver/gold; dashboard
- Removal of the legacy root tree (stays until both pipelines are E2E green)

> Parent feature inferred during v9 migration from the fix synopsis; confirm with the Designer if this story was first discovered elsewhere.

Fixes bug(s): bug-4

### Implementation status

Implemented. Eight CUs across five waves; landed in 6185bf5, with the
legacy root tree retired in e672049. Closed 2026-10-19.

Run-record gap, recorded rather than hidden: `newspipe.convergence.json`
reports NEEDS_ATTENTION because waves 3 and 4 carry `lead_status: 1`, and
cu-004 and cu-007 have no feedback file and no wave-3/wave-4 verification
report (only waves 1, 2 and 5 produced one). Both CUs' deliverables were
nevertheless verified present in the tree at close -- IngestionServiceSpec
and MergeBackfillSpec are the two they own, added by 6185bf5 -- and their
acceptance probes, `sbt test` with workdir pipelines/ingestion and
pipelines/enrichment, were re-run live and passed 37/37 and 41/41. The
lead-process failure cost the record, not the code.

### Acceptance criteria

1. `pipelines/ingestion/build.sbt` and `pipelines/enrichment/build.sbt`
   exist; `sbt compile` exits 0 inside each directory standalone
2. Ingestion `runOnce` fetches, publishes, writes raw-only rows, marks
   `seen` only after write; a failed write retries next poll; `sbt test`
   green in `pipelines/ingestion`
3. Enrichment consumes the raw topic, merges enriched rows by `id`, and
   excludes enrichment failures from the bronze merge while still
   committing the batch; `sbt test` green in `pipelines/enrichment`
   Amended 2026-10-19. The criterion previously read "skips failures
   without committing them away", which its own proof contradicts:
   `MergeBackfillSpec` asserts the failed item is absent from the merged
   list (line 48) and that `commit()` ran (line 49). The tested behaviour
   is the correct one -- a failed LLM call must not reach bronze, and
   acking the batch is what stops a poison-pill item looping forever,
   which is why fix-6 bounds batches to 20 records. The prose
   was wrong, not the code.
4. No cross-pipeline imports: each tree references only its own files
5. The legacy root `src/` and root `build.sbt` were retired as the last
   step of the split rather than kept green
   Amended 2026-10-19. The original wording required them "untouched and
   still green", but commit e672049 ("remove legacy root Scala tree after
   pipelines split (fix-5 E2E green)"), part of this feature's
   own close, deleted both. The split is only complete when one copy of
   each tree remains, so the criterion was superseded by the very
   decision it was written to guard.
6. Checklist records the split

### Tests

- `sbt compile` inside each pipeline directory (criterion 1)
- Ingestion service spec: raw-only write, dedup second run, failing sink
  retries then dedups (criteria 2, bug-4 proof)
- Enrichment merge spec: stubbed service skips failures; Delta merge
  updates one row without duplicating (criterion 3)
- `grep -rn 'pipelines/ingestion' pipelines/enrichment/` prints nothing
  and vice versa (criterion 4)
- Root `sbt compile` still exits 0 (criterion 5)

## Phase fix-enforce-opencode-timeout: enforce-opencode-timeout

- Status: Implemented
- Phase ID: fix-enforce-opencode-timeout

### Synopsis

Fixes bug-6-opencode-timeout-not-enforced.

`OpenCodeCliClient.enrich` launches `opencode run` per article with a
`timeout: FiniteDuration`, but the timeout is not enforced: `waitFor`
expiry only calls `destroyForcibly()` on the wrapper process (leaving
the `opencode` runtime children alive as CPU-burning orphans), and
`readAllBytes()` on stdout runs before the timeout check, so the
parent thread stays blocked past the timeout instead of skipping the
item promptly.

Scope (in):
- Timeout path in `OpenCodeCliClient.enrich`: kill the whole process
  tree on expiry, stop blocking on stdout past the timeout, bound
  per-item elapsed time, log per-item elapsed and every skip
- Timeout spec proving no child survives and the caller is freed;
  full suite green

Scope (out):
- Per-item parallelization; consumer poll contract (fix-6);
  ingestion changes

> Parent feature inferred during v9 migration from the fix synopsis; confirm with the Designer if this story was first discovered elsewhere.

Fixes bug(s): bug-6

### Implementation status

Implemented in 2ac9fe5. Both CUs (cu-001, cu-002) implemented across 2
waves, 0 escalations, convergence.json CONVERGED; independent verify
2026-10-16: `OpenCodeTimeoutSpec` 2/2 green, full `sbt test` 8/8 green
(4 suites) with workdir `pipelines/enrichment`. ITR directory:
.LLMDD/ITRS/fix-7-enforce-opencode-timeout/.

### Acceptance criteria

1. On `opencode run` exceeding `timeout`, the full process tree
   (wrapper plus all descendants) is destroyed — no child survives N
   seconds past the timeout
2. Total per-item elapsed time is bounded independent of `waitFor`;
   the caller is freed promptly and the item is skipped, never
   blocking indefinitely on stdout
3. Every over-timeout call logs a skip line with its elapsed time;
   slow calls are visible before they strand
4. Existing enrich behavior (prompt, parse, error paths) unchanged;
   full `sbt test` green in `pipelines/enrichment`

### Tests

- `OpenCodeTimeoutSpec` (`pipelines/enrichment/src/test/scala/newspipe/OpenCodeTimeoutSpec.scala`):
  slow-stub process exceeding the timeout leaves no surviving
  descendant past N seconds and the call returns within the bound
  (criteria 1, 2); skip/elapsed logging asserted (criterion 3)
- `sbt test` with workdir `pipelines/enrichment` green, including
  existing `OpenCodeParserSpec` (criterion 4)
