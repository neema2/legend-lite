# The Arrow data path: the implementation plan (DRAFT, 2026-12-06)

> **Of record: P0 as built, alone (section 4, "P0 as built"; section 3, the scorecard as built). P1 to P6 and decision
> 2 are replaced by the serving path** (2026-12-12: the design `docs/designs/2026-12-11-serving-path.md`, which the user
> signed off that day, and its plan of work `docs/records/serving-path-2026-12-11/PLAN.md`; they also replace the
> order of work of issue #171, "Serving answers after #165: stream every format, free the database before the client
> reads, admission control"). What follows of P1 to P6 is history, not instructions. The owner's review of P0's pull request,
> 2026-12-09, of this document: "lands as a draft". The owner ruled that day on decisions 2, 4, 7, 8, 9 and 10 (section
> 5, each in the owner's words), the server's thread pool, the guard changes P0 made and the scorecard lane (section 4,
> P0 as built); on 2026-12-10 decision 9's 30 s wait was dropped, proposed by the contributor and agreed by the owner
> on the pull request, 2026-12-11 (comment `7631557549`: "Decision 9: the 30-second wait stays dropped"; section 5, row
> 9); decisions 1, 3, 5 and 6 are the serving path's to ask now, where it still needs them.
>
> **The direction, the owner's, 2026-12-09 ("One streaming mode"):** "every answer, on every door and in every format
> (JSON, CSV, Arrow; lite's and legend-engine's), is written by its writer to the response as the run produces it. A
> whole answer exists only for a caller that needs one (HTTP/1.0, in-process hosts), and is the same writer writing
> into a buffer, never a second path. JSON is the next step (#171)."
>
> In this file "the owner" is the repository's owner, whom AGENTS.md calls "the user", and "the contributor" is
> who asked for the plan; a choice the contributor made is PROPOSED until the owner rules it. The contributor,
> 2026-12-06: "we recently created a document on doing byte stream end to end in arrow format to minimize copies in
> memory and CPU transforming values. Can we start putting a plan to implement this?"
>
> The design is the Claude Doc **"Legend Lite: Arrow end-to-end data path"**
> (https://claude.ai/artifact/KTYzYKBBUWs4KAaCXBCvo3, 2026-12-06). This file turns it into builds and checks it against
> the repository at `e515db55f5` (main, 2026-12-06): its ratified rulings, its guards and its measurements. Where the
> two differ, section 2 says which rule decides and whether it is the owner's to rule. Every recommendation below not
> marked PROPOSED is PENDING until the owner rules it (section 5).
>
> Who this is for: a fresh session with no memory of this one. Evidence: `docs/GATES.md` (2026-11-01, "The product
> path's payoff measured"), `docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md` (R8, R9, §2, §8 item 4),
> `docs/PLAN_AND_RESULT_MODEL_2026_10_18.md` (Q1-Q6), `docs/GOALS_OF_RECORD_2026_11_07.md` (G1-G11),
> `docs/TENET_CHARTER.md` (A3), `docs/NATIVE_PROTOCOL_DESIGN_2026_11_11.md` (a draft),
> `docs/records/lite-api-v1-2026-11-17.md`.

## 0. The plan on one screen

**Goal.** A query's answer leaves the server as Arrow without a Java object per cell: where a database hands over
Arrow buffers, lite frames them and writes them to the response as they are; JSON and CSV are written from the same
batches. The plan's SQL, the plan, and every answer's values stay what they are today.

**Where the time goes** (`docs/GATES.md`, 2026-11-01; DuckDB, 10M rows x 5 columns, one machine):

| Route (each row includes the rows above it) | Time |
|---|---|
| Raw JDBC read, a getter per cell | 4.6-4.95 s |
| Lite's plan runner, no writer | 5.7-6.0 s |
| Lite's runner + `ArrowWriter` | 7.0-7.1 s |
| DuckDB's own Arrow export, every value read (a scratch probe, not in the repository) | 1.19 s |
| The same export written as IPC, 515 MB | 1.1-1.2 s |

The rows are cumulative: the whole Arrow answer costs 7.0-7.1 s today, not the read plus the writer (the design's
"about 12 s" counts the read twice). All of it is per-cell work: the driver's getters (about 4.9 s), lite's decode into
batches (about 1 s more) and the writer's re-encoding (about 1 s more). The copies are not in those numbers: copying
515 MB once is estimated (not measured) at about 50 ms, and today's path copies it about five times, an estimated
0.25 s beside the measured 7 s. Against the 1.2 s target, though, 0.25 s is about a fifth, which is what spike S4
measures. So the order of work is: remove the per-cell work first (an Arrow-native read), then the buffering
(streaming), then the copies (an off-heap server), each behind a measurement.

**Phases** (each starts when the one before it is DONE; section 4 has the items, and section 3 the scorecard that
every CI run checks them against):

| Phase | What | New dependency | Done when (short) |
|---|---|---|---|
| P0 | The scorecard on every CI run; stream the answer lite already writes; the server on a thread pool | none | scorecard lane green with today's baseline; memory bounded by a batch; same IPC bytes; concurrent requests overlap |
| P1 | Spikes, measure only, in parallel (S1-S6) | none | each a recorded pass or fail; the owner rules what they inform |
| P2 | DuckDB over ADBC through FFM, end to end; an Arrow-backed batch | a pinned native driver (runtime) | DuckDB's lanes over ADBC at JDBC's counts; 10M rows in 1.5 s or less |
| P3 | The writers read Arrow; the Arrow type of every slot ruled | none | JSON and CSV byte-identical on every lane |
| P4 | Snowflake over ADBC | the Snowflake ADBC driver (runtime) | its PCT lanes at JDBC's counts; a rate set from S6 |
| P5 | Databricks, Postgres, then the rest | per database | per database, the same lanes at the same counts |
| P6 | Jetty, only if S4 measured a gap; the conformance suite shared with the Rust port | Jetty 12 (if ruled) | per S4's numbers |

JDBC stays every connection's route until P2 proves a database's lanes over ADBC and the owner rules the switch. Every
gate number is a proposed target, set against lite's own measurements, never a baseline already met.

## 1. Today's path, read in the code

1. `exec/PlanRunner.stream` (`:67`) enters `RunScope`, sends the plan's statement through `Statements.rows`, and
   receives one `List<Object>` of carriers per row (`JdbcStatements`, `JdbcDecode`).
2. `result/Batcher` gathers 1,024 rows (`DEFAULT_CAPACITY`) into a `result/Batch`: one typed Java array per column, a
   `BigDecimal`, a `PureDateLiteral` or a `String` per cell where the type is not a primitive.
3. `result/ArrowWriter` (`:82`) re-encodes every cell into heap `byte[]` buffers and frames them with
   `arrow_ipc/ArrowIpc.recordBatch`, which copies the body into a `ByteArrayOutputStream`.
4. The two Arrow routes hold the whole answer before sending it:
   - lite's own `query/run` with `format: arrow`: `server/LiteV1Planning.java:142` and `:174`
     (`ByteArrayOutputStream`, then `Answer.bytes(..., arrow.toByteArray(), ...)`);
   - legend-engine's `ARROW_IPC`: `edge/PureV1Routes.executeArrow` (`:404`), then `ZstdFrame.of(out.toByteArray())`,
     one more copy into a zstd frame of raw blocks.
5. `server/LegendHttpServer.sendResponse` (`:462`) sends a fixed length from one `byte[]`.
6. `server/LegendHttpServer.start` (`:571`) calls `server.setExecutor(null)`: the JDK server then runs **every
   request's handler on its one dispatcher thread**, so one long answer holds every other request.

The browser and Python read Arrow straight from DuckDB (DuckDB-WASM, duckdb-python) and never pass through this
path. It serves the server's clients: remote DataCube, remote Python, legend-engine clients, and every cloud
database.

## 2. The design, the repository's rules, and what this plan does

Status of the rule: **ratified** rules decide; **pending** and **draft** ones only inform a question to the owner.

| # | The design says | The repository's rule (status) | This plan does |
|---|---|---|---|
| 1 | Anything the conformer cannot handle falls back to the JDBC path | G7, no fallbacks, "This includes RUNTIME fallbacks" (ratified 2026-11-07) | The route is fixed per connection before the run, as connection data. A schema the route cannot carry is refused by name. |
| 2 | Fetch `get_next` on a bounded platform-thread pool, one-slot queue | Q4, "One thread of control ... no queue, no second thread" (ratified 2026-10-18); `RunScope` is thread-local, so a statement act on another thread is refused | Pull and write on the run's own thread. The data route's handlers run on platform threads, never virtual ones, so no native call pins a carrier. |
| 3 | `ColumnarSink`, a new seam between core and the edge | R8 and RESULT_BOUNDARY §2 (ruled 2026-10-26): "an Arrow-backed batch implements the same accessor and no writer changes"; AGENTS.md: `ResultSink` is the product's one streaming protocol. The same ruling (§8 item 4): "never in the compiler or the native image, never the default" | **Pending, decision 1.** Recommended: no second sink. `Batch` exposes its representation through an accessor in `//core:result`; the Arrow-backed implementation lives exec-side, so none of it is compiled into the WebAssembly planner or `//native:compiler` (spike S2). The Arrow route becomes a connection's route once its lanes pass, which lifts "never the default" and only that clause. |
| 4 | The data edge moves to Jetty 12 | R9, zero third-party dependencies in the compiler, the WebAssembly planner and the native image (ratified); "Arrow and compression land only with a measured gap" (PLAN_AND_RESULT §8, ratified) | **Decision 2, accepted by the owner 2026-12-09:** P0 streams on the JDK server, and Jetty waits for spike S4. The copies Jetty removes are an estimated 0.25 s beside today's 7 s, unmeasured. |
| 4a | "On DuckDB, the read and the writer together cost about 12 s" | `docs/GATES.md` 2026-11-01, items 1 and 10: the rows are cumulative; the runner plus the writer is 7.0-7.1 s, read included | Section 0 uses 7.0-7.1 s. |
| 5 | `//adbc`: FFM downcalls in Java | `REFLECTION_BANNED` (ArchitectureTest `:2098`): no class outside the edge depends on `java.lang.invoke..`, "no pardons". `Linker.downcallHandle` returns a `MethodHandle`. | **Pending, decision 3.** Recommended: the binding is a driver module outside the judged jars, as the warehouse is, with guards of its own; core's exec reaches it through plain methods. Spike S3 proves the shape. |
| 6 | Conformer casts per column: us to ns, decimal32/64 to decimal128, Utf8View to Utf8, decimal128(38,0) to int64 with an overflow check | Tenet 2 of the six, Java decides nothing about a value; `WriterCarriageGuardTest`; the native protocol draft, "a host may only relabel ... or refuse by name, never convert a value" (draft) | The conformer checks the schema and relabels metadata. Driver options and the target's session statements pin the layout. Any other difference is refused by name, and each exception is a registered row. |
| 7 | Canonical timestamp unit open: ns or us | D55, timestamp[ns, UTC] (made); S125, pending; S181 and S306, "we should not cut timestamps in lite" (ruled 2026-12-05) | **Pending, decision 5.** Recommended: the unit is the slot's. A microsecond column is timestamp[us, UTC] and a nanosecond column timestamp[ns, UTC]: no digit is cut, nothing is converted, and 9999-12-31 holds on microsecond databases. |
| 8 | Push casts into the final projection | RESULTS_AND_RENDERERS D1, "The output format is never chosen at plan time" (ratified 2026-10-26); the product's SQL size pins only go down | One SQL for every format. A cast is added only where a database's Arrow type differs from the slot's and no driver option fixes it; each is named, and the size pins hold. |
| 9 | One driver-options file read by both ports | Charter A3, exec writes no SQL of its own (ratified 2026-11-12); AGENTS.md, connection data is data the dialect reads | Driver options are connection data in the plan's `Connection`; DuckDB's `arrow_*` settings are the target's session statements. The Rust port reads the same plan. |
| 10 | Phase 0 gate: "Bytes identical to today's output" | Today's zstd frame carries an 8-byte content size. Upstream's frame has none and one compressed block (`e8-arrow-*.arrows.zst`, read 2026-12-06) | The IPC stream inside is byte-identical. The streamed frame drops the content size, as upstream's does; its blocks stay raw. |
| 11 | Reword `ArrowClosureTest` | It reads five roots only: `//core:plan_side`, `//wasm:tab`, `//wasm:edge_tab`, `//native:entry`, `//warehouse:server_lib` | No rewording while native drivers stay out of those closures. A new guard pins the driver artifacts. |
| 12 | (not in the design) | `LegendHttpServer` runs every request on one thread | P0 gives the server a bounded platform-thread pool, after reading the handlers' shared state for thread safety. |
| 13 | Gate numbers from DuckDB's export and Snowflake ADBC via JNI | G9, every goal has a mechanical guard; neither probe is in the repository | P0's first item is the scorecard (section 3): a checked-in harness and CI lane that reproduce every gate number. |

## 3. The scorecard: every CI run measures the design

> The contributor, 2026-12-06: "as part of the plan we should include a mechanism to stress test and measuring the design, so
> that on each CI, we can undertand if we diverging from the outcomes we setting here".

One harness, one targets file, one CI lane. It is built first (P0 item 1) with today's numbers as its first rows, so
CI shows where the product stands before any phase lands. Each phase then adds its rows, and once a row meets its
target it is pinned, so every later CI run catches a divergence from it.

**As built (P0, 2026-12-07; split 2026-12-10 by the owner's ruling of 2026-12-09 below).** Lite's own `query/run` in
Arrow over a generated DuckDB relation of 1,000,000 rows (the seam benchmark's five columns). Wall-clock time on a
shared runner moves by tens of percent from run to run, so a gated number is an exact count, a ratio taken within one
request, or a ratio against a reference in the same job. Two cards, by how their rows repeat (the owner's review of P0's
pull request, 2026-12-09: "Gate PRs on the measures that repeat; move the timing measures to the nightly", because
"first byte measured up to 11% against its 12% gate on Linux, so as a PR gate it would turn unrelated PRs red"):
- **Every PR** (lane `//gates:perf`): `//core:arrow_scorecard_test` (`ArrowScorecardTest.java`: heap per row, heap per
  answer byte, the same answer, and the planted copy that bites) and `//core:arrow_scorecard_heap_test`
  (`ArrowScorecardHeapTest.java`: 10M rows in a 256 MB heap). `arrow.same_answer` and the planted copy stay on the
  PR's card, which the owner's ruling names neither way: both are exact, so they repeat (proposed by the contributor,
  2026-12-10; merged as built, the owner on P0's pull request, 2026-12-11: "The four proposals and the `run-heavy`
  behaviour merge as built"). The PR's card no longer runs alone (no `exclusive`): its rows count the allocation of
  the test's own thread, and it measured 1,398 and 2,573, its pins, with other tests running beside it on macOS
  (proposed by the contributor, 2026-12-10; merged as built, the same word).
- **The nightly** (Linux x86's extra lanes, `//gates:nightly_reports`; in `//gates:heavy`):
  `//core:arrow_scorecard_timing_test` (`ArrowScorecardTimingTest.java`: first byte, run-ahead, speed, concurrency),
  each pinned row gated on Linux x86_64 alone and printed elsewhere (`ArrowScorecardTest.TIMED`); speed has no pin
  since 2026-12-12 and is printed, gated nowhere (the table's row). No per-push PR shard runs
  it; a PR labelled `run-heavy` runs the nightly's extra lanes, and this card with them (so a PR that takes
  `run-heavy` meets the first-byte row's narrow margin: put to the owner, 2026-12-10; merged as built, the same word
  of 2026-12-11). `exclusive`: no other test runs
  beside it, as its rows were pinned from runs where the perf lane had a job of its own. It runs first what ran before
  its rows while the card was one, in JUnit's default order: the planted copies' five in-process runs, the allocation
  rows' five and the same answer's one, and one request over HTTP. So its rows are measured after the same warm-up as
  when they were pinned.

Both cards read the one `ArrowScorecardTest.PINS`; no pin, tolerance or slack moved in the split.

**Where they run since main's CI clean sheet (merged 2026-12-08, main f671c5f211).** A PR runs the lanes' tests packed
into shards (`tools/ci/shards.json`), Linux only, and reuses a test's cached result while its inputs are unchanged; the
nightly runs every lane afresh on Linux, macOS, Windows and Linux arm64 (each its own map since #168,
`tools/ci/shards-{macos,windows,linux-arm}.json`), and Linux x86's extra lanes (`tools/ci/shards-linux-nightly.json`).
The perf lane's two tests and the timing test were placed in those maps by hand (the owner's ruling of 2026-12-09
accepts it); the next `tools/ci/repack.sh` places them by measured time.

| Row | Metric | How it is measured | Gate | Baseline (main) | After P0 |
|---|---|---|---|---|---|
| `arrow.alloc_bytes_per_row` | heap bytes allocated per row | the route called on the test's own thread (Q4 keeps the whole run there), `getCurrentThreadAllocatedBytes`; no product hook | pin + 10% | 1,564 | 1,398 |
| `arrow.alloc_x100_per_answer_byte` | the same per byte of the answer, x100 (the copies) | the same counter | pin + 10% | 2,877 | 2,573 |
| `arrow.first_byte_x100` | time to the answer's first byte as a share of its last, x100, one HTTP request | within one request | nightly, Linux x86_64: pin + 15% or 2 | 98 | 2 (pinned at the target, 10: platform-bound) |
| `arrow.run_ahead_x100` | back pressure: the share of the request's allocation the server has made while a client that read 1 MB waits, x100 | allocation counters, not the heap (a heap reading was 52 MB in four runs of eight and 0 in the others: the JDK's direct-buffer copy and the JIT) | nightly, Linux x86_64: pin + 10% or 2 | 100 | 4 (pinned at the target, 25: Linux's socket buffers autotune larger than macOS's) |
| `arrow.speed_x100` | one HTTP request's time over the raw JDBC read of the same rows, x100 | same job, median of 5 | none since 2026-12-12: measured by the nightly and reported (until then nightly, Linux x86_64: pin + 15%) | 126-132 | 128-131 on macOS; 169-191 on Linux x86_64 CI, pinned 191 until 2026-12-12 |
| `arrow.concurrent_x100` | four requests at once over four single ones, x100 | same job | none since 2026-12-12: measured by the nightly and reported (until then nightly, Linux x86_64: pin + 15%); that requests overlap at all is `ServerOverlapTest`'s, without a clock, on every PR | 99-102 | 26 on macOS; 44-50 on Linux x86_64 CI, pinned 50 until 2026-12-12 |
| `arrow.same_answer` | the HTTP answer byte for byte the in-process run's | same job | must be 1 | 1 | 1 |
| `arrow.capped_heap_passes` | 10,000,000 rows (about 552 MB of answer, twice the heap) asked of the server over a socket, in a 256 MB heap | its own target | the pin, either way | no (out of memory; measured at 4,000,000 rows through the route) | yes |

The speed row's reference is the raw JDBC read of the same rows in the same JVM (a getter per cell), not DuckDB's own
Arrow export as first written here: the export needs a Java Arrow library or a Python step in the same job. From P2
the reference becomes lite's own ADBC pull with no writer, which is DuckDB's export.

**The card bites** (`theCardBitesAPlantedCopy`): eight extra copies of the answer, planted in the sink, move the
allocation row past its limit in every run (five cleared it by 9.5%, too thin for another platform's JIT). One copy
does not: per-cell work dominates the row today (one copy is about 100 of its 2,573), so the plant drops to one when
P2 removes the per-cell work. Beside the card, two deterministic tests hold the outcomes no ratio can: the server
answers two requests at once (`StreamedResponseTest.twoRequestsMeet`), and legend-engine's Arrow answer is written in
many writes as the run makes it (`PureV1ApiTest.e8_executeArrow_isWrittenAsTheRunMakesIt`).

**Where it runs.**
- Every pull request: the `perf` lane (`.github/workflows/gates-run.yml`, gate.yml's list, and the pre-push round's
  lanes) in its shards; every night on every platform. About 15 seconds a target on a laptop.
- Every night, Linux x86_64 alone: the timing card, in the night's extra lanes. Its pins were taken on GitHub's
  standard Linux x86 runner; a night run on a larger runner (`NIGHT_RUNNER_LINUX`) measures on another machine.
- Cloud databases (Snowflake, Databricks): CI holds no credentials ("a CI workflow for them is not built",
  `gates/BUILD.bazel`), so their rows run in the database lanes at each phase's milestone.

**What CI shows.** Each card printed in its test's log and kept in the test's outputs: `arrow-scorecard.md` and `.json`
for every PR's card, `arrow-scorecard-timing.md` and `.json` for the nightly's. A row worse than its limit fails the
lane and names the outcome it diverges from; a row more than 15% better than its pin prints the pin to move. Not built:
the card in the CI job's summary.

**The pins** are a constant of the test (`ArrowScorecardTest.PINS`, both cards'), watched by
`tools/guards/shrink_only.py` with the card's other loosening knobs (`TOLERANCE_PERCENT`, `SLACK`, `TIMED`: a row added
there leaves every PR's card; the heap test's `PASSES`): a raised pin needs a dated line. A pin new at the head is not
checked, and CI runs the merge-base's copy of the script, so the watch bites from the change after this one lands.

**Black box first, in part.** The timed rows are measured at the HTTP boundary, so they answer for any server or exec
behind it, the Rust port's included. The allocation rows are not: they call the route with a response that passes
each write on, so they never see the server's own copies (its 64 KiB hold, the JDK's 4 KiB chunks). Spike S4 (the JDK
server against Jetty) needs an allocation row taken over HTTP, which the harness does not have yet.

## 4. The phases

Each phase lands as its own pull request, with an independent audit of its diff, the full round, and the database
lanes it can touch (AGENTS.md, the fast setup). A phase is DONE only when every line of its DONE WHEN holds,
including its scorecard rows (section 3) at their targets and pinned.

### P0. Stream the answer lite already writes (JDBC, no new dependency)

1. **The scorecard, checked in** (section 3). It grows from `//core:seam_benchmark`
   (`core/src/test/java/com/legend/exec/SeamBenchmark.java`): an HTTP round trip over loopback, the stress dataset,
   the allocation counter, the heap cap, the slow reader and the concurrent clients; the targets file; the `perf`
   lane; today's numbers as its first rows.
2. **The server's threads.** Replace `setExecutor(null)` with a bounded pool of platform threads. Before that, read
   every handler's shared state (`LiteV1Api.Models`, `QueryLog`, `PureLspServer`, the mounts) for thread safety and
   list what it found.
3. **How a streamed body crosses the route seam.** Today every route returns `LiteV1Api.Answer`, a record holding one
   `byte[]`, and legend-engine's routes sit behind the edge's `LegendHttpServer$Routes` hook. A body that writes
   itself (a callback on `Answer`) is a function-typed field, which the one-seam rule counts as a hook. The streamed
   answer is therefore data the server's one call site runs (what to run and in which format), never a callback. This
   item is designed and audited first, with `OneSeamLedgerTest` and `HookRulingTest` green and unchanged.
4. **Stream lite's `query/run` in Arrow.** `LiteV1Planning.queryRun` writes each batch to the response as it arrives
   (chunked). The 200 and its headers (`Legend-Execution-Id`) go when the first batch, or the end, is ready, so a
   planning or statement error before it keeps its typed status.
5. **Stream legend-engine's `ARROW_IPC`.** `PureV1Routes.executeArrow` writes one zstd frame whose header carries no
   content size, then one raw block per batch (128 KiB at most a block), then the last block: the streamed frame
   D57 (18) named. The header change is a change of legend-engine's door's output bytes (decision 7, accepted by the
   owner 2026-12-09: "A streamed frame can't know its size up front, and legend-engine's own frames carry none").
   `HostAnswers.arrowAnswer` is left as it is: it answers base64 through a C entry and a WebAssembly export, with no
   response to stream.
6. **A failure after the 200** (decision 4, accepted by the owner 2026-12-09): the response is aborted without its
   terminal chunk, so no reader takes a partial stream for a whole one. The owner: "An explicit end-of-answer status on
   lite's own API comes later (#171). legend-engine's door keeps the cut, to match its format."
7. **Optional, each the owner's go** (GATES 2026-11-01, item 6, "named, not built"): `ArrowWriter`'s buffers reused
   across batches; batches without boxing; a numeric timestamp carrier. Each lowers the 7.0 s that every JDBC
   database keeps.

DONE WHEN: 10M rows are served as Arrow with the heap capped at 256 MB; the IPC stream equals today's for every Arrow
test (`//core:arrow_writer_test`, the E8 fixtures, `LiteV1PlanningTest.queryRunInArrow`,
`//engine-client:lite_api_server_test`); a planted failure mid-stream leaves no terminal chunk; two concurrent
requests overlap in time; the `perf` lane runs on every pull request with today's baseline pinned, and a planted
regression (a deliberate extra copy per batch) turns it red.

**P0 as built (2026-12-07, branch `claude/byte-stream-arrow-plan-643271`, commits 33a8180c2f and 40f17ff24f, a029bd9b6c
and 72263a1552 before the rebase onto main of 2026-12-11; the numbers in
`docs/gates/log/2026-12-07-the-arrow-data-path-s-p0-the-scorecard-on-every-ci-run.md`).** Items 1-6 built; item 7 (the
optional writer work) not started.
- Done against its line: 10,000,000 rows (553,656,128 bytes of answer) served through the server over a socket in a 256
  MB heap (`ArrowScorecardHeapTest`, since the audit's SHOULD-FIX 4 below), where main runs out of memory with 4,000,000
  rows before its first byte; the IPC stream byte-identical (the card's `arrow.same_answer`, the Arrow tests named
  above); a failure after the first bytes leaves no terminal chunk (`StreamedResponseTest`); four requests at once take
  26% of four in a row; the planted copies turn the allocation row red.
- Done 2026-12-07: the two timed rows (`speed`, `concurrent`) pinned at the worst of four Linux x86_64 runs of the
  `perf` lane on the fork's CI ("Worst of four", proposed by the contributor; the owner accepted the scorecard lane on
  2026-12-09, not its pins' values by name, and on 2026-12-11, on P0's pull request: "The four proposals and the
  `run-heavy` behaviour merge as built"; the rows were unpinned, so nothing loosens): 191 and 50, gated at 219 and 57.
  The first-byte row measured 9-11 there against its gate of 12: a platform-bound row with little room on that runner.
- Split 2026-12-10, by the owner's ruling of 2026-12-09 on the scorecard lane ("accepted, with the change in item 2"):
  every PR gates on the rows that repeat; first byte, run-ahead, speed and concurrency moved, their pins unchanged, to
  `//core:arrow_scorecard_timing_test`, which the nightly runs, gated on Linux x86_64 (section 3).
- Speed unpinned 2026-12-12 (must-fix 1 of the owner's side's audit of P0's pull request, 2026-12-11): 32 runs of the
  timing card on Linux x86_64, in a 4-core container, measured 160 to 230 against its limit of 219, three of them over,
  so the row is measured and reported with no gate until the nightly's own runs, about two weeks of them, give it a pin
  (`ArrowScorecardTest.PINS`; `docs/gates/log/2026-12-12-the-arrow-scorecard-s-speed-row-reported-not-gated.md`). The
  other three timing rows held in all 32 and stay gated. On the runner that judges (GitHub's), speed read 165 to 193 in
  nine runs (the fork's four and this repository's first five), and the row nearest its limit there is concurrency: 50
  to 56 against 57 in this repository's five, 44 to 50 in the fork's four (the log entry has the runs).
- Concurrency unpinned 2026-12-12 (the serving path's D19, `docs/records/serving-path-2026-12-11/PLAN.md`): the
  serving path's baseline read the ratio beside its floor, the raw JDBC read of the same rows four at once with no
  server, and the floor reads what the product reads (29 to 32 against 32 to 33 in a 4-core container; 52 and 58
  against 50 and 53 on GitHub's runner, 4 processors on 2 cores). So the row reads the machine's cores, and its limit
  of 57 sat on the runner's floor. The user, shown the baseline's table of targets, whose row for it reads "none; stop
  gating it": "Agree with table". The row is measured and reported with no gate (`ArrowScorecardTest.PINS`;
  `docs/gates/log/2026-12-12-the-arrow-scorecard-s-concurrency-row-reported-not-gated.md`); what it guarded, a server
  that answers one request at a time, is `ServerOverlapTest`'s, without a clock, on every PR: the server's dispatch,
  through a route of the test's own. A query path run one at a time behind a lock of its own shows only in the row's
  reported number, until the serving path's step 8 measures four at once beside a floor. First byte and run-ahead
  stay gated.
- Differences from the items above: the streamed answer is data the route writes to a response the server owns
  (`LiteV1Api.Response`), not a callback; a response the edge made would be a hook, so the response that holds whole
  answers is the product's (`LiteV1Api.Buffered`, pinned as edge-only with its reason). `LiteV1Api.route` takes the
  response (its four-argument form and `Answer.bytes` deleted). `HostAnswers.arrowAnswer` uses the same frame shape
  through `ZstdFrame.of`. The scorecard has no switches (a harness property is a switch by another road).
- The independent audit of P0 (2026-12-07), its findings and what became of them:
  - MUST-FIX 1, fixed: an HTTP/1.0 client has no chunked body, so a streamed answer cut short would read as whole (a
    proxy speaking HTTP/1.0 upstream, nginx's default, would pass the part on as the whole). The server holds an
    HTTP/1.0 client's answer whole (`LegendHttpServer.Streamed.of`), as before P0.
  - SHOULD-FIX 2, fixed: the two platform-bound rows pinned at the plan's targets; the bite widened to eight copies.
  - SHOULD-FIX 3, decision 8, accepted by the owner 2026-12-09, "as long as its implementations differ only by
    transport. One chosen per door would be a hook.": `LiteV1Api.Response` (the server's and the held answer's
    implementations) is the host's transport, not a hook; `ZstdFrame#writer` a product API the edge reads, beside
    `ZstdFrame#of`.
  - SHOULD-FIX 4, fixed: the overlap and the edge's streaming each held by a test; the heap test through the server at
    10,000,000 rows.
  - SHOULD-FIX 5, decision 9, accepted by the owner 2026-12-09 "as a stopgap. It goes once each read has its own
    connection and lite's API has a 'busy, retry later' status (#171).": a kept database's and the system catalog's
    waits refused by name after 30 s. Dropped 2026-12-10, proposed by the contributor and agreed by the owner on the
    pull request, 2026-12-11 (comment `7631557549`; section 5, row 9): a request waits for a kept database as before
    P0, and the write deadline (decision 10) frees a stalled client's. SHOULD-FIX 6, open (below, item 4).
  - SHOULD-FIX 7, fixed: the card's tolerances, slack, timed rows and the heap pin watched.
  - NITs: a route that answers `written()` with no body opened, or opens one and answers a body of its own, is refused
    by name. Not done: a cut answer is logged only by the JDK server, at TRACE (stderr's prints are frozen until the
    trace switchboard exists, ObservabilityGuardrailTest); a client's disconnect mid-stream is still
    classified `internal` with its stack trace printed; two LSP `didChange`s on two connections may apply out of
    order (no version check); an `Error` escaping a handler leaves its client waiting (worse before: it killed the one
    thread).
- Pins that moved looser in P0, each with its dated line: one `EdgeOnlyMembersTest.READ_API` entry
  (`ZstdFrame#writer`, decision 8); six `CodeShapeGuardrailTest` mutable-field entries (the streamed answer's state);
  one `JavaEvalLedgerTest` funnel register entry (`server/WriteStall.java`, decision 10). Not loosened since the merge
  with main f671c5f211 (2026-12-08): `FixtureWriteCensusTest`'s ceiling stays 951 (main's deletion of TsLineSpikeTest's
  one write made room for the scorecard's one generated relation; the branch's 951 -> 952 is undone); the
  parser-equivalence floor `own_corpus.matched` rose 3463 -> 3474 on the branch and is 3473 merged with main's 3462 (a
  floor rising, so it tightens: the new tests' Pure models; since main's per-file ratchets, merged 2026-12-10, the
  scorecard's file has a floor of its own, 5). The owner accepted the guard changes on 2026-12-09: "These are the six
  `CodeShapeGuardrailTest` entries, the `EdgeOnlyMembersTest` entry, the `JavaEvalLedgerTest` register entry for
  `WriteStall.java`, and the perf tests placed by hand in the shard map."
- Open items found while building it, for the owner:
  1. A request on a kept (in-memory) database holds its session's lock while its answer streams, so a slow or stalled
     client holds that database for every other request. Before P0 the lock was released before the answer was sent.
     Databases opened per request (a file, a server) take no such lock.
  2. A request that finds a kept database held waits for it, as before P0. Decision 9's 30 s wait, which refused it by
     name as `internal` (built 2026-12-07; accepted by the owner 2026-12-09 as a stopgap), was dropped on 2026-12-10,
     proposed by the contributor and agreed by the owner on the pull request, 2026-12-11 (comment `7631557549`:
     "Decision 9: the 30-second wait stays dropped"). The proposal's case: the write deadline (item 3) alone frees a stalled client's database, about 22 s after
     it stopped at the default. The wait also refused requests queued behind work that was slow but moving: "a
     legitimately slow query or data load on a held database" (the owner's review, 2026-12-07, item 2), and, the
     contributor adds, the system catalog's first build and a long download that still reads. What it bounded returns: a
     client that reads slowly holds a kept database for its whole download, every request queued behind it holds a pool
     thread as long, and once those fill the pool (at least 8 threads, its queue unbounded) every route waits, `/health`
     included (the owner's review, 2026-12-07, item 1), now for as long as that download, where the wait ended it at 30
     s. A connection per read does not lift it: "a connection per read for in-memory databases isn't planned for now"
     (the owner, 2026-12-11, the same comment); the serving path bounds it another way (a deadline and a cancel for
     every run, control routes outside the limit, "busy": `docs/designs/2026-12-11-serving-path.md`). The handle
     store's wait for a database being opened (`HandleStore`) is
     unbounded, as before; an opening is bounded by its connection's own timeouts.
  3. The JDK server has no response timeout by default (`sun.net.httpserver.ServerConfig`, `DEFAULT_MAX_RSP_TIME = -1`,
     "forever"; the property `sun.net.httpserver.maxRspTime` caps a whole response, a long download's too), so a client
     that stops reading held its thread, and with item 1 its database. Bounded since decision 10 (found by the owner's
     review of the pull request; accepted by the owner 2026-12-09: "Every design needs a write deadline; only its
     mechanism may change."): a streamed answer's write that makes no progress for `--write-stall SECONDS` (20 by
     default; more than 0 and less than 30, refused by name otherwise since 2026-12-10, the owner's review's item 3: it
     bounds how long one stalled client holds its database; the number stays item 3's, its reason, decision 9's wait,
     gone: the contributor's choice, 2026-12-10; merged as built, the owner on P0's pull request, 2026-12-11: "The
     four proposals and the `run-heavy` behaviour merge as built") is cut (`server.WriteStall`: the writing
     thread interrupted inside that write, which closes the connection; the run unwinds and lets its database go, about
     22 s after its client stopped at the default; no terminal chunk). Writes are timed in 64 KiB pieces, so a client
     that reads at least one piece per limit (about 3 KB/s at 20 s) is not cut. A spike on JDK 25's server measured it
     first: the blocked write ended 8 ms after the interrupt, and the pool thread served the next request
     (`WriteStallTest` holds both; `LiteV1PlanningTest.aFailedStreamLetsItsKeptDatabaseGo` holds a real kept database
     let go when its answer's write fails). Not covered: a client that reads slowly, but reads, holds a kept database
     for its whole download; a whole answer sent in one piece (written after its run let its database go: a thread held,
     no database), a request body read from its client, and enough clients stalled at once to hold the pool's threads,
     each for up to the limit. `stop()` now waits for its handlers, 10 s at most (the review's minor finding). The owner
     on the thread pool, 2026-12-09: "accepted. A bounded queue that answers 'busy, retry later', per-database limits
     and a separate pool for control routes are wanted, together, in the follow-up (#171), not in this PR."
  4. The answers still held whole (every JSON answer, `query/run`'s and pure/v1's) now run up to the pool's size at
     once, where the one thread held one at a time: peak memory is a held answer times the pool. Until JSON streams, a
     bound on concurrent held answers would cap it. JSON streams next, by the owner's direction "One streaming mode"
     (the note at the top): "JSON is the next step (#171); it isn't asked of this PR."

### P1. Spikes (measure only; run in parallel; nothing lands)

| Spike | Question | Pass |
|---|---|---|
| S1 | Does the pinned DuckDB library (`duckdb_jdbc` 1.5.6.0's native entry) export an ADBC driver entry, and does a 12-function FFM binding stream `ArrowArrayStream` batches with correct release? | The entry is found; 10M x 5 to IPC bytes in 1.5 s or less; pyarrow reads values equal to the JDBC route; no leak under Native Memory Tracking |
| S2 | Can `Batch` expose its representation through an accessor in `//core:result` (buffers as `ByteBuffer`, no FFM type) whose Arrow-backed implementation lives exec-side? `//core:result` compiles into `//wasm:planner` (TeaVM) and `//native:compiler`, and the 2026-10-26 ruling keeps an Arrow-backed batch out of both | Both build, with no Arrow-backed class reachable in either; the exec-side implementation passes `//core:arrow_writer_test` |
| S3 | Where do FFM downcalls live under `REFLECTION_BANNED`? Build `//adbc` outside the judged jars; exec's glue in `com.legend.exec` (`core/src/main/adbc`, MongoDB's shape) calls it through plain methods | `//core:guardrails` and `//compatibility/test-runner:guardrails` green, every guard edit listed with its reason |
| S4 | What does Jetty save? Serve 515 MB from off-heap memory through (a) the JDK server, chunked, with heap copies, and (b) a Jetty 12 core `Handler`; 1 and 8 clients on loopback. Also Jetty's jar route: `http_jar` for jetty-server, -http, -io, -util and slf4j-api under `CompileOnlyTest` and `ClasspathTest` | CPU seconds and wall time for both; a recommendation with the numbers |
| S5 | Can one DuckDB database (a held or named in-memory one) be reached through JDBC and through FFM at once? | Yes, or a held database's route is all-JDBC or all-ADBC, written down |
| S6 | Does the Snowflake ADBC driver (Go) run inside the JVM through FFM? Signal handling, rows per second at 10M rows, process resident memory | Loads and runs; rows/s measured against 2.0M (JDBC, 8 threads) and 1.84M (ADBC via JNI) |

DONE WHEN: every spike's result is a `docs/GATES.md` entry with its numbers, and the owner has ruled decisions 1 and 3
(decision 2 is ruled before P0; S4's numbers decide whether P6 builds Jetty at all).

### P2. DuckDB over ADBC, end to end

1. **The binding** (where decision 3 puts it): the ADBC C API's database, connection and statement functions,
   `ArrowArrayStream.get_schema` and `get_next`, each array's `release`. The driver is loaded from a pinned
   artifact whose hash a guard checks.
2. **The connector and its statements**, in `com.legend.exec`, MongoDB's shape (`core/src/main/mongodb`): an
   `AdbcStatements` implementing every `Statements` method DuckDB's lanes use, among them `rows`, `query`, `update`,
   `execute`, `inTransaction`, `columns`, `describe`, `reportedRows`, `inSnapshot` and `readsFile`. A method it cannot
   do is refused by name, and then the route is not offered for that database.
3. **Parameters** bound as one row of an `ArrowArray`, typed by their declared Pure types (decision D1 of the goals).
4. **The Arrow-backed batch** (as decision 1 rules): `ArrowWriter` frames such a batch's buffers as they are.
   `//arrow_ipc` gains a record-batch header written from buffer lengths alone, so the body is never copied.
5. **The route** is the connection's: a field of its connection data, read where the session is opened. JDBC stays
   the default.
6. **Guards** (G9: a new module unseen by the old guards is not thereby compliant):
   - FFM (`java.lang.foreign`) only in the named module(s);
   - one ADBC send point, taking `PlannedSql`, each act inside `RunScope.statement`;
   - a recording witness that the statements sent over ADBC are the plan's texts in the plan's order (the twin of
     `SentStatementsAreThePlansTest`);
   - the new sources among `JdbcSurfaceCensusTest`'s roots, or a census of their own;
   - the native driver artifacts pinned by hash, with a closure test.

DONE WHEN: `//pct:pct_duckdb`, PCT channel B on DuckDB and `//spec:corpus_duckdb` run over ADBC at the same counts
as over JDBC; the scorecard's nightly run serves 10M x 5 in 1.5 s or less; the pyarrow oracle (`arrow_matches_rows.py`) reads equal
values; every guard edit is a dated row (section 6).

### P3. The writers read Arrow

1. **Each slot's Arrow type ruled** (decision 5, register S125): the schema the conformer checks against.
2. **The conformer**: one schema check per query; relabel (`legend.*` field metadata); refuse by name. Layout pinned
   by driver options and session statements, for example DuckDB's `arrow_output_version`,
   `arrow_lossless_conversion` and `produce_arrow_string_view=false`.
3. **JSON and CSV** read batches through typed accessors (`getLong`, `isNull`, a text view), no boxing; their output
   byte-identical to today's.

DONE WHEN: `JsonRowsWriter` and `CsvWriter` outputs are byte-identical on every lane; `WriterCarriageGuardTest`'s
rows are unchanged or each moved with a dated row; each query's count of columns the conformer touched is reported
(target 0).

### P4. Snowflake over ADBC

1. `adbc.snowflake.sql.client_option.use_high_precision=true` as connection data (with it off, a scaled number
   arrives as float64, which is lossy).
2. The timestamp unit per slot; the Arrow type of an Integer column held as `NUMBER(38,0)` (decision 6).
3. A concurrency test: twice the core count of slow queries at once, no stall.

DONE WHEN: `//pct:pct_snowflake` and channel B on Snowflake at JDBC's counts; a rate at 10M rows set from S6 (for
reference: lite's JDBC route today 0.81M rows/s, ADBC through JNI 1.84M; the 2.0M of JDBC on 8 threads is a route Q4
rules out); no float64 column for a decimal slot.

### P5. Databricks, Postgres, then the rest

- **Databricks**: the Statement Execution API's `ARROW_STREAM` with `EXTERNAL_LINKS`, its chunks spliced into one
  stream (an IPC header reader in `//arrow_ipc`, refusing differing schemas by name), or the Databricks ADBC driver
  once mature. Presigned URLs never leave lite.
- **Postgres** over ADBC: the driver takes `$1` placeholders, so the dialect writes them from connection data.
- **SingleStore**: not started until its ADBC driver is released.

### P6. Jetty, and the conformance suite shared with the Rust port

- **Jetty 12** only if S4 measured a gap the owner accepts, in its own module, behind `ResultSink`.
- **The conformance suite**: golden Arrow files per query and database; schema bytes compared exactly, then the
  concatenated column values (batch boundaries differ); the same SQL corpus diff in the same CI job.

## 5. Decisions for the owner (asked one at a time, at the phase that needs each; "PROPOSED" is the contributor's choice)

The owner ruled decisions 2, 4, 7, 8, 9 and 10 on 2026-12-09, in the review of P0's pull request; each row gives the
owner's words. On 2026-12-10 decision 9's 30 s wait was dropped, proposed by the contributor and agreed by the owner on
the pull request, 2026-12-11 (comment `7631557549`; row 9). Decisions 1, 3, 5 and 6 are open: the serving path's to
ask now, where it still needs them (`docs/records/serving-path-2026-12-11/PLAN.md`, section 9). Decision 2 is replaced
by the serving path (row 2).


| # | Decision | Recommendation | Needed before |
|---|---|---|---|
| 1 | How Arrow buffers reach the writers, and whether an Arrow route may become a connection's default (the 2026-10-26 ruling said "never in the compiler or the native image, never the default") | An accessor on `Batch`, its Arrow-backed implementation exec-side, no second sink; a database switches to its Arrow route once its lanes pass at JDBC's counts (lifts "never the default" only) | P2 |
| 2 | Jetty now, or after spike S4's measurement | **ACCEPTED by the owner 2026-12-09:** "Decision 2 (the JDK server now; Jetty only if spike S4 measures a gap): accepted." (Proposed by the contributor 2026-12-07, "JDK server now, Jetty after S4".) P0 streams on the JDK server; Jetty lands in P6 only if S4 measures a gap worth a new jar. **REPLACED 2026-12-12 by the serving path** (`docs/designs/2026-12-11-serving-path.md`, step 2, the design the user signed off that day): Jetty is the one transport, for what it protects, not for a gap S4 would measure | P0 |
| 3 | Where FFM downcalls live, given `REFLECTION_BANNED` ("no pardons") | A driver module outside the judged jars, with guards of its own (S3) | P2 |
| 4 | A failure after the 200 | **ACCEPTED by the owner 2026-12-09:** "Decision 4 (an answer that fails after its first 64 KiB is cut, with no terminal chunk): accepted. An explicit end-of-answer status on lite's own API comes later (#171). legend-engine's door keeps the cut, to match its format." (Proposed by the contributor 2026-12-07, "Abort now, trailer later".) Abort without the terminal chunk now; the native protocol draft's JSON trailer after the end marker was the contributor's later step, now the end-of-answer status of #171 | end of P0 |
| 5 | The timestamp unit | The slot's unit, us or ns (register S125 settled with it) | P3 |
| 6 | The Arrow type of a Snowflake Integer column (`NUMBER(38,0)`) | Measured in S6, then put with the two answers | P4 |
| 7 | legend-engine's `ARROW_IPC` frame header drops its content size (upstream's frame has none) | **ACCEPTED by the owner 2026-12-09:** "Decision 7 (the `ARROW_IPC` zstd frame states no content size): accepted. A streamed frame can't know its size up front, and legend-engine's own frames carry none." (Proposed by the contributor 2026-12-07, "Yes, drop the size".) The IPC inside is unchanged, and the header then matches upstream's shape. As built it covers the hosts' Arrow answer too (`HostAnswers.arrowAnswer` through `ZstdFrame.of`); pyarrow reads the new frame (`//core:arrow_writer_test`'s judge), the browser's fzstd is not tested on it | P0 item 5 |
| 8 | `LiteV1Api.Response`, the type a streamed route writes to: the server's response and the held answer implement it, so it varies by host, not by audience (by AGENTS.md's letter, an abstract class whose implementation differs could read as a hook; the guard counts only types the edge implements); and `ZstdFrame#writer` pinned in `EdgeOnlyMembersTest.READ_API` beside `ZstdFrame#of`'s ruling | **ACCEPTED by the owner 2026-12-09:** "Decision 8 (`LiteV1Api.Response` is the host's transport, not a hook; `ZstdFrame#writer` in `EdgeOnlyMembersTest.READ_API`): accepted, as long as its implementations differ only by transport. One chosen per door would be a hook." (Proposed by the contributor 2026-12-07, "Accept both".) `Response` is the host's transport, not a hook; `ZstdFrame#writer` a product API the edge reads | landing P0 |
| 9 | A kept (in-memory) database's lock held while its answer streams; no lock-wait or response timeouts; held JSON answers now concurrent (P0 as built, open items 1-4) | **ACCEPTED by the owner 2026-12-09:** "Decision 9 (a request that waits 30 s for an in-memory database or the catalog is refused as `internal`): accepted as a stopgap. It goes once each read has its own connection and lite's API has a 'busy, retry later' status (#171)." (Proposed by the contributor 2026-12-07, "Lock-wait timeout".) A request that could not take a kept database, or the system catalog's turn, within 30 s was refused by name, so the requests queued behind a stalled client freed their threads; no response timeout (the JDK's caps the whole response, which would cut a long download). **REVISITED 2026-12-10: the 30 s wait dropped,** proposed by the contributor and agreed by the owner on the pull request, 2026-12-11 (comment `7631557549`: "Decision 9: the 30-second wait stays dropped"). The proposal, "Drop the 30 s wait": "requests wait for an in-memory database as they did before P0. The 20 s --write-stall cut alone frees a stalled client's database (about 22 s)". The wait had also refused requests queued behind slow but moving work ("a legitimately slow query or data load on a held database", the owner's review of 2026-12-07, item 2). What it bounded returns: a slow reader's download holds a kept database, and the requests queued behind it hold pool threads, as long as it lasts; a full pool stalls every route, `/health` included. The cause, one connection per kept database, stays: "a connection per read for in-memory databases isn't planned for now" (the owner, 2026-12-11, the same comment); the serving path bounds what it costs (`docs/designs/2026-12-11-serving-path.md`) | landing P0 |
| 10 | How long a streamed answer's client may accept no bytes before the answer is cut (the owner's review of the pull request, 2026-12-07: "a client that stops reading holds that project's database indefinitely") | **ACCEPTED by the owner 2026-12-09:** "Decision 10 (a client that accepts no bytes for 20 s is cut; `--write-stall`): accepted. Every design needs a write deadline; only its mechanism may change." (Proposed by the contributor 2026-12-07, "the recommended options of 20 sec, but make it parameterized".) 20 s by default, the server's `--write-stall SECONDS`; the requests queued behind a stalled client take its database once it is cut (`server.WriteStall`, `WriteStallTest`). Since 2026-12-10 (the owner's review, item 3: "refuse values of 30 s or more") a value of 30 s or more, or not more than 0, is refused by name. The limit bounds how long one stalled client holds its database (the limit, a tick, the unwind: about 22 s at the default). Since decision 9's wait is gone (row 9), item 3's reason for 30 is too; the option the owner chose keeps "a plain upper bound, so a huge value is still refused", and the number stays 30 (the contributor's choice, 2026-12-10; merged as built, the owner on P0's pull request, 2026-12-11: "The four proposals and the `run-heavy` behaviour merge as built") | landing P0 |

## 6. Guard edits this plan expects (each a dated row; who may move it)

| Guard | Edit | Moved by |
|---|---|---|
| `tools/deps/core-layers.txt`, `CoreLayeringTest` | a line for each new `//core` library, or a `not_layers` entry with its reason (as `mongodb_connector`) | the plan item that allows it |
| `OneSeamLedgerTest`, `HookRulingTest` (P0) | none: P0's streamed answer is data the server runs, never a callback (P0 item 3) | the owner's word only |
| `JavaEvalLedgerTest` server register (P0) | a row for each new file in `server/` | a dated note |
| `ArchitectureTest.EXEC_MAY_REACH` | will grow under decision 3's recommendation: exec's glue reaches the binding's `com.legend.*` package | a dated note |
| `ArchitectureTest` `SESSION_SEAM`; `execPluginsAreExecClasses`; `ServiceLoaderSitesTest.PROVIDERS` (shrink-only watched) | `AdbcStatements`; the ADBC connector as a provider | a dated note |
| `SystemArchitectureTest.PRODUCT_LIBRARIES` | the connector's library | a dated note |
| `JavaEvalLedgerTest` `EXEC_CLASSES`, `RESULT_CLASSES`, the server register | each new file in `exec/`, `result/`, `server/` | a dated note with its tenet argument |
| `WriterCarriageGuardTest.REGISTERED` | each vocabulary hit of a new or changed writer | a dated note |
| `CodeShapeGuardrailTest.MUTABLE_FIELD_ALLOWLIST` | each new writer cursor | a dated note |
| `CoreClosureTest.DRIVER_JARS` | only if a jar joins `//core:drivers` | the same change, with its reason |
| `OneSeamLedgerTest`, `SystemArchitectureTest` `CALLER_INTERFACES` | none, if decision 1 goes as recommended (no new hook, no new caller interface) | the owner's word only |
| `CoreContractLedgerTest` | none, unless the test runner or compatibility calls a new core member | the owner's word |
| `tools/deps/jars_table.bzl` | Jetty's five jars, only after decision 2 | a reviewed edit with its reason |
| New guards | FFM confined; one ADBC send point; the ADBC sent-statements witness; native driver artifacts pinned | new, each with a planted violator that bites |

## 7. Coordination

`docs/IN_FLIGHT.md` is stale (its newest line is 2026-11-08). Live branches that touch this plan's files, on
2026-12-06:

- `worktree-rust-port-phase0`: `result/Batch.java` (a non-carrier cell raises a `DataError`),
  `result/JsonRowsWriter.java` (the `[` deferred to the first batch), `tools/deps/core-layers.txt`.
- `origin/claude/spike-datetime-precision-f4703r`: `exec/JdbcDecode.java`, `exec/PlanRunner.java`,
  `result/RowDecode.java` (a plan fact `ExecutionPlan.DateDigits`, which decision 5 should read).
- `product-fixes-f4703r`, `build-noplantext-v2`, the step-8 branches: `core/BUILD.bazel` and `core-layers.txt` only.

The Rust port keeps exec and the HTTP server in Java in its first iteration (`docs/rust-port/ROADMAP.md` on
`worktree-rust-port-phase0`), so P0-P5 do not collide with it; P6's conformance suite is where the two meet.

## 8. Sources

- The design: https://claude.ai/artifact/KTYzYKBBUWs4KAaCXBCvo3 (2026-12-06).
- Measurements: `docs/GATES.md`, 2026-11-01 (items 1, 10, 11), 2026-10-18 (the §8 measurement);
  `docs/WAREHOUSE_FFM_HOMEWORK_2026_09_26.md` (an FFM call about 8 ns on the JVM, 2.3 us in a native image).
- Rulings: `docs/GOALS_OF_RECORD_2026_11_07.md`; `docs/PLAN_AND_RESULT_MODEL_2026_10_18.md` §6;
  `docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md` R8, R9, §2, §8 item 4; `docs/RESULTS_AND_RENDERERS_2026_10_22.md`
  D1-D5; `docs/TENET_CHARTER.md` A3; `docs/SEMANTICS_REGISTER.md` S125, S181, S306;
  `docs/result-boundary-homework/DECISIONS_LOG.md` D55-D57, D72.
- Drafts that inform without deciding: `docs/NATIVE_PROTOCOL_DESIGN_2026_11_11.md`.
- Code read: `exec/PlanRunner.java`, `result/{Batch,Batcher,ArrowWriter,JsonRowsWriter,Output,ResultSink}.java`,
  `server/{LegendHttpServer,LiteV1Api,LiteV1Planning}.java`, `edge/{PureV1Routes,HostAnswers}.java`, `arrow_ipc/`,
  `warehouse/src/main/java/com/legend/warehouse/server/duck/`, and the guards named in section 6.
