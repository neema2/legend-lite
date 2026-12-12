# Streamed JSON, the spike for step 1 of #171 (2026-12-11): the rows, written before any measurement

> **Landed as the build's record, with the serving path's step 5 (#171's step 1; 2026-12-12).** This file is the
> spike's record as committed on the scratch branch `claude/json-stream-spike-171` at 8429b86b80, unchanged below this
> note. "This branch" in it means that scratch branch; the spike's code (the shadow, its targets
> `//core:json_stream_spike_test` and `//core:json_stream_spike_heap_test`, the old routes kept beside the new) stays
> there and does not land. The build is described in
> `docs/gates/log/2026-12-12-the-serving-path-s-steps-0-and-5-offered-together.md`. Two of its statements are
> superseded since it was written. A kept database held while the client reads is not left to "#171's steps 2 and 3":
> the owner's word of 2026-12-11 on #165 is that a connection per read for in-memory databases "isn't planned for now",
> and the serving path's design replaced #171's order of work, so a slow reader holds its database until the transport
> cuts it (bounded, not zero: the design's plan, section 7). And R4's "memory" is the Java heap alone: the native memory
> a driver holds is the serving path's step 4.

**What this is.** A measure-only spike for step 1 of neems2/legend-lite#171: "Stream JSON and CSV on both doors". It
implements the owner's ruling of 2026-12-09 on #165, "one streaming mode for every answer": every answer, on every door
and in every format, is written by its writer to the response as the run produces it, and a whole answer exists only
for a caller that needs one (HTTP/1.0, in-process hosts), as the same writer writing into a buffer. Nothing in this
branch lands. It is a scratch branch, `claude/json-stream-spike-171`, cut from `origin/main` at 5f086190b7, and pushed
only to the contributor's fork.

**The rule for a verdict.** These rows were written before anything was measured. A row's verdict is PASS or FAIL as
its criterion reads here; a criterion is not changed after its measurement. If any byte of a successful answer differs,
the spike stops there and the difference goes to the contributor, because a change to an answer's bytes is the owner's
to rule, never a session's.

## What exists today (read from the code at 5f086190b7)

- **lite's `query/run` in JSON** builds the whole answer as a tree (`LiteV1Planning.Answered`: a `Json.Node` for every
  cell, a list for every row), prints it with `Json.toCompact`, and answers the text. The route spells a Decimal itself:
  a `BigDecimal` cell of a column that is not a Float is a JSON string of `toPlainString()`. Every other cell is
  `CellText.pureJson`.
- **legend-engine's `execute` in JSON** writes through its streaming writer (`edge.PureV1Writer`), but into a
  `StringWriter`, and answers the string (`PureV1Routes.execute`).
- **CSV:** no door serves CSV. lite's `query/run` takes `json` or `arrow` (lite's API v1 spec section 4).
  legend-engine's `execute` answers JSON or, with `serializationFormat=ARROW_IPC`, Arrow. No route makes
  `result.Output.Csv`. Its writer, `result.CsvWriter`, already writes and flushes each batch as it arrives.
- **What P0 built:** `LiteV1Api.Response` (the host's transport: the server's `LegendHttpServer.Streamed`, which holds
  the first 64 KiB and then goes chunked; `LiteV1Api.Buffered`, a whole answer in memory for HTTP/1.0 and in-process
  hosts), `WriteStall`, and the scorecard.

## What the spike builds (scratch only)

1. A streaming writer for lite's typed rows, `{shape, columns, rows}`: the frame at the columns, each batch's rows as
   they arrive, the closing brackets at the end. The Decimal spelling moves into it.
2. lite's `query/run` in JSON writing through it to the response. The old route stays beside it as the reference.
3. legend-engine's `execute` in JSON writing to the response instead of a string. The old route stays as the reference.
4. A text body for `LiteV1Api.Response`, so a held answer (HTTP/1.0, in-process) comes back as the text it was, not as
   bytes.
5. A shadow, on the spike branch alone: every writer `Output.writerFor` makes is shadowed by the old typed-rows build
   and the new streaming writer, fed the same columns and batches, their bytes compared at the end. The old build is a
   verbatim copy of `LiteV1Planning.Answered` in the result package (the result package may not depend on the server's,
   so the original cannot be called from there). A difference is counted and its first bytes printed, never thrown: a
   throw inside a run can be caught by a route's refusal or by a test that expects a failure, and the suite would stay
   green. When the JVM exits it prints `[json-spike] compared=N mismatched=M skipped=K`. Answers past 50,000 rows are
   skipped, to bound the shadow's memory. The allocation row (R3) runs with the shadow off.

## The rows (pass/fail criteria)

| Row | What is measured | PASS when |
|---|---|---|
| **R1. lite's JSON, byte for byte** | (a) In process: a set of `query/run` requests, each answered by the old route and by the streamed one. The set: a relation holding every cell kind on DuckDB (Integer including 2^63-1, Decimal, Float, String with quotes, backslashes, control characters and non-ASCII text, Boolean, StrictDate, DateTime, null), a relation of no row, a value (one and many), and a graph fetch. Added before any run (2026-12-11), the cells where today's path (a node, then `Json.toCompact`) and a direct write could spell differently: a whole-valued Float (`1.0`), `-0.0`, NaN and the infinities; a Float the database carries as a decimal with a whole value; an Integer beyond 64 bits; a StrictTime; a List and a structure holding a Decimal; and a column whose name needs escaping. A graph fetch's object is a JSON string cell in the typed rows, not the raw object `JsonRowsWriter` writes. (b) Over HTTP/1.1, an answer larger than 64 KiB (chunked), and over HTTP/1.0 (held whole). (c) The shadow over every run of core's test suites `core_tests_server`, `core_tests_exec`, `core_tests_integration` (DuckDB), `core_tests_integration_h2` and `core_tests_integration_sqlite`, and the test runner's `runner_tests_testexec`. | Every body is byte-identical to the old route's, with the same status, media type and the run's id header. In every suite's `test.log`, `mismatched=0` and `compared` above zero. A difference between a direct write and today's node path is a defect of the new writer, fixed in the writer (writing the same node reproduces today's bytes by construction); only a difference that remains then is a change to an answer's bytes. |
| **R2. legend-engine's JSON, byte for byte** | (a) In process: a set of `execute` requests, each answered by the old route and by the streamed one: a relation, a value, a folded constant, a graph fetch of 0, 1 and several objects, a print at the end of a query, and a request refused before its first byte. (b) Over HTTP/1.1, an answer larger than 64 KiB (chunked), and over HTTP/1.0. (c) The route's own tests, unchanged: `PureV1ApiTest` (`//compatibility/test-runner:tests`), `PureV1EdgeGoldenTest`, `PureMeaningEngineTest`, `PureV1HttpTest`. | Every body and status byte-identical to the old route's; the existing tests green. |
| **R3. Allocation per row, against today's whole build** | The bench relation of the Arrow scorecard (five columns), 100,000 rows; each door's JSON route called in process on the test's thread, median of three after two warm-up calls. The whole build counts the text's bytes too (`Answer.body()`, which the server takes before it sends a whole answer). Reported for each door: bytes per row and per answer byte (x100), old and new. | The streamed route allocates no more per row than the whole build, on both doors. |
| **R4. Memory per request is a batch, not the answer** | lite's `query/run` in JSON for 2,000,000 bench rows, asked of the server over a socket in a JVM whose heap is 256 MB (the Arrow scorecard's capped heap, in JSON), the client keeping nothing. The old route is asked the same, for contrast. | The streamed route answers whole (status 200, the chunked body complete). The contrast is reported, not gated. |
| **R5. CSV** | Whether any door serves CSV (each route's formats read from the code), and whether `CsvWriter` writes each batch before the next arrives (a test reads its stream after one batch). | No door serves CSV, and the writer streams. Then step 1 has no CSV to build; a CSV format on a door would change an API spec, which is the owner's to rule. |

**Stated, not measured: an answer that fails after its first 64 KiB.** Today a JSON answer is built whole, so a run
that fails after many rows is answered as its refusal (a 500 and the error's JSON). Streamed, a failure before the first
64 KiB is still answered as its refusal, and a failure after them is cut short with no terminal chunk. That is #165's
decision 4, accepted by the owner on 2026-12-09, applied to JSON by the owner's ruling for one streaming mode. No byte of
a successful answer depends on it.

**Stated, not measured: a kept database held while the client reads.** A streamed JSON answer holds a kept in-memory
database's lock (`Sessions.Opening`: `Held`, `Named`) while its client reads, as an Arrow answer has since P0. Today the
JSON is built under the lock and sent after it is let go. #171's steps 2 and 3 (admission control, a connection per
read) own the fix; `WriteStall` cuts a client that stops reading, as for Arrow.

**Stated, not measured: what still holds a value whole by its nature.** On legend-engine's door: a print at the end of a
query (the print rule's step 3 prints legend-pure's text of the relation from its typed rows, one value), a folded
constant (`PureV1Writer.Bare`, a value the program wrote), and a graph fetch's first object (whether it is alone decides
the layout). Out of scope: the test-data routes' one text (`TestDataRoutes`) and a host's answer from rows it hands in
(`HostAnswers`).

## Verdict

Measured 2026-12-11 on macOS arm64 (JDK 21, DuckDB, H2 and SQLite in process), on this branch: a0d2ceb910 and the
spike's code, committed with this verdict. Every row's criterion is as written above, unchanged.

**PASS on every row. No byte of any successful answer changed, on either door, in process or over HTTP.** Nothing here
needs the owner's ruling on an answer's bytes; the build can proceed.

| Row | Verdict | What the measurement said |
|---|---|---|
| **R1** lite's JSON | **PASS** | (a) 11 of 11 requests byte-identical, status and media type alike: every cell kind, a relation of no row, a value, values (quotes, backslashes, control characters, non-ASCII text, an emoji), decimals, a folded constant, a computed column, 1,000 bench rows, a graph fetch of many objects and of none, and a refusal (400). The cell-kinds request (a whole-valued Float, `-0.0`, NaN, the infinities, a Float the database carries as a decimal, an Integer beyond 64 bits, a StrictTime, a List and a structure holding a Decimal, a column name that needs escaping): 157 cells compared, 0 different. (b) Over HTTP/1.1: 6,700,316 bytes, chunked, identical; 1,082 bytes, held whole with its length, identical. Over HTTP/1.0: both identical, each with its length. (c) The shadow: see the table below. |
| **R2** legend-engine's JSON | **PASS** | (a) 14 of 14 requests byte-identical once the run's id is masked (it is a fresh UUID each run, in the activity's comment): a relation, a relation of no row, a value, values, a folded String and a folded Boolean, a print at the end of a query, a refusal before the first byte (500), 1,000 bench rows, and five graph fetches (one object, none, a list with defects, a nested tree, a derived property). (b) Over HTTP/1.1: 8,100,801 bytes, chunked, identical; over HTTP/1.0, identical with its length. (c) The route's own tests, unchanged and green: `PureV1ApiTest` (44 tests, in `//compatibility/test-runner:tests`, 393 green), `PureV1EdgeGoldenTest` (3), `PureMeaningEngineTest` (32) and `PureV1HttpTest` (6) in `//core:core_edge_tests` (787 green), and the golden net's pure/v1 answers, diffed against their goldens (`//core:update_edge_pure_v1_tests`: both green). |
| **R3** allocation per row | **PASS** | 100,000 bench rows, median of three after two warm-ups, on the test's thread. lite's `query/run`: whole 1,900 bytes a row and 2,836 per 100 answer bytes; streamed 1,566 and 2,338 (-18%). legend-engine's `execute`: whole 2,128 and 2,627; streamed 1,928 and 2,380 (-9%). Both answers 6,700,316 and 8,100,801 bytes, the same old and new. |
| **R4** memory per request | **PASS** | 2,000,000 bench rows through the server over HTTP/1.1, in a 256 MB heap: status 200, 143,002,216 bytes, chunked, complete. The contrast, the old route in process in the same heap: out of memory (`Java heap space`). |
| **R5** CSV | **PASS** | No door serves CSV (lite's `query/run` takes `json` or `arrow`; legend-engine's `execute` answers JSON or Arrow; no route makes `Output.Csv`). `CsvWriter` wrote `ID,S`, `1,a` and `2,b` after the first batch and before the second arrived. Step 1 has no CSV to build; a CSV format on a door would change an API spec, which is the owner's to rule. |

**The shadow (R1 c, R2 c), suite by suite.** Each line is the suite's `test.log`; every suite green.

| Suite | Answers compared | Mismatched | Skipped (past 50,000 rows) | Rows |
|---|---|---|---|---|
| `//core:core_tests_server` | 23 | 0 | 0 | 2,037 |
| `//core:core_tests_exec` | 1,035 | 0 | 0 | 5,124 |
| `//core:core_tests_integration` (DuckDB) | 2,133 | 0 | 0 | 7,805 |
| `//core:core_tests_integration_h2` | 2,012 | 0 | 0 | 7,596 |
| `//core:core_tests_integration_sqlite` | 2,030 | 0 | 0 | 7,642 |
| `//test-runner:runner_tests_testexec` | 40 | 0 | 0 | 40 |
| `//core:core_edge_tests` | 714 | 0 | 0 | 934 |
| `//compatibility/test-runner:tests` | 1,283 | 0 | 0 | 4,339 |
| the spike's own target, `//core:json_stream_spike_test` | 49 | 0 | 6 | 4,195 |

In all, 9,319 answers compared, none different.

**Found along the way, for the build.**

- **A Decimal in a Float column cannot reach the writer.** Today's route spells a `BigDecimal` cell of a column that is
  not a Float as a JSON string. A Float column's batch vector (`Batch.Doubles`) takes a `Double` or a `String`, never a
  `BigDecimal`, so the "not a Float" half of the test never decides anything on a path that exists. The build keeps the
  test as written, so its spelling is today's by construction.
- **What the streamed routes keep whole, and why.** On legend-engine's door, the print at the end of a query, a folded
  constant and a graph fetch's first object, as stated above; on lite's door, nothing but the batch in hand.
- **The writer's buffer.** The streaming writer composes each batch's text in a reused buffer and writes it once a batch
  (the JSON writer's commas need its frame, which writes into an `Appendable`). The batch is the unit of memory, as for
  Arrow.
- **A held answer is text again.** `LiteV1Api.Buffered` answers a text body as text (`Answer.json()`) when its writer
  opened it as text, so the in-process hosts (the tests, `LiteBatteries`, the WebAssembly build's `Folded`) read the same
  field as today.
