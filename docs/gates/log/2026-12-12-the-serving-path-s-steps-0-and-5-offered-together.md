# 2026-12-12 — The serving path's steps 0 and 5, offered together

**The one-seam goal (the old measure, as `OneSeamLedgerTest` pins it): hooks 22 -> target 4; call sites 93 -> target
4; both unchanged. The equality ledger (`OneEqualityLedgerTest`): 13,857 lines, unchanged.** `OneSeamScoreboardTest`
is unchanged too: the ruled seams 164, raw 318, method level 315; the calls into `LegendHttpServer$Routes` 3 and into
`ResultSink` 42.

**Two behaviour changes, both for JSON, each by a ruling it applies (under "Known" below):** a JSON answer that fails
after its first 64 KiB is cut short with no terminal chunk, where it was answered as its refusal (decision 4); and a
JSON answer from a kept (in-memory) database holds that database while its client reads, as an Arrow answer has since
P0. Step 0 changes no answer.

The serving path's design (`docs/designs/2026-12-11-serving-path.md`, signed off by the owner 2026-12-12; its plan
`docs/records/serving-path-2026-12-11/PLAN.md`), steps 0 and 5, built by the contributor as an offer, in one pull
request, from main df616950b0. **PROPOSED, awaiting the owner's ruling:** the design lands each step as its own PR (D2:
step 0 before steps 1 and 2). The two are built to split: step 0 is the first commit and passes alone (the reference
run below, at that commit, `claude/serving-step-0`); step 5 is the second. Step 5 reworks #259 (#171's step 1, parked
for the design), with the findings of a review of #259 that read it as the owner would.

## Step 0: the server's routes on a contract of core's own

- **The contract** (`server.Exchange`, JDK only): a route reads an immutable request (method, decoded and raw path,
  raw query, headers looked up in any case, protocol, body) and answers once: no body, a whole body of a stated length,
  or a body streamed. Closing the stream ends the answer; a route that throws with it open cuts it. The 64 KiB held
  and the HTTP/1.0 whole answer stay core's (`LegendHttpServer.Streamed` and `Body`), above the transport.
- **The routes** (the LSP, lite's API, the saved-query store, the user, the diagram, health, the preflight, and the
  mounted modules through `MountProvider`) speak the contract. A `Router` does the origin check, then matches the
  longest plain prefix of the decoded path, as the JDK's contexts did (probed on JDK 21 and 25). `Routes`, `Mount`,
  `Context` and `MountProvider` are unchanged.
- **The adapter** (`LegendHttpServer.JdkTransport`) is the one class of core naming `com.sun.net.httpserver` (a grep
  of `core/src/main`: `LegendHttpServer.java` alone, its nested adapter alone). It keeps the JDK's lengths (-1, 0 for
  chunked, n) and its quirk of sending an empty whole body chunked. It is a class of the server's, not a file, because
  `OneSeamScoreboardTest` reads an adapter of its own file calling the routes as one more way into the `Routes` hook
  (3 to 4), and that pin moves only on the owner's word. Step 2's Jetty adapter cannot be a class of the server's, so
  the same question returns there.
- **No behaviour change:** main's server (df616950b0) and this one, 64 raw requests over a socket (health, the origin
  check refusing and allowing on lite's routes, the catch-all route and legend-engine's module, the JDK's prefix
  matching and decoded paths, every preflight, a wrong method, the LSP's 204, the diagram, the saved-query store's
  encoded ids, lite's run and legend-engine's execute in JSON and Arrow over HTTP/1.1 and 1.0, small, past 64 KiB,
  refused), the same bytes with dates and ids masked (a scratch program, not committed). Main's server adds every
  header and sets none, as the contract's `header` does, so no repeated header can differ. The scorecard's
  allocation rows held: 1,397 and 2,570 against their pins 1,398 and 2,573.
- **A route with no socket** (`MemoryExchange`, `ServerRoutesTest`, `EngineRoutesNoSocketTest`): a route called with a
  request record, its status, headers, bytes and framing read back; each request answered the same with no socket as
  over one. Lite's routes, 21 requests; legend-engine's, mounted by the edge (an edge test), 13: `execute` in JSON and
  Arrow, small and past 64 KiB, over HTTP/1.1 and 1.0, refused, its grammar route, preflight, a refused origin, a wrong
  method, its store and its current user.
- **Counted, as the plan asks:** 18 tests are about a route's answer and run on a socket
  (`LegendHttpServerIntegrationTest` 7, `EdgeServerTest` 3, `DiagramServiceTest` 2, `PureV1HttpTest` 2, `ServerBootTest`
  2, `LiteV1PlanningTest` 1, `PureLspServerTest` 1); 10 are about the transport and stay there (`StreamedResponseTest`
  6, `WriteStallTest` 1, the three scorecard cards). The 18 are left unchanged in this PR (a departure, below), so
  "every server test passes unchanged" is literal.

## Step 5: every JSON answer of a query, written as the run produces it

- **lite's `query/run` in JSON** is written by `result.TypedRowsWriter` as the run makes it: the frame when the columns
  are announced, each batch's rows as the batch arrives, the closing brackets at the end, through step 0's body. The
  Decimal spelling moved from the route into the writer. The route's tree of every cell, `LiteV1Planning.Answered`, is
  gone; its receiver is `LiteV1Planning.TypedRows`, beside `ShapedArrow`. A run that returns without telling its end is
  refused by name, as the tree refused it ("the run ended without telling its answer's rows").
- **legend-engine's `execute` in JSON** is written to the response by its writer (`edge.PureV1Writer` through
  `EngineAnswers`), no longer into a string answered once the run ended.
- **A whole answer** (HTTP/1.0, the in-process hosts, the browser's edge, the tests) is the same writer into
  `LiteV1Api.Buffered`, which keeps a text body as its text (`Response.openText`). The server's response flushes the
  text writer it hands out before the body ends.
- **What still holds a value whole, by its nature or out of scope:** on legend-engine's door, a print at the end of a
  query (one text, by the print rule) and a folded constant; the test-data routes' one text (`TestDataRoutes`) and a
  host's answer from rows it hands in (`HostAnswers`). No door serves CSV (D11, "Not now"), and `CsvWriter` streams.
- **The scorecard's JSON rows** (`//core:arrow_scorecard_test`, every PR; PROPOSED, awaiting the owner's word): lite's
  `query/run` in JSON over the card's 1,000,000 rows, measured as the Arrow rows are, pinned at the value that repeats,
  an allocation count's 10% tolerance. Pinned from macOS runs, where CI judges on Linux x86_64: the Arrow rows, pinned
  from Linux, read 1,397 and 2,570 here against 1,398 and 2,573, so an allocation count is expected to read the same
  there; if the draft's first run reads otherwise, the pins move to its values, and that diff is audited again. A
  planted eight copies of the JSON answer reads 2,981 per hundred answer bytes, past the row's limit of 2,396
  (`theJsonRowBitesAPlantedCopy`).

| Row | Runs (macOS arm64) | Pin | Gate |
|---|---|---|---|
| `json.alloc_bytes_per_row` | 1,525 three times at this commit; 1,573, 1,525, 1,525 on #259 | 1,525 | <= 1,677 |
| `json.alloc_x100_per_answer_byte` | 2,179 three times at this commit; 2,248, 2,179, 2,179 on #259 | 2,179 | <= 2,396 |

- **The capped heap** (`//core:arrow_scorecard_heap_test`, every PR, a 256 MB Java heap; PROPOSED, no pin of its own):
  the same 10,000,000 rows through the server over a socket, both doors in JSON beside the Arrow row. lite's JSON,
  730,010,216 bytes, whole; legend-engine's JSON, 870,010,701 bytes, whole; Arrow, 553,656,128 bytes, whole. The
  target ran in 29.1 s. legend-engine's case is the edge's test, `EngineJsonHeapTest` (it mounts the edge's module),
  so the one target now runs the edge's tests library and is tagged `edge_test` (a product test target reaches no
  edge: `//tools/deps:edge_separation_closure_test`); one target, so the PR's shard maps keep it where they have it.
  With legend-engine's `execute` planted back to building its answer whole, that case fails (the server out of heap,
  the read timing out after two minutes; run twice). It proves the Java heap alone: a driver's native memory is step
  4's (the plan, section 7, row 6).
- **The streamed answer is the whole answer:** `StreamedResponseTest` (the real `query/run` function, its run scripted:
  small with its length, large chunked, a failure while held is the refusal and after is a cut, HTTP/1.0 held whole, an
  unended run refused; a text body the route never flushed arrives whole); `StreamedJsonTest` (both doors over a DuckDB
  relation, over HTTP/1.1 and 1.0: lite's byte for byte, legend-engine's whole body byte for byte with each run's id
  masked); `TypedRowsWriterTest` (the writer's text is the old tree's for every cell kind, shape and batch size).

## The guard files (PROPOSED, awaiting the owner's word, each with its dated note)

- `JavaEvalLedgerTest`: `server/Exchange.java` and `result/TypedRowsWriter.java` listed.
- `CodeShapeGuardrailTest`'s mutable fields: `TypedRowsWriter.columns`; `LiteV1Api.opened` in for P0's
  `LiteV1Api.contentType` and `LiteV1Api.headers`; `LiteV1Planning.ended` and `LegendHttpServer.text`.
- `ArrowScorecardTest.PINS`: the two JSON rows, with their tolerances.
- `OneSeamScoreboardTest`: unchanged. It stays at 42 calls into `ResultSink` because `TypedRows` holds its writer as the
  concrete `TypedRowsWriter`, the pattern of P0's `ShapedArrow` (a first cut of #259 with one receiver for both formats
  read 45). Whether that is consolidation is the owner's question (P0's decision 8).

## Departures from the design and plan, for the owner

1. **One PR, not two** (D2). Built to split; split on the owner's word.
2. **`TypedRowsWriter`, not "the writers that exist" (`JsonRowsWriter`).** `JsonRowsWriter` writes an array of row
   objects; lite's API answers `{shape, columns, rows}`, a Decimal as its text and a graph fetch's object as a text
   cell. Writing `query/run` with it would change its answer's bytes.
3. **The 18 route-answer tests stay on a socket.** `ServerRoutesTest` proves each route answers the same with and
   without one; moving them is mechanical, and is step 2's test change sized above.
4. **No body limit yet.** The contract's body has no size limit: a limit refuses requests the server answers today,
   which step 2 decides (`SizeLimitHandler`, 413, with its table of limits).
5. **The adapter is a class of the server's**, for the scoreboard's reason above; a file of its own needs that pin
   moved, the owner's word, and step 2's Jetty adapter will ask the same.

## Known, by the rulings it applies

- **A JSON answer that fails after its first 64 KiB is cut short** with no terminal chunk, as an Arrow answer has been
  since P0 (decision 4, accepted by the owner 2026-12-09: "An explicit end-of-answer status on lite's own API comes
  later (#171). legend-engine's door keeps the cut, to match its format."). Before, the JSON was built whole, so such a
  failure was answered as its refusal. Lite's API spec (`docs/records/lite-api-v1-2026-11-17.md`, the `data` kind)
  still describes the refusal; the end-of-answer status is the design's step 7. Whether the spec gains a sentence now is
  the owner's question.
- **A kept (in-memory) database is held while a JSON answer's client reads,** as for Arrow since P0. The owner's word
  of 2026-12-11 on #165: the 30 s wait stays dropped, and a connection per read for in-memory databases "isn't planned
  for now". So a slow reader holds its database until the transport cuts it (`WriteStall`): bounded, not zero (the
  plan, section 7).

## What ran

- **Step 0's commit** (d63257cb7c, `claude/serving-step-0`), macOS arm64: the plan's reference run widened,
  `//tools/ci/...`, `//tools/guards/...`, `//tools/deps/...`, `//core:guardrails`,
  `//compatibility/test-runner:guardrails`, `//test-runner:guardrails`, `//core:census`, `//gates:perf`,
  `//core:core_tests_server`, `//core:core_tests_exec`, `//core:core_tests_root`, `//core:core_edge_tests`,
  `//compatibility/test-runner:tests`, `//wasm:engine_routes_test`, `//engine-client:lite_api_server_test`,
  `//wasm:planner`, `//wasm:engine_planner`: 49 passed, 2 skipped as incompatible with macOS
  (`//tools/guards:classpath_test`, `//tools/guards:markdown_inputs_test`). The scorecard's Arrow rows 1,397 and 2,570.
- **The offer's head**, the same run: 49 passed, the same 2 skipped; the scorecard's JSON rows 1,525 and 2,179, its
  Arrow rows 1,397 and 2,570; `tools/guards/shrink_only.py --worktree` passed (51 pins in 24 files).
- **Not measured here:** CI (the draft PR's), the database lanes, the other platforms.
