# 2026-12-11 — #171's step 1: JSON streamed on both doors, as Arrow is since P0

**The one-seam goal (the old measure, as `OneSeamLedgerTest` pins it): hooks 22 -> target 4; call sites 93 -> target
4; both unchanged. The equality ledger (`OneEqualityLedgerTest`): 13,857 lines, unchanged.** The scoreboard's calls into
`ResultSink` stay 42 (`OneSeamScoreboardTest`).

**Two behaviour changes for JSON, each by a ruling it applies (detailed under "Known" below):** a JSON answer that fails
after its first 64 KiB is cut short with no terminal chunk, where it was answered as its refusal (decision 4); and a
JSON answer from a kept (in-memory) database holds that database's lock while its client reads (decision 9 as revisited
2026-12-10, the 30 s wait dropped, as the contributor reports, not yet in #165's thread; #171's steps 2 and 3 own the
fix).

Branch `claude/stream-json-171`, from main 5f086190b7. The owner's direction of 2026-12-09, "One streaming mode"
(docs/ARROW_DATA_PATH_PLAN_2026_12_06.md, at its head): every answer is written by its writer to the response as the run
produces it; a whole answer exists only for a caller that needs one (HTTP/1.0, in-process hosts), the same writer
writing into a buffer. The spike that measured it first, every row written before any measurement, on the scratch
branch `claude/json-stream-spike-171` (8429b86b80; its code does not land): its record lands beside this build,
`docs/records/json-stream-spike-2026-12-11/README.md` (PASS on every row: no byte of any answer changed on either door;
the shadow compared 9,319 answers across nine suites, none different).

- **lite's `query/run` in JSON** is written by `result.TypedRowsWriter` as the run makes it: the frame when the columns
  are announced, each batch's rows as the batch arrives, the closing brackets at the end. The Decimal spelling (a
  `BigDecimal` cell of a column that is not a Float, a string of its plain digits) moved from the route into the writer.
  The route's tree of every cell, `LiteV1Planning.Answered`, is gone; its receiver is `LiteV1Planning.TypedRows`, beside
  `ShapedArrow` (unchanged).
- **legend-engine's `execute` in JSON** is written to the response by its writer (`edge.PureV1Writer` through
  `EngineAnswers`), no longer into a string answered once the run ended.
- **A whole answer** (HTTP/1.0, the in-process hosts, the browser's edge, the tests) is the same writer writing into
  `LiteV1Api.Buffered`, which holds a text body as the text it is (`Response.openText`): every in-process caller reads
  the same `Answer.json()` as before.
- **The scorecard's JSON rows** (`//core:arrow_scorecard_test`, every PR): lite's `query/run` in JSON over the card's
  1,000,000 bench rows, measured as the Arrow rows are, three runs on macOS arm64; pinned at the worst of the three, an
  allocation count's 10% tolerance (PROPOSED, awaiting the owner's word). legend-engine's `execute` in JSON has no row.

| Row | Three runs | Pin | Gate |
|---|---|---|---|
| `json.alloc_bytes_per_row` | 1,573, 1,525, 1,525 | 1,573 | <= 1,730 |
| `json.alloc_x100_per_answer_byte` | 2,248, 2,179, 2,179 | 2,248 | <= 2,472 |

  The Arrow rows were unchanged (1,397 and 2,570 against their pins 1,398 and 2,573). Before the change, the spike
  measured the JSON answer built whole at about 21% more a byte than streamed (R3, at 100,000 rows: 2,836 against
  2,338).
- **The capped heap's JSON twin** (`//core:arrow_scorecard_heap_test`, every PR; PROPOSED, awaiting the owner's word):
  the same 10,000,000 rows in JSON through the server over a socket in a 256 MB heap, 730,010,216 bytes, whole (the
  Arrow row beside it: 553,656,128 bytes, whole; the target in 20.5 s). Gated as it stands, no pin: it passed from its
  first run. Before the change, the JSON answer built whole ran out of memory in this heap (the spike's R4, at
  2,000,000 rows).
- **Tests added:** `TypedRowsWriterTest` (the writer streams per batch; its text is the route's old tree, for every cell
  kind, shape and batch size); `StreamedResponseTest`'s JSON cases (the real `query/run` function, its run scripted: a
  small answer with its length, a large one chunked, a failure while held is the refusal and after is a cut, HTTP/1.0
  held whole; each byte for byte the in-process answer, its run's id in its header); `StreamedJsonTest` (both doors'
  real JSON answers over a DuckDB relation, chunked over HTTP/1.1 and held whole over HTTP/1.0).
- **The guard files** (PROPOSED, awaiting the owner's word, each with its dated note): `CodeShapeGuardrailTest`'s
  mutable fields, `TypedRowsWriter.columns` in (the writer's columns, as the other writers'), and `LiteV1Api.contentType`
  and `LiteV1Api.headers` out for `LiteV1Api.opened` (a held answer's media type, headers and whether it is text, one
  record); `JavaEvalLedgerTest`'s result-package files, `TypedRowsWriter.java` in. The one-seam scoreboard is unchanged
  (a first cut with one receiver for both formats raised the calls into `ResultSink` from 42 to 45, and was reworked:
  that pin moves only on the owner's word).
- **Measured locally (macOS arm64), all green:** //core:guardrails, //compatibility/test-runner:guardrails,
  //test-runner:guardrails, //core:core_tests_server, //core:core_tests_root, //core:core_edge_tests,
  //compatibility/test-runner:tests, //core:update_edge_pure_v1_tests (the golden net's pure/v1 answers: results cached,
  the recorded answers they diff unchanged by the new code), //core:arrow_scorecard_test, //core:arrow_scorecard_heap_test,
  //wasm:engine_routes_test, //engine-client:lite_api_server_test; //wasm:planner and //wasm:engine_planner build;
  `tools/guards/shrink_only.py --worktree` against main.
- **Not measured:** CI (no pull request yet), the database lanes, the other platforms.
- **Known, by the rulings it applies:** a JSON answer that fails after its first 64 KiB is now cut short with no
  terminal chunk, as an Arrow answer has been since P0 (decision 4, accepted by the owner 2026-12-09; before, the JSON
  was built whole, so such a failure was answered as its refusal). A kept (in-memory) database's lock is now held while
  a JSON answer's client reads, as for Arrow since P0; #171's steps 2 and 3 own the fix. No door serves CSV, and
  `CsvWriter` already streams, so step 1 had no CSV to build; a CSV format on a door would change an API spec, the
  owner's to rule.
