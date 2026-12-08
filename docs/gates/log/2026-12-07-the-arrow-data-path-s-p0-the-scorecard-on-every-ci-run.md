# 2026-12-07 — The Arrow data path's P0: the scorecard on every CI run, the answer streamed, the server's thread pool

Branch `claude/byte-stream-arrow-plan-643271`; the plan `docs/ARROW_DATA_PATH_PLAN_2026_12_06.md` (sections 3 and 4);
commits a029bd9b6c (the scorecard) and 72263a1552 (the streamed answer and the pool). Proposed by the
contributor 2026-12-07, each awaiting the owner's ruling (the owner's review of the pull request, 2026-12-07): decision
2 (the JDK server now, Jetty after spike S4), 4 (a failure after the answer's first bytes cuts it short, no terminal
chunk), 7 (legend-engine's ARROW_IPC zstd frame states no content size), 8 and 9 (the plan's section 5).
- **The scorecard, a new lane (`//gates:perf`: `//core:arrow_scorecard_test`, `//core:arrow_scorecard_heap_test`),**
  lite's `query/run` in Arrow over a generated DuckDB relation of 1,000,000 rows (the seam benchmark's five columns),
  measured on macOS arm64, every number below repeated in five to eight runs:

| Row | main (e515db55f5) | after P0 | pin |
|---|---|---|---|
| `arrow.alloc_bytes_per_row` | 1,563-1,564 | 1,398 | 1,398 |
| `arrow.alloc_x100_per_answer_byte` | 2,876-2,877 | 2,572-2,573 | 2,573 |
| `arrow.first_byte_x100` (first byte's share of one request's time) | 98 | 2 | 10 (the target: platform-bound) |
| `arrow.run_ahead_x100` (the server's work done while a client that read 1 MB waits) | 99 | 4 | 25 (the target: platform-bound) |
| `arrow.speed_x100` (one HTTP request over the raw JDBC read, same job) | 126-132 | 127-131 | 191 (Linux x86_64 CI: 169-191) |
| `arrow.concurrent_x100` (four requests at once over four single ones) | 99-102 | 26 | 50 (Linux x86_64 CI: 44-50) |
| `arrow.same_answer` (HTTP body = the in-process run's) | 1 | 1 | must be 1 |
| `arrow.capped_heap_passes` (256 MB heap) | no: 4,000,000 rows through the route, out of memory before the first byte | yes: 10,000,000 rows, 553,656,128 bytes, through the server over a socket, in 11.8 s | yes |

  The two timed rows gate on Linux x86_64 alone, pinned at the worst of four runs of the perf lane there (the
  contributor's choice, 2026-12-07, "Worst of four"; the fork's CI runs 47917731930, 47937202072, 47937206364 and 47937212028): speed 191,
  169, 189 and 172; concurrent 48, 50, 44 and 50 (Windows Server 2022: 216 and 41). The allocation rows measured the
  same on Linux and Windows as on macOS. The card bites:
  eight extra copies of the answer planted in the sink move the allocation row to 3,373, past its limit 2,830 (five
  copies cleared it by 9.5%). Two deterministic tests hold what no ratio can: two requests meet inside a route
  (`StreamedResponseTest.twoRequestsMeet`), and legend-engine's Arrow answer reaches its response in many writes
  (`PureV1ApiTest.e8_executeArrow_isWrittenAsTheRunMakesIt`). A heap reading of a held answer was 52 MB in four runs of eight and 0 in the other four (the
  JDK's direct-buffer copy and the JIT's liveness), so back pressure is counted in allocation.
- **The streamed answer.** lite's `query/run` in Arrow and legend-engine's execute in `ARROW_IPC` write each batch to
  the response as the run makes it (`LiteV1Api.Response`; the server's `LegendHttpServer.Streamed` holds the first 64
  KiB, then goes chunked). A body that ends within 64 KiB still goes whole with its length. legend-engine's zstd frame
  now states no content size; the Arrow IPC inside is byte-identical (`arrow.same_answer`; `//core:arrow_writer_test`;
  the edge's E8 tests in `//compatibility/test-runner:tests`).
- **The server's pool.** Each request on a bounded pool of platform threads (2 per core, at least 8) where every
  request ran on the JDK server's one dispatcher thread. The one race an audit of the server's shared state found, the
  LSP server's documents map, is handled one message at a time.
- **The independent audit's fixes:** an HTTP/1.0 client's answer is held whole (no chunked body there, so a cut answer
  would read as whole); the platform-bound pins at the plan's targets; the card's loosening knobs watched; a route that
  answers `written()` without a body, or with a body of its own beside one, refused by name. Its other findings are the
  plan's open items (P0 as built).
- **Measured locally:** //core:census, //core:guardrails, //compatibility/test-runner:guardrails,
  //test-runner:guardrails, the two scorecard targets, //core:core_tests_server, //core:arrow_writer_test,
  //core:core_edge_tests, //compatibility/test-runner:tests, //engine-client:lite_api_server_test; //wasm:planner and
  //wasm:engine_planner build.
- **CI (the fork's gates run 47917731930, 2026-12-07):** every lane green on Linux, Windows and Linux arm but datacube,
  whose one failure was `//wasm:engine_routes_test`: legend-engine's two Arrow answers with rows moved by decision 7's
  frame header alone (re-framed with the old header, each hashes to its old pin), re-pinned with a dated note
  (14038aa74d); datacube and perf green on Linux at that commit (run 47937202072). macOS: GitHub acquired no runner for
  most lanes in two runs (corpus_duckdb, pct_channel_b, datacube and warehouse passed there).
- **Not measured:** the full round, the database lanes, most lanes on macOS.
- **Known (the plan's open items):** a request on a kept (in-memory) database holds its session's lock while its answer
  streams, so a slow client holds that database for every other request; since decision 9 (proposed by the
  contributor, 2026-12-07, "Lock-wait timeout") the requests queued behind it are refused by name after 30 s
  (`KeptSessionWaitTest`), but each holds a pool thread for those 30 s and the pool's queue is unbounded, so about
  eight such requests within 30 s still fill the pool (the owner's review, 2026-12-07). Since decision 10 (proposed by
  the contributor, 2026-12-07, "20 sec, but make it parameterized") a streamed answer's write that makes no progress
  for `--write-stall SECONDS` (20 by default) is cut, so a stalled client lets its database go about 22 s after it
  stopped (the limit, a tick, the run's unwind), and the requests queued behind it take it (`server.WriteStall`;
  `WriteStallTest`, at one second: a client that stops reading is cut, its lock taken by the next request, no terminal
  chunk; one that reads slowly is not cut; `LiteV1PlanningTest.aFailedStreamLetsItsKeptDatabaseGo`: a real kept
  database let go when its answer's write fails). A spike on
  JDK 25's server first: the blocked write ended 8 ms after the interrupt that cut it, and the pool thread served the
  next request. Not covered: a slow client that reads holds a kept database for its whole download;
  whole answers sent in one piece (a thread held, no database), request bodies read, and
  enough clients stalled at once to hold the pool's threads, each for up to the limit. `stop()` waits for its
  handlers, 10 s at most. Held JSON answers now run concurrently (peak memory up to the pool's size of them).
- **Merged with main's CI clean sheet (f671c5f211, #166, and b9bc974688, #167; 2026-12-08):** a PR runs the lanes'
  tests in shards (`tools/ci/shards.json`), Linux only, reusing a cached result while its inputs are unchanged; macOS
  and Windows run nightly. `perf` joins the shard guard's lanes (`tools/ci/BUILD.bazel`), its two tests placed in the
  map by hand (the owner's packing times are not committed; no times from main's four recent runs reproduce the map;
  the next `tools/ci/repack.sh` places them); `//core:arrow_scorecard_test` tagged `exclusive`, as datacube's timed
  browser test is, so its timed rows are measured alone as when they were pinned. `FixtureWriteCensusTest`'s ceiling
  back to 951 (main's deletion of TsLineSpikeTest's one write made room for the scorecard's); the parser floor 3473,
  measured on the merged tree. Measured locally on macOS: //tools/ci:shards_test, //tools/ci:stage_wait_test,
  //tools/guards:shrink_only_test, :workflows_test and :ci_scripts_test, //core:census,
  //parser-equivalence:parser_parity, the two scorecard targets; main's `shrink_only.py` against main. **Not
  measured:** the timed rows in a shard (they gate on Linux x86_64, and a dispatch on the fork runs lanes, not shards).
