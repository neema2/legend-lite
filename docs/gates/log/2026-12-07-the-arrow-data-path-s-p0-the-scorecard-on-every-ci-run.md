# 2026-12-07 — The Arrow data path's P0: the scorecard on every CI run, the answer streamed, the server's thread pool

Branch `claude/byte-stream-arrow-plan-643271`; the plan `docs/ARROW_DATA_PATH_PLAN_2026_12_06.md` (sections 3 and 4);
commits 33a8180c2f (the scorecard) and 40f17ff24f (the streamed answer and the pool), a029bd9b6c and 72263a1552 before
the branch was rebased onto main (the last item below). Proposed by the contributor 2026-12-07, and accepted by the
owner 2026-12-09 in the review of the pull request (the plan's section 5 gives each ruling in the owner's words):
decision 2 (the JDK server now, Jetty after spike S4), 4 (a failure after the answer's first bytes cuts it short, no
terminal chunk), 7 (legend-engine's ARROW_IPC zstd frame states no content size), 8, 9 (accepted "as a stopgap") and 10.
The scorecard's timing rows moved to the nightly on 2026-12-10, by the same review, and decision 9's 30 s wait was
dropped the same day, proposed by the contributor and agreed by the owner on the pull request, 2026-12-11 (comment
`7631557549`: "Decision 9: the 30-second wait stays dropped"; below, "Decision 9 revisited").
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
  contributor's choice, 2026-12-07, "Worst of four", awaiting the owner's ruling; the fork's CI runs 47917731930,
  47937202072, 47937206364 and 47937212028): speed 191, 169, 189 and 172; concurrent 48, 50, 44 and 50 (Windows Server
  2022: 216 and 41). The allocation rows measured the same on Linux and Windows as on macOS. The card bites:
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
  (14038aa74d, 345244abd7 since the rebase); datacube and perf green on Linux at that commit (run 47937202072). macOS:
  GitHub acquired no runner for most lanes in two runs (corpus_duckdb, pct_channel_b, datacube and warehouse passed
  there).
- **Not measured:** the full round, the database lanes, most lanes on macOS.
- **Known (the plan's open items):** a request on a kept (in-memory) database holds its session's lock while its answer
  streams, so a slow client holds that database for every other request; decision 9 (proposed by the contributor,
  2026-12-07, "Lock-wait timeout"; accepted by the owner 2026-12-09 as a stopgap) refused the requests queued behind it
  by name after 30 s, each holding a pool thread for those 30 s with the pool's queue unbounded, so about eight such
  requests within 30 s still filled the pool (the owner's review, 2026-12-07); its wait was dropped on 2026-12-10
  (below, "Decision 9 revisited"). Since decision 10 (proposed by the contributor, 2026-12-07, "20 sec, but make it
  parameterized"; accepted by the owner 2026-12-09) a streamed answer's write that makes no progress for `--write-stall
  SECONDS` (20 by default) is cut, so a stalled client lets its database go about 22 s after it stopped (the limit, a
  tick, the run's unwind), and the requests queued behind it take it (`server.WriteStall`; `WriteStallTest`, at one
  second: a client that stops reading is cut, its lock taken by the next request, no terminal chunk; one that reads
  slowly is not cut; `LiteV1PlanningTest.aFailedStreamLetsItsKeptDatabaseGo`: a real kept database let go when its
  answer's write fails). A spike on JDK 25's server first: the blocked write ended 8 ms after the interrupt that cut it,
  and the pool thread served the next request. Not covered: a slow client that reads holds a kept database for its whole
  download; whole answers sent in one piece (a thread held, no database), request bodies read, and enough clients
  stalled at once to hold the pool's threads, each for up to the limit. `stop()` waits for its handlers, 10 s at most.
  Held JSON answers now run concurrently (peak memory up to the pool's size of them).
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
- **The owner's review of 2026-12-09, and what it moved (2026-12-10).** The owner accepted decisions 2, 4, 7, 8, 9 and
  10, the server's thread pool ("A bounded queue that answers 'busy, retry later', per-database limits and a separate
  pool for control routes are wanted, together, in the follow-up (#171), not in this PR"), the guard changes ("the six
  `CodeShapeGuardrailTest` entries, the `EdgeOnlyMembersTest` entry, the `JavaEvalLedgerTest` register entry for
  `WriteStall.java`, and the perf tests placed by hand in the shard map"), the scorecard lane ("accepted, with the
  change in item 2") and the plan as a draft (only P0 as built is of record; P1 to P6 are to be reconciled with #171).
  Its four items:
  1. Main merged (6462a4c4a7). Since #168 the shard guard reads every platform's map: the perf lane's two tests
     placed by hand in `shards-macos.json`, `shards-windows.json` and `shards-linux-arm.json` beside
     `//core:arrow_writer_test`. Merged again at 699b3993e2 (main's "Bazel judges", #188, repacked the nightly's map):
     the timing test placed by hand once more beside `//core:seam_benchmark`; nothing else conflicted. Merged a third
     time at 8348b1f92b (#199 to #201: Bazel 9.3.3, the known reds emptied, the nightly's map repacked again): the same
     placement, by hand; nothing else conflicted.
  2. The scorecard split: "Gate PRs on the measures that repeat; move the timing measures to the nightly" ("first byte
     measured up to 11% against its 12% gate on Linux, so as a PR gate it would turn unrelated PRs red"). Every PR's
     card (`//core:arrow_scorecard_test`, lane perf): the two allocation rows and `arrow.same_answer`, with the planted
     copies that bite; `//core:arrow_scorecard_heap_test`, the 256 MB heap. The nightly's
     (`//core:arrow_scorecard_timing_test`, `ArrowScorecardTimingTest`; `//gates:nightly_reports` and `//gates:heavy`,
     placed by hand in `shards-linux-nightly.json`, `exclusive`): first byte, run-ahead, speed and concurrency, gated on
     Linux x86_64, printed elsewhere, after the warm-up they had as one card (the planted copies' five in-process runs,
     the allocation rows' five, the same answer's one, one request over HTTP). No per-push PR shard runs it; a PR
     labelled `run-heavy` runs the nightly's extra lanes, and it with them (put to the owner). One `PINS` for both; no
     pin, tolerance or slack moved (`TIMED` grew by two rows, each with its dated line). Proposed by the contributor,
     awaiting the owner's ruling: `arrow.same_answer` and the bite stay on the PR's card, as they are exact; and the
     PR's card is no longer `exclusive`, as no timed row is left on it (its rows count its own thread's allocation; it
     measured its pins with other tests running beside it). Measured on macOS arm64: the PR's card 1,398 and 2,573
     against pins 1,398 and 2,573, the same answer; the timing card printed first byte 2, speed 126 (130 after the
     warm-up of the review's fix), concurrent 26, run-ahead 4. Not measured: the timing card on the nightly's Linux
     runner, which may be a larger runner than the standard one its pins were taken on.
  3. `--write-stall` refused by name at 30 s or more, at 0 or less, and for a number too large to be a long (which
     overflowed `Duration.toNanos()` before): "The limit must stay under the 30 s a request waits for an in-memory
     database". The ceiling is `WriteStall.CEILING`; since the 30 s wait is gone (below), it bounds how long one
     stalled client holds its database (the limit, a tick, the unwind).
  4. The plan's top note, section 5 and P0 as built, this entry and the code comments that said "proposed" record the
     rulings above, each in the owner's words.
- **Decision 9 revisited, 2026-12-10: the 30 s wait dropped,** proposed by the contributor and agreed by the owner, as
  the contributor reports (not yet in the pull request's thread). `exec.Sessions` and `exec.SystemDatabase` are main's
  again: a request that finds a kept database or the system catalog's turn held waits for it, as before P0;
  `KeptSessionWaitTest` is deleted, and `Sessions.LOCK_WAIT_SECONDS` with it. The write deadline (decision 10) frees a
  stalled client's database about 22 s after it stopped at the default (the proposal: "The 20 s --write-stall cut alone
  frees a stalled client's database"); the wait also refused requests queued behind work that was slow but moving ("a
  legitimately slow query or data load on a held database", the owner's review, 2026-12-07, item 2). What it bounded
  returns, left to #171 then and to the serving path now: a client that reads slowly holds a kept database for its whole
  download, the requests queued behind it hold pool threads as long, and once they fill the pool every route waits,
  `/health` included (the same review, item 1); a connection per read does not lift it ("a connection per read for
  in-memory databases isn't planned for now": the owner on the pull request, 2026-12-11), and the serving path bounds it
  another way (`docs/designs/2026-12-11-serving-path.md`). `--write-stall` keeps its bound, more than 0 and less than
  30: its reason in item 3, the 30 s wait, is gone, and the number stays 30 (the contributor's choice, 2026-12-10;
  merged as built, the owner on the pull request, 2026-12-11: "The four proposals and the `run-heavy` behaviour merge
  as built").
- **Rebased onto main 0f0a4a12c9, 2026-12-11, at the contributor's word:** the branch's 23 commits replayed in order on
  main and its six merges of main dropped; the pull request's branch force-pushed, with a lease on bd3b3bbe97. Each
  commit keeps its message, as written then (they say docs/GATES.md for this file, and name the merges), and its author.
  Its tree is main's with the commit's own changes; where main and P0 both changed a file, it is main's with P0's edits,
  fitted the same way in every commit from the one that brought the edit, so the last commit's tree is the one a merge
  would have given: the perf lane in main's sorted lane lists and in `//gates:lanes_every_platform` (main's suite for
  macOS, Windows and Linux arm64 since PR 5 of CI where Bazel judges, so those platforms run it each night, as they did
  before); the timing test in `//gates:heavy` (the two server tests beside it there went to main's `servers` lane) and
  `nightly_reports`; the shard maps main's, the perf lane's two tests placed by hand beside `//core:arrow_writer_test`
  (shard-13 of the PR map, and in each platform's map) and the timing test beside `//core:seam_benchmark` (extra-02 of
  the nightly's), each unmeasured at its 30 s and each shard's estimate raised as `tools/ci/shards.py` would (30 s over
  the shard's parallelism); `FixtureWriteCensusTest`'s ceiling main's 953, held, the system census's total 949 with the
  scorecard's write (main's 948: since the fork main took out more writes than TsLineSpikeTest's one that the 951 note
  above names, and #212 added two); the parser ratchets main's per-file ones with P0's two entries
  (ArrowScorecardTest.java 5, new; PureV1ApiTest.java 6 -> 12); P0's GATES entry in this file from its first commit
  (main keeps the log one file an entry), and the perf lane's row, missing until now, in docs/GATES.md. The commits
  cited above, before and after: a029bd9b6c is 33a8180c2f, 72263a1552 is 40f17ff24f, 14038aa74d is 345244abd7; the CI
  runs cited ran on the old ones. Measured locally on macOS on the rebased tree: //tools/ci:shards_test,
  :heavy_groups_test and :night_test; //tools/guards:lanes_sorted_test, :workflows_test, :ci_policy_test,
  :ci_scripts_test, :shrink_only_test and :shrink_only_check; //core:census (the system census within its 953),
  //core:guardrails, //compatibility/test-runner:guardrails, //parser-equivalence:update_ratchets_test, both scorecard
  targets and //core:core_tests_server. Not measured: CI on the rebased branch, and the timing card.
