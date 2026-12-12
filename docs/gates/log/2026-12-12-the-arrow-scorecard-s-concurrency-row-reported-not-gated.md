# 2026-12-12 — The Arrow scorecard's concurrency row reported, not gated

The serving path's D19 (`docs/records/serving-path-2026-12-11/PLAN.md`, section 9), ruled by the user on the
baseline's table: `arrow.concurrent_x100` is measured and printed, and gated nowhere. What it guarded is asked
without a clock by a test on every PR.

- **Why.** The row is four requests at once, their time over the same four one after another, times 100: 100 is a
  server that answers one request at a time. It was pinned at 50 and gated at 57 (the pin and 15%). The serving
  path's baseline (`docs/records/serving-path-2026-12-11/HOMEWORK.md`, section 13) read it beside a floor, the raw
  JDBC read of the same rows four at once with no server in the way:

  | Where | The product | The floor (JDBC read, no server) | DuckDB's own Arrow export |
  |---|---|---|---|
  | a 4-core container, three runs | 32 to 33 | 29 to 32 | 58 to 63 |
  | GitHub's runner (4 processors on 2 cores), two runs | 50 and 53 | 52 and 58 | 69 and 75 |

  So the ratio reads the machine's cores and not the server: the floor reads what the product reads, and on the
  runner that judges the floor itself crossed the limit of 57. It also points the wrong way for what comes next: the
  export moves six to eight times the rows a second and scores worse, so a cheaper read (the serving path's step 8)
  should raise the ratio.
- **The user's word.** The baseline was reported to them with a table of proposed targets, whose row for this ratio
  read "none; stop gating it", and the question "Do you approve taking the gate off the concurrency row, adopting the
  targets in the table, and merging PR #261 once its audit passes and its CI is green?" Their answer, 2026-12-12:
  "Agree with table". (A pin moves up or out only on their word: the speed row's entry of this date left this one
  to them.)
- **What moved.** `ArrowScorecardTest.PINS` and `TOLERANCE_PERCENT` lose their `arrow.concurrent_x100` entries, with
  a dated note in `PINS`. No pin was added or raised. The row stays in `TIMED`, so the timing card still measures it
  and still fails if it is missing; a row with no pin prints its gate as "reported". Its printed target is now "none:
  it reads the machine's cores". First byte and run-ahead stay gated; the PR's card (allocation per row, per answer
  byte, the capped heap) is untouched.
- **What holds the yes-or-no now.** `ServerOverlapTest` (new, in `//core:core_tests_server`: every PR, on Linux,
  and every platform in the nightly): a first request waits on a latch inside its route, a second is sent once the
  first is known to be there, and it must be answered while the first is still held. A server that answers one
  request at a time never answers the second. No timing decides it: its waits are bounds that end a failing run.
- **What it does not hold.** The test asks the server's dispatch, through a route of its own. The row timed four real
  `query/run` answers, so it would also have read 100 for a query path that ran one at a time behind a lock of its
  own. That case is gated nowhere now: it shows only in the row's reported number, until step 8's rows (below).
- **What ran**, in a cloud session, Linux x86_64, 4 cores, on the change's commit:
  `bazel test //core:core_tests_server --test_filter=ServerOverlapTest` (1 test, passed);
  `bazel test //core:arrow_scorecard_test //core:arrow_scorecard_heap_test //tools/guards/...`, 15 of 15 passed
  (`//tools/guards:shrink_only_test` among them: it flags an entry added or raised, not one removed);
  `bazel test //core:arrow_scorecard_timing_test` alone, passed, printing

  | Row | Measured | Pin | Gate | Target |
  |---|---|---|---|---|
  | `arrow.first_byte_x100` | 11 | 10 | <= 12 | P0: 10 or less (the answer streams) |
  | `arrow.speed_x100` | 210 | - | reported | P2: lite's ADBC pull as the reference, 130 or less |
  | `arrow.concurrent_x100` | 38 | - | reported | none: it reads the machine's cores (the serving path's baseline) |
  | `arrow.run_ahead_x100` | 10 | 25 | <= 27 | P0: 25 or less (the server waits on its client) |

- **Next.** The serving path's step 8 replaces the speed and concurrency rows with two ratios to a floor measured in
  the same run (a request against DuckDB's own Arrow export, and rows a second at four at once against the same):
  the baseline's table, the user's targets. Until then both are the nightly's to report.
