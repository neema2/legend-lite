# D2, `//core:seam_benchmark_small_heap`: the root cause (worker D, 2026-12-10)

## 1. Root cause

The benchmark runs every path for one database on **one connection** to one in-memory H2 database. Path 5 ("csv
whole text in one value") is meant to run out of memory under the 256 MB heap: its design record says so
(`docs/gates/log/2026-10-18-the-plan-and-the-result-the-8-measurement-the-seam-s-cost.md`, table 2: "H2 lazy ... 5 the
whole CSV text ... H2 itself out of memory"; "the whole text and the plain-H2 paths are recorded, never asserted"), and
`SeamBenchmark.run` measures it with `mustDrain = false` ("whether it drains is the measurement, never the test").
But on an out-of-memory error **H2 shuts its own database down**: `org.h2.command.Command` (2.5.252, the build's H2)
catches `ErrorCode.OUT_OF_MEMORY` and calls `database.shutdownImmediately()`. On 2026-10-18 nothing ran after path
5, so the run was green. Commit `feb7c13bb` (2026-11-01, "The product path's payoff measured ...") added
`SeamBenchmark.product`, the product's paths (1', 6, 7, 8, 9, 10), run after `run` on the **same connection** and
asserted (`mustDrain = true` for H2 lazy) in the small-heap run too. On H2 lazy they now meet the database path 5
closed: `6 product runner ... (again, beside 1') ==> expected: <drained> but was: <DataError: The database has been
closed [90098-252]>`. The 2026-11-01 record measured only the 2 GB run, so the small-heap target has been red since
that commit. The product is not at fault: with path 5 out of the way, every H2 lazy product path drains at 78 MB.

## 2. Evidence

- **The failing run** (job 148830621353, both attempts) and **locally on main `caa99b35`**
  (`bazel test //core:seam_benchmark_small_heap --jobs=3 --local_test_jobs=2`, FAILED, exit 3), the same lines:
  H2 lazy path 4 drained (77 MB), path 5 `Out of memory` (peak 362 MB), path 1' drained, path 6 `The database has
  been closed`, the assertion above. DuckDB's path 5 fails as designed (`Java heap space` inside the driver) without
  closing anything, and all of DuckDB's product paths drain.
- **H2's own code**: `org/h2/command/Command.java` in `h2-2.5.252-sources.jar`, lines 227-231 and 326-330:
  `if (s.getErrorCode() == ErrorCode.OUT_OF_MEMORY) { callStop = false; database.shutdownImmediately(); throw e; }`.
- **The experiment** (a temporary switch, not committed: path 5 skipped on H2 under the small heap): the target
  PASSED (exit 0, 357.8 s). H2 lazy paths 4, 1', 6, 6, 7, 8, 10 and 9 all drained, peak 77 to 78 MB.
- **When**: `git log -S'SeamBenchmark.product'` names `feb7c13bb` (2026-11-01) as the commit that put the product's
  paths after path 5 on the same connection. Before it, the 2026-10-18 record has the small-heap target PASSED in
  222 s. Found by reading and by the experiment, not by building `feb7c13bb^`; that can be run if wanted.
- **Already known for another path**: `SeamBenchmark.product` keeps path 2' off the small-heap run for the same
  reason ("on H2 as our sessions open it the retired wire's shape runs out of memory and closes the database
  (measured 2026-11-01), so it runs only where a session streams"). Path 5 was not given the same care.
- **The plain-H2 case** (`h2`, not lazy) fails out of memory on every path and closes its database too, but it is
  never asserted (`mustDrain = false`, "what fails here is the finding"), so it does not make the target red.

## 3. The proposed fix (for the user's choice)

The design record already rules what the run is meant to show: the streaming paths drain within 256 MB, and the
whole text is measured, expected to run out. So path 5's out-of-memory error is expected. What is wrong is that it
takes the database away from the paths after it. Options:

- **(a) Run path 5 apart (recommended)**: path 5 on H2 gets its own in-memory database (a second `jdbc:h2:mem:`
  with the same `bench` view), so its shutdown closes only that one. Every path's measurement and order stay, and no
  later path can depend on path 5 again.
- **(b) Run path 5 last**: move it after the product's paths on the same connection, as 2' already sits after them.
  Smaller, but it depends on order.
- **(c) Leave path 5 out of the small-heap run on H2**: its result is already recorded (2026-10-18) and
  will not change.

## 4. What moves

No product answer, no baseline, no ledger, no register row. The benchmark's printed lines for H2 lazy gain the
product paths' numbers under 256 MB (drained, about 78 MB), which it has not printed since 2026-11-01. When the fix
lands, the known-red entry for `//core:seam_benchmark_small_heap` can come off (the CI session or the user takes it
off).

## 5. For the user's ruling

- Confirm what the small-heap run is meant to show. The 2026-10-18 record says: the streaming paths (and since
  2026-11-01 the product's paths) must drain within 256 MB; the whole text is measured, expected not to drain.
- Choose (a), (b) or (c).

## 6. The ruling and the fix (2026-12-10)

The user, 2026-12-10, through the orchestrator: "D2 yes/okay". The small-heap run's purpose is confirmed (the
streaming and product paths drain within 256 MB; the whole text is measured, expected not to), and option (a) is
taken: path 5 runs on an in-memory H2 database of its own, opened for that path alone and closed after it
(`SeamBenchmark.TextDatabase.apart`; DuckDB's path 5 stays on its connection, `TextDatabase.same`).

One printed line changes meaning, never asserted: on plain (not lazy) H2, path 5 now reports its own out-of-memory
error. Before, it reported "The database has been closed", because path 4 had already run out and closed the
database. Its answer is now its own.
