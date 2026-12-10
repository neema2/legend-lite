# D2, `//core:seam_benchmark_small_heap`: the root cause (worker D, 2026-12-10)

## 1. Root cause

The benchmark runs every path for one database on **one connection** to one in-memory H2 database. Path 5 ("csv whole
text in one value") is meant to run out of memory under the 256 MB heap: its design record says so
(`docs/gates/log/2026-10-18-the-plan-and-the-result-the-8-measurement-the-seam-s-cost.md`, table 2: "H2 lazy ... 5 the
whole CSV text ... H2 itself out of memory"; "the whole text and the plain-H2 paths are recorded, never asserted"), and
`SeamBenchmark.run` measures it with `mustDrain = false` ("whether it drains is the measurement, never the test"). But
on an out-of-memory error **H2 shuts its own database down**: `org.h2.command.Command` (2.5.252, the build's H2) catches
`ErrorCode.OUT_OF_MEMORY` and calls `database.shutdownImmediately()`. (`Command` also catches an `OutOfMemoryError`
itself and makes it that error code, lines 211-218 and 314-317, where it also shuts the database down itself.)
`Database.shutdownImmediately` sets `closing`, removes the database's name from the engine (a new connection to that
name opens a fresh database), closes the store (`closeFiles()`) and puts `powerOffCount` back to 0, so the connection
already open still answers a statement that touches no stored table (the paths' `bench` is a view over `SYSTEM_RANGE`:
path 1' drained after path 5's error), and one that touches the store is refused, "The database has been closed"
(`mvstore/db/Store.java` 161-163; path 6 on; what in path 6 touches the store was not traced). Corrected 2026-12-10
after the orchestrator's landing audit of #185; this paragraph first said only that H2 shuts down. On 2026-10-18 nothing
ran after path 5, so the run was green. Commit `feb7c13bb` (2026-11-01, "The product path's payoff measured ...") added
`SeamBenchmark.product`, the product's paths (1', 6, 7, 8, 9, 10), run after `run` on the **same connection** and
asserted (`mustDrain = true` for H2 lazy) in the small-heap run too. On H2 lazy they now meet the database path 5
closed: `6 product runner ... (again, beside 1') ==> expected: <drained> but was: <DataError: The database has been
closed [90098-252]>`. The 2026-11-01 record measured only the 2 GB run, so the small-heap target has been red since that
commit (found by reading and by the experiment, not verified by building `feb7c13bb^` and `feb7c13bb`). The product is
not at fault: with path 5 out of the way, every H2 lazy product path drains at 78 MB.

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
- **The plain-H2 case** (`h2`, not lazy) buffers each result whole: paths 4, 5 and 1' each fail with their own
  `Out of memory`, and path 4's has already shut the database down, so the product's paths 6 to 10 all print "The
  database has been closed". It is never asserted (`mustDrain = false`, "what fails here is the finding"), so it
  does not make the target red. (Corrected 2026-12-10: this line first said it "fails out of memory on every path".)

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

On plain (not lazy) H2 no path's outcome moves (its wall times and peaks do, run to run). **Corrected 2026-12-10** (the
orchestrator's landing audit of #185, checked against the night's job 148830621353): this section first said path 5
there had printed "The database has been closed" before the fix. It had not: it printed its own `Out of memory` before
and after. What stays, before and after the fix, is that plain H2's product paths (6 to 10) meet a database path 4's
out-of-memory error has already shut down. They are unasserted, so the 2026-11-01 finding ("the product on H2 buffers
whole") never prints as its own error on plain H2 under the small heap.

Follow-up (2026-12-10, `claude/heavy-d2-followup`): path 5's own database is now opened and set up before the
path's clock starts (only the query is timed; the peak heap leaves out the garbage of opening it, but still counts
both databases' live objects), and it is closed if its setting up throws (`SeamBenchmark.TextDatabase.apart(connect,
setUp)`). A setting up or closing that fails now fails the test, as the harness's error, where before it was
printed as path 5's outcome; neither happens on H2 2.5.252.
