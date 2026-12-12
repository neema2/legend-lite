# 2026-12-12 — The Arrow scorecard's speed row reported, not gated

Must-fix 1 of the owner's side's audit of P0's pull request (#165, its record of 2026-12-11), taken there as a
follow-up "straight after the merge": `arrow.speed_x100` is measured and printed, and gated nowhere, until the nightly
has about two weeks of its own runs to pin it from.

- **Why.** The row is one HTTP request's time over the raw JDBC read of the same rows, a ratio of two wall-clock times.
  It was pinned at 191 and gated at 219 (the pin and 15%). The audit ran the timing card 32 times on Linux x86_64, 4
  cores: 190 to 221 in four runs beside other work (one over), 160 to 230 in eight with no other job running (two over,
  225 and 230), 172 to 207 in twenty that evening (none over, fourteen above the pin). The card runs in the nightly and
  on every PR labelled `run-heavy`, so a red there lands on a change that did not cause it. Those 32 runs were a 4-core
  container's; on GitHub's runner, which judges, speed has not crossed its old limit (the next item but one).
- **What moved.** `ArrowScorecardTest.PINS` and `TOLERANCE_PERCENT` lose their `arrow.speed_x100` entries, with a dated
  note in `PINS`. No pin was added or raised. The row stays in `TIMED`, so the timing card still measures it and still
  fails if it is missing; a row with no pin prints its gate as "reported" (the card's code, as P0 wrote it). The other
  three timing rows held in all 32 runs and stay gated: first byte 10 (limit 12), run-ahead 25 (limit 27), concurrent 50
  (limit 57). The pins of the PR's card (allocation per row, per answer byte, the capped heap) are untouched.
- **On the runner that judges, concurrency is the row nearest its limit** (the independent audit of this change,
  2026-12-12, should-fix 1; put to the user, as a pin moves up or out only on their word). The card's first five runs on
  this repository's CI since P0 merged, read from each run's artifact `linux-lane-extra-02`:

  | Run | Speed (no gate now) | Concurrent (limit 57) | First byte (limit 12) | Run-ahead (limit 27) |
  |---|---|---|---|---|
  | 48907816662, a PR | 165 | 56 | 9 | 7 |
  | 48911195194, a PR | 193 | 55 | 7 | 7 |
  | 48913396420, a PR | 167 | 50 | 8 | 7 |
  | 48939972720, the nightly on `main` | 165 | 52 | 8 | 7 |
  | 48968576106, a PR | 171 | 51 | 9 | 7 |

  With the fork's four runs (speed 191, 169, 189, 172; concurrent 48, 50, 44, 50), speed there is 165 to 193 in nine
  runs, never over 219: the crossings were the 4-core container's. Concurrency is 50 to 56 in this repository's five
  runs and 44 to 50 in the fork's four. The audit's own runs at this change's commit, in that container, by the cores
  given to the test: with 4, six runs passed (speed 168 to 183, concurrent 32 to 41, first byte 8 to 9); with 3
  (`taskset -c 0-2`), three passed (156 to 166, 44 to 46, 8 to 9); with 2, three failed (166 to 170; concurrent 58, 60,
  67; first byte 12, 13, 13). So concurrency and first byte follow the machine's cores and speed is the steadiest of the
  three; why GitHub's runner reads between two and three cores' worth is not known. CI retries a failed test once
  (`.bazelrc`, `test:ci --flaky_test_attempts=2`), so one crossing reads as flaky and two as red.
- **What ran**, in a cloud session, Linux x86_64, 4 cores, on the change's commit:
  `bazel test //core:arrow_scorecard_test //core:arrow_scorecard_heap_test //tools/guards/...`, 15 of 15 passed;
  `bazel test //core:arrow_scorecard_timing_test` alone, passed, printing

  | Row | Measured | Pin | Gate | Target |
  |---|---|---|---|---|
  | `arrow.first_byte_x100` | 8 | 10 | <= 12 | P0: 10 or less (the answer streams) |
  | `arrow.speed_x100` | 206 | - | reported | P2: lite's ADBC pull as the reference, 130 or less |
  | `arrow.concurrent_x100` | 27 | 50 | <= 57 | P0: 60 or less (requests overlap) |
  | `arrow.run_ahead_x100` | 11 | 25 | <= 27 | P0: 25 or less (the server waits on its client) |

  and `tools/guards/shrink_only.py --base origin/main` (51 pins in 24 files): passed, as it flags an entry added or
  raised, not one removed.
- **Next.** A later change pins speed again from the nightly's history: it restores the row's entry in both `PINS`
  and `TOLERANCE_PERCENT` (with `PINS` alone the card fails in `limit`, and only where it gates, the nightly's timing
  card, so no PR's own lanes would show it). The row's reference (the raw JDBC read) and its target are the serving
  path's to revisit when DuckDB is read another way. The concurrency row's margin on GitHub's runner is the user's to
  rule (above). The re-pin also takes two comments in `ArrowScorecardTest`'s `PINS` note that this change's second
  audit round left for it (a Java comment alone would have needed a third round): the quoted line "report
  `arrow.speed_x100` without gating ..." is the fix #165's audit record names, which the owner's word there takes as the
  owner's side's follow-up, not the owner's word itself; and the note's path to this entry is split over two lines.
