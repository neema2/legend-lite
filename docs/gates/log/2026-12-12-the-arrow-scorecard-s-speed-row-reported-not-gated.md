# 2026-12-12 — The Arrow scorecard's speed row reported, not gated

Must-fix 1 of the owner's side's audit of P0's pull request (#165, its record of 2026-12-11), taken there as a
follow-up "straight after the merge": `arrow.speed_x100` is measured and printed, and gated nowhere, until the nightly
has about two weeks of its own runs to pin it from.

- **Why.** The row is one HTTP request's time over the raw JDBC read of the same rows, a ratio of two wall-clock times.
  It was pinned at 191 and gated at 219 (the pin and 15%). The audit ran the timing card 32 times on Linux x86_64, 4
  cores: 190 to 221 in four runs beside other work (one over), 160 to 230 in eight with no other job running (two over,
  225 and 230), 172 to 207 in twenty that evening (none over, fourteen above the pin). The card runs in the nightly and
  on every PR labelled `run-heavy`, so a red there lands on a change that did not cause it.
- **What moved.** `ArrowScorecardTest.PINS` and `TOLERANCE_PERCENT` lose their `arrow.speed_x100` entries, with a dated
  note in `PINS`. No pin was added or raised. The row stays in `TIMED`, so the timing card still measures it and still
  fails if it is missing; a row with no pin prints its gate as "reported" (the card's code, as P0 wrote it). The other
  three timing rows held in all 32 runs and stay gated: first byte 10 (limit 12), run-ahead 25 (limit 27), concurrent 50
  (limit 57). The pins of the PR's card (allocation per row, per answer byte, the capped heap) are untouched.
- **What ran**, in a cloud session, Linux x86_64, 4 cores, on the change's commit:
  `bazel test //core:arrow_scorecard_test //core:arrow_scorecard_heap_test //tools/guards/...`, 15 of 15 passed;
  `bazel test //core:arrow_scorecard_timing_test` alone, passed, printing

  | Row | Measured | Pin | Gate |
  |---|---|---|---|
  | `arrow.first_byte_x100` | 8 | 10 | <= 12 |
  | `arrow.speed_x100` | 206 | - | reported |
  | `arrow.concurrent_x100` | 27 | 50 | <= 57 |
  | `arrow.run_ahead_x100` | 11 | 25 | <= 27 |

  and `tools/guards/shrink_only.py --base origin/main` (51 pins in 24 files): passed, as it flags an entry added or
  raised, not one removed.
- **Next.** A later change pins speed again from the nightly's history. The row's reference (the raw JDBC read) and its
  target are the serving path's to revisit when DuckDB is read another way.
