# Side parity held: the measure's counts as pins that only go down (2026-12-12)

Not yet signed off.

Builds on the side-parity measure (`com.legend.sideparity.SideParity`, its record
`docs/records/side-parity-2026-12-10/RESULTS.md`), which is on PR 207's branch and not on `main` as this is written.
This design starts after PR 207 lands.

## The problem
- **The measure is run by hand, and its counts are held by nothing.** It answers, for each side of each assert: does
  the test send the statement the product would send? Today a change that makes a test part from the product turns
  no test red: the PCT ledger and the corpus's rosters judge a test's verdict, not which statement produced it.
- **The work that should bring the counts down has no number to finish against.** The fold design
  (`docs/designs/2026-12-12-one-fold-rule.md`, PR 256) and the later decisions on instances and graphs each claim to
  close part of the gap; nothing records that they did, or stops the gap reopening.

The counts today, under the host judge (the record's numbers; the checks below reproduced them byte for byte):

| What is counted | PCT | Corpus, DuckDB | Corpus, H2 |
|---|---|---|---|
| Sides for which the test plan holds the product's statement nowhere (DIFFERENT) | 106 | 1,054 | 941 |
| Sides the product's plan wrote and the test sends a statement for (CONSTANT_DIFFERENT) | 1 | 0 | 0 |
| Tests whose plan holds no statement of the body's own, where the product would send one or refuses | 19 | 1 | 2 |
| Sides the compiler folded, so that no database answers them | 155 | 137 | 137 |

## The rulings it rests on
The user, 2026-11-29 (`docs/decisions/equality-rule.md`): "the tests actually reflect and TEST what the
product/platform actually does not its own implementation of what the product does". G9, a guard for every goal.
AGENTS.md: guard files are load-bearing, and a pin moves only with a dated note; "what judges a change is the tests'
answers and the product's SQL size pins, which only go down"; a PR never adds a known red. A new pin is the user's
word, which is why this is a design.

## The approach
One new guard, in three tests, one a lane: PCT, the corpus on DuckDB, the corpus on H2.

1. **Each test runs the measure under the host judge and holds the four counts above to dated constants in the
   test,** exactly: a count above its pin fails, and so does one below it until the constant is lowered, so the pin
   is always the live number and every improvement shows in a diff as a pin going down. Twelve pins.
2. **A failure names how to find the side.** The measure's output is the same bytes run to run, so the diff of its
   rows on `main` and on the branch is the sides that changed; the failure prints the count and those two commands.
3. **The tests join the per-push gates** beside their suites' lanes. A rise needs a dated note naming the cause, as
   for any pin. One cause is legitimate and expected: a body the test door newly plans brings its sides with it (H2
   refuses 306 bodies today).

Why nothing existing can hold it: `SideParityTest` tests the measure on small bodies written in the test;
`ConstantPlanParityTest` covers the constants one rule admits; the ledgers and rosters judge verdicts. Why constants
in the tests and not the generated ratchet files: spec's generator is built on every push and the corpus measure
costs two minutes a lane, and spec's own rule keeps ceilings "hand-owned in Java with their dated reasons".

## What it will not do
- **It fixes nothing.** The counts go down by the fold design's steps and by later decisions; this only holds them.
- **No pin on the database judge's counts** (its one statement for a batch never holds the product's statement
  apart, by design), **none on the sides the product's planner refuses** (228 on the corpus on DuckDB: the reach of
  the product's query door, not the test's faithfulness), **none on the bodies the test door refuses** (the rosters and
  the ledger hold those).
- **No list of every differing side** (about 2,100 rows over the three lanes): the run-to-run diff names a new one.
- It is no known red: it starts green, at today's numbers.

## The proof
Done, on PR 207's branch (`8a1f42b8`) and on a scratch merge of it into `main` at `9db5e751`:
- **The measure repeats exactly.** Its rows were byte for byte the same in two PCT runs (both judges) and in three
  runs of each corpus lane, one of them on the later base.
- **It is cheap.** PCT, both judges: 23 seconds. The corpus: 1 minute 56 seconds on DuckDB, 1 minute 48 on H2 (four
  cores, built beforehand). All three plan and send nothing of a body's.
- **It runs as an ordinary test.** A temporary test of the PCT lane, never committed, passed under `bazel test` in
  12.8 seconds, reading 106, 1 and 19 (and the 70 test plans with no statement). It did not read the folded sides.

Not checked, and the PR must show each: the corpus lanes as tests (they ran as programs, with the corpus lanes' own
inputs); that the counts are the same on macOS, Windows and Linux arm64 (the nightly's first run shows it; a platform
that differs comes back to the user before any pin is loosened); the tests' time on CI's runners.

## Tier and landing
Tier 2: a guard and CI's lanes. One PR, after PR 207. **The sign-off is asked for:** the twelve pins at the numbers
the PR measures on its base; a rise by a dated note (the stricter form, a rise only on the user's word as for
`OneEqualityLedgerTest`, is the user's to choose here; not recommended while the test door still refuses bodies); and
three tests added to every push.
