# Side parity held: the measure's counts as pins that only go down (2026-12-12)

Not yet signed off.

Builds on the side-parity measure (`com.legend.sideparity.SideParity`, its record
`docs/records/side-parity-2026-12-10/RESULTS.md`), which is on PR 207's branch and not on `main` as this is written.
This design starts after PR 207 lands. The decisions that would bring its pins down are one sheet,
`docs/records/side-parity-held-2026-12-12/DECISIONS.md`.

## The problem
- **The measure is run by hand, and its counts are held by nothing.** It answers, for each side of each assert it
  reads (an assert at a statement's root): does the test send the statement the product would send? Today a change
  that makes a test part from the product turns no test red: the PCT ledger and the corpus's rosters judge a test's
  verdict, not which statement produced it.
- **The work that should bring the counts down has no number to finish against.** The fold design
  (`docs/designs/2026-12-12-one-fold-rule.md`, PR 256) and the decisions on the sheet each claim to close part of the
  gap; nothing records that they did, or stops the gap reopening.

The counts today, under the host judge (the record's numbers; the checks below reproduced them byte for byte):

| What is counted | PCT | Corpus, DuckDB | Corpus, H2 |
|---|---|---|---|
| Sides for which the test plan holds the product's statement nowhere (DIFFERENT) | 106 | 1,054 | 941 |
| Sides the product's plan wrote, where the test sends a statement or its judge reads the side another way (CONSTANT_DIFFERENT) | 1 | 0 | 0 |
| Tests whose plan holds no statement of the body's own, where the product would send one or refuses | 19 | 1 | 2 |

## The rulings it rests on
The user, 2026-11-29 (`docs/decisions/equality-rule.md`): "the tests actually reflect and TEST what the
product/platform actually does not its own implementation of what the product does (except the java host which is
exactly explicitly that carved out exception as a check on the product)". Under the host judge the exception is the
comparison in Java; the statement each side sends is the product's or it is not, which is what is counted. G9, a
guard for every goal. AGENTS.md: guard files are load-bearing, and a pin moves only with a dated note; "what judges a
change is the tests' answers and the product's SQL size pins, which only go down"; a PR never adds a known red. A new
pin is the user's word, which is why this is a design.

## The approach
One new guard, in three tests, one a lane: PCT, the corpus on DuckDB, the corpus on H2.

1. **Each test runs the measure under the host judge and holds the three counts above to dated constants in the
   test,** exactly. Nine pins. The third count is not one the measure prints: the test derives it from the rows.
2. **A rise fails, and needs a dated note naming its cause.** The pins join the shrink-only check's list
   (`tools/guards/shrink_only.py`, WATCHED), so a raised constant with no dated note fails by itself; joining is a
   dated change to that check's own file. The causes expected: a body the test door newly plans brings its sides
   with it (H2 refuses 306 bodies today), a new test, a bump of the upstream sources.
3. **A fall fails too, until the constant is lowered,** so the pin is always the live number. A fall is not always
   an improvement: a side also leaves a count when the product, or the test door, starts refusing it. The PR that
   lowers a pin says where each side went.
4. **A failure names how to find the side.** The measure's output is the same bytes run to run, so the diff of its
   rows on `main` and on the branch is the sides that moved; the failure prints the count and those two commands.
5. **The tests join the per-push gates** beside their suites' lanes.

Why nothing existing can hold it: `SideParityTest` tests the measure on small bodies written in the test;
`ConstantPlanParityTest` covers the constants one rule admits; the ledgers and rosters judge verdicts. Why constants
in the tests and not the generated ratchet files: the shrink-only check reads a guard file's constants and their
dated notes, and of the generated files it reads the parser's alone, so a rise in PCT's or spec's is checked by
nothing; and the three lanes are in two modules with a generator each.

## What it will not do
- **It fixes nothing.** The counts go down by the fold design's steps and by the sheet's decisions; this only holds
  them.
- **No pin on the sides the compiler folds** (155 on PCT, 137 on each corpus lane). They are no difference between
  the test and the product: the product folds them too. Whether that count is held, and which way it may move, is
  the fold design's question.
- **No pin on the database judge's counts** (its one statement for a batch never holds the product's statement
  apart, by design), **none on the sides the product's planner refuses** (228 on the corpus on DuckDB: the reach of
  the product's query door, not the test's faithfulness), **none on the bodies the test door refuses** (the rosters
  and the ledger hold those).
- **No list of every differing side** (about 2,100 rows over the three lanes): the run-to-run diff names a new one.
- It is no known red: it starts green, at the numbers of its base.

## The proof
Done, on PR 207's branch (`8a1f42b8`) and on a scratch merge of it into `main` at `9db5e751`:
- **The measure repeats exactly.** Its rows were byte for byte the same in two PCT runs (both judges) and in three
  runs of each corpus lane, one of them on the later base.
- **It is cheap.** PCT, both judges: 23 seconds. The corpus: 1 minute 56 seconds on DuckDB, 1 minute 48 on H2 (four
  cores, built beforehand). All three plan and send nothing of a body's.
- **It runs as an ordinary test.** A temporary test of the PCT lane, never committed, passed under `bazel test` in
  12.8 seconds, reading 106, 1 and 19 (and the 70 test plans with no statement).

Not checked, and the PR shows each before it lands: the corpus lanes as tests (they ran as programs, with the corpus
lanes' own inputs); the tests' time on CI's runners; that the counts are the same on macOS, Windows and Linux arm64.

## Tier and landing
Tier 2: a guard and CI's lanes. One PR, after PR 207, with `run-platforms` once on its final commit; a platform whose
counts differ comes back to the user before any pin is loosened. **The sign-off is asked for:** the nine pins at the
numbers the PR measures on its base; a rise by a dated note (the stricter form, a rise only on the user's word as for
`OneEqualityLedgerTest`, is the user's to choose here; not recommended while the test door still refuses bodies); and
three tests added to every push.
