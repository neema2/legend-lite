# The referee's leniencies: six questions for the user (2026-12-06)

**What the referee is.** In the legend-engine corpus, a test can assert on legend-engine's SQL text. Lite does not
promise that text (CP-4). The referee instead runs legend-engine's SQL on an H2 2.1 copy of the test's data and checks
that its rows match ours. To make the rows comparable, it is lenient in fourteen places (L1-L14). The question is which
of those leniencies hide a wrong answer.

**How it was measured.** Each leniency was switched off ("strict") and both corpora were run (DuckDB, H2). The worker
measured in two rounds. Each round had an independent audit, and every correction is in. Records:
- `SPIKES.md` on `claude/spike-referee-leaks-f4703r` at 1a2c12b7;
- `AUDIT-SPIKES.md` and `AUDIT-ROUND2.md` here.

Counts are per lane (DuckDB | H2). A "pass" is a test that passes today; ACCEPTED tests are counted apart.

## Kept or deleted as they are, unless you say otherwise

- **L3 (a floor on sub-second digits):** decides no verdict on either lane. Delete it.
- **L5, L6, L7:** with any of them strict, the compare refuses instead of giving a verdict; without them the rows cannot
  be lined up. Keep them, named.
- **L2 (a Float equal within 2 units in the last place):** decides 3 passes on DuckDB, the weighted-average group-bys
  (`testGroupByWithWavgAggregation` and two more), and 4 on H2 (the same three plus `testAnnualizedValue`). Keep it,
  named.
- **L8 (the golden's fanned-out rows collapsed):** decides 1 pass, `testQualifierQueryWithOr`. **L12 (a temp table's
  date-time shifted by zone):** decides 1 pass, `testInExecutionWithTempTableForDateTimesWithTz`. Keep both, named.
  Neither has been checked against Pure's answer for its one test.
- **Dead code** in the referee: delete it (`tdgChainedReplay`, `transcriptRows`, `multisetCompare`, `goldenWithTemps`).

## The six questions, each with a recommendation

**1. L4: we declare a column Float, and H2 2.1 types legend-engine's golden column DECIMAL. 54 | 54 tests (52+2
accepted | 53+1 accepted).**
- The cause is H2 2.1's typing of legend-engine's aggregate and arithmetic SQL, not a wrong answer of ours. The values
  agree; only the column type differs.
- **Recommend:** compare the golden's value in OUR declared type, and keep it as one named leniency with that reason.
- A column declared `Number` is judged by the type it holds, as lite's equality rule already says for a Number column.

**2. L4n: a non-numeric type ignored. 8 | 8 passes.**
- 5 are our String against a golden INTEGER column. That is legend-engine's meaning in register row S484 (provisional:
  a String property mapped to an INT column is read bare).
- 3 are Booleans written as text.
- **Recommend:** the 5 stand under S484. The 3 get a register row of their own.

**3. L9: a page (limit, take, slice) is checked by "every golden row is somewhere in our unpaged rows", not by
comparing our page. 36 tests.**
- Strict L9 moved 0 tests in 6 runs a lane.
- 22 of the 36 page over rows whose order Pure leaves undefined. They match today only because the arrival order
  happens to agree.
- The check never looks at OUR page's rows, so on the 13 pages whose contents ARE defined, a wrong page of the right
  size would pass.
- **Recommend:** compare the page strictly where Pure defines its contents (13). Where it does not (22), keep
  membership AND check that our page is within our own rows. That closes the hole without failing a correct answer.

**4. Tests that assert on lite's OWN SQL text. 11 | 12 passes.**
- 5 | 6 compare two of lite's own SQL texts (for example "slice(0,n) writes the same SQL as take(n)").
- 6 assert that our text contains a word (`->toLower()->contains('hello')`).
- None of them compares against legend-engine's text.
- **Recommend:** they stand. They test lite's own output against itself, which CP-4 does not forbid. Record them as
  such.

**5. One product question, two plan shapes.**
- `execute(...).activities->filter(instanceOf RelationalActivity)->at(0)->cast(...).sql` plans lite's SQL text as a
  CONSTANT.
- The same read without the `filter` plans a database read of the same text.
- The answers agree by construction, but it is two roads for one question.
- Core also still names the corpus helper's functions (C9).
- **Recommend:** one road. Delete the constant branch so both shapes read the rows, if a spike shows the filtered shape
  then plans as a read and not as a refusal. Take C9's names out of core.

**6. Slice D (taking the "answered rows" flag out of core) classifies a seed statement as a query by its text.**
- It found 0 disagreements over 148 statements, but no seed in the corpus is a query. The query case is therefore
  untested.
- **Recommend:** plant one query seed in a unit test before the slice lands.

A "yes to all" is enough. Any number you name differently, we do your way.
