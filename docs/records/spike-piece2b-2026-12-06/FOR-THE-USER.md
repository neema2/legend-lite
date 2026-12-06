# Piece 2(b), test and product planned one way: four questions for the user (2026-12-06)

**What piece 2(b) is.** The planner asks "is this a test body?" in 41 places in core and plans five things differently
when the answer is yes. The goal is to delete that question: one rule for every program, whoever wrote it.

**What the spike found.** The worker deleted the question in a spike (c1d43789 on `claude/spike-piece2b-f4703r`). An
independent audit checked it (`AUDIT-SPIKE.md`), and the worker's probes confirmed the audit (`PROBES.md`, 1153a5cc on
the same branch). The deletion works, but two of its choices are wrong and two others change a product answer. Nothing
is built. The spike is not for landing as it is.

## The four questions, each with a recommendation

**1. Code around an `execute(...)` result in a legend-engine test.** (no product answer moves; the spike got it wrong)
- In legend-engine, `execute(...)` hands its result back to Pure, so the code around it means Pure (for example, `toOne`
  of nothing raises).
- Today a test body follows that. The spike applied the product query's rule instead, which treats the whole statement
  as a database query.
- That changed the meaning of calls in 166 corpus tests on DuckDB and 165 on H2: `==`, `toOne`, `in`, `contains`, a
  Float's text. No pass or fail moved, and no failure message moved either. On these data both meanings agree, or an
  earlier failure hides the change.
- **Recommend:** one rule for every program, read from the program's shape: an `execute(...)` result is a boundary, and
  the code around it means Pure. That keeps today's meanings (the measure: 0 meaning changes), and the planner never asks
  who wrote the program.

**2. A product query that ends on `execute(...)` itself, `|execute(|Firm.all()->project(...), M, RT, [])`.** (a product answer moves)
- Today the product fails with an internal error, not a named refusal.
- In Pure the answer is a Result: the rows plus the SQL lite ran.
- The spike answers the rows. It answers the same way when copying the query's result into a table, and in the
  test-data route.
- **Recommend:** answer the rows, recorded as a register row. The part left out is lite's own SQL text, which lite does
  not promise (CP-4). The other choice is a named refusal ("read its `.values`").
- pure/v1's execute still fails there, with a different internal error, on the spike. That gets fixed either way.

**3. `|print('x')`.** (a product answer moves; your 2026-11-01 ruling R21)
- Today: one row holding an empty cell. Pure's answer is no row. legend-engine refuses `print` outright.
- R21 said to change it only if legend-engine matched. legend-engine still refuses, so legend-engine has no answer for
  lite to match.
- **Recommend:** no row, Pure's answer, on every road, with register row S128 amended. Your later rule backs it: "in lite
  can be pure". Or keep R21 and leave it as it is.

**4. A query that ends on a connection or a runtime (an object, not data).** (a product answer moves; the spike got it wrong)
- Today: refused by name.
- The spike answers no rows. That loses the value, which our rules never accept.
- **Recommend:** refused by name wherever the answer is read, on every road. A test's setup step whose answer nobody
  reads is planned as "no answer". Refusing it everywhere instead breaks 283 corpus setups.

## What happens next

The worker builds the four answers as recommended, or as you rule, on the scratch branch, and measures again: meaning
changes 0, outcomes unchanged, and each moved product answer pinned by a test. An independent audit checks it. A guard
that can see these questions comes with it; the one-seam guard does not count them today. The other question in this
piece, which target a test runs on (`ownsItsTarget`), needs a spike of its own.

"Yes to all" is enough.

## The user's rulings (2026-12-06, about 14:50Z), verbatim

- **Decision 1 (A, the frame boundary):** "Decision 1 agree, in engine mode things outside database are pure meaning even
  though WE do everything in database".
- **Sub-decision 1b (iii, a query handed over as code is a boundary):** "1a yes also agree, should double check with
  upstream to confirm but I think (III) is the [intent]". The build first reads the pinned legend-engine sources (or asks
  the engine runner) for lineage, plan generation and test-data generation, to confirm none runs the handed-over query
  in Pure.
- **Decision 3 (A, `print` answers no row, Pure's answer, on every road; S128 amended):** "3 - agree to match pure if not
  too hard/expensive - that also is consistent with decision 1 I think?"
- **Decision 2 (a last `execute(...)`): the whole Result** (the user, 2026-12-06 ~15:05Z: "Yes whole result"). The
  answer is Pure's Result: the rows and the activities, with the SQL lite ran; no timings (a register row). Lite's
  earlier recommendation, the rows alone, was withdrawn: it drops the activities (data lost).
- **Decision 4 (a connection or runtime as the answer): refused by name wherever the answer is read** (the user, the
  same message: "For decision 4 refuse wherever answer read as long as doesn't change corpus results right?"). The
  condition: no corpus result changes (the second spike measured both rosters unchanged; the build measures again). An
  unread setup answer plans no answer; the test runner's setup program is written through the parser (no pin moves).
