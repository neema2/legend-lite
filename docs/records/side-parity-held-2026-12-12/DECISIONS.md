# What would bring the pins down: three decisions still open (2026-12-12)

A sheet for the user to rule. It decides nothing, and no code goes with it. It goes with the design
`docs/designs/2026-12-12-side-parity-held.md`. The numbers are the side-parity measure's
(`docs/records/side-parity-2026-12-10/RESULTS.md`, on PR 207's branch and not on `main` as this is written); what was
read for this sheet is said in each part, and what is a guess is marked.

## Where the differing sides are, under the host judge

| Why the test plan does not hold the product's statement | PCT | Corpus, DuckDB | Corpus, H2 | What closes it |
|---|---|---|---|---|
| The test answers with nothing sent, and the product would send a statement | 31 | - | - | The fold design, step 2 |
| The run's SQL text is stripped in Java, and the product leaves it to the database | - | 26 | 26 | The fold design, step 4 |
| The judge reads an assert's sides through one statement of its own | 68 | not counted | not counted | Decision 1 |
| The product answers rows, and the test reads them gathered into one cell | - | 834 | 787 | Decision 2 |
| The test plan holds no statement that starts as the product's, for a cause not read | - | 27 | 9 | Not read |
| Not yet read one by one | 7 | 167 | 119 | Not read |
| All | 106 | 1,054 | 941 | |

The database judge is apart: decision 3.

## Decision 1: instances in an assert

**What happens.** A side whose type may hold instances (a class, `Any`, a list, a pair, a map) is kept from the
product's planner (`testplan.HostSides.writable`). Its reason, as written there: "the product answers an instance's
values as rows, not the instance (its keys, its identity, a carrier's order: ...)". An assert compares instances by
their keys or their identity, and a planner numbers the instances a program makes, so a side planned alone has
other identities than the same side in its body (the measure's RENUMBERED). The host judge reads such an assert's sides
through one statement of its own (`testplan.HostSideBatching`, made to save round trips), and in it an instance is in
the judge's form. Read for this sheet, `collection::tests::find::testFindInstance`: the product writes the instance
with `'__id': 'o1'`; the test's statement writes `'__id': 'i1'` and adds a `__canon` text.

**Its size.** PCT: 68 sides in 31 tests. By the census of 2026-12-06
(`docs/records/test-vs-product-census-2026-12-06/CENSUS.md`), instances keep a side on the judge's road in 172 PCT
bodies and 447 corpus bodies.

**The options.**
- **A. The core plans the assert.** The rule says so already: "The core plans and computes an assert's condition
  and message like any query" (AGENTS.md; `docs/decisions/asserts-are-a-product-feature.md`). One statement for an
  assert's sides
  is then the product's own plan, and the test runner reads it. The largest piece of the thread; it needs its own
  design.
- **B. Rule it an exception.** Sides of instances stay the judge's, and their pin is named as one that does not go to
  zero.

**Recommended:** A, as its own design after the fold design's steps, starting from a spike on the 31 PCT tests. For
these sides "plan each side alone" is the wrong comparison, because identity belongs to the whole program: only a
product plan of the whole assert can be compared with the test's at all. *A guess until spiked:* that the core can
plan the judge's batch as it is.

## Decision 2: rows, or one gathered cell

**What happens.** Where a side is a collection of objects (a class query's values, a serialized graph), the product
answers one object a row, and the test reads the same objects as one JSON array. Read for this sheet,
`meta::relational::tests::getter::testGetterTwice`, `assertSize($result.values, 1)`, on DuckDB:

- the product: `SELECT CAST(json_object('legalName', t0.LEGALNAME) AS VARCHAR) AS result FROM firmTable AS t0 WHERE
  t0.LEGALNAME = 'Firm A' ORDER BY t0.ID NULLS LAST`
- the test: `SELECT CAST(coalesce(to_json(list(json_object('legalName', t0.LEGALNAME) ORDER BY t0.ID ASC NULLS
  LAST)), '[]') AS VARCHAR) AS result FROM firmTable AS t0 WHERE t0.LEGALNAME = 'Firm A'`

**Its size.** 834 corpus sides on DuckDB and 787 on H2: four fifths of the corpus's differing sides, and every
differing side an edge reads as rows.

**The options.**
- **A. The test reads rows.** Its statement for the side is the product's, and the edge counts and compares the rows.
- **B. Rule the gather as carriage.** The same objects in the same order, in one cell. The measure gives it a verdict
  of its own, checked from the two texts, so that DIFFERENT keeps only what is not understood.
- **C. Leave it,** pinned.

**Recommended:** spike A on the corpus first; A if no verdict moves, since the test then sends the product's
statement and one form of side goes; B otherwise. *Not checked:* that each of the 834 is the product's statement
gathered and nothing more (they were sorted by where the two texts part, not read one by one); what A does to a side
that uses the collection inside a larger expression.

## Decision 3: the database judge's one statement

**What happens.** The database judge writes one statement for a batch of verdicts. On PCT it holds the product's
statement whole as a part for 3,882 sides and not for 527, and it carries the 470 constant sides itself. Why the 527
are not held whole was not read; in the rows looked at for this sheet they are a list the product answers as rows
(`SELECT UNNEST(...)`), an expression over instances, and tables.

**Ruled already.** "We definitely still want the assert fuze" (R4, `docs/TEST_IS_THE_PRODUCT_PLAN_2026_10_31.md`);
two judges in the product (tenet 5 of the six).

**The options.**
- **A. No change, and no pin:** the measure's row for this judge is a description, not a gap.
- **B. The statement holds each side's product statement word for word as a named part:** 527 to 0 by construction,
  paid for in SQL size (the judge-SQL pins rise).

**Recommended:** A. It is the product's second judge by ruling, and under the host judge the same tests hold the
product's statement for 4,297 of the 4,409 sides the product sends one for. The one defect the fold design's spikes
found in this judge (`testLetWithParam`) is fixed in that design's step 3.

## An order, if all three are taken as recommended

1. The fold design's four steps (PR 256), with the pins held first (this design).
2. Decision 2's spike, then its change: the largest count for the least design.
3. Decision 1's design: the core plans an assert.
