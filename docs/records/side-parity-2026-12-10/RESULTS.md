# Side parity: does a test send the product's own statement? The first measurement (2026-12-10)

*The user, 2026-12-10: "Go", to the first step the clean-sheet review of that day proposed for the "tests test the
real product" thread: measure where the test planner and the product's planner agree, before deciding anything
larger. (The review is `docs/records/clean-sheet-review-2026-12-10/REVIEW.md`, on pull request #203 and not on
`main` as this is written.) The rule behind the thread (the user, 2026-11-29, quoted in `docs/decisions/equality-rule.md`): "the tests
actually reflect and TEST what the product/platform actually does not its own implementation of what the product
does".*

**Measure only.** Nothing was fixed, and no pin was added. Measured on `origin/main` at `7e72120f` with this
change's code. The measure plans and sends no statement of a body. The PCT program opens no database session; the
corpus programs open the process's catalog database once, when the corpus is built, before any body is measured.

## The question

For each side of each assert in a test body: is the statement the test sends for that side the statement the product
would send for the same expression as a query?

## How it is measured

`com.legend.sideparity.SideParity` (`test-runner/src/test/java`). A side is an argument of an assert that stands at a
statement's root of a test body, without its failure message.

1. The whole body is planned as the test door plans it (`TestExecution.planBody`). Every statement the test plan
   holds is collected: each `statement` field of its written form.
2. Each side is planned alone as a product query: the lets it reads, then the side as the query's answer
   (`TypedQuery.executionPlan`), with the same body, runtime and options.
3. The product's answering statement is looked for among the test plan's statements, by its text.

| Verdict | Meaning |
|---|---|
| IDENTICAL | The test plan holds the product's statement, character for character. |
| RENUMBERED | The same, once both number their instances from one. A planner numbers the instances a program makes in the program's order, and the side alone is a shorter program than the body. |
| CONTAINED | The product's statement is a part of a longer statement of the test plan. |
| DIFFERENT | The product plans a statement that the test plan holds nowhere. |
| NO_STATEMENT | The product answers the side without sending a statement (a literal, or a condition the compiler folds). Not compared. |
| PRODUCT_REFUSES | The product's planner refuses the side. |
| TEST_REFUSES | The test door refuses the whole body: one row for the body. |
| NO_SIDE | No statement at the body's root is an assert the measure reads: one row for the body. Not compared. |

**A side that reads a run at a let.** Most corpus tests are `let result = execute(...)` and then asserts on
`$result`. The product's query door plans no let-bound `execute(...)`: by its own words, "a query reads an
execute(...)'s result inline" (`QueryDoor.TestOnly.LET_EXECUTE`). So the product is asked such a side as its door
takes it, with the run's `execute(...)` written where the side reads the let. These sides are marked "reads a run".

## The numbers

| Lane | Judge | Bodies | Bodies the test door refuses | Bodies with no side | Sides | IDENTICAL | RENUMBERED | CONTAINED | DIFFERENT (bodies) | NO_STATEMENT | PRODUCT_REFUSES |
|---|---|---|---|---|---|---|---|---|---|---|---|
| PCT channel B, lite's own setting, DuckDB | host | 1,249 | 17 | 22 | 4,881 | 4,255 | 42 | 6 | 106 (54) | 470 | 2 |
| PCT channel B, lite's own setting, DuckDB | database | 1,249 | 17 | 22 | 4,881 | 0 | 0 | 3,882 | 527 (210) | 470 | 2 |
| Relational corpus, DuckDB | host | 2,613 | 167 | 23 | 8,892 | 6,004 | 0 | 0 | 591 (500) | 2,086 | 211 |
| Relational corpus, H2 | host | 2,613 | 306 | 5 | 8,447 | 5,713 | 0 | 0 | 497 (418) | 2,032 | 205 |

"Bodies" is every body the program visited. A refused body and a body with no side are one row each and have no
side, so the sides are those of the other bodies: 1,210 on PCT, 2,423 on the corpus on DuckDB, 2,302 on H2. The
percentages below are of sides compared, not of the lane's tests.

The corpus's door allows one judge, the host (tenet 5 of the six), so the corpus has one row a lane.

**Of the sides for which the product sends a statement:**

| Lane | Judge | Sides compared | The product's statement, identical or renumbered | DIFFERENT |
|---|---|---|---|---|
| PCT | host | 4,409 | 4,297 (97.5%) | 106 (2.4%) |
| Corpus, DuckDB | host | 6,595 | 6,004 (91.0%) | 591 (9.0%) |
| Corpus, H2 | host | 6,210 | 5,713 (92.0%) | 497 (8.0%) |

**Of the corpus sides that read a run** (asked of the product with the run inline): DuckDB 2,709, of which 2,372
IDENTICAL, 322 DIFFERENT, 15 PRODUCT_REFUSES; H2 2,548, of which 2,266, 267 and 15.

## What the differing sides are

### PCT under the host judge: 106 sides in 54 tests, three kinds of value

| Kind of side | Sides |
|---|---|
| Instances of a class | 54 |
| A map, a pair or another parameterised type (`zip` 15, `putAll` 12, `put` 6, `take`, `slice` and `drop` 6) | 39 |
| A class or type named as a value (the type side of `assertIs` and `assertInstanceOf`) | 13 |

For 99 of the 106 the test plan holds no statement that even starts as the product's does. The test reads those
asserts' sides through one statement the host judge writes for the whole assert (`testplan.HostSideBatch`), in which
the product's expression is one column. `collection::tests::put::testPut_emptyMap`, side 0:

- the product: `SELECT map_from_entries([{'first': 'key1', 'second': 1}]) AS value`
- the test: `WITH __bs0 AS MATERIALIZED (SELECT 0 AS __ix, 1 AS __rn, map_from_entries([{'first': 'key1', 'second':
  1}]) AS __h0_0, CAST(NULL AS MAP(VARCHAR, BIGINT)) AS __h1_0) SELECT ... UNION ALL SELECT 1 AS __ix, ...`

These three kinds are the sides `HostSides.writable` keeps from the product's planner (the census of 2026-12-06,
`docs/records/test-vs-product-census-2026-12-06/CENSUS.md`, H6 and F1, counted there by body with print probes). This
counts them by side and by outcome, with no probe.

The other verdicts on PCT: the 42 RENUMBERED sides are in 2 tests that compare instances; the 6 CONTAINED sides are
empty collections; the 470 NO_STATEMENT sides are 279 string literals, 36 boolean literals, 137 calls the compiler
folds and 18 others; the 2 PRODUCT_REFUSES are `type()` of a value whose kind is decided at run time (S341) and a
`genericType` call.

### PCT under the database judge: no side is sent as the product's statement, by design

The database judge writes one statement for a batch of verdicts. For 3,882 sides that statement holds the product's
statement whole as a part; for 527 it does not (219 under `assertEquals`, 178 a table side of `assertTdsEquivalent`,
130 under seven other families; why the fused statement does not hold these whole was not read). The clean-sheet
review's view was to keep the fused verdict as a product capability; this number is its size.

### The corpus: one shape is most of it

| How the side parts from the product's statement | DuckDB | H2 |
|---|---|---|
| Rows in the product, one aggregated JSON cell in the test | 393 | 365 |
| The test plan holds no statement that starts as the product's | 27 | 9 |
| Not yet read one by one | 171 | 123 |

**Rows in the product, one aggregated cell in the test.** Where a side is a collection of instances (the answer of
a class-rooted query) or a serialized graph, the product sends a statement whose rows are the instances; the test
sends a statement that gathers them into one JSON array. `meta::relational::tests::getter::testGetterTwice`,
`assertSize($result.values, ...)`, on H2:

- the product: `SELECT CAST(JSON_OBJECT('legalName': "t0".LEGALNAME) AS VARCHAR) AS "result" FROM firmTable ...`
- the test: `SELECT CAST(COALESCE(JSON_ARRAYAGG(JSON_OBJECT('legalName': "t0".LEGALNAME) ORDER BY "t0".ID ...`

On DuckDB the test's is `SELECT CAST(coalesce(to_json(list(json_object(...) ORDER BY ...`. By family on DuckDB the
DIFFERENT sides are `assertSize` 210, `assertJsonStringsEqual` 161, `assertEquals` 136, `assertSameElements` 47,
and 37 across six other families.

**Not yet read one by one.** Among them are conditions the host judge splits before it reads them (an
`assert($a == $b)` is measured whole here, a stated limit) and collections of mixed values. Their rows are in the
runner's output; `explain` prints both plans of any one test.

**PRODUCT_REFUSES on the corpus** (DuckDB 211): the side reads a let the product's query door refuses or cannot plan
though the test door plans it: an effect (65), "class query under TypedMap is not resolvable yet" (57), the test-data
generator's node (31), a `TableAlias` with no SQL type (22), a `from()`'s inline test data (12), an `executeInDb`'s
SQL (8), and 16 others.

## What it does not measure

- An assert inside a branch or a function.
- An assert that is neither judged at the edge nor one of the verdict functions (`NativeFn.Verdict`): an
  `assertError` gives no side. A body with no other assert at its root is one NO_SIDE row.
- A side the product answers without a statement (NO_STATEMENT): what the test plan holds for it is not compared.
- The statement the test sends at a let that runs an `execute(...)`: the product has no statement of its own to
  compare it with. The sides that read the run are compared.
- A side the host judge splits further before it reads it: it is measured whole.
- Anything but the statement's text: two plans that send the same text to different targets count as the same, and
  what Java does with the rows afterwards (the host judge's comparison) is not looked at.
- A body the test door refuses (TEST_REFUSES), which is more of the corpus on H2 (306) than on DuckDB (167).

## How to run it

```
bazel run //pct:side_parity_pct -- <an existing folder>
bazel run //spec:side_parity_corpus_duckdb -- <an existing folder>
bazel run //spec:side_parity_corpus_h2 -- <an existing folder>
```

Each writes one tab-separated file of rows a judge and prints the counts. To see both plans of one test:

```
bazel run //pct:side_parity_pct -- explain <HOST|DATABASE> <a part of a test's name>
bazel run //spec:side_parity_corpus_<lane> -- explain <a part of a test's name>
```

`testplan.SideParityTest`, in `//test-runner:runner_tests_testplan`, runs on every push: which sides are read, the
classification, and that a plain assert under the host judge sends the product's statement for each side, a side that
reads a run included. Those are tests of the measure on small bodies written in the test; the lanes' counts above
are held by nothing.

## What it suggests

Views of the session that measured, for the user to decide. Nothing here is ruled.

1. **By outcome, the two planners already agree on most sides.** Where the product sends a statement, a test under
   the host judge sends that same statement for 97.5% of sides on PCT and 91% to 92% on the corpus. So moving the
   planning of an assert into the core would, for the sides compared here, mostly remove a second planner. What was
   not compared (NO_STATEMENT sides, the sides and bodies a planner refuses, the statement at a let that runs, the
   asserts not read) could change too, and is not counted.
2. **The differences have few causes.** On PCT, three kinds of value the host judge reads through its own batch
   statement. On the corpus, one shape, a collection of instances read as one aggregated cell, is two thirds of the
   differing sides.
3. **A pin is possible, and is the user's call.** The DIFFERENT count of each lane under the host judge could be
   held by a guard that only goes down. That is a new pin in a guard file and a new job in CI, so it waits for the
   user's word.
