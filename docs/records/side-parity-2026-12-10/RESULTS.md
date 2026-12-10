# Side parity: does a test send the product's own statement? The first measurement (2026-12-10)

*The user, 2026-12-10: "Go", to the first step the clean-sheet review of that day proposed for the "tests test the
real product" thread: measure where the test planner and the product's planner agree, before deciding anything
larger. (The review is `docs/records/clean-sheet-review-2026-12-10/REVIEW.md`, on pull request #203 and not on
`main` as this is written.) The rule behind the thread (the user, 2026-11-29, quoted in
`docs/decisions/equality-rule.md`): "the tests actually reflect and TEST what the product/platform actually does not
its own implementation of what the product does".*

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
3. The product's answering statement is looked for among the test plan's statements, by its text. Where the product
   sends no statement because its plan wrote the value, that value is looked for among the values the test plan
   wrote, by type and cells.

| Verdict | Meaning |
|---|---|
| IDENTICAL | The test plan holds the product's statement, character for character. |
| RENUMBERED | The same, once both number their instances from one. A planner numbers the instances a program makes in the program's order, and the side alone is a shorter program than the body. |
| CONTAINED | The product's statement is a part of a longer statement of the test plan. |
| DIFFERENT | The product plans a statement that the test plan holds nowhere. |
| CONSTANT_IDENTICAL | The product sends no statement: its plan wrote the value. The test plan holds the same value, written. |
| CONSTANT_DIFFERENT | The product's plan wrote the value, and the test plan holds no such written value. |
| NO_ANSWER | The product's plan for the side answers nothing. Not compared. (No side of this measurement.) |
| PRODUCT_REFUSES | The product's planner refuses the side. |
| TEST_REFUSES | The test door refuses the whole body: one row for the body. |
| NO_SIDE | No statement at the body's root is an assert the measure reads: one row for the body. Not compared. |

**A side that reads a run at a let.** Most corpus tests are `let result = execute(...)` and then asserts on
`$result`. The product's query door plans no let-bound `execute(...)`: by its own words, "a query reads an
execute(...)'s result inline" (`QueryDoor.TestOnly.LET_EXECUTE`). So the product is asked such a side as its door
takes it, with the run's `execute(...)` written where the side reads the let. These sides are marked "reads a run".

## The numbers

| Lane | Judge | Bodies | Bodies the test door refuses | Bodies with no side | Sides | IDENTICAL | RENUMBERED | CONTAINED | DIFFERENT (bodies) | CONSTANT_IDENTICAL | CONSTANT_DIFFERENT | PRODUCT_REFUSES |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| PCT channel B, lite's own setting, DuckDB | host | 1,249 | 17 | 22 | 4,881 | 4,255 | 42 | 6 | 106 (54) | 470 | 0 | 2 |
| PCT channel B, lite's own setting, DuckDB | database | 1,249 | 17 | 22 | 4,881 | 0 | 0 | 3,882 | 527 (210) | 0 | 470 | 2 |
| Relational corpus, DuckDB | host | 2,613 | 167 | 23 | 8,892 | 6,004 | 0 | 0 | 591 (500) | 2,086 | 0 | 211 |
| Relational corpus, H2 | host | 2,613 | 306 | 5 | 8,447 | 5,713 | 0 | 0 | 497 (418) | 2,032 | 0 | 205 |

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

**Of the sides for which the product sends nothing** (its plan wrote the value): under the host judge the test plan
holds the same written value for every one, 470 on PCT, 2,086 and 2,032 on the corpus. Under the database judge the
test plan writes no value apart: the judge's statement carries it, so all 470 are CONSTANT_DIFFERENT, by design.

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
empty collections; the 2 PRODUCT_REFUSES are `type()` of a value whose kind is decided at run time (S341) and a
`genericType` call. The constant sides have their own section below.

### PCT under the database judge: no side is sent as the product's statement, by design

The database judge writes one statement for a batch of verdicts. For 3,882 sides that statement holds the product's
statement whole as a part; for 527 it does not (219 under `assertEquals`, 178 a table side of `assertTdsEquivalent`,
130 under seven other families; why the fused statement does not hold these whole was not read). The clean-sheet
review's view was to keep the fused verdict as a product capability; this number is its size.

### The sides for which nothing is sent: literals, and what the compiler folds

The user, 2026-12-10, of the first numbers: "first thing to understand is why 400 and 2000 things don't get sent to
the database at all - that might also be a product vs test bug".

**It is no difference between the test and the product:** under the host judge the test plan holds, for every such
side, the value the product's plan wrote. There are two kinds of side.

| The side | PCT | Corpus, DuckDB | Corpus, H2 |
|---|---|---|---|
| A String or a Boolean the test wrote as a literal (the expected value) | 315 | 1,949 | 1,895 |
| An expression the compiler folded to a String or a Boolean | 155 | 137 | 137 |

- **A literal.** The product's rule: a query whose answer is a String or a Boolean literal is answered from the plan,
  nothing sent (`planner.ProductStatements.constant`, "the kinds whose database spelling cannot differ from the
  literal's"; register S199). A whole number is sent (`SELECT 3 AS value`). On PCT they are 279 Strings and 36
  Booleans. On the corpus, 1,629 (DuckDB) and 1,590 (H2) are the expected text of an assert the compatibility door
  judges at the edge: upstream's SQL or printed text.
- **A fold.** The compiler answers the expression itself, before planning, under the fold rule
  (`docs/decisions/folds-and-error-records.md`). On PCT, by the expression's root: `and` 23, `or` 21, `not` 19,
  `equal` 12, `match` 11, `eq` 9, `in` 8, `at` 6, each of `<`, `<=`, `>`, `>=` 6, `isEmpty` 5, `isNotEmpty` 5,
  `first` 2, `last` 2, and 8 others. On the corpus, 134 are an equality of two SQL texts the test data generator
  wrote (`assertSqlEquals`) and 3 are variables.

**44 PCT tests send nothing to the database for any side.** So do 319 corpus tests, a run at a let apart, which is
not measured: 20 through a fold, 298 whose every assert compares upstream's text at the edge, and 1 that compares
literals. The 44 are the tests of `not` (7), `and` (6), `or` (6), `isEmpty` (6),
`match` (4), `let` (3), `at`, `first` and `last` (2 each), and one each of `<`, `<=`, `>`, `>=`, `equal` and `eq`.
Upstream's `testLessThan_Number` is `assert($f->eval(|3 < 4))`: the comparison is meant to run on the target. In lite
the compiler answers `true`, and the database's `<` is not asked. The product does the same for the same query, so
the test is faithful to the product; and such a test passes on every database, whatever the database would answer.
Whether a test of a function should be able to pass on a fold is a question about the fold rule, for the user.

### The corpus: one shape is most of it

| How the side parts from the product's statement | DuckDB | H2 |
|---|---|---|
| Rows in the product, one aggregated JSON cell in the test | 393 | 365 |
| The test plan holds no statement that starts as the product's | 27 | 9 |
| The run's SQL text: stripped by the database in the product, already stripped in the test | 25 | 25 |
| Not yet read one by one | 146 | 98 |

**Rows in the product, one aggregated cell in the test.** Where a side is a collection of instances (the answer of
a class-rooted query) or a serialized graph, the product sends a statement whose rows are the instances; the test
sends a statement that gathers them into one JSON array. `meta::relational::tests::getter::testGetterTwice`,
`assertSize($result.values, ...)`, on H2:

- the product: `SELECT CAST(JSON_OBJECT('legalName': "t0".LEGALNAME) AS VARCHAR) AS "result" FROM firmTable ...`
- the test: `SELECT CAST(COALESCE(JSON_ARRAYAGG(JSON_OBJECT('legalName': "t0".LEGALNAME) ORDER BY "t0".ID ...`

On DuckDB the test's is `SELECT CAST(coalesce(to_json(list(json_object(...) ORDER BY ...`. By family on DuckDB the
DIFFERENT sides are `assertSize` 210, `assertJsonStringsEqual` 161, `assertEquals` 136, `assertSameElements` 47,
and 37 across six other families.

**The run's SQL text.** `sqlRemoveFormatting($result)` takes the newlines and tabs out of the SQL a run sent. With
the run inline, the product sends that to the database:
`SELECT strpos(lower(replace(replace('SELECT t0.FIRSTNAME AS firstName\nFROM personTable AS t0', '\n', ''), '\t',
'')), 'hello') > 0`. With the run at a let, the test's statement holds the text already stripped:
`SELECT strpos(lower('SELECT t0.FIRSTNAME AS firstNameFROM personTable AS t0'), 'hello') > 0`
(`tdsRestrict::testLowerProjectColsEliminated`). The stripping is a fold in the compiler
(`compiler.spec.ResultEnvelopeSplice`, "sqlRemoveFormatting = render with \n and \t stripped"), which fires for a
let-bound run and not for an inline one. Same answer, by Java in one and by the database in the other.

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
- For a side the product answers with a value its plan wrote: whether the test plan also sends a statement for it.
  Only the written values are compared.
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
   not compared (the sides and bodies a planner refuses, the statement at a let that runs, the asserts not read)
   could change too, and is not counted.
2. **The differences have few causes.** On PCT, three kinds of value the host judge reads through its own batch
   statement. On the corpus, one shape, a collection of instances read as one aggregated cell, is two thirds of the
   differing sides.
3. **The fold rule decides what some tests test.** 44 PCT tests pass on what the compiler folds, with nothing sent.
   That is the product's own behaviour, so the tests are faithful to it; whether the PCT should be able to pass that
   way is the user's question to rule.
4. **A pin is possible, and is the user's call.** The DIFFERENT count of each lane under the host judge could be
   held by a guard that only goes down. That is a new pin in a guard file and a new job in CI, so it waits for the
   user's word.
