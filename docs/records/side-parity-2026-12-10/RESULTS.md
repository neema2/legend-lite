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

**Corrected 2026-12-12.** The second independent audit found two statements of this record false. The measure was
changed to measure what they claimed, and every number here is from the changed measure. The last section says what
was wrong.

## The question

For each side of each assert in a test body: is the statement the test sends for that side the statement the product
would send for the same expression as a query?

## How it is measured

`com.legend.sideparity.SideParity` (`test-runner/src/test/java`). A side is an argument of an assert that stands at a
statement's root of a test body, without its failure message. An assert a compatibility door hands to its edge (most
of the corpus's asserts of SQL text and of rows, `TypedJudgedAtEdge`) has two kinds of side: what the assert compares
(mostly the expected text the door wrote; 101 of the 1,730 on DuckDB and of the 1,691 on H2 are statements, 94 of
`assertEquals` and 7 of `assertSameSQL`, every one IDENTICAL), and what the edge reads at the verdict (the rows),
marked "carried".

1. The whole body is planned as the test door plans it (`TestExecution.planBody`). Every statement the test plan
   holds is collected: each `statement` field of its written form.
2. Each side is planned alone as a product query: the lets it reads, then the side as the query's answer
   (`TypedQuery.executionPlan`), with the same body, runtime and options.
3. The product's answering statement is looked for among the test plan's statements, by its text, anywhere in the
   plan. Where the product sends no statement because its plan wrote the value, that value is looked for at the
   assert's own verdict in the test plan, among that verdict's sides, by type and cells.
4. For each body: whether its whole test plan holds nothing to send, no statement and no load.

| Verdict | Meaning |
|---|---|
| IDENTICAL | The test plan holds the product's statement, character for character. |
| RENUMBERED | The same, once both number their instances from one. A planner numbers the instances a program makes in the program's order, and the side alone is a shorter program than the body. |
| CONTAINED | The product's statement is a part of a longer statement of the test plan. |
| DIFFERENT | The product plans a statement that the test plan holds nowhere. |
| CONSTANT_IDENTICAL | The product sends no statement: its plan wrote the value. The assert's own verdict in the test plan holds the same value, written. |
| CONSTANT_DIFFERENT | The product's plan wrote the value, and the assert's own verdict holds no such written value: the test sends a statement for the side, or its judge reads it another way. |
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
| PCT channel B, lite's own setting, DuckDB | host | 1,249 | 17 | 22 | 4,881 | 4,255 | 42 | 6 | 106 (54) | 469 | 1 | 2 |
| PCT channel B, lite's own setting, DuckDB | database | 1,249 | 17 | 22 | 4,881 | 0 | 0 | 3,882 | 527 (210) | 0 | 470 | 2 |
| Relational corpus, DuckDB | host | 2,613 | 167 | 23 | 10,642 | 7,274 | 0 | 0 | 1,054 (714) | 2,086 | 0 | 228 |
| Relational corpus, H2 | host | 2,613 | 306 | 5 | 10,158 | 6,960 | 0 | 0 | 941 (621) | 2,032 | 0 | 225 |

"Bodies" is every body the program visited. A refused body and a body with no side are one row each and have no
side, so the sides are those of the other bodies: 1,210 on PCT, 2,423 on the corpus on DuckDB, 2,302 on H2. The
percentages below are of sides compared, not of the lane's tests.

The corpus's door allows one judge, the host (tenet 5 of the six), so the corpus has one row a lane.

**Of the sides for which the product sends a statement:**

| Lane | Judge | Sides compared | The product's statement, identical or renumbered | DIFFERENT |
|---|---|---|---|---|
| PCT | host | 4,409 | 4,297 (97.5%) | 106 (2.4%) |
| Corpus, DuckDB, every side | host | 8,328 | 7,274 (87.3%) | 1,054 (12.7%) |
| Corpus, DuckDB, the sides an assert compares | host | 6,595 | 6,004 (91.0%) | 591 (9.0%) |
| Corpus, DuckDB, the carried sides | host | 1,733 | 1,270 (73.3%) | 463 (26.7%) |
| Corpus, H2, every side | host | 7,901 | 6,960 (88.1%) | 941 (11.9%) |
| Corpus, H2, the sides an assert compares | host | 6,210 | 5,713 (92.0%) | 497 (8.0%) |
| Corpus, H2, the carried sides | host | 1,691 | 1,247 (73.7%) | 444 (26.3%) |

(On PCT the other 6 are CONTAINED. The product refuses 17 more carried sides on DuckDB and 20 on H2.)

**Of the sides for which the product sends nothing** (its plan wrote the value): under the host judge the assert's own
verdict holds the same written value for 469 of 470 on PCT, and for every one on the corpus, 2,086 and 2,032. Under
the database judge the test plan writes no value apart: the judge's statement carries it, so all 470 are
CONSTANT_DIFFERENT, by design.

**Of the corpus sides that read a run** (asked of the product with the run inline): DuckDB 4,254, of which 3,498
IDENTICAL, 733 DIFFERENT, 23 PRODUCT_REFUSES; H2 4,054, of which 3,371, 660 and 23.

**Bodies whose whole test plan holds nothing to send** (no statement and no load):

| Lane | Judge | Bodies | Every side is a constant both plans wrote | The product would send a statement for a side, or refuses it | No side |
|---|---|---|---|---|---|
| PCT | host | 70 | 43 | 19 | 8 |
| PCT | database | 5 | 0 | 5 | 0 |
| Corpus, DuckDB | host | 22 | 17 | 1 | 4 |
| Corpus, H2 | host | 23 | 17 | 2 | 4 |

## What the differing sides are

### PCT under the host judge: 106 sides in 54 tests, three kinds of value

| Kind of side | Sides |
|---|---|
| Instances of a class | 54 |
| A map, a pair or another parameterised type (`zip` 15, `putAll` 12, `put` 6, `take`, `slice` and `drop` 6) | 39 |
| A class or type named as a value (the type side of `assertIs` and `assertInstanceOf`) | 13 |

For 99 of the 106 the test plan holds no statement that even starts as the product's does. They part two ways.

**68 sides in 31 tests: one statement of the judge's for the whole assert.** The test reads those asserts' sides
through one statement the host judge writes (`testplan.HostSideBatch`); every one of the 31 test plans holds it. For
40 of the 68 sides the product's expression is one column of it, by its text; for the others (the sides of instances,
`testFindInstance` and the like) the column is the judge's own form of the value.
`collection::tests::put::testPut_emptyMap`, side 0:

- the product: `SELECT map_from_entries([{'first': 'key1', 'second': 1}]) AS value`
- the test: `WITH __bs0 AS MATERIALIZED (SELECT 0 AS __ix, 1 AS __rn, map_from_entries([{'first': 'key1', 'second':
  1}]) AS __h0_0, CAST(NULL AS MAP(VARCHAR, BIGINT)) AS __h1_0) SELECT ... UNION ALL SELECT 1 AS __ix, ...`

**31 sides in 19 tests: the test plan holds no statement of the body's own, and the product would send one.** (What
is counted is a statement or a load of the body. The statements that set a session up, which every plan holds, are
not counted, and whether they are sent for such a body was not read.)

- 13 tests of a function on an empty list (`drop` 4, `take` 4, `zip` 3, `slice` 1, `first` 1), each one `assertEmpty`.
  `collection::tests::drop::testDropOneOnEmptyList`: the product sends
  `SELECT UNNEST(list_filter(NULL, x -> x IS NOT NULL)) AS value`; the test plan's verdict holds the side as a
  constant with no cells, and nothing is sent. (13 PCT test plans hold a constant with no cells.)
- 6 tests with 18 sides of `assertIs` (`plus::testSinglePlusType`, `minus::testSingleMinusType`,
  `concatenate::testConcatenateTypeInference`, `match::testMatchWithMixedReturnType`,
  `map::testMapRelationshipFromOneToOne`, `letFn::testAssignNewInstance`). For `testSinglePlusType`'s first assert
  the product sends `SELECT 'Integer' AS value` for each side; the test plan's verdict has no side and its judgment
  is already `Decided`, held, written when the test was planned. These 6 are the PCT test plans that hold a `Decided`
  judgment.

In these 19 tests the answer is already in the test's plan when it is planned, and the database is asked nothing
of the body's; the product would ask it. Why each is planned so was not read.

These three kinds of value are the sides `HostSides.writable` keeps from the product's planner (the census of
2026-12-06, `docs/records/test-vs-product-census-2026-12-06/CENSUS.md`, H6 and F1, counted there by body with print
probes). This counts them by side and by outcome, with no probe.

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

**For all but one of these sides it is no difference between the test and the product, under the host judge:** the
assert's own verdict in the test plan holds the value the product's plan wrote, with nothing sent for it, for 469 of
470 on PCT and for all 2,086 and 2,032 on the corpus.

**The one that differs:** `meta::pure::functions::lang::tests::letFn::testLetWithParam`,
`assertEq('echo', $f->eval(|letWithParam('echo')->toOne()))`. For the second side the product's plan is the value
`echo`, nothing sent. The test sends `SELECT 'echo' AS value`. The side's type is a class and no primitive, a kind
`HostSides.writable` keeps from the product's planner, so the judge's own road plans it and does not fold it.

**Under the database judge** the test sends one statement for a batch of verdicts, and it carries the folded values:
for `testLessThan_Number` it holds `SELECT TRUE AS value` and `SELECT FALSE AS value`, not the comparisons. Lite's own
door runs both judges by default.

There are two kinds of side.

| The side | PCT | Corpus, DuckDB | Corpus, H2 |
|---|---|---|---|
| A String or a Boolean the test or its door wrote as a literal (the expected value) | 315 | 1,949 | 1,895 |
| An expression the compiler folded to a String or a Boolean | 155 | 137 | 137 |

- **A literal.** The product's rule: a query whose answer is a String or a Boolean literal is answered from the plan,
  nothing sent (`planner.ProductStatements.constant`, "the kinds whose database spelling cannot differ from the
  literal's"; register S199). A whole number is sent (`SELECT 3 AS value`). On PCT they are 279 Strings and 36
  Booleans. On the corpus, 1,629 (DuckDB) and 1,590 (H2) are the expected text of an assert the compatibility door
  judges at the edge: upstream's SQL or printed text, which the door writes in the assert's place.
- **A fold.** The compiler answers the expression itself, before planning, under the fold rule
  (`docs/decisions/folds-and-error-records.md`). On PCT, by the expression's root: `and` 23, `or` 21, `not` 19,
  `equal` 12, `match` 11, `eq` 9, `in` 8, `at` 6, each of `<`, `<=`, `>`, `>=` 6, `isEmpty` 5, `isNotEmpty` 5,
  `first` 2, `last` 2, and 8 others. On the corpus, 134 are one check of two sizes: `assert($columnNames->size() ==
  $columnValues->size(), ...)` in upstream's helper `createRowIdentifier`
  (`core_relational/relational/testDataGeneration/testDataGeneration.pure`), over two written lists, one row for each
  call of the helper, in 49 tests; and 3 are variables. (`assertSqlEquals`'s own assert is not among the measure's
  rows: see "What it does not measure".)

### The tests that send nothing to the database at all

Measured for each body: its whole test plan holds no statement and no load.

**PCT, under the host judge: 70 tests.**

- **43 whose every side is a value both plans wrote.** The product would send nothing either. They are the tests of
  `not` (7), `and` (6), `or` (6), `isEmpty` (6), `match` (4), `let` (2), `at`, `first` and `last` (2 each), and one
  each of `<`, `<=`, `>`, `>=`, `equal` and `eq`. The first of upstream's `testLessThan_Number`'s six asserts is
  `assert($f->eval(|3 < 4))`: the comparison is meant to run on the target. In lite the compiler answers `true`, and
  the database's `<` is not asked. The product does the same for the same query, so the test is faithful to the
  product; and such a test passes on every database, whatever the database would answer. Whether a test of a function
  should be able to pass on a fold is a question about the fold rule, for the user.
- **19 for which the product would send a statement** (above: 13 of a function on an empty list, 6 of `assertIs`).
  Here the test is not faithful to the product: the product asks the database, and the test does not.
- **8 with no side the measure reads**, each an `assertError`.

Under the database judge 5 PCT tests send nothing: 5 of the 6 `assertIs` tests. Every other test the door plans
holds a statement.

**The corpus: 22 tests on DuckDB, 23 on H2**, of 2,613.

- 17 whose every side is a value both plans wrote: 14 whose asserts compare upstream's SQL text at the edge and have
  no rows side (10 are named for DB2 or a composite database; why they carry no rows side was not read), and 3 that
  compare DDL text.
- 4 whose body is a Boolean literal and no assert.
- 1 on DuckDB and 2 on H2 whose rows side the product's planner refuses.

Another 18 corpus tests have every side a value both plans wrote and still send statements: the test-data
generator's `alloy` tests. The only asserts the measure reads in them are `createRowIdentifier`'s check of two sizes
(51 rows), which folds. In the one test plan read (`testAlloyTestDatGenForNestedViews`) that check is the plan's
first verdict, its message is held 4 times for the body's 4 calls, and the plan holds no verdict for the test's own
`assertTestData`.

### The corpus: one shape is most of it

| How the side parts from the product's statement | DuckDB | H2 |
|---|---|---|
| Rows in the product, one aggregated JSON cell in the test | 834 | 787 |
| ... of which a side an assert compares | 371 | 343 |
| ... of which a carried side | 463 | 444 |
| The test plan holds no statement that starts as the product's | 27 | 9 |
| The run's SQL text: stripped by the database in the product, already stripped in the test | 26 | 26 |
| Not yet read one by one | 167 | 119 |

The rows are sorted by where the two statements part, a rule of the session's and not a reading of each: the first
row is a product statement that goes on `SELECT CAST(json_object(` where the test's goes on
`SELECT CAST(coalesce(to_json(list(` (or `json_group_array(`, or H2's `JSON_ARRAYAGG(`). Every differing carried side
is of that first row.

**Rows in the product, one aggregated cell in the test.** Where a side is a collection of instances (the answer of
a class-rooted query) or a serialized graph, the product sends a statement whose rows are the instances; the test
sends a statement that gathers them into one JSON array. It is the shape of every differing carried side: the rows
the edge reads for an assert of a class query's SQL text or values. `meta::relational::tests::getter::testGetterTwice`,
`assertSize($result.values, ...)`, on H2:

- the product: `SELECT CAST(JSON_OBJECT('legalName': "t0".LEGALNAME) AS VARCHAR) AS "result" FROM firmTable ...`
- the test: `SELECT CAST(COALESCE(JSON_ARRAYAGG(JSON_OBJECT('legalName': "t0".LEGALNAME) ORDER BY "t0".ID ...`

On DuckDB the test's is `SELECT CAST(coalesce(to_json(list(json_object(...) ORDER BY ...`. By family on DuckDB the
DIFFERENT sides are the carried side of an `assertEquals` at the edge 260, `assertSize` 210,
`assertJsonStringsEqual` 161, the carried side of an `assertSameSQL` at the edge 143, `assertEquals` 136, the carried
side of an `assertEqualsH2Compatible` at the edge 60, `assertSameElements` 47, and 37 across six other families.

**The run's SQL text.** `sqlRemoveFormatting($result)` takes the newlines and tabs out of the SQL a run sent. With
the run inline, the product sends that to the database:
`SELECT strpos(lower(replace(replace('SELECT t0.FIRSTNAME AS firstName\nFROM personTable AS t0', '\n', ''), '\t',
'')), 'hello') > 0`. With the run at a let, the test's statement holds the text already stripped:
`SELECT strpos(lower('SELECT t0.FIRSTNAME AS firstNameFROM personTable AS t0'), 'hello') > 0`
(`tdsRestrict::testLowerProjectColsEliminated`). The stripping is a fold in the compiler
(`compiler.spec.ResultEnvelopeSplice`, "sqlRemoveFormatting = render with \n and \t stripped"), which fires for a
let-bound run and not for an inline one. Same answer, by Java in one and by the database in the other. In one of the
26 (`projection::qualifier::testQualifierFunctionConsistencyWithDataTypeProperty`) the test's statement has
`replace` calls of the test's own as well.

**Not yet read one by one.** Among them are conditions the host judge splits before it reads them (an
`assert($a == $b)` is measured whole here, a stated limit) and collections of mixed values. Their rows are in the
runner's output; `explain` prints both plans of any one test.

**PRODUCT_REFUSES on the corpus** (DuckDB 228): the side reads a let the product's query door refuses or cannot plan
though the test door plans it: an effect (65), "class query under TypedMap is not resolvable yet" (57), the test-data
generator's node (31), a `TableAlias` with no SQL type (22), a `from()`'s inline test data (13), an `executeInDb`'s
SQL (8), a run at a let (8), and 24 others. The 8 runs at a let are carried sides: the measure writes a run inline
only where its let is a statement of the body, and which let these read was not read.

## What it does not measure

- An assert inside a branch or a lambda, and some asserts inside functions. Which rule of the compiler decides
  that a function's assert reaches the body's root was not read; what was seen: on each lane 196 measured sides are
  of asserts inside functions (the 134 of `createRowIdentifier`, and 62 `assertSameElements` sides in 31 tests that
  call `assertTestData`), and `assertSqlEquals`'s own assert has no row though the test plan holds its verdict and
  sends both its texts as statements (`testDataGeneration::tests::testSimpleTwoTable`).
- An assert that is neither judged at the edge nor one of the verdict functions (`NativeFn.Verdict`): an
  `assertError` gives no side. A body with no other assert at its root is one NO_SIDE row.
- For a side the product answers with a statement: whether the test sends that statement for that side. The
  statement is looked for anywhere in the test plan, so the same text sent for another side or at another step
  counts. Only a value the product's plan wrote is compared at the assert's own verdict.
- The assert's own verdict is found by its place among the plan's verdicts and its arm's name. No constant side of
  these runs was left without one (the 62 `assertSameElements` sides above have no verdict of that arm: the plan's
  arm is `assert`; the product refuses each, so no count changes); a body whose plan orders its verdicts otherwise
  would be misread.
- The statement the test sends at a let that runs an `execute(...)`: the product has no statement of its own to
  compare it with. The sides that read the run are compared.
- A side the host judge splits further before it reads it: it is measured whole.
- Anything but the statement's text: two plans that send the same text to different targets count as the same, and
  what Java does with the rows afterwards (the host judge's comparison) is not looked at.
- Why a body's test plan holds nothing to send. The count says that it does, and the sides say what the product
  would send; what in the test planner decided it was not read.
- The carried sides have no test on a small body: only a compatibility door writes an assert judged at the edge, and
  the test runner's tests reach no compatibility door. The corpus programs alone exercise them.
- A body the test door refuses (TEST_REFUSES), which is more of the corpus on H2 (306) than on DuckDB (167).

## How to run it

```
bazel run //pct:side_parity_pct -- <an existing folder>
bazel run //spec:side_parity_corpus_duckdb -- <an existing folder>
bazel run //spec:side_parity_corpus_h2 -- <an existing folder>
```

Each writes one tab-separated file of rows a judge (ten columns: the test, the statement, the family, the side, the
type, the shape, whether it reads a run, the verdict, the note, whether the body's plan holds nothing to send) and
prints the counts. To see both plans of one test:

```
bazel run //pct:side_parity_pct -- explain <HOST|DATABASE> <a part of a test's name>
bazel run //spec:side_parity_corpus_<lane> -- explain <a part of a test's name>
```

`testplan.SideParityTest`, in `//test-runner:runner_tests_testplan`, runs on every push (14 tests): which sides are
read, the classification, a value the product writes and the test sends, a body with nothing to send, and that a
plain assert under the host judge sends the product's statement for each side, a side that reads a run included.
Those are tests of the measure on small bodies written in the test; the lanes' counts above are held by nothing.

## What it suggests

Views of the session that measured, for the user to decide. Nothing here is ruled.

1. **By outcome, the two planners already agree on most sides.** Where the product sends a statement, a test under
   the host judge holds that same statement for 97.5% of sides on PCT and 87% to 88% on the corpus (91% to 92% of the
   sides an assert compares, 73% to 74% of the rows an edge reads). So moving the planning of an assert into the core
   would, for the sides compared here, mostly remove a second planner. What was not compared (the sides and bodies a
   planner refuses, the statement at a let that runs, the asserts not read) could change too, and is not counted.
2. **The differences have few causes.** On PCT, three kinds of value: the host judge reads 68 sides through its own
   batch statement and answers 31 with nothing sent. On the corpus, one shape, a collection of instances read as one
   aggregated cell, is four fifths of the differing sides.
3. **Some tests send nothing, for two different reasons.** Under the host judge 43 PCT tests pass on what the
   compiler folds or the program wrote. That is the product's own behaviour, so the tests are faithful to it; whether
   the PCT should be able to pass that way is the user's question to rule. 19 more send nothing where the product
   would send a statement: the test planner answers them itself. Those are not faithful to the product, and they are
   small and countable.
4. **A pin is possible, and is the user's call.** The DIFFERENT count of each lane under the host judge, and the
   count of bodies with nothing to send where the product would send, could be held by a guard that only goes down.
   That is a new pin in a guard file and a new job in CI, so it waits for the user's word.

## What was corrected, 2026-12-12

The second independent audit, of `91cfeec8`, found two statements of this record false.

1. **"44 PCT tests send nothing to the database for any side"** and **"It is no difference between the test and the
   product".** The measure looked for a value the product's plan wrote among every value the test plan wrote, not at
   the assert's own side. It now looks at the assert's own verdict: 469 of 470 are the same value there, and 1 is a
   statement the test sends (`testLetWithParam`). The count named no judge: it was the host judge's. And it counted
   bodies whose every measured side was a constant, which is not the bodies that send nothing: the measure now counts
   those directly, 70 under the host judge and 5 under the database judge.
2. **"So do 319 corpus tests."** The measure read only what an assert judged at the edge compares, the expected text,
   and never the rows its edge reads. It now reads them (1,750 sides on DuckDB, 1,711 on H2), and the bodies that send
   nothing are counted directly: 22 and 23.

Also corrected: the 26 sides of `sqlRemoveFormatting` (25 was written); that `assert($f->eval(|3 < 4))` is the first
of six asserts; and the counts by
cause of the corpus's differing sides, whose sorting rule is now stated (393 and 365 were written for the first row's
compared sides, by a rule not written down).

The third independent audit, of `a53b71a6`, found one more false: **"On the corpus, 134 are an equality of two SQL
texts (`assertSqlEquals`)"**, which the correction above had only narrowed. They are `createRowIdentifier`'s check of
two sizes, and `assertSqlEquals`'s own assert is not read by the measure at all. With it: "An assert inside a branch
or a function is not read" (196 sides a lane are of asserts inside functions); "sends nothing at all" and "the
database is never asked" (what is measured is no statement of the body's own); and three statements made of all of a
group that hold for part of it (the batch statement's column, the compared sides of an edge-judged assert, the
verdict found for every side). No count changed.
