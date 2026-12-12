# The fold rule: what was read, measured and spiked (2026-12-12)

The evidence for `docs/designs/2026-12-12-one-fold-rule.md`. A record: it is not a plan and decides nothing.

**Where it was run.** A scratch checkout of `main` at `9db5e751` with the side-parity measure of PR 207 merged in
(`a53b71a6`). Every spike was a temporary edit behind an environment switch, never committed. PCT is channel B on
lite's own setting, DuckDB (`//pct:pct_channel_b_lite_<suite>`, all five suites, 1,249 tests). The corpus is the
relational corpus, 2,613 tests. "The measure" is `com.legend.sideparity.SideParity`
(`docs/records/side-parity-2026-12-10/RESULTS.md`): it plans, and sends nothing. **The measure and its record are on
PR 207's branch and not on `main` as this is written.** The base is behind `main`: a step that builds on these
numbers measures again.

## 1. The rule as it stands, and where it is written

| Where | What it says |
|---|---|
| `docs/TENET_CHARTER.md` Clause 4, "The literal exception, once" | Java may answer without the database only for a value that is verbatim in the typed tree, "never a composite, variable, or call", of a kind whose round trip is trivial: a String or a Boolean ("Integer fails"). "There are no site-local admission rules." |
| `docs/TENET_CHARTER.md` C6.2, `docs/WORLD_MAP.md` section 4 (2026-09-03) | The unroll compares what the program spells and never computes a new value. It names what may be compared and what is the database's. |
| C6.2a (2026-09-29) | A query's schema is computed at compile time, in schema positions only, by a closed list of operations; "never a row value", and "a test pins that a data-position expression is never folded". |
| C6.2b (2026-11-04) | A window frame's bound is folded when spelled; "never a row value". |
| Clause 7, A2 (2026-10-30, 2026-11-07) | `+`, `joinStrings` and `replace` over constant String tokens, for the named texts only. |
| `docs/decisions/folds-and-error-records.md` (2026-11-26) | Two written values are compared only where the token is the value: a String, a Boolean, an enumeration's value, a whole number. |
| D26 (`planner.ProductStatements.constant`) | A query whose answer is a String or Boolean literal is answered with nothing sent. |
| Q-D (2026-11-21, `testplan.HostSides.Fold`) | In a test, Java never computes a value the program compares. |

Every one of these says **what** a fold may do. C6.2a and C6.2b also say **where** (and "never a row value"). C6.2,
the oldest, has no where: it applies wherever the compiler meets spelled values, the query's own answer included.
C6.2 calls itself "Clause 4 applied to the unroll", and the two were never joined at the query's answer: the unroll
turns the call `3 < 4` into the literal `true`, and D26, Clause 4's instance, then answers that literal with nothing
sent, though by Clause 4's first condition a call is never answered so. The test road's token rule (Q-D) admits
whole numbers, lists and lets bound to them, kinds Clause 4 does not admit.

## 2. Where the compiler folds today

Found by a search of `core/`, `test-runner/` and `compatibility/` (an agent's reading; the rows marked "read" or
"probed" were checked by the author as well).

| # | Site | It folds | A new value? | Its guard |
|---|---|---|---|---|
| 1 | `compiler/spec/LiteralUnroll.fold` | the compare-only list (`and`, `or`, `not`, `equal`, `in`, `isEmpty`, `at`, `first`, `size`, the inequalities, ...) and node forms (a spelled field, a cast, `slice`, `drop`, `concatenate`) | no | `LiteralUnrollLedgerTest` pins the list. It reads this one file, and only the forms keyed by a call (`is(c, ...)`, `contains(c.writtenId())`, the `NativeFn` member form): the node forms are not pinned (read). |
| 2 | `compiler/spec/UserCallInliner.literalArms` | `if`, `match`, `map`, `filter`, `fold` over spelled lists, inside an inlined function only | no | none |
| 3 | `compiler/spec/NormalizeFolds` | `size` by an exact multiplicity, `==` of two integers, `and`/`or`, an `if` with a literal condition (inlined bodies only) | no | none |
| 4 | `resolver/LiteralFolds` | an `if`'s condition: Boolean, `isEmpty` of a literal list, `not`, `==` of two literals, **Floats and two kinds of number included** | yes | none (read) |
| 5 | `compiler/spec/StaticFold` | the schema fold of C6.2a: string `+`, integer `+` and `-`, `toString`, `joinStrings`, `indexOf`, `sortBy`, ... | yes (ruled, for schema positions) | no pin of its list; **no test that a data position stays unfolded** (probed, section 5) |
| 6 | `compiler/spec/ColumnsMetaFold` | `.columns.name` and the like, to literal lists | no | none |
| 7 | `compiler/spec/typed/Literals` | constant tokens; `+`, `joinStrings`, `replace` for the ruled texts | yes (ruled, A2) | `JavaEvalLedgerTest`, `LiteralsParityTest`, `LiteralJoinCensusTest` (read) |
| 8 | `compiler/spec/typed/ContextReading` | string `+` for a connection's URL and set-up texts | yes (ruled) | `LiteralJoinCensusTest` |
| 9 | `compiler/spec/typed/WindowFrame.spelled` | integer arithmetic in a frame bound | yes (ruled, C6.2b) | a behaviour test |
| 10 | `compiler/spec/ResultEnvelopeSplice.sqlProducerCall` | `sqlRemoveFormatting($frame)`: the frame's SQL with `\n` and `\t` taken out, in Java, by the function's name | **yes** | none (read; spiked, S6) |
| 11 | `planner/ProductStatements.constant` | a String or Boolean literal answered with nothing sent | no | `ConstantPlanParityTest` (read) |
| 12 | `testplan/LiteralFold` | the same, on the test road | no | the same test |
| 13 | `testplan/HostSides.Fold.TOKENS` (`BodyDriver.foldedSide`) | **test road only:** a String, a whole number, a list of them (the empty list too), a let bound to one | no | none pins its kinds against row 11's (read, spiked) |
| 14 | `testplan/AssertVerdicts.isDecided`, `HostJudge.planNeverEq` | **test road only:** `assertIs` of two type references decided at planning; `assertEq` of an Integer and a Decimal | no | none |
| 15 | `compiler/spec/AssertConditions` (used by `testplan/DatabaseJudge`) | **test road only:** a JSON golden and a literal actual re-written canonically in Java | yes | none |
| 16 | `testdatagen/TestDataPlanner.same` | a verdict decided false at planning (a table or column missing) | no | a behaviour test |
| 17 | `compiler/spec/LiteCrossTypeRule`, `edge/PureCrossTypes` | a comparison across types answered from the types | no | not checked |
| 18 | `lowering/Scalars` and others | a literal index `+ 1`, a literal negated, `at(k)` as `slice(k, k + 1)` | yes (whole-number arithmetic on SQL's own positions) | none |
| 19 | `compiler/spec/PlatformConstants`, `compiler/LiteralMapUnroll` | platform constants, a map over spelled variables | no | none |
| 20 | `compiler/spec/NumberLiterals` | a number literal re-typed to the other side's type | no | not checked |
| 21 | `compat/UpstreamTestBodies`, `compat/UpstreamPrints` (the compatibility doors) | door rewrites; the print rule's tail in Java | yes (ruled, the print rule) | `PrintTailTest` for the tail |

A count that a guard could hold: 122 places in 49 files build a literal typed node (`new TypedCString(...)` and its
like) under `core`, `test-runner` and `compatibility` main code, the type checker's own included.

## 3. What the product answers today, lite's door, DuckDB

A probe through `Compiler.query(...).executionPlan` and a run (a temporary test, not committed).

| Query | The plan | Answer |
|---|---|---|
| `\|true && false`, `\|!true`, `\|[]->isEmpty()`, `\|3 < 4`, `\|1 == 1`, `\|'a' == 'a'` | nothing sent: the compiler's answer | as expected |
| `\|[1,2,3]->at(0)` | `SELECT 1 AS value` | 1 |
| `\|[1,2,3]->drop(1)` | `SELECT UNNEST(list_filter([2, 3], x -> x IS NOT NULL)) AS value` | 2, 3 |
| `\|[]->drop(1)` | `SELECT UNNEST(list_filter(NULL, x -> x IS NOT NULL)) AS value` | no rows |
| `\|if(3 < 4, \|1, \|2)` | `SELECT CASE WHEN TRUE THEN 1 ELSE 2 END AS value` | 1 |
| `\|if([]->isEmpty(), \|'empty', \|'not')` | `SELECT CASE WHEN TRUE THEN 'empty' ELSE 'not' END AS value` | empty |
| `\|'a' + 'b'` | `SELECT concat('a', 'b') AS value` | ab |
| `\|'A'->toLower() == 'a'` | `SELECT lower('A') = 'a' AS value` | true |
| `\|1.5 == 1.5`, `\|if(1.5 == 1.5, \|'same', \|'different')` | sent (`1.5E0 = 1.5E0`) | true, same |
| `\|1 == 1.0` | refused at compile time (the equality rule) | - |

So today the database is asked to concatenate two spelled Strings but not to compare them; an `if` on a spelled
comparison reaches the database as `CASE WHEN TRUE` (a query's own `if` keeps both branches on purpose, to match
legend-engine's plan: `NormalizeFolds.foldInlined`, `testIfIncludingQualifiers`; the condition is the compiler's
answer all the same); and a list function on a spelled list reaches it as the list the compiler already cut.

## 4. The measure: what folding does to the tests

PCT under the host judge (the record on PR 207's branch): 470 constant sides, 315 literals the program wrote and 155
the compiler folded, every fold by a function on `LiteralUnrollLedgerTest`'s list. 70 test plans hold no statement of
the body's own: 43 because every side folds (the product would send nothing either), 19 where the product would send
a statement and the test does not (13 `assertEmpty` of a function on an empty list, 6 `assertIs`), 8 `assertError`.

By function: of the 19 tests of `and`, `or` and `not`, none has a side that reaches a database; of the 6 of
`isEmpty`, none.

## 5. The spikes

Each is a guess, what was run, and what came back.

**S1. "Planning needs the compare-only folds."** Switched off, in `LiteralUnroll.fold` and `NormalizeFolds.fold`:
first nine functions (`and`, `or`, `not`, `isEmpty`, `isNotEmpty`, the four inequalities), then every fold of a
native call.

| | Today | Nine off | Every native-call fold off |
|---|---|---|---|
| PCT tests whose verdict changed, of 1,249 | - | 0 | 1 |
| PCT sides the test sends as the product's own statement | 4,255 | 4,353 | 4,396 |
| PCT sides that differ from the product's | 106 | 106 | 96 |
| PCT sides the compiler folded | 155 | 57 | 17 |
| PCT test plans with no statement of the body's own | 70 | 40 | 29 |
| Corpus bodies the test door refuses to plan (DuckDB) | 167 | 184 | 290 |

- **PCT needs none of them.** With every native-call fold off, the one test that changes is
  `lang::tests::letFn::testLetWithParam`: the database judge fails with "Malformed JSON ... Input: "echo"". The fold
  of `toOne` is what keeps that judge's cast of an `Any`-typed String from being reached: a defect the fold hides,
  the same test the measure reports as its one `CONSTANT_DIFFERENT`.
- **The corpus needs them, and only to choose between things no statement can carry.** The 17 bodies lost with nine
  off: an `if` whose arms are instances of different classes (8), an `if` between two class queries (6), an
  `instanceOf` left undecided (2), a call left uninlined (1). The further 106 with all off: a class query under a
  property access (58) or under a `map` (47), and one more `instanceOf`. With only value-only calls left unfolded
  (S2 without its demand sites) the count is 184 again: every one of the 106 is a fold with an operand no statement
  can carry.
- What moved besides: three of the PCT lanes' judge-SQL pins (first failing check a suite; nine off: Essential
  666,668 to 669,198 characters, Grammar 362,908 to 369,337, Standard 728,418 to 728,612).

**S2. "Then a value-only call can be left to the database everywhere, if a choice may still ask."** A native call
whose arguments and result are all primitives, decimals, enumeration values or of the empty list's type is not
folded (a spelled list of such values counts: its type is its element's); an `if` in an inlined function, and a
`filter` over a spelled list, decide their condition on demand.

- PCT: no test's verdict changes. Corpus (DuckDB): 172 bodies refused, 5 more than today (four of
  `toPostgresModel`'s tests leave `getDynaFunctionConverterMap` uninlined, one a class query under an `eval`): the
  places that ask are not all of them. The spike's value test does not count an `Any`-typed operand, so `toOne` in
  `testLetWithParam` still folds here: S1 is what shows that defect. Taken further in S8.
- **As first run it kept a fold by position** (found by this PR's second audit): `NormalizeFolds`' folds stayed on
  inside every inlined body (`size` by an exact multiplicity, `==` of two Integer literals, `and`/`or` of two
  Boolean literals). A log of every fold, with why it fired, counted 433 of them in 20 corpus bodies on DuckDB, 347
  in 20 on H2, none on PCT (its log shows no fold at that site; that log carries no reason column). **Re-run
  without that site,** an `if` there asking instead: the measure's files are byte
  for byte the first run's on PCT (both judges), DuckDB and H2, with the same PCT outcomes and the same pins.
- **Narrowed to the rule's words:** an `if` or a `filter` decides only where what it chooses between is nothing a
  statement can carry (the `if`'s type; the list's elements). The compiler's folds of value-only calls on the DuckDB
  corpus: 117,936 in 2,253 bodies today, 82,754 in 2,249 under the re-run, 10,491 in 34 narrowed (the Postgres
  model's translator 22, the SQL printer's debug tests 9, three others). Of what was read then, nothing else moves:
  the refusals (172 on DuckDB, 321 on H2), the measure's files, PCT's outcomes and pins. One generator test's plans,
  compared whole, were
  the same under both. Why the decisions it skips leave nothing in a plan was not read. In 2 of the 34 bodies
  (`testExplodeReturnTypeAcceptedNames`, `testTranslateDbType`) 32 `isEmpty` folds are logged outside any place that
  asks, cause not read. The spike has no place where "a recursion over what is spelled ends": an `if` of a plain
  type never decides, and nothing was lost, so the suites do not show that clause of the rule is needed.
- **"Nothing else moves" was said of what had been read.** The product's SQL size baselines had not been run: S9.

**S3. "Or only what the query itself writes."** The same, but only where the inliner is in no inlined function
(`stack.isEmpty()`); inside one, everything folds as today.

| | Today | S3 |
|---|---|---|
| PCT tests whose verdict changed | - | 0 |
| PCT test plans with no statement of the body's own | 70 | 32 |
| PCT tests whose every side folds | 43 | 6 (`match` 4, `let` 2) |
| Tests of `and`, `or`, `not` with a side the database answers | 0 of 19 | 19 of 19 |
| Tests of `isEmpty` with one | 0 of 6 | 6 of 6 |
| Tests of the inequalities with one | 19 of 23 | 23 of 23 |
| PCT sides the compiler folded | 155 | 27 (`match` 11, `in` 8, 8 others) |
| Corpus bodies refused, DuckDB | 167 | 167 |
| Corpus bodies refused, H2 | 306 | 321 |
| Corpus sides the compiler folded | 137 | 3 |

- The judge-SQL pins that moved (first failing check a suite): Grammar 362,908 to 371,067 characters (2.2%),
  Essential 475 to 477 statements, Standard 728,418 to 728,778 characters. Relation and Unclassified held.
- **The 15 bodies H2 loses** all stop at "LIST_FILTER reached a dialect without a list encoding": a call over a
  list of two or more Strings the compiler holds is sent, lite writes such a list with a filter that drops NULLs, and
  its H2 dialect writes no list filter (a probe at the refusal on H2; the bodies' plans on DuckDB). In 14 the call is
  one the query itself writes: `at` on the test-data generator's SQL texts, a list the compiler built
  (`$testData.sqls->at(0)`, 13
  generator tests: sent, each whole text goes to the database inside a list, to take one back) and on a helper's
  names (`getNames()->at(0)`, one routing test). The fifteenth is a generator test where upstream's
  helper `createRowIdentifier` asserts `$columnNames->size() == $columnValues->size()` over written lists of two or
  three names (the corpus's 134 folded sides are this one check; where its lists hold one name it needs no list
  form, and plans on H2). The compiler writes that helper's statements into the body, where the spike's test
  (`stack.isEmpty()`) took them for the query's own: a test of position has to follow a lifted statement, and it
  would keep this one body, not the 14.
- The 32 test plans with no statement: the 6 whose every side still folds, the 8 of `assertError`, and 18 of the 19
  where the product would send and the test does not. The nineteenth, `first::testFirstOnEmptySet`
  (`assertEmpty([]->first())`), sends its statement once `first` is not folded.
- Not checked: whether the corpus's verdicts hold (the corpus spikes planned and sent nothing); cloud dialects.

**S4. "The resolver's fold of Float equality can answer differently from the database."** Not shown. A query's own
`if(1.5 == 1.5, ...)`, `if(1.0000000000000001 == 1.0, ...)` and `if(0.1 == 0.10, ...)` all reach the database
unpruned (section 3), and `1 == 1.0` is a compile error on lite's door. The fold is reached from mapping resolution
(`StoreResolver`, `ChainDispatch`), which the probe did not exercise. It stands as a fold of Floats in Java with no
ruling and no guard, not as a shown wrong answer.

**S5. "The schema fold keeps to schema positions."** It does not. `StaticFold.fold`, as `Overloads` applies it to
the whole body of a function marked `NormalizeRequiredFunction`, given `$t->filter(x | $x.name == 'a' + 'b')`
answers `$t->filter(x | $x.name == 'ab')`, and `$x.age == 1 + 2` becomes `$x.age == 3` (a temporary test calling the
fold on those trees). C6.2a's third clause says that expression stays SQL and that a test pins it. The charter's
guard table has that test landing "with execution plan W4.2"; none is in the tree today.

**S6. "`sqlRemoveFormatting`'s strip in Java can be the database's `replace`."** Partly shown. The measure found
26 sides a lane where the product sends `replace(replace('SELECT ...', '\n', ''), '\t', '')` and the test plan holds
the text Java already stripped: one function, two roads, by how the call is spelled. The spike kept the frame's SQL
read in Java (the call needs it) and handed the text to the function's own String overload, whose two `replace` calls
the database then runs. Of the 14 corpus tests with such a side (DuckDB, `//spec:corpus_one`): 11 pass, 3 fail
(`testBiTemporalUnionAsJoinTarget_correlatedSubqueryQuoting`, `testBiTemporalUnionJoin_milestoningColumnInOnClause`,
`testQualifierFunctionConsistencyWithDataTypeProperty`). In all three the assert is about SQL text, which the
compatibility door judges at its edge when it recognises the side's shape; the spike changed that shape. Whether that
is the whole cause was not read. Not shown either way: that the database's `replace` answers differently from Java's.

**S7. "The test planner's own token rule can be the product's."** Shown for PCT. `Fold.TOKENS`'s rule replaced by
`ProductStatements.constant`'s (a String or Boolean literal; the token rule admits no Boolean today):

| | Today | S7 |
|---|---|---|
| PCT suites passing, pins included | 5 of 5 | 5 of 5 |
| PCT test plans with no statement of the body's own | 70 | 57 |
| PCT sides that differ from the product's | 106 | 93 |
| Corpus bodies refused, DuckDB | 167 | 167 |

The 13 `assertEmpty` tests of a function on an empty list then send the product's own statement
(`SELECT UNNEST(list_filter(NULL, x -> x IS NOT NULL)) AS value`) and still pass. On the corpus one side moves (one
more IDENTICAL, one fewer DIFFERENT). The corpus's verdicts were not run.

**S8. "A fold may be covering for something the product cannot do."** The user, 2026-12-12, of the draft: "The thing
I didn't like is if the folds are compensating for product / compiler deficiency". Two checks.

*What the 123 fold.* The 123 are the corpus bodies that stop planning on DuckDB when every fold of a native call is
off (S1). A temporary log of every such fold that fires, by test, with whether its operands and result are all values
a statement can carry, and one test read from each group in upstream's source:

| The 123, by what stops them | Tests | Where | The folds they need | Over |
|---|---|---|---|---|
| A class query under a `map` | 47 | the model-join mapping tests | `toOne` and `==` on the store's connection, found in the runtime by the test's set-up helper | model objects |
| A class query under a property read | 58 | the test-data generator's tests (44), 14 others | `toOne` of the generator's result and of a spelled object; `zip` of spelled names and values into its input | model objects, pairs |
| An `if` whose arms are objects of different classes | 8 | the Postgres model's translator | `==`, `in`, `and`, `contains` on spelled names | plain values, deciding which object is built |
| An `if` between class queries; an undecided `instanceOf` | 9 | the SQL printer's debug tests | the same, as the printer walks a spelled SQL tree | plain values, deciding the walk |
| A helper left uninlined | 1 | a semi-structured test | `get` of a function from a spelled map | a function |

- 106 of the 123 need no fold over plain values: with those alone off they plan (184 refused, the 17 others). What
  they fold is a model object or a pair: the connection a runtime holds for a store, one object taken from a list of
  one, a field the program spelled. Nothing there is data, and no database could be asked.
- The other 17 are two of upstream's programs that walk a spelled tree of objects and build another (the SQL
  printer, the Postgres model's translator). A comparison of two spelled names decides which object comes next. With
  the compiler deciding such a comparison only where a choice asks (S2's two places), 12 of the 17 plan; the 5 left are
  the translator's: 4 look a converter function up in a map by a spelled name (`getDynaFunctionConverterMap`), a third
  place of choice the spike did not have, and 1 leaves a class query under an `eval`. *Not spiked:* that place.
- So in none of the 123 is a fold standing in for a statement the database should have been sent.

*Where a fold does cover a gap.* Found by sending the call and reading what breaks for a reason other than a choice
the compiler must make:

| The fold | What it hides | How found |
|---|---|---|
| The compiler's answer to a call over a list of two or more Strings it holds (the generator's SQL texts, a helper's names; a list written at the call in 1): `at` (14 corpus tests on H2), the size check in `createRowIdentifier` (1) | Lite's H2 dialect writes no list filter, which is how lite writes a written list, and no list `at`. With the list sent bare, the 1 plans and the 14 stop at "LIST_GET reached a dialect without a list encoding". The filter refuses 13 other corpus tests on H2 today and `at` 30; the dialect's missing list and unnest forms refuse 136 in all that DuckDB plans | S3 and S2 on H2: 306 refused to 321, the same 15, nothing else; a probe at the refusal; a re-run with a written list sent bare |
| `toOne` in `letFn::testLetWithParam` (1 PCT test) | The database judge's cast of an `Any`-typed String | S1 |
| The compiler's answer to `at`, `first`, `last`, `init`, `tail`, `size` and a `match` over a written list, asked alone (11 queries of the product's SQL baseline on H2, 1 `size` on Postgres) | Those dialects refuse the query sent. Which queries, and why, was not read: the baseline prints each family's largest case | S9 |

- Either rule sends 14 of the 15: they are calls the query itself writes. S3's "the query's own must follow a
  lifted statement" would have kept only the fifteenth behind a fold.
- With S2's rule (a call over plain values is sent wherever it is written; the compiler decides one only where it
  must choose between things no statement can carry) there is no test of position: PCT, no verdict moves, the same
  pins as S3, and the measure's two files are byte for byte S3's, so S3's PCT rows are this rule's too; the corpus on
  DuckDB, the 5 above; the corpus on H2, the 15 above. What the compiler still decides is a choice between objects
  (34 bodies, S2). A condition it decides there is not sent, so a gap can still sit behind one: the rule's third
  clause and its per-function proof are for that.
- Across the corpus on DuckDB the log counted folds of plain values inside functions in 2,248 of the 2,613 bodies
  (`isEmpty`, `==`, `contains`, `assert` most of all): the helpers' plumbing. Under S2's rule the corpus on DuckDB
  still plans but for the 5, and the sides that fold fall from 137 to 3.

**S9. "Under S2's rule only a round trip is added to the product's SQL."** Not so. Found by this PR's third audit,
which ran the product's SQL size baselines (G3's guard, in `//gates:local`) that no spike had; its drift file was
read again by the author. Under S2's rule as narrowed:

- **`//core:lean_sql_baseline_test` fails: 786 pins grow.** Set `channel_a`, on each of the 11 databases: statements
  in 16 families (DuckDB 66 to 173 across them; `and` 0 to 20, `or` 1 to 19, `not` 5 to 16), SQL characters in about
  24. Subselects grow on BigQuery, MariaDB, MySQL, Postgres and SQLite. **Queries refused grow** on H2 from 4 to 15
  (`at` 4 to 8, `size` 0 to 2, `first`, `last`, `init`, `tail` and a `match` 0 to 1 each) and on Postgres from 0 to
  1 (`size`). Set `core`, DuckDB: 4 families gain a statement.
- **`//spec:lean_sql_corpus_duckdb` fails: the SQL of store queries grows** in 9 families (`query::filter::equal`
  2,419 to 2,623 characters, `query::routing` 3,103 to 3,323, `query::view` 3,370 to 3,533), and the Postgres
  model's tests go from 2 refused to 7 (S2's 5).
- **What the growth is,** from the three bodies whose plans were read under S2 (the routing test, one generator
  test, the nested-views test): the routing test's store query has `WHERE t1.FIRSTNAME = 'Peter'` today, and under
  the rule `= CASE WHEN 0 >= len(list_filter(['Peter', 'Oliver'], ...)) ... ELSE list_extract(...) END`. That test
  asserts upstream's SQL text, judged at the door: its verdict under the rule is unproven.

**S10. "Then the lists are the cost: send only a comparison or a boolean operator over single values."** S2's
switch, narrowed again: the compiler keeps what is asked of a list (`size`, `isEmpty`, `at`, `first`, `last`,
`init`, `tail`, `concatenate`, `in`, `contains` and the like) and any call with a list or an optional operand.

- No refusal grows: the size baseline's, H2's 306 corpus bodies (today's). DuckDB's corpus stays at S2's 172. PCT:
  no outcome moves; the measure's PCT files are S11's.
- **The store queries still grow** (8 families; 417 pins of the size baseline). From the plans of six bodies read
  under it: `WHERE starts_with(t0.LASTNAME, 'F') AND t0.FIRSTNAME = 'Peter'` becomes `... AND (FALSE OR
  t0.FIRSTNAME = 'Peter')`; a query with no second condition gains `AND (TRUE OR t0.FIRSTNAME IS NULL)`
  (`testBuildFilterWithValueThatCanBeNull`: upstream's helper writes `$value->isEmpty() || $p.firstName == $value`
  into the query, the value spelled at the call); `AND TRUE` becomes `AND 1 = 1` (`testAssociationToMany`).
- So the cost is not the lists. "Sent wherever it is written" stops the compiler shrinking a statement that is sent
  anyway, and that shrinking is what keeps the product's SQL lean.

**S11. "A fold may shrink what is sent; it may not leave nothing to send."** Everything folds as today. Then, where
a query, or an argument of an assert, has become a literal the compiler made (what was written there was not one),
that body alone is planned again under S10's switch. The spike does it at the inliner's entry, for the calls the
planner and the test planner make.

| | Today | S2's rule | S10 | S11 |
|---|---|---|---|---|
| PCT outcomes changed, of 1,249 | - | 0 | 0 | 0 |
| PCT suites failing on a judge-SQL pin | 0 | 3 | 3 | 1 |
| PCT sides the compiler folded | 155 | 27 | 46 | 46 |
| PCT tests whose every side is a constant | 43 | 6 | 18 | 18 |
| Corpus sides the compiler folded, DuckDB | 137 | 3 | 3 | 3 |
| Corpus bodies refused, DuckDB | 167 | 172 | 172 | 167 |
| Corpus bodies refused, H2 | 306 | 321 | 306 | 306 |
| Pins of `LeanSqlBaselineTest` that grow | 0 | 786 | 417 | 344 |
| Queries it counts refused that grow | - | H2 4 to 15, Postgres 0 to 1 | none | none |
| `LeanSqlCorpusTest` (the store queries' SQL) | passes | fails, 9 families | fails, 8 families | passes |

- **Every pin that still grows is a statement that did not exist.** The 344: in set `channel_a`, the same 10
  families on each of the 11 databases (`and`, `or`, `not`, `eq`, `equal`, the four inequalities, and one query of
  `at`'s family whose root is a comparison), each with more statements and so more characters (DuckDB: 63
  statements to 152 across them), and 2 families of set `core` with one more each. `and` and `or` gain one
  subselect each on MariaDB and MySQL. Two keys of the baseline's `constant` set are "pinned and gone". Each is a
  query of spelled values alone (`4 >= 3`, `false && ((12 / 0) > 0)`) that planned no statement and now plans one.
- The one PCT pin: Grammar's judge SQL, 362,908 to 369,204 characters. Essential, Relation, Standard and
  Unclassified pass, pins included.
- **What the compiler still answers alone on PCT** (46 sides): a `match` on a written value's type 11; `in` 8;
  `isEmpty` and `isNotEmpty` of a written list 10; `at`, `first`, `last` of one 9; a variable or a property read of
  a spelled object 6; a `let` 1; `toOne` 1 (`testLetWithParam`, S1). The 18 tests still constant on every side:
  `isEmpty` 6, `at`, `first` and `last` 2 each, `match` 4, `let` 2. All of `and`, `or`, `not` and the inequalities'
  tests have a side a database answers.
- With `in` and `contains` also sent where they are all that is asked: one more query of set `core` gains a
  statement, and nothing else moves. PCT's 8 `in` sides still fold, at a site that switch did not reach (not found).
- Not shown: the two-pass spike is not the mechanism (a second planning of the body); step 2's change (S7) was not
  on; "an argument of an assert" is found by the callee's name; the corpus was planned, not run; no database but
  DuckDB answered a statement, so how each dialect answers `false && ((12 / 0) > 0)` sent whole (Pure stops at
  `false`; today the compiler does) is unknown.

## 6. What the spikes say together

- The compare-only folds are needed where the corpus's library code must choose between things no statement can
  carry. No test in either suite needs the compiler to answer a call over plain values that the query itself writes.
- Leaving those calls to the database moves no PCT verdict, brings the tests of `and`, `or`, `not`, `isEmpty` and the
  inequalities to the database, and shows one defect a fold was hiding.
- A rule that sends what the query itself writes (S3), or every value-only call wherever it is written (S2), loses
  14 or 15 bodies on H2 until its dialect writes a list filter and list `at`, and S2's costs one more place of choice
  on DuckDB (4 bodies, and 1 whose cause that place may not be).
- **Sending a call "wherever it is written" makes the product's SQL fatter** (S9, S10): the compiler's folds inside
  a statement that is sent anyway are what keep it lean, and nothing is hidden by them that a database should have
  answered. What the user's worry is about is the fold that leaves nothing to send.
- **Sending only that** (S11) moves no PCT outcome, refuses no body that plans today on DuckDB or H2, changes no
  store query's SQL, and needs nothing built first. It leaves the compiler reading what is spelled (a position of a
  written list, its size) with nothing sent: 18 PCT tests, against 43 today and 6 under S2's rule.
- In none of the 123 bodies that need folds is a fold standing in for the database (S8).
- The test planner folds more than the product does, and need not.
- Two folds do more than their ruling allows (the schema fold in a data position, S5; the strip, S6) and one has no
  ruling (Floats in the resolver, S4).

## 7. What was not checked

- The corpus's verdicts under any spike: the corpus runs here planned only.
- The third place of choice (a function looked up by a spelled name), and what it takes for the H2 dialect to write
  a list filter and list `at`. Neither is needed under S11.
- The SQL the corpus sends under a spike, beyond: the plans of three bodies under S2 and of six under S10, and the
  two size baselines under S9, S10 and S11 (PCT's pins are its SQL's size).
- S11's mechanism in one pass, and S11 together with S7.
- Any database but DuckDB (PCT) and DuckDB and H2 (corpus planning).
- Every `SqlExpr` literal the lowering builds: row 18 may be longer.
- Rows 15, 16, 17, 19, 20 and 21 of the inventory were not re-read by the author.
