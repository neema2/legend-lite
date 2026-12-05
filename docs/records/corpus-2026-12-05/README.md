# The relational corpus on DuckDB, measured (2026-12-05)

On `claude/corpus-duckdb-f4703r` at 648c4341, measure only. The orchestrator's task of 2026-12-05, on the user's words
("let's ask duckdb and snowflake sessions to do almost exact same on corpus now. For corpus would also like to try to
capture big themes of failure so we have some general explain"). Files here:

| File | What |
|---|---|
| `README.md` | timings and SQL (this page) |
| `THEMES.md`, `themes.tsv` | every test that does not pass, in 14 themes, with class and message |
| `DEVIATIONS.md` | every place the corpus run differs from the product |
| `sql-per-test.tsv` | each test's statements and characters by origin, and its query characters in both editions |

## 1. Timings, each lane alone

Each lane was run alone with nothing else running. The host pass was forced to run again: its outputs deleted, the disk
cache off, the build otherwise warm.

| Lane | Bazel wall | JUnit | The test loop | Target | Against the target |
|---|---|---|---|---|---|
| `//spec:corpus_duckdb` | **124 s** | 121 s | 110 s | under 100 s | **over by about 24 s** |
| `//spec:corpus_h2` | **75 s** | 72 s | 64 s | 50 to 60 s | **over by about 15 s** |

Verdicts:
- DuckDB: 2,282 pass, 276 fail, 5 skipped and 50 accepted, of 2,613 tests;
- H2: 2,153 pass, 411 fail, 5 skipped.

Both rosters are unchanged.

### Where DuckDB's time goes

The lane's own command was run by hand under Java Flight Recorder: the same verdicts, a 105 s loop. Main thread:

| Where | Time | Notes |
|---|---|---|
| **DuckDB running setup statements, which return no rows** (`JdbcStatements.execute`) | **~27 s** | mostly the shared seeds re-sent to every package (section 2) |
| DuckDB detaching each package's workspace (`DuckDbWorkspaces.closeDetaches`) | ~7.5 s | |
| DuckDB running the queries (`JdbcStatements.rows`, `query`) | ~10 s | |
| Lite's type-checker | ~16.6 s | most of it the test planner's inlining (`ProductStatements.inline` 4.3 s) and `TypedQuery.body` |
| Model build, store resolution, lowering, rendering, planner, JSON | ~19 s | |
| The harness (the referee, H2's mirror, the door) | ~4.5 s | the H2 mirror's 89,000 statements cost only ~1.9 s |
| Class loading, the JUnit and JVM start | ~15 s | the JVM and the corpus's model and preload, before the loop |

**Planning against execution against setup:**

| Phase | Time | Share |
|---|---|---|
| Execution (exec, DuckDB, the run) | ~50 s | 51% |
| Planning (compile and plan) | ~41 s | 42% |
| Harness and setup outside both | ~8 s | 8% |

Inside execution, the setup statements are more than half: 27 of the 50 s.

**What would bring DuckDB under 100 s, measured, not built.**
1. **The shared seeds sent once.** Today they are sent to every package (deviation 11): 98% of the seed text is
   re-sent identical, and most of the 27 s is spent on it. Seeding each shared fixture once a run, as the system
   preload is, or only into the packages that read it, would clear the 24 s on its own. This is the harness's design,
   not the product's.
2. **The `toPostgresModel` and `sqlQueryToString` tests.** 12 tests spend 9.3 s type-checking legend-engine's SQL
   generator, then fail by design (theme E).
3. **Workspace detach, 7.5 s.**

The system-metamodel preload is not touched: the user ruled it stays as it is.

### The 20 slowest tests (ms, the profiled run)

| ms | Test |
|---|---|
| 1081 | `meta::relational::functions::toPostgresModel::tests::testConvertJoinTreeNode` |
| 1040 | `meta::relational::functions::toPostgresModel::tests::testConvertAlias` |
| 951 | `meta::relational::functions::sqlQueryToString::debugPrint::testSomeAST_thenIsWrapped` |
| 883 | `meta::relational::functions::toPostgresModel::tests::testConvertSubqueryPredicates` |
| 880 | `meta::relational::functions::toPostgresModel::tests::testConvertSelectSQLQuery` |
| 826 | `meta::external::store::relational::modelJoins::test::testJoinWithConstantDate` |
| 776 | `meta::relational::functions::toPostgresModel::tests::testConvertDynaFnToFunctionCall` |
| 690 | `meta::relational::functions::toPostgresModel::tests::testConvertJoinStrings` |
| 630 | `meta::relational::functions::toPostgresModel::tests::testConvertSelectSQLQueryWithCTE` |
| 583 | `meta::relational::functions::toPostgresModel::tests::testConvertLiteral` |
| 520 | `meta::relational::functions::toPostgresModel::tests::testConvertUnion` |
| 424 | `meta::relational::graphFetch::tests::classMappingFilterWithInnerJoin::testFlatGraphFetch` |
| 422 | `meta::relational::tests::functions::pureToSqlQuery::tesIsToOneDataTypeFunctionExpressionSequence` |
| 400 | `meta::relational::tests::mapping::extend::primaryKey::testPrimaryKeyForB` |
| 392 | `meta::relational::tests::query::drop::testDropWithVariables` |
| 384 | `meta::relational::tests::typeInference::testMathOperationMinusInference_Double_Integer` |
| 384 | `meta::relational::tests::mapping::classMappingFilterWithInnerJoin::TestClassMappingsWithInnerFilterJoinedWithMilestoningDepthTwoNestedGeneration` |
| 351 | `meta::relational::functions::toPostgresModel::tests::testConvertDynaFnToPredicate` |
| 299 | `meta::relational::tests::typeInference::testMathOperationPlusInference_Double_Integer` |
| 294 | `meta::pure::tds::tests::extensions::columnValueDifferenceTest` |

**Where the slowest tests come from.**
- **9 of the 20 are `toPostgresModel` tests**, refused by design.
- **`testJoinWithConstantDate`** (826 ms) is the first test of its package, so it pays the package's setups.
- **The rest are the first tests of big packages**, or metamodel queries (`typeInference`, `pureToSqlQuery`, about
  400 ms each).

By package: `relational::tests::mapping` 23.3 s, `query` 12.4 s, `toPostgresModel` 9.3 s, `projection` 9.0 s,
`testDataGeneration` 6.8 s, `milestoning` 6.7 s, `tds` 5.6 s.

## 2. The SQL, per test

Every statement DuckDB was sent, captured with `-Dlegend.diagnostics=sql-sizes,dump-sql` on the lane's own command:
15,354 statements, every text equal to the executor's own count of its characters.

| Origin | Statements | Characters | Share |
|---|---|---|---|
| `seed`: the test data, setups | 3,701 | 12,330,664 | 41% |
| `system`: the system metamodel, preloaded once (ruled to stay) | 157 | 8,518,317 | 28% |
| `other`: the tests' queries and sides | 8,157 | 6,988,332 | 23% |
| `body`: a body's own statements | 303 | 1,113,065 | 4% |
| `let` | 1,939 | 910,767 | 3% |
| `statement` | 20 | 149,899 | 0.5% |
| `session` (`SET TimeZone`, `SET threads`) | 1,077 | 18,512 | 0.1% |
| **all** | **15,354** | **30,029,556** | |

- **The seeds are 98% re-sent identical text:** 144 distinct scripts sent 3,701 times, the largest 454 times each
  (`BEGIN TRANSACTION; Drop table if exists PersonNameParameter; Create Table ...`). That is deviation 11 of
  `DEVIATIONS.md` again, the largest SQL and the largest setup time at once.
- **The queries** (`other`, `body`, `let`, `statement`): 10,419 statements and 9,162,063 characters. Per test, a median
  of 1,372 characters, a 90th percentile of 4,955 and a maximum of 171,240 (`tesIsToOneDataTypeFunctionExpressionSequence`).
- **28 statements over 40,000 characters** (2,144,468 characters, 23% of the query SQL) are the type-inference and
  `pureToSqlQuery` tests' queries over the system metamodel. Their size is many joins and long generated column names,
  not repetition: no 200-character expression repeats inside them.

**The editions.**
- **Lite's own edition cannot be measured without new code:** the corpus admits legend-engine's and legend-pure's
  doors only (`compat/Harness.java:40`, `Harness.CORPUS`), and lite's door is refused by name.
- **legend-pure's edition runs:** 10,275 query statements and 9,158,511 characters against legend-engine's 10,419 and
  9,162,063. That is 144 statements and 3,552 characters fewer, and 2,217 tests pass against 2,282.

## 3. Expressions written more than once in one statement (the queries)

**The measure is PCT's.** Each statement's largest repeated expression of 25 characters or more is replaced by a name
until nothing repeats; what that saves is what binding every repeat once would save. A test's own table rows and text
with a bound parameter are not counted. The 28 metamodel statements over 40,000 characters are left out; they hold no
repeat.

**Binding every repeat once would save 704,185 characters, 7.7% of the corpus's query SQL** (PCT's was 3.7%).

| Group, by writer | Saving | Cases (three) | Already fixed for PCT? |
|---|---|---|---|
| **A derived table written twice or more** (a view, a union branch or a qualified property's subquery used twice; no `WITH`) | ~357,000 (`(` 305,656, `list_sort(` 35,733, `(SELECT` 15,424) | `testUnionViewOnView` (a 9,266-character subquery twice), `testUnionToUnionMultipleLevels`, `testQualifierWithForkAndOrWithInlineWithOffset` (an 1,802-character `LIST` subquery twice) | **new**: the lowering would write a relation used twice once, as a `WITH` (`SqlWith` exists in the SQL tree) |
| **An instance printed to its canonical JSON per element** (`CanonicalRenderSql`, the `__e` lambda written per side) | 77,496 | `testWhenCaseEqualBooleanLit_thenBothWrapped` (a 637-character `CASE` 17 times) | **PCT's group 2, not fixed**: it goes with the comparison by text (the one-equality program) |
| **legend-engine's SQL model built as structs** (`struct_insert`, `STRUCT`, `struct_extract`, `starts_with`, `error`) | ~131,000 | `testConvertDynaFnToFunctionCall`, `testConvertJoinStrings`, `testConvertUnion` | **new, and of little worth**: the `toPostgresModel` tests, which fail by design |
| **Casts of literals and typed values written per use** (`CAST(`, `values(` with a table's typed column list four times) | ~54,000 | `testUnionToUnionMultipleLevelsWithStringHashing`, `testMilestoningQueryWithSimpleProjectWithMilestoneFilterForcedCorrelated` | **new** |
| **The test-data generator's string hashing per column** (`CASE WHEN _s...` with `sha256` written twice) | ~11,000 | `testUnionToUnionMultipleLevelsWithStringHashing` | **new**: the generator's |
| **`at()`/`toOne()` writing its list twice** (`CASE WHEN 1 >= len(...)`, `list_extract`) | ~13,000 | `testNestedUnionCrossStore`, `testPercentileWindowFunction` | **PCT's deferred group**: waits for the binding node |
| **The variant check** (`CASE WHEN json_type(`) | 1,618 | `testCheckedOneComplexProperty` | **fixed for PCT** (this branch's base has it); what is left is the checked envelope's own |
| **`ORDER BY` repeating a projection** | not seen | | **fixed for PCT** (this branch's base has it) |

**Ranked by what would pay most:**
1. **The seeds once.** 12.1 million re-sent characters and most of DuckDB's 27 s of setup. The harness's, not the
   product's SQL.
2. **A relation used twice written once (`WITH`).** About 357,000 characters, 3.9% of the query SQL; a lowering change
   for every database.
3. **Instances compared as values, not as JSON text.** 77,000; the one-equality program.
4. **`at()`/`toOne()` bound once.** 13,000; the binding node.

The struct-building group is large but belongs to tests that fail by design.
