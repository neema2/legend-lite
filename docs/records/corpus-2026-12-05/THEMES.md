# The relational corpus on DuckDB: why the tests that do not pass, fail (2026-12-05)

Measured on `claude/corpus-duckdb-f4703r` at 648c4341 (the lean-SQL branch's head), from the DuckDB lane's own run (`//spec:corpus_duckdb`, its host pass's log). Every test that does not pass is in exactly one theme. Sources:
- the fail roster: 276;
- the accepted roster: 50;
- the skipped roster: 5.

**331 tests in all, of 2,613 discovered (2,282 pass outright).** The per-test table is `themes.tsv`: the test, its roster, its theme and sub-theme, its class and its message.

## By class

| Class | Meaning | Tests |
|---|---|---|
| (P) | a product bug or missing feature | 63 |
| (H) | the harness, not the product | 61 |
| (R) | refused or accepted by name, on purpose | 171 |
| (E) | legend-engine departs from Pure | 22 |
| (D) | the database's representation | 14 |
| (S) | serialization only | 0 |

**What this says.** Only 63 of the 331 (19%) are lite's product.
- **The rest are not lite's answers:**
  - 171 are refused or accepted by name: tests of legend-engine's planner and text, or failures the rosters accept;
  - 61 are the harness's own limits (the SQL-text referee, and replays on empty databases);
  - 22 are legend-engine departing from Pure;
  - 14 are a double's last digits.
- **No test fails on serialization alone (S).**
- **The real wrong answers are the 6 of theme N.** The other product themes (H, I, K, L, M) are refusals or missing features, not wrong answers.

## The themes, biggest first

### A. legend-engine's plans, SQL text and result JSON used as values by the test: 84 tests, class (R)

The test treats legend-engine's own artifacts as data: it calls `toSQLString`, `planToString`, `executionPlan(...)` and then navigates or executes the plan, or reads `executeLegendQuery`'s JSON with a JSON walk. These are legend-engine's implementation details, not Pure's meaning. legend-engine itself refuses them in a user's query ("Function does not exist"), and lite refuses them by name. They are tests of legend-engine's planner, not of a query's answer.

Examples:
- `testPersonToFirmUsingFromProject` (meta::external::store::relational::modelJoins::test): NotImplementedException: an execution plan is not a value lite computes: lite never reads, compares or navigates one; in legend-engine's and legend-pure's code it runs meta::pure::executionPlan::execute of a plan meta::pure::executionPlan::executionPlan builds, with no parameter values, as that plan
- `testClassPropertyOpenVariable` (meta::pure::executionPlan::tests): NotImplementedException: legend-engine's plan-text functions (toSQLString, toSQLStringPretty, toNonExecutableSQLString, planToString, planToStringWithoutFormatting, executionPlan and the DDL text generators) are not a user's to call: legend-engine refuses a query or a model that calls one when it co
- `testRelationStoreAccessorOnView` (meta::relational::tests::mapping::relation): ModelException: executeLegendQuery's result is legend-engine's JSON: a compatibility door prints it at the edge where a test reads it by a walk of legend-pure's JSON functions; the product writes a query's rows by its result writers (JSON, CSV, Arrow)

### B. SQL-text asserts the referee cannot judge: the golden SQL fails or differs on the reference H2: 37 tests, class (H)

The test asserts legend-engine's SQL text. The corpus's door turns that assert into a row comparison: it replays the golden SQL on a reference H2 and runs ours on DuckDB. Here the replay itself cannot run: the golden names schemas the reference H2 never created (`productSchema`, `SNDB`), compares with `now()` (`datediff-to-now`), or the text is a plan, not SQL. In 4 tests both ran and the rows differ in the H2-advisory comparison. The harness gives up, so these are its limits, not lite's answers.

Examples:
- `testRelationalDatabaseMapper` (meta::pure::alloy::connections::tests::relationalMapper): AssertFailed: assertEquals (sql-text, oracle declined: golden execution: Schema "SNDB" not found; SQL statement:   select "root".ID as "pk_0", "root".NAME as "name" from snDB.productSchema.productTable as "root" [90079-214])
- `testFilterInWithResultSorcedFromAnExpression` (meta::pure::executionPlan::tests): AssertFailed: assertEquals (sql-text, oracle declined: plan-text unformatted (planToStringWithoutFormatting) — its SQL is not a statement)
- `withPlatform` (meta::pure::executionPlan::tests): AssertFailed: assertEquals (sql-text ROW verdict — golden rows vs ours diverged): h2-advisory divergence: golden SQL on H2 gave 2 row(s), our pipeline gave 1 row(s); golden-only [Allen, Johnson], ours-only [Johnson, Allen]

### F. accepted or skipped by design (test-data generator text, alloy shells, no assert): 35 tests, class (R)

Failures the rosters accept by name: the test-data generator's fetch text (19), alloy shell bodies no test class admits (7), a read-only reload, an unordered group's `joinStrings`, engine texts not written for tests. Also 5 tests with no assert at all.

Examples:
- `TestDatGenForNestedViews` (meta::relational::testDataGeneration::tests): by-design:read-only-reload(S192)     after the test-data generator's slice was reloaded
- `testAlloyTestDatGenWithQuotedColumns` (meta::relational::testDataGeneration::tests::alloy): not-offered:alloy-shell-body-class(S305)     no class admits the body
- `testConstant` (meta::relational::testDataGeneration::tests): by-design:test-data-generator-fetch-text(S193)     expected: "select top 20

### E. tests of legend-engine's own SQL generator and its text (processors, flags, DDL and SQL spelling): 31 tests, class (R)

Tests of legend-engine's SQL generator itself: its `DbConfig` processors, null-ordering flags, `toPostgresModel`, and asserts on its exact SQL or DDL spelling (`INT` against lite's `INTEGER`, a union's inner alias, quoted milestoning columns). Lite's compiler is the implementation and writes its own text, so these are walled or refused by design.

Examples:
- `testProcessIdentifierWithQuoteChar` (meta::relational::functions::sqlQueryToString::default): type: walled body 'meta::relational::functions::sqlQueryToString::DbConfig$prop$selectSQLQueryProcessor': the engine's SQL printer — the platform's compiler is the implementation (the post-processor design session decides which passes the platform implements)
- `testTempTableSqlStatementsForH2` (meta::relational::functions::sqlQueryToString::tests): NotImplementedException: the program road does not plan this body: host judge's planner refused an assert [assert]
- `testUseDbNativeImplicitNullOrderingResolutionConnectionDisabledIsInert` (meta::relational::functions::sqlQueryToString::tests): TypeInferenceException: in function 'meta::relational::functions::sqlQueryToString::useDbNativeImplicitNullOrdering': unknown function 'meta::pure::executionPlan::featureFlag::contextHasFlag' — no function of this name in the native or user catalog (unported platform function, or a misspelling) [inl

### D. lite's SQL replayed for a row match against tables no setup created: 24 tests, class (H)

A plan-text test (`executionPlan(...)` with a SQL-text assert) that never loads data: under "always run the SQL for a row match" the corpus runs lite's SQL on DuckDB, where no setup created the test's tables (`Trades.Trade`, `Bicycle`, `Person`). The failure is the replay meeting an empty database, not the SQL.

Examples:
- `testJoinWithConstantDate` (meta::external::store::relational::modelJoins::test): DataError: Catalog Error: Table with name "Trades.Trade" does not exist because schema "Trades" does not exist.   LINE 4:   FROM "Trades"."Trade" AS t0   ^
- `inheritance` (meta::pure::executionPlan::tests): DataError: Catalog Error: Table with name Bicycle does not exist!   Did you mean "accountTable"?   LINE 4:   FROM Bicycle AS t0   ^
- `tdsWithEnumReturn` (meta::pure::executionPlan::tests): DataError: Catalog Error: Table with name Product does not exist!   Did you mean "productSchema.ProductTable"?   LINE 4:   FROM Product AS t0   ^

### G. legend-engine's golden departs from Pure (accepted engine defects, H2 DECIMAL scale and DECFLOAT arithmetic): 22 tests, class (E)

legend-engine's expected answer is not Pure's: an empty string read as null, `joinStrings` over a literal collection, digests, H2 literal coercion, H2's DECFLOAT division and average, and `parseDecimal` cut to H2's default DECIMAL scale (`123.45` for `123.450021`). Lite answers Pure's way. 20 of them are rows of the accepted roster; the 2 `parseDecimal` tests are not and need a register row.

Examples:
- `testToSQLStringParseDecimalExecutioninH2` (meta::relational::tests::mapping::sqlFunction::parseDecimal): AssertFailed: expected: [[123.45], [100.01]], actual: [[123.450021000000000000], [100.009000000000000000]]
- `columnValueDifferenceWithoutPrevalTest` (meta::pure::tds::tests::extensions): engine-golden-defect:adjust-strictdate-render     2014-12-01T00:00:00.000000000+0000
- `testExtendDigest_Relational` (meta::pure::tds::tests::extensions): engine-golden-defect:digest-joinStrings     9e103ea06a6999b4c5a86cf25d68b083

### C. SQL-text asserts on another database's SQL (DB2, Composite): 21 tests, class (R)

The test asserts the SQL legend-engine would write for DB2 or a composite store. No reference database of that dialect exists to replay it, and lite never promises legend-engine's SQL text (CP-4), so the referee declines by name.

Examples:
- `testEqualityInFilterOnOptionalPropertiesLegacy` (meta::relational::tests::functions::sqlstring): AssertFailed: assertEquals (sql-text, DB2 — no reference database replays this dialect, and no text of ours is written)
- `testIsDistinctSQLGeneration` (meta::relational::tests::functions::sqlstring): AssertFailed: assertSameSQL (sql-text, DB2 — no reference database replays this dialect, and no text of ours is written)
- `testToSQLStringComposite` (meta::relational::tests::functions::sqlstring): AssertFailed: assertEquals (sql-text, Composite — no reference database replays this dialect, and no text of ours is written)

### H. functions lite does not have (protocol transformation, external formats, other unported functions): 15 tests, class (P)

The test calls a function lite has not implemented: legend-engine's protocol transformation (`transformPlan`), external-format test extensions, and other platform functions outside lite's catalog. Some may be out of the product's scope (protocol JSON); none is refused by name yet.

Examples:
- `testPlanWithLocalH2ConnectionWithSQL` (meta::pure::executionPlan::tests::datetime): type: unknown function 'meta::protocols::pure::vX_X_X::transformation::fromPureGraph::executionPlan::transformPlan' — no function of this name in the native or user catalog (unported platform function, or a misspelling)
- `testEnumPushDownWithExternalFormat` (meta::pure::executionPlan::tests): type: unknown function 'meta::external::format::shared::transformation::tests::exampleExternalFormatExtension' — no function of this name in the native or user catalog (unported platform function, or a misspelling)
- `testPlanForExecutionOption` (meta::pure::executionPlan::tests): type: unknown function 'isExecutionOptionPresent' — no function of this name in the native or user catalog (unported platform function, or a misspelling)

### I. mapping and store-resolution gaps: 14 tests, class (P)

Lite's store resolution cannot map what the test asks: a class or association missing from the mapping as lite reads it, a model-to-model explosion (a roadmap feature), a class query under `map` or `new`, a class-result mapper that ignores its parameter, a user call left uninlined.

Examples:
- `planGraphFetchWithDerivedProperty` (meta::pure::executionPlan::m2m2r::tests): AssertFailed: assertEquals (sql-text, rows underivable — NotImplementedException: class query under TypedGraphFetch is not resolvable yet (H2 vocabulary))
- `testModelConnectionJoin` (meta::pure::executionPlan::tests): AssertFailed: assertEquals (sql-text, rows underivable — MappingResolutionException: class 'meta::pure::mapping::modelToModel::test::shared::src::_Person' is not mapped in mapping 'meta::pure::mapping::modelToModel::test::simple::simpleModelMappingWithAssociation')
- `testCrossMappingJsonToDBWithExplosion` (meta::pure::graphFetch::tests::XStore::inMemoryAndRelational): MappingResolutionException: class 'meta::pure::graphFetch::tests::XStore::inMemoryAndRelational::T_Trade' is not mapped in mapping 'meta::pure::graphFetch::tests::XStore::inMemoryAndRelational::crossMapping5' (M2M explosion 'tradeId*' is a roadmap feature (index-aligned zip fan-out — one target inst

### J. a Float's last digits: H2's exact decimals against the database's double: 14 tests, class (D)

Calendar aggregations (annualized, ytd, p12mtd...) differ in the last digits (`6.84` against `6.840000000000002`). The reference computed them in H2's exact decimals; lite's Float is the database's double, so the sums round differently. The value is the same to 15 digits.

Examples:
- `testAnnualizedValue` (meta::relational::tests::functions::pureToSqlQuery::calendarAggregations): AssertFailed: expected the elements ["hireType,annualized", "Campus,9.812850678733032", "Lateral,9.267692307692307", ""] in any order, got ["hireType,annualized", "Campus,9.812850678733032", "Lateral,9.26769230769231", ""]
- `testCmeValue` (meta::relational::tests::functions::pureToSqlQuery::calendarAggregations): AssertFailed: expected the elements ["hireType,cme", "Campus,0.5131221719457013", "Lateral,0.5644343891402714", ""] in any order, got ["hireType,cme", "Campus,0.5131221719457014", "Lateral,0.5644343891402716", ""]
- `testP12MtdValue` (meta::relational::tests::functions::pureToSqlQuery::calendarAggregations): AssertFailed: expected the elements ["hireType,p12mtd", "Campus,6.84", "Lateral,7.24", ""] in any order, got ["hireType,p12mtd", "Campus,6.840000000000002", "Lateral,7.239999999999998", ""]

### K. test bodies the test runner does not plan: 11 tests, class (P)

The test runner (a product feature) declines the body: an assert judged at the edge inside a body routed to the system store, or no body class admits the program's shape (asserts mixed with effects and checks, a last query through a class's extent).

Examples:
- `testPlanForDateTimeConstantParameterESTTimeZone` (meta::pure::executionPlan::tests::datetime): NotImplementedException: the program road does not plan this body: an assert judged at the edge in a body routed to the system store is not judged -- the rows it reads are the user's tables

### L. lite's type-checker refuses legend-engine's code: 10 tests, class (P)

Lite's type-checker refuses legend-engine's code: no overload or qualified property matching, a `let` whose type is only known at its use, a project column with no name, `from()` given a variable, a typed property mismatch.

Examples:
- `testSupportStreamFlagWithGraphFetchAndFrom` (meta::pure::executionPlan::tests): type: deferred let binding '$targetGraph' has no type outside a consuming call position (tree/colspec bindings resolve at their call sites)
- `testFlatten_ViaNoArgMapping` (meta::pure::graphFetch::tests::m2m2r::milestoning::milestonedSourceToNonMilestonedTargetProperty): type: from() argument 1 must be a mapping or runtime reference, got TypedVariable
- `testPrerouting42` (meta::pure::router::preeval::tests): type: a name-less project column must be a property navigation (its leaf names the column); give explicit names for computed columns

### M. match() over extension-contributed arms: 7 tests, class (P)

`match()` whose arm list is built at run time from extensions: the lowering folds only a literal arm list.

Examples:
- `testConnectionEqualityAllButOnePropertySame` (meta::relational::metamodel::execute::tests): NotImplementedException: scalar match: the arm collection has a non-literal prefix (extension-contributed arms) that did not fold to [] — the lowering has no runtime arm list
- `testCreateTempTableStatement` (meta::relational::tests::ddl): NotImplementedException: scalar match: no arm statically accepts input type meta::relational::metamodel::datatype::DataType

### N. a different answer (union mappings, a TDS row): 6 tests, class (P)

Lite's answer differs: union mappings and union views (`testChainedUnions`, `testProjectThroughAsso`: the assert is false), and one TDS where a filter in a mixed mapping pairs the wrong names (`testMixedMappingWithFilterInProject`). These are the real wrong answers to read first.

Examples:
- `testMixedMappingWithFilterInProject` (meta::relational::tests::mapping::relation): AssertFailed: expected: "#TDS\n   name1,name2\n   David,null\n   Fabrice,null\n   John,John\n   Oliver,Fabrice\n   Oliver,Oliver\n#", actual: "#TDS\n   name1,name2\n   David,null\n   Fabrice,Oliver\n   John,John\n   Oliver,Oliver\n#"
- `testChainedUnions` (meta::relational::tests::mapping::union): AssertFailed: Assert failed

