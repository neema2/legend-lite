# Spike B follow-up: `testAdjustDateTranslationInMappingAndQuery` (2026-12-03)

`meta::relational::tests::mapping::sqlFunction::testAdjustDateTranslationInMappingAndQuery`, the one corpus regression of
batch A. In the pinned source (`testSqlFunctionsInMapping.pure:627`) the written list is `[DatabaseType.DB2]`, bound by a
let (`toAssertDbTypes`); `[H2, Composite]` is another body (`testToSQLStringWithLength`).

**What the step is handed, on variant (a)** (a temporary print, `corpus_one duckdb`): one statement,
`[DB2]->map(db | equalAsWritten(toSQLString(.., $db, ..), toSQLString(.., $db, ..)))`. The map is NOT unrolled and
`$db` is the lambda's variable.

**Road:** a side. `HostAsserts.planAssert` -> `AssertVerdicts.planQuantified`: the map's lambda, its lets dissolved, is
one `assert` with no message, so `simplePredicate`; the test planner takes the VECTOR form (`predicateVector`, judged by
the database per element, `HostJudge.planAllRows`) -> `JudgePlans.plannedSide` -> `BodyDriver.planHostSide` ->
`BodyPlanner.stagedSide` -> `StepAfterInlining.afterInlining`. The base takes the same road to `handed`. Nothing on any
road unrolls this map; it is not a question of where the step sits.

**The smallest change** (commit after `e61c429`, `AssertVerdicts.answeredAtPlanning`): a quantified assert whose lambda
holds a call whose value the core does not compute (`StepAfterInlining.noValueOfTheCores`) is never a vector form
(neither `simplePredicate` nor the vector contract); it takes the unroll (`AssertConditions.unrolledElement`), each
element bound before the step. The step is then handed `equalAsWritten(toSQLString(.., DB2, ..), ...)`.

**Does it pass on DuckDB without the H2 default?** No. It fails by name: `SQL dialect for database type 'DB2' is not
implemented yet` (lite prints its own SQL through a database's dialect, and has none for DB2). At `0784e1c79` it passed
only because `toSqlString` read the unbound `$db` as H2, so both texts were H2's and equal: a pass by the default
invariant 4 forbids. Passing honestly needs a DB2 dialect.

**What it moves, both lanes** (against the baseline): DuckDB 2277/279/7 and H2 2148/414/7, unchanged; rosters, per-assert
ledger and per-test statement census identical. One message moves per lane, this test's:
- base: `NotImplementedException: toSQLString over a database argument whose type is not statically readable (...)`
- follow-up: `NotImplementedException: SQL dialect for database type 'DB2' is not implemented yet`
