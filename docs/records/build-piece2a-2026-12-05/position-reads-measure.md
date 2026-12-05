# The widened refusal, measured before it is built (piece 2A build, ruling 5 (d), 2026-12-05)

Measured by a probe in `OrderedAsserts.rewrite` (not committed): every test assert one of whose arguments makes a
single-position read (`at`, `first`, `head`, `last`) of more than one value whose order the program does not define
(`OrderView.INCIDENTAL`), a position read of a list of relations excepted. The shapes are classified by reading each
test's Pure source (a script: `let tds = $result.values->at(0)` aliases resolved; a size is an `assertEquals(n, X->size())`
or `assertSize(X, n)` on the same source). The refusal runs on every door after the door's rewrite
(`TestPlanner.lifted`), so an assert the compatibility door does not rewrite is refused there too.

## Totals

| Suite | Tests flagged | Rewritten by the briefed door rewrite (rows, full or partial cover) | Refused |
|---|---|---|---|
| Corpus DuckDB | 86 | 24 | 62 |
| Corpus H2 | 86 (the same) | 24 | 62 |
| PCT channel A and B (DuckDB) | 0 | -- | 0 |
| Core | 0 | -- | 0 |
| Test runner | 1 (`exec.TaggedListProgramTest#aRawGridCellBesideAFusedAssertHoldsUnderBoth`) | -- | 1 |
| Compatibility | 3 (`PlanHandleAtACompatibilityDoorTest` x2, `GeneratedTestDataProgramTest#theQueryRunsOverTheSlice`): `$r.values->at(0)` of a TDS envelope, a false positive (the list holds one result) | -- | 0 once the detection excepts a TDS envelope |

## The 86 corpus tests by shape

| Shape | Tests | Exact rewrite with an existing assert? |
|---|---|---|
| ROWS-FULL: `X.rows->at(i).values` for i = 0..n-1, size n asserted | 20 | yes: `assertSameElements` of a table literal (the door's `asRows`) |
| ROWS-PART: rows, size asserted, some positions (the two `tree` tests) | 2 | sub-multiset of rows: no existing assert |
| helper rows (`forced::filter` x2, inside `testFilterMappingWithProjectionOverlapp(isolation)`) | 2 | as ROWS-FULL once the walk reaches the helper |
| ROWS-NOSIZE: rows, no size asserted | 3 | sub-multiset of rows: no existing assert |
| PICK-FULL: `X->at(i).p` covering 0..n-1, size n asserted (mostly n = 1) | 22 | n = 1: `at(0)` is `toOne()` once the size holds (exact); n > 1: no |
| PICK-NOSIZE: `X->at(i).p` with no size asserted (mostly one index) | 19 | one index: `exists(e | <the reads of that index>)` (exact); more: no |
| PICK-PART | 1 | no |
| FIRST: `first()`/`head()` of unsorted rows | 9 (+1 with a pick) | as PICK-NOSIZE |
| HELPER: the read is in a helper or a let the script did not follow | 7 | unknown |

Known false positives to fix in the detection before it refuses: `$result.activities->at(0)` (`query::simple::testSQLComments`),
raw `executeInDb` results (`metamodel::execute::tests::testExecuteInDbToTDS`, `mapping::dates::datetime::retrieveDateWithTimeZone`),
a TDS envelope's `values->at(0)` (the compatibility tests).

## Every corpus test the briefed rewrite leaves to the refusal (62, both lanes)

- `meta::relational::graphFetch::domain::tests::testGraphFetch`: HELPER
- `meta::relational::metamodel::execute::tests::testExecuteInDbToTDS`: PICK-NOSIZE
- `advanced::forced::structure::testQualifierQuery`: PICK-NOSIZE
- `advanced::forced::structure::testQualifierQueryWithOr`: PICK-NOSIZE
- `advanced::forced::structure::testQualifierWithOperation`: PICK-NOSIZE
- `advanced::forced::structure::testTwoQualifiersWithOperation`: PICK-NOSIZE
- `advanced::structure::testQualifierQuery`: PICK-NOSIZE
- `advanced::structure::testQualifierQueryWithOr`: PICK-NOSIZE
- `advanced::structure::testQualifierWithOperation`: PICK-NOSIZE
- `advanced::structure::testTwoQualifiersWithOperation`: PICK-NOSIZE
- `aggregationAware::testRewriteAsNOP::nonGroupBy::testRewriteFilter`: HELPER
- `aggregationAware::testRewriteAsNOP::nonGroupBy::testRewriteGetAllQuery`: HELPER
- `aggregationAware::testRewriteAsNOP::nonGroupBy::testRewriteProjectFunction`: HELPER
- `aggregationAware::testRewriteAsNOP::nonGroupBy::testRewriteProjectFunctionMulti`: HELPER
- `aggregationAware::testRewriteAsNOP::nonGroupBy::testRewriteTDSOperation`: HELPER
- `ddl::dropAndCreateTable`: PICK-FULL
- `groupBy::testSimpleJoinStrings`: FIRST
- `loadCsv::testLoadCsv`: PICK-NOSIZE
- `mapping::association::inheritence::testSubTypeFilter`: PICK-FULL
- `mapping::boolean::testGet`: PICK-PART
- `mapping::classMappingFilterWithInnerJoin::testPropertyProjectionQueryWithInnerJoinClassMappingWithMilestoningTableFilter`: PICK-FULL
- `mapping::dataType::testSimpleTypeMappingProjectNulls`: ROWS-NOSIZE
- `mapping::dates::datetime::retrieveDateWithTimeZone`: PICK-NOSIZE
- `mapping::embedded::testExistsWithEmbedded`: FIRST, PICK-NOSIZE
- `mapping::groupBy::testGroupByMappingWithFilterOnAggregateWithProject`: FIRST
- `mapping::inheritance::relational::testSubTypeFilter`: PICK-FULL
- `mapping::inheritance::relational::union::testSubTypeFilter`: PICK-FULL
- `mapping::propertyfunc::simple::testSimplePropertyFuncGetAll`: PICK-FULL
- `mapping::propertyfunc::withjoin::testSimplePropertyFuncGetAllWithJoin`: PICK-NOSIZE
- `mapping::propertyfunc::withjoin::testSimplePropertyFuncQueryWithJoin`: PICK-NOSIZE
- `mapping::sqlFunction::stringToFloat::testFilter`: HELPER
- `mapping::tree::testQuerySimple`: PICK-FULL
- `mapping::tree::testQueryWithOr`: PICK-FULL
- `mapping::tree::testQueryWithResultWithAnd`: PICK-FULL
- `milestoning::bitemporal::testBiTemporalAllTypeQuery`: PICK-FULL
- `milestoning::businessdate::testDerivedDateArgFromOuterVarInFilterLambda`: PICK-FULL
- `milestoning::businessdate::testIsolationOfCaseStmtTrueFalseFilters`: PICK-FULL
- `milestoning::businessdate::testMilestoningQueryWithMilestoneFilterANdDifferentDatesOnTypeAndProperty`: PICK-FULL
- `milestoning::businessdate::testMilestoningQueryWithMilestoneFilterOnAssociationProperty`: PICK-FULL
- `milestoning::businessdate::testNonMilestoningQueryWithMilestoneFilterOnAssociation`: PICK-FULL
- `milestoning::businessdate::testNonMilestoningQueryWithMilestoneFilterSimple`: PICK-FULL
- `milestoning::businessdate::testNonMilestoningQueryWithMilestoneFilterVariableRundateWithinLambda`: PICK-FULL
- `milestoning::businessdate::testPlanQueryWithVariableRundateWithinLambda`: PICK-FULL
- `milestoning::latestDate::testLatestIgnoredForNonMilestonedMappedClasses`: PICK-FULL
- `milestoning::qualifier::testPlanFilterWithMilestoning`: PICK-FULL
- `projection::filter::in::H2Test`: PICK-FULL
- `projection::filter::testChainedFiltersGet`: PICK-NOSIZE
- `projection::filter::testChainedFiltersQuery`: PICK-NOSIZE
- `projection::qualifier::testSimpleBoolean`: ROWS-NOSIZE
- `projection::qualifier::testSimpleDerivedThroughAssociation`: ROWS-NOSIZE
- `query::enumeration::testInQueryWithEnum`: PICK-NOSIZE
- `query::filter::exists::testDupsFilterNoProjection`: FIRST
- `query::filter::exists::testDupsFilterProject`: FIRST
- `query::filter::greaterThan::testGreaterThanDate`: PICK-FULL
- `query::function::divide::testDivideFunctionPrecision`: PICK-NOSIZE
- `query::simple::testSQLComments`: PICK-NOSIZE
- `tds::groupBy::groupByAfterASortOnColumnInGroupBy`: FIRST
- `tds::groupBy::groupByAfterASortOnColumnNotInGroupBy`: FIRST
- `tds::groupBy::groupByAfterConcatenate`: FIRST
- `tds::groupBy::simpleGroupByWithAssociationWithJoinStrings`: FIRST
- `tds::groupBy::simpleGroupByWithJoinStrings`: FIRST
- `tds::tdsFilter::testFilterOnEnum`: PICK-NOSIZE

## After the exact rewrites and the detection fixes (the orchestrator's reply, 2026-12-05), re-measured

Head `df15b2c3`, measured with the same probe (not committed) plus one at the door's rewrite. Against the build branch
before ruling 5 (`b1`, ScanOrder still in place on both):

| Suite | Moved verdicts | Rewritten at the door | Still read by position (the residue) |
|---|---|---|---|
| Corpus DuckDB | +11 pass, 0 fail (forced::filter x2, map::testSequenceMapWithConfusingSetImplementation, mapping::filter::testFilterMappingWithProjectionOverlapp, selfJoin x2, tree::testProjectionDeeper(Inlined), projection::enumeration x3) | 74 | 3 |
| Corpus H2 | 0 | 74 | 3 (the same) |
| PCT A and B (DuckDB) | 0 | -- | 0 |
| Core, test runner, compatibility | 0 (the same 3 known reds: AssertBarTest, JsonWalkSidesTest.anExecutedSerializesValues, UpstreamPrintsTest.printedSidesAreBatchedAsAnySideIs) | -- | 1 |

The exact forms (`compat.UpstreamTestBodies.positionsOrderFree`), each typed by the type-checker from a skeleton:
- one index read: `assert(S->filter(r | <every condition at that index>)->size() >= 1)` (a filter, not `exists`: the
  product plans `exists` over a list's values alone, and over a class query's rows it does not);
- several indices, each an equality of the same projections: per distinct written tuple of count c,
  `S->filter(r | <its equalities>)->size() >= c`;
- conditions: `assertAsPredicate`'s (assert, assertFalse, assertEquals, assertEqWithinTolerance), and
  `assertSize(read, 1)` as true, `assertEq` as `eq`, `assertSameElements` of one value as `==`;
- a TDS row's `values` against a written list (or one value for a one-column row) column by column
  (`$r.c == v`, `^TDSNull()` as `$r.c->isEmpty()`), each cell of its column's type; a written list against a list of
  the row's values element by element; a read made more than once in one statement; `$row->toOne()` as the row;
- a helper whose own asserts read rows by position, unfolded into the body where that makes them order-free
  (forced::filter's `testFilterMappingWithProjectionOverlapp(isolation)`).

Detection fixes (`compiler.spec.OrderedAsserts.isPositionRead`): a relation, a TDS (an envelope's `values` of a
relation's query), an execution's `activities` (filtered or cast too), a raw grid (`executeInDb`, `executeInDbToTDS`,
typed `TypedRawSqlRelation`; the orchestrator's ruling) and the test-data generator's texts are not refused over.
`exec.TaggedListProgramTest` and `integration.PlanHandleAtACompatibilityDoorTest` x2 read their one row or one TDS by
`toOne()`.

The residue, every test the widened refusal would still refuse at a compatibility door:

| Test | Shape | DuckDB | H2 |
|---|---|---|---|
| `relational::tests::mapping::tree::testJoinIsolationDeeper_LeftOuterLeftOuterThenInner` | ROWS-FULL: `$tds.rows->at(i).values` against `[11, 'OrgName3']`; lite types the column `number` String where the test writes an Integer, so no exact column-by-column form types | pass | pass |
| `relational::tests::mapping::tree::testJoinIsolationDeeperTwoIsolations_LeftOuterLeftOuterThenInner` | the same | pass | pass |
| `relational::graphFetch::domain::tests::testGraphFetch` | a false positive: `$plans->at(i)` of a list of execution plans a function computes, not rows (its order is the language's); fails at compile today (`save_T_MANY...` unknown) | fail | fail |
| `testdatagen.GeneratedTestDataProgramTest#theQueryRunsOverTheSlice` (lite's own) | a false positive: upstream's helper `loadAndTestExecution` (copied in `GeneratorFixtures`) reads `$result.values->at(0)` of a plan's execute, typed `Any` (one TDS) | pass | pass |
