rows = {}
def s(names, reason, ev):
    for n in names.split():
        rows[n]=(reason,ev)
EP='meta::pure::executionPlan::tests::'
s(' '.join(EP+x for x in 'simpleExpression simpleExpressionWithMultipleVariables simpleExpressionWithVariable testFilterEqualsWithOptionalParameterDateTimeWithTimeZone testFilterWithOpenVariable twoExpressionWithConstant twoRoutedExpressions'.split()),
  'NOT_SEEDED','executionPlan/tests/executionPlanTest.pure: no BeforePackage for meta::pure::executionPlan::tests; plan-text only (assertEquals on planToString); filters are also on non-data literals/params (bla/ok/test/${var})')
s(EP+'testTwoMappingsOneRuntime '+EP+'testTwoMappingsOneRuntimeWithoutExternalMapping','NOT_SEEDED','executionPlanTest.pure:1979/1994: no package setup; plan text only; inner-joins otherFirmTable, which createTablesAndFillDb only creates empty (relationalSetUp.pure:1421)')
AS='meta::relational::tests::advanced::structure::'
s(AS+'testQualifierContainingAJoinWithIsolationAndExistsDeep '+AS+'testQualifierWithIsolationAndExistsDeepWithParallelProject','FILTER_EMPTY_UNASSERTED',"tests/advanced/testQueryStructure.pure:351/361 (setUp :23 createTablesAndFillDb); exists lastName == 'smith' lowercase vs seeded 'Smith' (relationalSetUp.pure:1264); assertSameSQL only")
s(AS+'testForcedIsolationFilterOnTop','FILTER_EMPTY_UNASSERTED',"testQueryStructure.pure:402; locationTable PLACE = 'lala' never seeded; assertSameSQL only")
AG='meta::relational::tests::aggregationAware::testRewrite::objectGroupBy::'
for x in 'testRewriteCanAggregateGroupByOnLiteralWithMultipleAgg testRewriteCanAggregateGroupByOnLiteralWithSumAgg testRewriteSwitchToProdLineSalesPersonYearTable testRewriteSwitchToProdLineYearTable testRewriteSwitchToProductMonthTable testRewriteSwitchToSalesTable testRewriteSwitchToSalesTableWithQualifiedProperty testRewriteWithMilestonedDescriptionPropertyAccess testRewriteWithTDSJoin'.split():
    s(AG+x,'NOT_SEEDED','aggregationAware/test/store.pure:163 setUp creates all base_view/user_view_* tables but inserts only one base_view.Calendar row; Sales*/Product*/Employee tables empty; assertSameSQL only')
for x in 'testRewriteProjectCol testRewriteProjectColMulti'.split():
    s('meta::relational::tests::aggregationAware::testRewriteAsNOP::nonGroupBy::'+x,'NOT_SEEDED','aggregationAware/test/store.pure:163: base_view.SalesTable created, never filled (only Calendar has a row); SQL-text assert only')
s('meta::relational::tests::functions::sqlstring::testNonExecutableSQLString','OTHER',"transform/fromPure/tests/testToSQLString.pure:181: toNonExecutableSQLString deliberately injects 'and 1 = 2' (empty by construction); also no BeforePackage for functions::sqlstring")
s('meta::relational::tests::groupBy::datePeriods::testDayOfWeek','FILTER_EMPTY_UNASSERTED',"tests/query/datePeriods.pure:488; SALES_GCS seeded with 2015 tradeDates (:574-579), filter is 2022-02-21..2022-03-25; SQL-text assert only")
BT='meta::relational::tests::milestoning::bitemporal::'
s(BT+'testGroupByAndMilestoning','FILTER_EMPTY_UNASSERTED',"milestoning/tests/testBiTemporalDateMilestoning.pure:255; BiTemporalProductTableWithLatest row thru_z 2017-6-26 (businessDateMilestoningSetUp.pure:126), query business date 2020-08-08; SQL-text only")
s(BT+'testPopulationOfMilestonedThisBiTemporalDatesInProject','FILTER_EMPTY_UNASSERTED',"testBiTemporalDateMilestoning.pure:115; BiTemporalProductTable row from 2017-6-9 (setUp.pure:86) vs business 2015-10-16, and out_z 9999-12-31 > 9999-12-31 false; SQL-text only")
BD='meta::relational::tests::milestoning::businessdate::'
s(BD+'testConstraintUsageOfThisMilestoningContext1 '+BD+'testConstraintUsageOfThisMilestoningContext1b','FILTER_EMPTY_UNASSERTED',"testBusinessDateMilestoning.pure:41/52; SystemDescriptionTable rows end 2015-8-15 (setUp.pure:244-245) so left join at 2015-10-16 is null and 'not char_length(null) < 10' is unknown; validate() SQL-text only")
s(BD+'testConstraintUsageOfThisMilestoningContext1c','FILTER_EMPTY_UNASSERTED',"testBusinessDateMilestoning.pure:63; 'not not not exists(SystemTable SYS1)' is false: SystemTable has SYS1 (setUp.pure:240) matching every product's referenceSystemName; SQL-text only")
s(BD+'testDateFunctionInMilestonedPropertyWithMilestonedEntity','FILTER_EMPTY_UNASSERTED',"testBusinessDateMilestoning.pure:939; ProductClassificationSystemTable from_z 2015-10-15 (setUp.pure:236) > constantDate 2015-01-01 so join null and name='SYS1' fails; toSQLString only")
s(BD+'testMilestonedThisBusinessDateUsedAsParameterToFunctionInMilestoningQualifiedPropertyMappedToView '+BD+'testViewChainsWithBusinessDate','NOT_SEEDED',"testBusinessDateMilestoning.pure:217/241; root table orderPNL (and intermediate, intermediateTwo) created in initDatabase (businessDateMilestoningSetUp.pure:369-373) but never inserted; SQL-text only")
s(BD+'testProcessedMilestonedExchangeNameConstraint','FILTER_EMPTY_UNASSERTED',"testBusinessDateMilestoning.pure:182; business date 9999-12-31: root ProductClassificationTable thru_z max 9999-12-31 so thru_z > '9999-12-31' never true; SQL-text only")
s('meta::relational::tests::milestoning::contextpropagation::testIsolationOfMilestoningFiltersUsedOnIntermediateJoinInOR','FILTER_EMPTY_UNASSERTED',"testMilestoningContextPropagation.pure:175; createdBy 'David'/'Peter' vs seeded NewActivityInfoTable 'Scottd'/'smith' valid only to 2015-8-15 (setUp.pure:281-282); SQL-text only")
s('meta::relational::tests::milestoning::rangeQuery::testBusinessTemporalRangeQueryOnRootWithSubsequentCallToMilestonedQualifiedPropertyWithThisBusinessDate','FILTER_EMPTY_UNASSERTED',"testTemporalRangeQuery.pure:138 (setUp :154 initDatabase); range 1979-01-01..1982-01-01 vs ProductTable from_z 2015; SQL-text only")
PP='meta::relational::tests::postProcessor::'
for x,l in [('testPushFiltersDownIntoSubQueryWithGroupByGroupingAndAggregateColumnsFilter',360),('testPushFiltersDownIntoSubQueryWithGroupByGroupingColumnsFilter',323)]:
    s(PP+'filterPushDown::'+x,'FILTER_EMPTY_UNASSERTED',f"postprocessor/tests/testPostProcessor.pure:{l}; product NAME = 'Product A' but productSchema.ProductTable names are Firm X/A/C/D (relationalSetUp.pure:1351-1354); assertSameSQL only")
s(PP+'filterPushDown::testPushFiltersDownToJoinsPostProcessorSimpleObjectFilterEqual '+PP+'filterPushDown::testPushFiltersDownToJoinsPostProcessorSimpleTDSFilterEqual','FILTER_EMPTY_UNASSERTED',"postprocessor/tests/testPostProcessor.pure:146/152 (setUp :31 createTablesAndFillDb); trade ID = 100 vs tradeTable ids 1-11 (relationalSetUp.pure:1295-1307); assertSameSQL only")
s(PP+'filterPushDown::testPushFiltersDownToJoinsPostProcessorTDSFilterGreaterThan '+PP+'filterPushDown::testPushFiltersDownToJoinsPostProcessorTDSFilterGreaterThanWithDyna','FILTER_EMPTY_UNASSERTED',"testPostProcessor.pure:158/164; trade ID > 100 (/ > 102) vs ids 1-11; assertSameSQL only")
s(PP+'nonExecutable::testReplaceTablePostProcessorWithSubQueries','OTHER',"testPostProcessor.pure:119; nonExecutable post-processor injects 'and 1 = 2' (empty by construction); data seeded")
s(PP+'testReplaceTablePostProcessor','NOT_SEEDED',"testPostProcessor.pure:36; reads differentPersonTable, created empty by createTablesAndFillDb (relationalSetUp.pure:1394, no inserts); assertSameSQL only")
s(PP+'testReplaceTablesPostProcessor '+PP+'testToSqlStringReplaceTablesPostProcessor','NOT_SEEDED',"testPostProcessor.pure:68/77; root otherFirmTable (and differentPersonTable) created empty (relationalSetUp.pure:1394,1421); SQL-text only")
s(PP+'testReplaceTablePostProcessorWithExists','NOT_SEEDED',"testPostProcessor.pure:86; exists over differentPersonTable (created empty, relationalSetUp.pure:1394); firmTable seeded but inner side empty; SQL-text only")
s(PP+'testReplaceTablePostProcessorWithView','NOT_SEEDED',"testPostProcessor.pure:95; view reads differentPersonTable (empty) and firm 'Johnson' (no such firm either); SQL-text only")
FD='meta::relational::tests::projection::filter::dates::'
for x,l in [('firstDay::testFirstDayOfThisMonth',73),('firstDay::testFirstDayOfThisQuarter',90),('firstDay::testFirstDayOfThisYear',107),('now::testNow',30),('today::testToday',22),('recent::testMostRecentDayOfWeek',123),('recent::testPreviousDayOfWeek',131)]:
    s(FD+x,'DATE_RELATIVE',f"functions/tests/projection/testDateFilters.pure:{l}; tradeDate compared to now()-derived date; tradeTable dates 2014-12-01..05 (relationalSetUp.pure:1295-1307, via projection::setUp testSimple.pure:23); SQL-text only")
for x,l,d in [('testFirstDayOfMonth',79,'2017-02-01'),('testFirstDayOfQuarter',96,'2017-04-01'),('testFirstDayOfWeek',62,'2017-09-18'),('testFirstDayOfYear',113,'2017-01-01')]:
    s(FD+'firstDay::'+x,'FILTER_EMPTY_UNASSERTED',f"testDateFilters.pure:{l}; firstDayOf*(tradeDate) == {d} vs tradeDates 2014-12-01..05 (relationalSetUp.pure:1295-1307); SQL-text only")
s('meta::relational::tests::query::sort::testSortByLambda_QueryWithParameters_Plan','OTHER',"functions/tests/testSort.pure:112 (query::setUp testSimple.pure:23 seeds personTable); plan template with free params ${firstName}/${lastName} - no values in the test, so whatever the referee binds selects nothing; plan-text only")
s('meta::relational::tests::query::take::testLimitFilterInSequence','FILTER_EMPTY_UNASSERTED',"testSliceTakeLimitDrop.pure:99; unordered 'top 1' of personTable returns id 1 Peter age 23 in H2, then age > 25 drops it (relationalSetUp.pure:1264); SQL-text only (order-dependent)")
s('meta::relational::tests::query::view::testViewSimpleExists','FILTER_EMPTY_UNASSERTED',"tests/query/testView.pure:79; firm legalName == 'Johnson' but firms are Firm X/A/B/C (relationalSetUp.pure:1284-1287); assertSameSQL only")
s('meta::relational::tests::tds::tdsUnion::testUnionWithPrePostOperation','FILTER_EMPTY_UNASSERTED',"tds/tests/testTDSUnion.pure:129 (tds::setUp shared.pure:15); lastName in ('hello') matches no seeded person; executionPlan SQL-text only")
VM='meta::relational::validation::tests::milestoning::'
s(VM+'testAggregationOnRootClass','FILTER_EMPTY_UNASSERTED',"validation/tests/testValidationWithMilestoning.pure:53 (setUp :48 -> initDatabase); snapshotDate 2019-09-09 vs ProductClassificationTableWithBusinessSnapshotMilestoning 2015 dates (businessDateMilestoningSetUp.pure:168-172); SQL-text only")
for x in 'testValidateQueryOpenVariableInAgg testValidateQueryOpenVariableInCol testValidateQueryOpenVariableInColAndAgg testValidateQueryOpenVariableInColAndExtraProjection testValidateQueryOpenVariableInKeyExpression testValidateQueryWithMilestoning testValidateQueryWithMilestoningWithMultipleVariables testValidateQueryWithMilestoningWithVariable testValidateQueryWithUnion'.split():
    s(VM+x,'FILTER_EMPTY_UNASSERTED',"testValidationWithMilestoning.pure; snapshotDate 2010-10-10 vs ProductTableWithBusinessSnapshotMilestoning 2015 snapshots (businessDateMilestoningSetUp.pure:72-75); validate() SQL-text only")
for x in 'testValidateQueryWithMilestoningAndAggregationSingle testValidateQueryWithMilestoningAndAggregationSingleAndNestedDynaFunction'.split():
    s(VM+x,'FILTER_EMPTY_UNASSERTED',"testValidationWithMilestoning.pure:73/83; OrderTable seeded (2 rows) but product snapshot 2018-09-09 matches none, both sums NULL, 'not abs(null-null) > 1' unknown; SQL-text only")
W='/tmp/claude-0/s/698947322181/scratchpad/work/'
tests=[l.strip() for l in open(W+'t3list.txt') if l.strip()]
missing=[t for t in tests if t not in rows]; extra=[r for r in rows if r not in tests]
print('missing',missing,'extra',extra)
with open(W+'t3reasons.tsv','w') as f:
    f.write('test_fqn\treason\tevidence\n')
    for t in tests: f.write(f"{t}\t{rows[t][0]}\t{rows[t][1]}\n")
from collections import Counter; print(Counter(rows[t][0] for t in tests))
