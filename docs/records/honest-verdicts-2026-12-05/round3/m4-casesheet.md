# M4 case sheet: the six accepted-roster categories with no register row (7 tests)

Read from the pinned sources on 2026-12-05. `E` = legend-engine src, `P` = legend-pure src,
`R` = `E/legend-engine-xts-relationalStore/legend-engine-xt-relationalStore-generation/legend-engine-xt-relationalStore-pure/legend-engine-xt-relationalStore-core-pure/src/main/resources/core_relational/relational`.
Lite's answers are from `docs/records/honest-verdicts-2026-12-05/logs/corpus_t4.fails-and-honest.log.gz`.
The H2 probes ran with plain java against `h2-2.1.214.jar`, the H2 version legend-engine pins (`E/pom.xml:160`). Their inputs are in `/tmp/claude-0/s/698947322181/scratchpad/work/h2probe/`.

## How these tests run in legend-engine

All 7 tests are AlloyOnly or AlloyOnly-suite tests: `E/legend-engine-config/.../Test_Relational_UsingPureClientTestSuite.java:37-95`.
- `meta::pure::router::execute` sends the query to the server inside `mayExecuteLegendTest`, through `alloyExecute` (`E/legend-engine-core/.../core/pure/router/router_entry.pure:25-44`).
- The server's JSON answer is turned back into Pure values by the client's protocol extension: `invocation_execution_execute2_pre2`, then `processTDSResult` (`R/protocols/pure/vX_X_X/extension/extension_relational.pure:306-310`, `R/protocols/pure/vX_X_X/invocations/execution_relational_execute.pure:38-45`).
- A Relation-typed answer goes through `getTDSResultFromProtocol` (:55-79), which writes CSV text and reads it back with `stringToTDS`.
- A TabularDataSet answer goes through `getTabularDataSetFromProtocol` (:82-116). It converts each cell with `dataTypeTransformer` (:341-370).

So everything a test asserts has passed through the TEST CLIENT's deserialization, not only through the database.

---

## 1. unfiltered-root-projection: `milestoning::businessdate::testBusinessDateInjectionFromVarReferenceInProjectUsingExternalFunction`

1. **Expression:** `Order.all()->project([o|filterOrders($o)],['orderId'])`, where `filterOrders(order)` is `$order->filter(o|$o.product($o.orderDate->toOne()).type=='STOCK')->map(x|$x.id)` (`R/milestoning/tests/testBusinessDateMilestoning.pure:588-592`, `:678-681`).
2. **legend-engine:** the test asserts only the SQL text (`:591`). That SQL projects `"root".id` unconditionally. It left-joins the STOCK-filtered subselect and never reads it, so on the seeded data it returns rows [1, 2].
3. **Pure:**
   - Order 1 has prodFk 1 and orderDate 2015-08-26. Product 1's milestone ends 2015-08-26, exclusive (`R/milestoning/tests/businessDateMilestoningSetUp.pure:50,55`), so the filter is empty and the cell is empty.
   - Order 2 maps to product 2, which is STOCK, so its cell is 2.
   - Pure = [null, 2].
   - This was also measured in the real legend-pure 5.99.0 interpreter on 2026-09-12 (`docs/GATES.md:576`).
4. **Lite:** [null, 2].
5. **What legend-engine's edition would need:** SQL that ignores the filter (projects the root's id). That is imitating a compiler bug. No edition row could express it as a meaning.
6. **Verdict: ARTIFACT** (a legend-engine SQL-generation bug). The assert is about SQL text; the rows are a side effect.

## 2. h2-literal-coercion: `mapping::relation::testDateTimeInclusiveRangeQuery`

1. **Expression:** `Trade.all()->filter(i|(%2014-12-04T15:22:23.123456789 <= $i.settlementDateTime) && ($i.settlementDateTime < %2014-12-04T23:59:59.999999999))->project(~[settlementDateTime:t|$t.settlementDateTime])`, mapping `tradeRelationMapping` (`R/tests/mapping/relation/tests.pure:1220-1236`).
2. **legend-engine:** `assertTdsEquivalent` expects 2 rows, `2014-12-04T15:22:23.123+0000` and `2014-12-04T21:00:00.000+0000`, with delta 0 and `timeDeltaInSeconds` 1. The function also requires equal row counts (`E/.../core_functions_relation/relation/functions/tdsEquivalent.pure:25-30`). The test has no golden SQL.
3. **Pure:**
   - The seed is `settlementDateTime TIMESTAMP(9)` holding `'2014-12-04 15:22:23.123'` (`R/tests/mapping/relation/relationMappingSetup.pure:1335,1342`).
   - In `P/.../m4/coreinstance/primitive/date/DateFunctions.java:626-700` the date that starts earlier sorts first, so .123 sorts before .123456789 and the `<=` is false.
   - Pure = 1 row (21:00). This matches the 2026-09-12 interpreter probe.
4. **Lite:** 1 row (21:00).
5. **How legend-engine gets 2 rows: no mechanism found on H2 2.1.214.**
   - legend-engine's H2 2.1.214 extension writes `TIMESTAMP'%s'` with every sub-second digit (`R/sqlQueryToString/dbSpecific/h2/h2Extension2_1_214.pure:154`, `R/sqlQueryToString/extensionDefaults.pure:144`).
   - The client sends the literal at full precision (`E/.../core/pure/protocol/vX_X_X/transfers/valueSpecification.pure:321-326`, `toString`).
   - PROBED on H2 2.1.214 against that seed, all 1 row: the TIMESTAMP literal (A), the plain-string literal (B), a TIMESTAMP(6) column (C, D), and `TIMESTAMP'…123456789' <= TIMESTAMP'…123'` itself evaluates FALSE (E).
   - The roster's explanation ("H2 coerces the string literal") is therefore wrong for the pinned H2.
   - Where 2 rows do come from: a table whose row 7 is `.123456789`. That is `meta::relational::tests::createTradeTableAndFillDb` (`R/tests/relationalSetUp.pure:1294,1301`). Its sibling test `meta::relational::tests::mapping::dates` (`R/tests/mapping/dates.pure:91-93`) asserts exactly `[%…23.123456789, %…21:00:00.000000000]`. The relation test reads like a copy that re-seeded `.123` but kept the 2-row expectation, loosened to a 1-second time delta.
   - Within the relation suite I found no second BeforePackage that re-seeds `tradeTable` (the only one is `relationMappingSetup.pure:1200`). So either the test fails upstream too, or shared-database state from another package is involved.
   - **UNSURE; settle it by running the test with the engine runner.**
6. **Verdict: ARTIFACT** (test data and setup), not a meaning. An edition row would have nothing to imitate.

## 3. filter-lambda-binds-outer-row: `mapping::relation::testSimpleMappingQueryWithFilterInProject`

1. **Expression:** `Person.all()->project(~[name1:x|$x.firstName, name2:x|$x.firm.employees->filter(e|$e.age < 35).firstName])`, mapping `SimpleMapping` (`R/tests/mapping/relation/tests.pure:91-109`).
2. **legend-engine:** David,TDSNull; Fabrice,TDSNull; John,John; Oliver,Fabrice; Oliver,Oliver (`:100-106`).
3. **Pure:**
   - `personFunction` keeps AGE>25, limit 5 (`relationMappingSetup.pure:1006-1011`): John 30 (firm 1), Fabrice 45 (firm 4), Oliver 26 (firm 4), David 52 (firm 5) (`:1211-1217`).
   - Employees under 35: firm 1 [John], firm 4 [Oliver], firm 5 [].
   - Pure = David,null; Fabrice,Oliver; John,John; Oliver,Oliver.
   - This is derived from the data and ordinary lambda binding. No interpreter probe is on record.
4. **Lite:** the same as Pure.
5. **What legend-engine's edition would need:** SQL that evaluates `$e.age` against the OUTER person's row. legend-engine's rows are exactly what that gives: Oliver (26) gets every firm-4 employee, Fabrice (45) gets none. That is imitating a binding bug. The test has no golden SQL, so this mechanism is inferred from the rows, not read.
6. **Verdict: ARTIFACT** (a legend-engine lowering bug, inferred).

## 4 and 5. empty-string-as-null: `mapping::union::relation::testUnionTwoRelationMappings_ManyColumnProject` and `…GeneratesSingleUnion`

1. **Expression:** `Person.all()->project(~[c0:p|$p.lastName, c1:p|$p.firstName, …c11])->distinct()`, mapping `unionOfTwoRelationMappingsFirstAndLast`, compared by `toString()` against a `#TDS` literal whose firstName cells are empty (`R/tests/mapping/union/relation/testRelationUnion.pure:359-391`, `:395-427`).
2. **legend-engine:** the test passes upstream.
   - The data's firstName is `''` (`R/tests/mapping/union/testUnion.pure:426-433`). The query returns `''`.
   - The **test client** then rebuilds the relation through CSV: `toCSVString('')` gives an empty field, and `stringToTDS` reads it with `nullValueLiterals("", "null", "NULL")`, so it becomes null (`R/protocols/pure/vX_X_X/invocations/execution_relational_execute.pure:55-79`; `E/.../relation/shared/TestTDS.java:391`).
   - The expected literal's empty cell is null as well. Both sides print alike.
3. **Pure:**
   - A TDS literal's empty cell is null (`P/legend-pure-dsl/legend-pure-dsl-tds/legend-pure-m2-dsl-tds-grammar/.../TDSExtension.java:337-343`).
   - The projected value is the String `''`, which is not null.
   - Pure's answer is `''`, and the test as written fails under Pure.
4. **Lite:** `''` (printed empty) against the literal's null (printed `null`).
5. **Dig (a), answered:** the round-trip is in the **query's result path as the TEST CLIENT runs it**, not in data loading. The table is loaded with real `''` values by `executeInDb2`.
   - `getTDSResultFromProtocol` is reached from `processTDSResult`, through the client protocol extension's `invocation_execution_execute2_pre2`, which is what `alloyExecute` uses in every legend test (`router_entry.pure:25-44`).
   - It is also called directly by the PCT relational harness (`E/legend-engine-xts-relationalStore/legend-engine-xt-relationalStore-PCT/.../pct_relational.pure:151`).
   - It is not legend-engine's server answer: the server returns `''` in its JSON. I did not read the server's serializer, so that is UNSURE, but nothing on the client side sends null.
   - No edition row is needed. The honest fix is a harness one: when lite's compatibility harness reads a Relation result, it reads it as legend-engine's Pure test client does (a String cell that is empty becomes null), for legend-engine's door only.
6. **Verdict: ARTIFACT** of legend-engine's test-client deserialization. Not a meaning.

## 6. adjust-strictdate-render: `meta::pure::tds::tests::extensions::columnValueDifferenceWithoutPrevalTest`

1. **Expression:** `Trade.all()->groupBy([x|$x.date->adjust(0, DurationUnit.DAYS)], [agg(quantity, sum), agg(id, count)], ['tradeDate','quantity','count'])->extend(…)->sort(asc('tradeDate'))->columnValueDifference(…adjust(1, DAYS)…)`, with the final assert on `rows->map(r|$r.values->makeString('|'))->joinStrings(';')` (`R/tds/tests/testTdsExtension.pure:156-225`).
2. **legend-engine:** `2014-12-01T00:00:00.000000000+0000|true|356.0|…` (`:224`).
3. **Pure:** `adjust` returns `Date[1]`, and its documentation says "The granularity of the input is preserved" (`P/legend-pure-core/legend-pure-m3-core/src/main/resources/platform/pure/essential/date/operation/adjust.pure:15-48`). `Trade.date` is a StrictDate, so the key is a StrictDate, printed `2014-12-01`.
4. **Lite:** `2014-12-01|true|356.0|…`. Every other cell is equal.
5. **What legend-engine's edition would need:**
   - The database does not change the type: PROBED on H2 2.1.214, `dateadd(DAY, 0|1, <DATE>)` stays DATE, and a view over it reports DATA_TYPE DATE. legend-engine's SQL for adjust is `dateadd(%s)` (`h2Extension2_1_214.pure:201`).
   - So the DateTime comes from the result path. This is a TabularDataSet answer, and its column is typed `Date` (adjust's declared return). The client converts it with `dataTypeTransformer('Date')`, which is `parseDate()` of the server's string (`execution_relational_execute.pure:341-349`). Only `'StrictDate'` gets `datePart()`. The server presumably sends a timestamp string for the Date-typed column; I did not read the server's writer, so that part is UNSURE.
   - Lite's fix would be at the edge: legend-engine's presenter spells a cell of declared type `Date` as legend-engine's client does (a date-time at midnight). That is a re-spelling at the end of a print, so it is the print rule, not an edition row.
6. **Verdict: ARTIFACT** of legend-engine's result transport and typing, not a meaning.

## 7. isDistinct-in-checked-constraint: `meta::relational::graphFetch::tests::simple::testCheckedWithCircularConstraints`

1. **Expression:** `meta::pure::executionPlan::constraints::tests::Person.all()->graphFetchChecked(#{Person{firstName, firm{legalName}}}#)->serialize(...)` (`R/graphFetch/tests/testSimpleRelationalGraphFetch.pure:1319-1342`). Firm's constraint is `duplicateEmployee: ($this.type->isNotEmpty() && $this.type == CORPORATION) || $this.employees->isDistinct(#{Person{firstName,lastName}}#)` (`R/tests/modelWithConstraints.pure:23-27`).
2. **legend-engine:** Ann and Carol (Firm X) each carry the defect "Unable to evaluate constraint [duplicateEmployee]: data not available - check your mappings" (`:1339`). Upstream's own comment at `:1336-1337` says that after the isDistinct fix the test should expect no defects.
3. **Pure:**
   - Firm X is an LLC; its employees are Ann Smith and Carol Johnson (`R/tests/relationalSetUp.pure:1532-1542`), which are distinct, so the constraint holds and there is no defect.
   - The function's own Pure definition can't be read: legend-pure has no `isDistinct(T[*], RootGraphFetchTree)`, and legend-engine's Pure body is `fail('Not implemented!')` (`E/.../core/pure/corefunctions/collectionExtension.pure:37-41`). The answer above is the function's evident meaning, agreeing with upstream's toFix comment.
4. **Lite:** no defects on any of the 4 rows.
5. **What legend-engine's edition would need:** a constraint checker that reports "data not available" when a property outside the fetch tree is needed. That is imitating a known limitation, not a meaning.
6. **Verdict: ARTIFACT** (a limitation upstream acknowledges, marked toFix).

---

## Summary

- **No meaning to record.** All 7 legend-engine answers are artifacts:
  - two legend-engine compiler bugs (1, 3);
  - one test whose seed data does not produce its expectation (2);
  - legend-engine's test-client result path (4, 5, 6);
  - one limitation upstream marks toFix (7).
- **Lite matches Pure** in all 7.
- **No edition row is warranted.** Tests 4, 5 and 6 have an honest harness or edge fix: read results as legend-engine's Pure client does, '' to null for a Relation, `Date` cells through `parseDate`.
- **Correct the roster's h2-literal-coercion description.** The pinned H2 does not coerce: 1 row on every probe.
