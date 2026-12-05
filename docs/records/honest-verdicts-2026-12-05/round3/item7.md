# Item 7: seeding the 37 empty-match tests (findings)

Per-test rows are in /tmp/claude-0/s/698947322181/scratchpad/work/item7.tsv.

## Counts
- Easy and useful: 28. That is 21 NOT_SEEDED, 6 DATE_RELATIVE (seeded relative to the clock, not with a fixed clock) and 1 OTHER (the sort plan).
- Easy but not useful: 5. These are executionPlan::tests `simpleExpression`, `simpleExpressionWithVariable`, `simpleExpressionWithMultipleVariables`, `testFilterWithOpenVariable` and `twoExpressionWithConstant`. Each is a trivial equality or comparison filter that hundreds of seeded tests already cover.
- Cannot be made non-empty: 4.
  - Two OTHER tests whose SQL ends in `and 1 = 2`.
  - `testRewriteWithTDSJoin`: its filter compares the true/false text with 'N', so it is false for every row.
  - `now::testNow`: a DATE compared with the TIMESTAMP from now() is true only at exact midnight.

## Correction to the brief: `${param}` plans are not free
The referee binds each plan parameter to a fixed value, and lite runs the same values as lets (`compatibility/test-harness/src/main/java/com/legend/compat/SqlTextReferee.java:83-160`):

| Parameter type | Bound value |
|---|---|
| String | 'A' |
| Integer | 22 |
| Float / Number | 1.0 |
| Date | 2015-10-16 |
| DateTime | 2015-10-16 00:00:00 |
| Collection | [A, B] or [22, 23] |

`PlanReplay.java:322-375` evaluates the template functions, including GMTtoTZ. So a test whose golden has a `${param}` plan can be seeded deterministically. Two of them are among the most useful tests in this set:
- `testFilterEqualsWithOptionalParameterDateTimeWithTimeZone`: seeds the US/Arizona timezone conversion.
- `testSortByLambda_QueryWithParameters_Plan`: seeds the OR filter and the ordering by a CASE rank.

## Where the tables come from
Each package session runs the shared fixture first: every zero-argument effectful function in `tests/relationalSetUp.pure`, which includes `createTablesAndFillDb` (`spec/src/test/java/com/legend/rcorpus/MinimalCorpus.java:320-340, 409-418`; `test-runner/.../PureTestRunner.java:196-207`). Its BeforePackage setups run after that. So `executionPlan::tests`, which has no BeforePackage, still has personTable, firmTable and the other fixture tables filled with their seeded rows.

## Clock (the 7 DATE_RELATIVE tests)
- Lite lowers `today()` and `now()` to the database's own clock:
  - `SqlFn.TODAY` and `SqlFn.NOW` (`core/.../lowering/Scalars.java:542`, `DateShifts.java:50,117`).
  - DuckDB writes `current_date` and `CAST(now() AS TIMESTAMP)` (`sql/dialect/DuckDb.java:611, 551`).
  - H2 writes `current_date` and `now()` (`H2.java:697-698`).
- No Clock seam exists in core, spec or the harness, so there is nothing to pin.
- The H2 referee runs the golden's `now()` on H2. Neither H2 nor DuckDB has a setting that fixes the current time.
- **Conclusion: a fixed clock (for example 2026-12-05T12:00Z) cannot be set on both sides.**
- Instead, seed rows relative to each database's own clock, so the answer does not depend on the day the run happens:
  - H2: `insert into tradeTable (id, prodid, accountId, quantity, tradeDate) select 900 + X, 1, 1, 1, dateadd(day, -X, current_date) from system_range(0, 366)`
  - DuckDB: `... select 900 + range, 1, 1, 1, current_date - CAST(range AS INTEGER) from range(0, 367)`
- Use 0..366 days back for the first-day-of-this-month, quarter and year tests, and 0..7 days back for `today`, `mostRecentDayOfWeek` and `previousDayOfWeek`.
- Exactly one seeded day matches; the others are excluded. The rows are not built with the test's own arithmetic.
- Both sessions run in UTC: the JVM has `-Duser.timezone=GMT` (`spec/BUILD.bazel:281`) and DuckDB runs `SET TimeZone='UTC'` (`DuckDb.java:233`). The only nondeterminism left is a run that crosses UTC midnight between the referee's replay and lite's query.
- If the clock were fixed at 2026-12-05 (a Saturday), the matching rows would be:

  | Test | Matching row |
  |---|---|
  | today | 2026-12-05 |
  | firstDayOfThisMonth | 2026-12-01 |
  | firstDayOfThisQuarter | 2026-10-01 |
  | firstDayOfThisYear | 2026-01-01 |
  | mostRecentDayOfWeek(Monday) | 2026-11-30 |
  | previousDayOfWeek(Monday) | 2026-11-30 |

- `testNow` stays empty in every case.

## The smallest injection point: both sides see the rows
The referee replays this test's raw ledger, which is the `RawLedger.Recorder` that `CorpusObserver.audience` builds (`MinimalCorpus.java:606-617`). On the family mirror it replays incrementally (`ReplayReferee.onReferee` / `applyPendingSeeds`, `spec/.../harness/ReplayReferee.java:184-235`). On a private workspace it replays the whole ledger (`:331-342`). So a statement that lite runs on its session and also appends to the recorder is seen by both sides. The order is:

`PureTestRunner.run`:
1. `observer.audience(t)` (`:282`) creates the recorder.
2. `runSetups` (`:322`).
3. `judge` -> `observer.bodyStarting(conn, effectful)` (`:354`), before the body is planned and run.
4. `observer.bodyFinished` (`:330`, in a finally).

Proposal (scratch only, never landed):
1. `MinimalCorpus.java:620`, `CorpusObserver.bodyStarting`, before `mark = ...`:
   - Look up `SCRATCH.get(currentTest)`, a map from FQN to pairs of {h2Text, duckText} loaded from a TSV named by `-Dscratch.seeds=<file>`.
   - For each pair, run duckText on `TestSessions.connectionOf(conn)` with a plain JDBC statement, then call `recorder.recordExecuted(h2Text, false)`.
   - Plain `insert ... values` text is the same for both databases. Only the clock-relative INSERT...SELECT needs two texts.
   - Keep `conn` in a field.
2. `MinimalCorpus.java:656`, `CorpusObserver.bodyFinished`, before the `seedLedger` copy:
   - Run the cleanup (`delete from <t> where id >= 900`, or the key used per table) on the kept `conn`, and record it the same way.
   - This keeps later tests in the package, and the mirror's cursor, unchanged.
   - Do this per test, not per package. In postProcessor, `testPostProcessor.pure:422` asserts the firm list. In `query::sort`, other tests assert the whole person list.
3. A package-level variant is safe for aggregationAware only (its tests assert no data): the same statements, keyed by package and run at `sessionBegan` (`:564`). Because that hook comes before the setups, which drop and recreate the schemas, the per-test hook is still the simpler choice.

Do not use `extraSeeds` in `ReplayReferee.verify` (`:298-343`). It reaches only the H2 side, so lite would never see the rows.

## Notes
- **aggregationAware.** The seeded aggregate tables are consistent with the base table on sums, but not on max or on the cast-to-text description, because those are tied to the table's grain. A divergence there witnesses which table the aggregation-aware rewrite picked. That is real, but read it as a choice of grain, not necessarily a wrong answer.
- **The two TwoMappings tests** need otherFirmTable IDs 2 and 3, not 900 or higher. The rows must join the seeded personTable.FIRMID values. The table is created empty, so no ID can clash.
