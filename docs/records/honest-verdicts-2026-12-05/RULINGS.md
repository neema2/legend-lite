# Honest verdicts: the user's answers (2026-12-05)

Asked after the spike's audit (`audit-SPIKE.md`), three decisions. The user's words, then what follows from them.

## 1. A String property mapped to an integer column

The user: "why can't we do what each upstream does in each edition? Lite can follow pure?"

What follows: each edition answers as its upstream does. Lite's and legend-pure's editions follow Pure: the property is
declared String, so it holds the text, by a cast in the SQL (one cast a value: proportionate). legend-engine's edition
(the corpus's door, `Harness.CORPUS`'s default ENGINE) keeps legend-engine's answer, the integer. One row of the edition
rows, read by the type-checker alone (the mapping's Pure is typed in its edition). Round 2 of the spike measures where
it applies and what moves before anything is built.

## 2. The 37 tests whose empty-on-both-sides pass witnesses nothing

The user: "I don't think it's crazy to test the 37 if easy to seed and actual useful to test - if it doesn't actually
test anything real or hard to seed we should not"

What follows: each of the 37 is classified (easy to seed? would rows test something real in our SQL?). Those that are
both get a few rows of referee data, seen by legend-engine's replayed SQL and ours alike. The rest are reported as
"unwitnessed", apart from passes, in the harness's own score (never in the test runner's status).

## 3. The date trim in PCT channel A (S118)

The user: "why aren't we running in pure mode that should give the right pure serialization answer?"

What was found: channel A already runs in legend-pure's edition (`Harness.PCT_CASES`'s default door PURE). The gap is
the data, not the mode: a Pure DateTime carries its precision (to the second, or `.500`), a database TIMESTAMP does not.
Where the plan knows the written precision (`ExecutionPlan.Precision.WRITTEN`) nothing is trimmed; the trim applies
where the database computed the date-time. Under research: whether the type-checker can state the exact precision from
the written literals and Pure's rules for each date function, so the plan carries it and the trim is deleted.

## Rulings of 2026-12-05, evening (the user's words: "Yes on the new function", "Yes on the 7", "Yes on fold", "Yes on Sql pins")

Each answers a question put to the user that afternoon, with the recommendation beside it.

1. **"Yes on the new function."** The catalog's count of lite's own natives goes up by one for the String overload
   `meta::legend::lite::castAsDeclared(value:Any[0..1], type:String[1]):String[0..1]`. The normalizer writes it for a
   String target. In lite's and legend-pure's editions it becomes a real cast; legend-engine's edition keeps the wire
   cast (cast where the value is consumed, the raw cell at a projection's root). Built on
   `claude/honest-verdicts-build-f4703r`.
2. **"Yes on the 7."** The seven legend-engine departures (`round3/m4-casesheet.md` on
   `claude/honest-verdicts-spike-f4703r`) become register rows. Lite answers Pure. legend-engine's answer comes from
   its own bug or its test setup: two SQL-generation bugs, one test whose expected rows come from another test's
   seed, three from its test client's result path, and one upstream marks to-fix. They stay accepted failures. Nothing
   imitates them.
3. **"Yes on fold."** On Snowflake a name a store declares bare is case-insensitive, as legend-engine sends it and as
   Snowflake folds it. It is spelled upper case, in D8's exact shape (the user's ruling for Postgres, 2026-10-13: "fold,
   as legend-engine does"): store-declared bare names only; a quoted declaration, an alias, a CTE name and a label keep
   the case they are written in. It is measured on Snowflake's PCT lanes before it lands. ClickHouse has no fold of
   its own, so its case mismatches are recorded as that lane's gap.
4. **"Yes on Sql pins."** The five lean-SQL families that grow because an answer is now correct are re-pinned up, on
   DuckDB and H2 (10 rows): aggregationAware objectGroupBy (the missing date window), tdsContains (the test's own
   `toOne()` now checked), resultSourcing, mapping::union and projection::functionvariables (two empty sides now equal,
   the ruled rule). On `claude/product-fixes-f4703r`.

## Rulings of 2026-12-05, later (the user's words: "Yes amend s131 and widen lite refusal", "Yes on runtime error raised in it's turn")

5. **"Yes amend s131 and widen lite refusal."** This replaces retiring `ScanOrder` alone, which would have failed 11
   DuckDB corpus tests. All 11 run a query with no sort, assert the row count, and check rows by position
   (`$tds.rows->at(i).values`). Upstream's expected rows are in the order H2 happens to return them. `ScanOrder` made
   DuckDB match by adding an `ORDER BY` on the table's physical row order to the test's SQL, so the test ran SQL the
   product does not run.
   - **The rule (S131, amended).** Where the database is free to choose the order, a test passes if some order the
     database may return would pass it. This is the rule already behind S131's multiset and A12's tied rows.
   - **At the compatibility doors.**
     - Position reads that cover every row (n rows, `at(0)` to `at(n-1)`) become one `assertSameElements` of the
       written rows against the rows. This covers 9 of the 11.
     - Position reads that cover only some rows become "these rows are among the rows": the written rows are a
       sub-multiset. This covers the two `tree` tests, which check 2 of 3 rows.
   - **What runs.** The product's SQL is unchanged, with no `ORDER BY`. `ScanOrder` is deleted for both judges.
   - **In lite's edition.** The planner refuses a test assert that reads unsorted rows by position (`at(n)`,
     `first()`), naming the two fixes. `OrderedAsserts` recorded this case as not reached until now. The door and the
     refusal share one walk, so the door rewrites exactly what lite refuses. Product queries are unchanged.
   - **Measured first.** Any lite, core or PCT test the widened refusal would refuse goes to the user before it lands.
6. **"Yes on runtime error raised in it's turn."** A test statement whose planning raises an error that Pure raises
   when the expression runs is planned as that raise at its turn. The earlier asserts report, and an `assertError`
   catches it. Any other planning error still refuses the body.
   - **The user's question: "can that only be to match upstream editions or has to be for everything".** Answered: for
     everything.
   - **It applies the user's own ruling of 2026-11-21, "D".** Every error kind states, from Pure's sources, whether
     Pure raises it while compiling or while running (`CompileKind.atRun`). On the judge's road it is applied today in
     every edition (`HostSides.planChecked`, `Failures.atItsTurn`); F2 only makes the written road do the same.
   - **An edition-only form would need a flag.** The test planner would have to ask "am I upstream?", which the
     one-seam rule forbids: only the type-checker reads the edition. Where lite means something else (comparing two
     types is a compile error in lite), the type-checker already decides whether there is an error at all.
   - **It suits lite's own tests.** A real compile error (a wrong type, an unknown property) still refuses the whole
     body in every edition. Product queries still refuse at planning, whatever the error.

## Ruling of 2026-12-05, evening (the user's words: "Well the upstream compatibility editions can cut if that's what pure/engine do, we should not cut timestamps in lite though")

7. **S181 by edition.** The question was the setup-SQL build's (`claude/build-setup-sql-f4703r`). The corpus's shared
   setup (`createTablesAndFillDb`) inserts `'2014-12-04 15:22:23.123456789'`. Postgres, MariaDB and MySQL keep six
   digits of a second, so S181 ("refused, never cut", ruled 2026-11-10) refused every corpus test on those lanes.
   - **Lite's edition:** unchanged. A date-time is never cut; a value the target cannot hold is refused by name.
   - **legend-pure's edition:** legend-pure keeps every digit. A Pure DateTime holds its fraction of a second as a
     string of digits (`subsecond`, read in the pinned legend-pure sources, e.g. `NewDate.java`). So Pure does not
     cut, and a database that cannot hold the digits refuses, as in lite. This is the user's "db cannot represent".
   - **legend-engine's edition:** legend-engine sends a date-time's every digit, and the database does with it what it
     does (S181's own row, read from upstream: on Postgres `23:59:59.9999995` becomes the next day). That edition sends
     the value whole for the database to hold as it does.
   - **How, without a flag:** only the type-checker reads the edition. In legend-engine's edition it writes the
     construct as a typed call of its own, as it does for legend-engine's equality (`Pure.Lite.EQUAL_AS_WRITTEN_IN_PLACE`).
     The planner and the dialects see a different function, never a question about who is asking.
   - **To measure, then record:** S181 amended with the user's words above, every moved answer listed.

## Ruling of 2026-12-05, night (the user's words: "Yes on cast if it's the same idea we agreed earlier")

8. **The cast function in its one-argument form.** The step 1 build wrote `castAsDeclared(value:Any[0..1]):String[0..1]`,
   not item 1's `castAsDeclared(value:Any[0..1], type:String[1]):String[0..1]`. The pre-landing audit
   (`audit-BUILD.md`, M1) found it the same idea:
   - one native more in the catalog (181 -> 182);
   - the normalizer writes it for a String target;
   - lite's and legend-pure's editions make it a real cast, so the property holds the text;
   - legend-engine's edition keeps the wire cast.

   The only difference is the second argument. It always named String, so it said nothing, and as a second overload
   it would have competed with the generic `castAsDeclared<T>(value, @T)` when called with `@String`. The user's
   condition, "if it's the same idea", is met by this list. The catalog pin's comment cites this item.

## Rulings of 2026-12-05, night (the user's words: "Rule3 yes", and "First day of the week. In compatibility modes should do what each engine does, in lite can be pure")

9. **"Rule3 yes": a test that writes before it reads gets a database of its own.** This answers ruling 2's 75
   unwitnessed tests, measured by the private-seeds spike (`claude/spike-private-seeds-f4703r`, record
   `docs/records/spike-private-seeds-2026-12-05/SPIKE.md`, corrected at 7feb7fc4).
   - **The rule.** The test runner opens a fresh session for a body whose first step writes, as it already does for a
     body that seeds inline CSV. Our seed rows are written at the start of the 58 seeded tests, so only those tests
     get a session of their own. No upstream corpus body starts with a write: the count is 0, and a guard pins it.
   - **Measured.** Unwitnessed 75 -> 17 per lane. 57 seeded tests pass with real rows. No pass is lost. DuckDB takes
     about 7% longer, H2 about 4%.
   - **The rejected rules.** Rule 1 (any body that writes) lost 4 passes: tests that read a table an earlier body
     made in the shared database. Rule 2 (only inline seeds) is the user's "only tests we seed that upstream does
     not"; rule 3 reaches exactly that set, while rule 2's form was refused by every one of the 58 bodies.
   - **Built the way the guards allow.** The rows are the harness's data. The compatibility door writes them into the
     body as typed statements (its admit: program -> program). The spike's scratch seeder, which the test runner
     parsed, is not kept.
10. **firstDayOfWeek: "In compatibility modes should do what each engine does, in lite can be pure."** CORRECTED the
    same night: the facts this ruling was given were wrong, so it goes back to the user.
    - **What the user was told.** legend-engine's generator writes `dateadd(...)` (Monday), so every edition answers
      Monday and the test's expected text is stale. That was wrong: the orchestrator read the H2 extension, which is
      not on legend-engine's route.
    - **What is true (read from the pinned sources; already register row S387).**
      - legend-engine sends every H2 SELECT through its SQL dialect translation (`relationalMappingExecution.pure:440-443`,
        `useDialectTranslation`).
      - That translation writes `date_trunc('week')` (`sqlDialectTranslation/toPostgresModel.pure:356`). So
        `testDateFilters.pure:67`'s text IS legend-engine's real H2 SQL.
      - H2 starts that week on the JVM locale's first day: Sunday under en_US, which every Bazel action pins; Monday
        under en_GB and de_DE. Probed again by the orchestrator, 2026-12-05.
      - On DuckDB legend-engine writes an `isodow` form: Monday under every locale (`duckdbExtension.pure:228`).
      - Pure's answer is Monday (`dateExtension.pure:202`). Lite answers Monday everywhere.
    - **S387** was ruled by the user on 2026-09-05 and 2026-09-08 as a legend-engine defect ("quarantine/bucket those as
      engine bugs"; accepted divergence `firstDayOfWeek-h2-week-start`). The seeds expose a second test of it,
      `projection::filter::dates::firstDay::testFirstDayOfWeek`.
    - **Until the user rules again,** S387 stands. The test is an accepted divergence under S387, pinned by its whole
      message. There is no new row and no product change.

## Ruling of 2026-12-05, night (the user's words: "Okay keep Monday")

11. **firstDayOfWeek: S387 stands, Monday in every edition.** This answers item 10's correction.
    - **The user's question:** "Is it a bug in engine or just a database passthrough? If its actually a bug then fine we
      should keep Monday but if it's passthrough like substring then maybe we do same thing as substring?"
    - **Answered from the pinned sources: a bug.**
      - legend-engine's H2 route translates the query into a Postgres SQL model (`sqlDialectTranslation/toPostgresModel.pure:356`,
        `dateTruncCall('week')`), where a week starts on Monday. It then prints the query for H2, whose `date_trunc('week')`
        starts the week on the JVM locale's first day.
      - Everywhere else legend-engine computes Monday on purpose: its DuckDB form (`duckdbExtension.pure:228`), its own H2
        extension's formula, and Postgres itself.
      - `substring` differs: legend-engine deliberately hands every database the database's own function, whose answer
        does not depend on the machine.
    - **What follows.** Lite, legend-pure's edition and legend-engine's edition answer Monday. S387's evidence gains
      `projection::filter::dates::firstDay::testFirstDayOfWeek`, an accepted divergence on both corpus lanes, pinned by
      its whole message. There is no new row and no product change.

## Rulings of 2026-12-05, night (the user's words: "Yes on the 3 date decsions", "Raise yes")

The date-precision spike, branch `claude/spike-datetime-precision-f4703r` at `52979a6a`, record
`docs/records/spike-datetime-precision-2026-12-05/SPIKE.md` (its section "The rulings still open"). Put to the user the
same night with a recommendation each; the user took every recommendation.

12. **S118 rewritten: lite tracks a date-time's precision.** The type-checker states the digits legend-pure prints
    wherever legend-pure's rules fix them from what the program writes: a literal; `date()` with a written second;
    `parseDate` of a written text; `adjust`, which keeps its input's digits; a selection whose candidates agree; whatever
    passes a value on. The fact sits beside the type, the plan carries it as data, and every door presents the value at
    it.
    - **Where nothing states the digits** (`now()`, a store column, a computed second, candidates that differ): lite's own
      writers write nine digits (S312), legend-engine's door nine digits, and legend-pure's door the instant as read.
      The last-step `toString()` keeps its trim (`PureValueText.dateTime`), the one left.
    - **Never cut.** A value whose data holds a non-zero digit past its stated digits is refused by name. This is R-a,
      the reader's cut refusal (`RowDecode`, a `DataError`), recorded as a register row with S118.
    - **A lost fact is refused.** A Date or DateTime node reaching the planner or the lowering without the fact is refused
      by name as an internal error (`ExprType.writtenDigits()`, `DatePrecisionFactLostTest`). That is the three-state
      fact built at `2361da3c`.
13. **`adjust` by a smaller unit than the date holds** (`%2015-04-15T13:11:11->adjust(1, DurationUnit.MILLISECONDS)`).
    Each edition answers as its own engine:
    - legend-pure's edition refuses it, as legend-pure does. Read in the pinned sources: `DateWithSecond.java:45-47`
      throws a bare `UnsupportedOperationException`. `AbstractDateWithSubsecond.java:67-69` throws "Cannot add
      milliseconds to a date that does not have milliseconds" for a subsecond input with fewer than 3 digits. The
      coarser classes refuse a finer unit the same way.
    - legend-engine's edition computes it, as legend-engine does inside a store query (the corpus's
      `testAdjustWithMicroseconds`).
    - Lite computes it (`…11.001`; `…11.33` plus 1 ms gives `.331`), recorded as a reasoned departure. Adding a
      millisecond to 13:11:11 has one answer.
    - The refusal is the type-checker's, in the edition rows (`compiler.spec.edition`), where the amount is written and
      the input's digits are stated. A register row records all three answers.
14. **S312 kept as ruled on 2026-11-22.** Lite's own writers (LEAN JSON, CSV, Arrow) write every time-bearing cell with
    nine digits and `Z`, whether or not its digits are stated. The stated digits shape only the compatibility doors'
    text. There is one product spelling per type.
15. **"Raise yes": channel B's essential judge characters, 667,997 -> 668,174 (+177).** The user's word for the pin, which
    moves with a dated line citing this item. Measured by the worker, test by test, on main and the branch over the same
    345 bodies:
    - +521, `testDateFromSubSecond`: a Decimal second (`date(2015,4,16,14,51,59.999D)`) now takes the same text
      carrier as its Float twin. Main's `== DECIMAL` missed `Type.PrecisionDecimal` (`DateCtorRule`), so the written
      digits reached a TIMESTAMP.
    - −344, `testAdjustByMicrosecondsBigNumber`: `adjust` of a DateTime is typed DateTime (`Overloads.refineAdjust`), so
      the judge compares two DateTimes directly.
    - Coming back down would undo the Decimal fix.

Landing still waits on the independent audit of the round-3 code (started the same night) and the user's word to land.

## Rulings of 2026-12-06, just after midnight (the user's words: "Yes to both +1s")

16. **Piece 2A: the core's contract, count 5's doors 253 -> 254 (+1).** Asked with the worker's reason: the written
    road's one entry into the product planner (`PlanMaker.answer`), and the door's rewrite sharing the product's walk
    (`OrderedAsserts.positionRead`, as ruling 5(b) asked), are two new doors; `OrderedAsserts.refused` left the doors.
    Net +1. Branch `claude/build-piece2a-f4703r`, head `cccc8b5d`. The pin moves with a dated line citing this item.
17. **Step 1: one more lite function for ruling 1 on join paths, `NOT_UPSTREAM_MAX` +1 (182 -> 183 on the step-1
    branch).** A one-argument String overload, `typeAsDeclared(value):String[0..1]`, written by the normalizer for a
    String property read through a join. Lite's and legend-pure's editions take it as the real cast (as
    `castAsDeclared(value)` is for a plain column). legend-engine's row maps it to the generic `typeAsDeclared`, the bare
    read legend-engine does. This is the confirming audit's S4 (`audit-FIXES.md`), option (a). Branch
    `claude/honest-verdicts-build-f4703r`. The catalog's pin moves with a dated line citing this item. Each branch moves
    its own delta; when the branches are merged, the deltas add.

## Ruling of 2026-12-06 (the user's words: "Do B for adjust if not too expensive")

18. **`adjust` by a smaller unit with an amount known only at run time, in legend-pure's edition: option B.** Where the
    date's digits are stated and the unit is finer than they hold, but the amount is not a written literal
    (`adjust($n, MILLISECONDS)`, `adjust(1 + 1, ...)`), legend-pure's edition raises at run time unless the amount is 0,
    as legend-pure does (its interpreted runtime returns the date for 0, `AdjustDate.java:68`). It is written as one
    check in that shape's SQL only, in legend-pure's edition only; lite's and legend-engine's editions compute it as
    before (item 13). Option A, a recorded difference with no SQL, was the alternative.
    - **"If not too expensive":** the check is one CASE (or the dialect's one-function raise) on the amount, only where
      this shape appears. If building it needs more than that (a new MIR variant, a per-dialect tree, or SQL beyond the
      shape), the worker stops and the orchestrator brings it back to the user with the cost, and A stands meanwhile.
    - The register row S480 records it.

## Rulings of 2026-12-06, PR #151's last fixes

19. **Step 1: `JavaEvalLedgerTest`'s `ValueBridge.java` pin, 417 -> 425 (+8).** The user's words: "Raise value bridge
    yes". The PCT adapter records each instance of a class-typed answer, by value, for the identity tests' pins
    (`IdentityPins`, `ReturnedInstances`). It is test observation and evaluates nothing. The step 1 worker's own
    safety check refused the edit, so the orchestrator made it on the user's word: commit 5b10bdf9 on
    `claude/honest-verdicts-build-f4703r`.
20. **Step 1: a String property mapped to a binary column is refused by name in lite's and legend-pure's editions.**
    The user's words: "Refuse binary okay". legend-engine's edition reads the value bare. Nothing in the corpus, PCT
    or the edge goldens reaches it; only the test that pins it does. It is part of register row S484.
21. **Step 1: the door-parity pins are re-pinned for ruling 1's edition split.** The user's words: "Okay raise it". On
    both lanes, 16 bodies newly differ beyond the door's style: a property declared String but mapped to an INT
    column is cast to text in lite's edition and read bare at legend-engine's door (ruling 1, items 8 and 17; register
    S484). The heavy session confirmed three of the 16 in the corpus's model sources. UNEXPLAINED goes 189 -> 205
    (DuckDB) and 54 -> 70 (H2), IDENTICAL down by the same 16. The re-pin is written by the update tool on PR #151's
    final head, with a dated line citing this item. A follow-up: teach door parity that an edition's meaning
    difference is expected, rather than counting it as unexplained.
22. **Piece 2A: a read by place of a raw SQL text's rows (or a catalog read's rows) is left as on main for now, and becomes a follow-up.**
    - The user's words, 2026-12-06: "Put it as yet another follow-up, the list is getting very long".
    - Before that, they asked: "can we do the right thing in lite, but in upstream compatibility modes match what upstream does?"
    - Ruling 5's refusal leaves out `executeInDb(...)`, `executeInDbToTDS(...)` and `fetchDb*MetaData(...)` rows read by place (`OrderedAsserts.readsARawGrid`), in every edition, as on main. The final audit found this exemption was the orchestrator's, not ruled.
    - **What was measured.** Removing the exemption everywhere touches 3 tests. Each reads a result of exactly one row, with no ORDER BY:
      - `TaggedListProgramTest`, refused;
      - the corpus's `testFetchDbPrimaryKeysMetaData`, refused on both lanes;
      - `testExecuteInDbToTDS`, which fails on H2 because the door's rewrite writes the mixed-case column unquoted.
    - **The follow-up, in the user's direction.** Lite's edition refuses such a read at the type-checker, as it refuses `executionPlan`, and `TaggedListProgramTest` reads its one row with `toOne()`. legend-engine's and legend-pure's editions run it as written, in the database's order, as upstream does, so no corpus test moves. S131's part (ii) is reworded with it. PR #152 lands with S131 saying "pending the user's word" for (ii); the follow-up's PR replaces that with this ruling.

## Rulings of 2026-12-06 on step 2B (the user's words: "1 accept 2 accept 3 accept 4 accept")

Step 2B is branch `claude/build-setup-sql-f4703r`, stacked on 2A. Each pin moves with a dated line citing its item. The values are measured on the merged tree; a value beyond what was put to the user goes back to the user.

23. **S478: a raw `executeInDb` read's column labels are the database's own.**
    - Lite sends the text as written on every database (B4 (ii)) and reads the label that database gives.
    - `ddl::dropAndCreateTable` reads H2's `COUNT(*)`, and goes from pass to fail on DuckDB, and on the Postgres corpus measure.
    - legend-engine sends the text unchanged too. The text is never patched by a rewrite.
24. **The core's contract pin.** Count 9 rises by about +32: the setup SQL reader's reach into the core, including `SqlFn#PLUS` and `#TIMES`. The net door count is unchanged by 2B: one door fewer (`finestTimestampDigits` is the product's) and one more.
25. **`NOT_UPSTREAM_MAX` +3:** the three overloads of ruling 7's lite function, `meta::legend::lite::executeInDbAsTheDatabaseHolds`.
26. **Lean SQL's growth is re-pinned.**
    - The corpus's SQL shrinks overall: -0.40% in characters, -0.88% in plan JSON and -9.0% in repeated text.
    - The growth that is re-pinned:
      - `advanced::forced::milestoning` +3,772 characters (+2.75%);
      - `milestoning::businessdate` +943;
      - `mapping::modelJoin::milestoning` +98;
      - `platform::operations` +20;
      - the core's SQLite `TypedSelect` plan JSON +402, from the ISO check's CHECK clauses.
    - A follow-up trims the setup text's explicit `NULL` column writes (`FOLLOW-UPS-2B.md`).

## Ruling of 2026-12-06 on step 2B, later (the user's word: "Okay")

Put to the user after 2B's final audit (`docs/records/build-setup-sql-2026-12-05/audit-FINAL.md` on this branch), with
the recommendation to accept both and the reasons in plain English. Item 24's "the net door count is unchanged" was
wrong by one; this item replaces that sentence.

27. **Two growths on 2B, both accepted.**
    - **Count 5's doors, 254 -> 255.** 2A took the pin 253 -> 254 (item 16). 2B's own net is +1:
      - `PlanStyle#withWriters` goes, with the harness's text rewriters;
      - `CsvSeed$Step$Sql#writtenFor` comes in: the label that says which database a setup statement was written for,
        read by the test planner alone (`testplan.ForeignSql`) to send it as written, read it into the tree, or refuse it;
      - `CsvSeed$Step$Values#<init>` comes in: the typed insert the test planner builds from H2 text it read. The core's
        setup steps are a sealed type the core runs, so the test runner builds the step with the core's constructor.
      - The alternative was the test runner writing the insert's SQL text itself, which 2B exists to remove.
    - **`SystemSqlTextRatchetTest`, a new row `testplan/SetupTextReader.java = 3`.**
      - The three sites are the reader's refusal messages, naming the statement it does not read: a `DROP TABLE` without
        `IF EXISTS`, a `CREATE TABLE IF NOT EXISTS`, an `INSERT ... SELECT`. It writes no SQL.
      - The deleted rewriter (`compat/RawSqlBoundary.java`) was exempt from the scan, so its deletion lowered nothing.
      - The alternative, rewording the messages to dodge the scan, was declined: the messages would read worse.
