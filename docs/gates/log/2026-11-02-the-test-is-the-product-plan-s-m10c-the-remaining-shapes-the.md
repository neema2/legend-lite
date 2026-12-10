# 2026-11-02 — The test-is-the-product plan's M10c: the remaining shapes the two planners refuse, item by item

The plan's §7 (M10), §9 "M10c", §10; the brief `docs/test-is-product-homework/M10C_BRIEF.md` (the inventory measured
on the DuckDB corpus after M10b and attributed to the refusal site by a probe; its items land one at a time, each
measured on both corpora with the registers and a parity witness; the chain at M10's end).

1. **Item 1a -- the database planner's static scan reads what the program road runs:** `DatabaseAsserts.plannable`
   refused a body whose statements REACH (`StatementEffects.reaches`, through user calls into their bodies) a raw grid
   read or a lineage scan; for a root engine-text assert (M10b's three root arms by FQN) it followed the user call into
   legend-engine's `assertEqualsH2Compatible`, whose helper `getH2Versions` reads the H2 version through
   `executeInDb('SELECT H2VERSION();')` (h2Extension.pure:44-49) -- a raw grid the program road never sends: the
   arm plans the two texts from the call's arguments, a declined dual-golden is rewritten to `assertEquals(upgraded,
   actual)`, and any other decline leaves the body to the walk (where, as always, the dual-golden arm is total and the
   other two roots' declines inline the callee). Now `scanned(statement)` gives the scan a root engine-text assert's
   ARGUMENTS alone, every other statement whole; the statement itself is matched, never a let's value. The brief had attributed these 321 bodies to the handle's rows read as a raw relation; the probe (the
   predicate printed with its root and its hit, one scoped `bazel run //spec:corpus_one -- duckdb database <fqn>`) read
   the helper's body; the brief is corrected.
2. **Movement:** DuckDB database pass `moved=2122 -> 2,398` (2473 / 108, unchanged), host pass unchanged (2,690;
   2471 / 108); H2 database `2055 -> 2,331` (2233 / 353, unchanged), host unchanged (2,690; 2289 / 295); every
   register test green (12 of 12 lane tests), no register changed. The census: the database pass's
   `activities,assert,database-unplanned-assert,let-execute` 317 -> 221 on DuckDB (219 on H2), the 161 over temporal
   frames all moved, plain 71 -> 57, over system reads 93 (M10b's S1, unchanged).
3. **The checks:** the driver suite (`BodyRouterParityTest.engineTextPrograms`: the frame model's
   `assertEqualsH2Compatible` now carries the engine's own body -- the helper's `executeInDb` read, spelled by FQN -- so
   the DATABASE-judge witness pins that such a body MOVES; before the rule it failed "the router moved the body:
   expected 1 but was 0"; a second body in the corpus's own String-actual spelling), root (`JavaEvalLedgerTest`: no
   pin moved), architecture, judge; `//spec:corpus_duckdb` and `//spec:corpus_h2` uncached.
4. **The independent audit (COMMIT WITH FIXES, folded):** the javadoc's and the records' "never runs the callee's
   body on either road" was true of the program road alone -- on the walk `assertSameSQL` and the generator's
   `assertSqlEquals` are user functions whose declined arms fall to the walk's inliner -- reworded to what the scan
   gates; `scanned` matches the statement itself, no let unwrapped (a let-wrapped root never reaches the planner, and
   the planner would plan it as a value let with the call spliced whole); the witness gains the corpus's spelling. The
   rule itself sound: the scan and the arm share one predicate (a user call whose FQN `isRoot` names), nothing counted
   or sent at the static pass.
5. **Item 2 -- the grid pair and the rendered text under the database judge:** under the DATABASE judge the walk's
   `adjudicate` routed a pair of two relation-typed sides to the HOST grid owner before any arm (`HostJudge.planGridPair`,
   D3), so M7's static gate refused the pair as "a side read on the host at the assert"; the rendered text's database arm
   (`renderedValueVerdict`) already planned both sides and brought the golden to rows, but its late-bound branch (a raw
   grid's text, a keyed statement) is a shape the program road does not place, so the gate refused every rendered pair.
   Now the arm has `gridPair` (`VerdictArm`: the one dispatch -- the router classifies, the judge's arm judges): the host
   arm the grid owner as before, the database arm `VerdictSql.gridPair` over the two planned grids (`databaseVerdict`'s
   two-grid branch: the cells walked for the declared-Float leniency where the schemas agree), a row multiset unless the
   actual side's order view is SORTED (the grid owner's own rule), the agreement arm both; `databaseGate` admits the
   pair when both grids are `staticGrid` (a relation type with named columns, none dynamic or late-bound) and a
   rendered pair when its rendered grid is (`renderedStatic`); a late-bound grid stays the walk's, by name.
6. **Movement (item 2):** DuckDB database pass `moved=2398 -> 2,662` (2473 / 108, unchanged), H2 database
   `2331 -> 2,595` (2233 / 353, unchanged), both host passes unchanged (2,690); 12 of 12 lane tests green, the rosters
   byte-identical (the register tests cached on identical outputs). The census: `activities,assert,
   database-unplanned-assert,let-execute` 221 -> 5 on DuckDB (219 -> 4 on H2), plain 57 -> 55 (55 -> 53), the
   `assert,database-unplanned-assert,let-execute` 29 -> 0 (28 -> 0); the `sql-census` totals unchanged (the host grid
   owner counted as the database's before, through the Java arms the plan's §2.E names).
7. **The checks (item 2):** the driver suite (`BodyRouterParityTest.gridPairsAndRenderedTextsUnderTheDatabaseJudge`:
   equal and differing pairs, `assertNotEquals`, a defined order against an unsorted actual (a multiset) and against a
   sorted one (in order), toCSV against its golden equal and not, a frame's grid rendered -- outcomes pinned absolutely,
   the same on both roads; `theAssertShapesTheDatabasePlannerLeavesOnTheWalk` keeps the class-kind `assertEq` and
   gains the three mismatched pairs, each the grid owner's verdict), root, architecture, judge, testplan, `//core:census`
   (the ledger); `//spec:corpus_duckdb` and `//spec:corpus_h2` uncached, twice (before and after the audit's folds).
8. **Item 2's independent audit (COMMIT WITH FIXES, folded):** the blocker -- the ledger's exact size pins had moved and
   `//core:census` is the local gate's, not the driver suite's (re-dated: `JavaEvalLedgerTest` AssertVerdicts
   1511 -> 1559, DatabaseJudge 595 -> 600, HostJudge 1128 -> 1132, each "routing, nothing evaluated"); the majors --
   the first build routed EVERY two-relation pair on the walk to the judge's arm, so under the DATABASE judge a
   late-bound pair the host had judged on its cells would be declined by the database arm (an outcome change, R23),
   and the SQL grid pair diverges from the host grid owner on three facts the owner decides from the grids first (the
   column names, the width, the expected grid's declared kinds typing both) -- folded as ONE predicate for the gate and
   the route (`AssertVerdicts.sqlGridPair`: two declared grids of one width, named and typed alike position by
   position; a pair it refuses keeps the host grid owner on every road, as before). Residue recorded in the brief: the
   Float leniency's positional join under the multiset view; `renderedStatic` keyed on `renderedSide` where the route
   keys on `renderForm`; no `grid-pair` route count from the database arm; the agreement lane's extra statement.
9. **Item 3 -- the lineage lines:** `LineageTreeLines.asLines` rewrites a lineage tree print against its golden into a
   collection equality (the golden's lines a String collection literal; ours the prelude's
   `meta::lite::lineage::relationTreeLines` over the scan's handle, whose rows ride the query as inline relations and
   join the metamodel tables); the walk's `adjudicate` continued with the rewritten assert where `planHost` refused the
   shape -- now `planHost` plans the rewritten assert recursively under the call's own name. The scan is a read of the
   SYSTEM store (`BodyClass.anotherWay`: a `scanRelations` or `scanColumns` call is `Kind.SYSTEM_READ`), so a body whose
   only store read is the scan is system-routed (M10a) and its program runs on the graph's system database, the one
   session the walk routes the side to. The kind decides the routing alone (the class rules see a handle as its
   query): a scan beside a user read is admitted by the class and refused by the planners as before (the host's
   session check, M9d; `DatabaseAsserts.plannable`, which admits the scan in a system-routed body now). The five
   `scanColumns::test` bodies (a `scanColumns` chain and an equality over its rows, no user read) are system-routed
   now and move: the +54 below is 49 prints + 5.
10. **Movement (item 3):** DuckDB host pass `moved=2690 -> 2,744` (2471 / 108, unchanged), database `2662 -> 2,716`
   (2473 / 108, unchanged); H2 host `2690 -> 2,744` (2289 / 295), database `2595 -> 2,649` (2233 / 353); 12 of 12 lane
   tests green, the rosters byte-identical (the audit's expectation, 49 + 5 on each lane, met). The census:
   `assert,host-unplanned-assert,system-read` 93 -> 44 and
   `assert,database-unplanned-assert,system-read` 93 -> 44 (the lineage prints over system reads), the plain
   unplanned 53 -> 48 (host) and 55 -> 50 (database).
11. **The checks (item 3):** the driver suite (`BodyRouterParityTest.lineagePrograms`: the print's golden read off a
   run, equal and differing goldens pinned on both roads under both judges, system-routed, every boundary the same but
   the walk's one body-session setup statement -- the scan's let evaluated on the body's session where the program's
   one target is the system database, the M10a difference `systemRoutedPrograms`' store-free case allows; the audit's
   two added shapes: an equality over the scan's rows, the corpus's `scanColumns` chain), root,
   architecture, judge, testplan, `//core:census` (the ledger: `JavaEvalLedgerTest` AssertVerdicts 1559 -> 1564,
   dated); `//spec:corpus_duckdb` and `//spec:corpus_h2` uncached.
12. **Item 3's independent audit (COMMIT WITH FIXES, folded):** the ledger pin (re-dated before the verdict); the brief's
   mechanism sentence (the side-kind rule never meets the scan: the kind routes) and its attribution of the five
   bodies (they move, they do not stay) corrected; the two witness gaps filled (a non-print equality over scan rows,
   the `scanColumns` chain); a stale comment in `HostAsserts` ("until M10a opens the system session") rewritten.
13. **Item 4 -- a user-written assert helper at the root:** legend-engine's `assertConversion(expected, input)` (a user
   function: lets, then `assertEquals` over class values) is inlined by the walk's `prepareValue` with the lets before
   it and staged, and its reduced root adjudicated where that root is a verdict native asserting a CLASS VALUE or
   reading a STRING ENTRY (`VerdictRoutes`); the rule is named once (`BodyDriver.isHelperAssertRoot`,
   `helperAssertRoot`: a cheap necessary condition -- the callee's body reaches an asserts-package call or a string
   entry's read -- then the same inlining, the reduced root or null) and the program road shares it through one
   predicate (`isHelperCall`): `planHost` plans the reduced root under the helper's own name; `databaseGate` and
   `planDatabase` reduce the helper once up front and gate and adjudicate the reduced assert under its own name (the
   walk's `batched` opens the batch root for it under the DATABASE judge). The HOST report's label changes with the
   item, deliberately: the walk's `tryAdjudicate` names a statement's verdict by its root and takes `planHost`'s plan
   first, so both roads report the helper (`x::assertSame`) where the walk's `prepareValue` reported the reduced root
   (`assertEquals`) before -- as the lineage-lines and dual-golden rewraps; the census family is the reduced root's on
   both roads, unchanged.
14. **Movement (item 4):** DuckDB host pass `moved=2744 -> 2,764` (2471 / 108, unchanged), database `2716 -> 2,734`
   (2473 / 108, unchanged); H2 host `2744 -> 2,764` (2289 / 295), database `2649 -> 2,650` (2233 / 353); 12 of 12
   lane tests green, the rosters byte-identical. On H2 the class-value pairs wall at planning (no struct encoding) and
   the bodies are given back to the walk (item 15's (i)).
15. **The checks (item 4):** the driver suite (`BodyRouterParityTest.helperAssertPrograms`: a keyed class and a helper
   `x::assertSame(expected, actual) { let a = $actual; assertEquals($expected, $a); }`, keys equal, keys differing,
   after a let, under both judges on every in-process backend, pinned absolutely on DuckDB), root, architecture, judge,
   testplan, `//core:census` (`JavaEvalLedgerTest` AssertVerdicts 1564 -> 1579, BodyDriver 961 -> 985, dated);
   `//spec:corpus_duckdb` and `//spec:corpus_h2` uncached. Two things the witness found, pinned as the walk's own
   until M10d: (i) on a dialect without struct and list encodings the keyed pair walls on both roads alike (the root
   loop at the flush); under the DATABASE judge the planning pass defers the row (PLANNED, the family counted), then
   the segment's close finds no member the dialect spells (`VerdictBatch.plan`'s split rung; `DatabaseAsserts.close`: no
   step) and gives the body back to the walk, which counts the family again -- M8's note in `close`, the path a direct
   class-value `assertEquals` takes on such a dialect too (pre-existing); M10d carries it as the step (R14); (ii) under the DATABASE
   judge a helper whose deferred verdict fails is ANSWERED `true` by the walk (`prepareValue` streams the inlined
   assert's value before the batch's flush judges it) where a statement-root assert and the program road answer
   nothing -- a quirk the walk's deletion removes.
16. **Item 4's independent audit (COMMIT WITH FIXES, folded):** the HOST naming rationale was inverted (the walk's report
   label changed with the item: named as such) and exemption (i)'s mechanism misdescribed (the segment's close, not a
   wall at planning): both corrected in the code's comments, the witness and the records; the helper was reduced up to
   seven times per assert across the gate, the planning pass and the static pass: reduced once per road now, through
   one predicate (`isHelperCall`) at the three sites, with a necessary-condition pre-check before any inlining (the
   HOST walk had begun to inline every statement-root user call once more); the lane numbers, missing when the audit
   read the brief, recorded. Noted, not a defect: a helper whose inlining raises is now counted at the walk's
   pre-arm raise where it raised outside the census before; the program road matches it.
17. **Item 5 -- the quantified forms:** the walk's `unrolled` analysis factored out as `quantifiedShape` (the source
   through the lets and the substitution engine, the lambda's root, the vector contract, the simple predicate) and
   shared; `planQuantified` plans the VECTOR forms (the contract's `assert`/`assertFalse` over a row source; the simple
   predicate with a literal message) as one host check whose one side is the predicate vector and whose judgment is
   `HostJudgment.AllRows`, and the UNROLL form as ONE host check per statement -- every element's reduced root planned
   by `planHost`, their asks in order, `HostJudgment.Unrolled` judging each element over its slice (entered and counted
   as the walk counts an element, the first failure raising), so the statement reports one verdict as the walk's
   `tryAdjudicate` does; `databaseGate` admits a vector form and gates an unroll element by element from the planned
   judgments; the planning pass is the walk's own path (one batch root, one row per element). Left to the walk, by
   name: a nested quantification, the contract's `assertEquals` and tolerance families, a runtime collection.
18. **Movement (item 5):** DuckDB host pass `moved=2764 -> 2,782` (2471 / 108, unchanged), database `2734 -> 2,752` (2473 / 108,
   unchanged); H2 host `2764 -> 2,782` (2289 / 295), database `2650 -> 2,668` (2233 / 353); 12 of 12 lane tests green
   with the register row of item 20; both corpora run twice (before and after the audit's folds, the second with the
   walk's forAll and assertFalse fixes), identical outcomes both times -- no corpus body had the walled forAll or the
   inverted assertFalse under the contract.
19. **The checks (item 5):** the driver suite (`BodyRouterParityTest.quantifiedPrograms`: the unroll with
   `assertEquals`, with lets in the lambda, the corpus's pairs held and failing, `forAll`, the vector form held and
   failing, `assertFalse`, the `forAll` simple predicate held and failing, the contract's `assertFalse` over a row
   source held and failing -- both roads, both judges, every in-process backend; where a dialect walls the predicate
   vector's unnest the outcomes and the verdicts are the walk's, the host road moved, the database road given back),
   root, architecture, judge, testplan, `//core:census` (`JavaEvalLedgerTest` AssertVerdicts 1587 -> 1737,
   HostJudge 1132 -> 1168, HostJudgment 154 -> 162, dated); `//spec:corpus_duckdb` and `//spec:corpus_h2`
   uncached, on the folded code.
20. **Item 5's independent audit (COMMIT WITH FIXES, folded) and the register:** two defects of the walk's own found:
   the `forAll` spelling of the simple predicate fell through to the generic path and WALLED (the Lowerer has no arm
   for an assert) where the map spelling judged the vector -- `adjudicate`'s forAll arm now takes the vector form, on
   both judges; and the vector contract's `assertFalse` was INVERTED on the host (`quantifiedRows` tested the already
   negated vector against the family's truth; the database arm read every row true) -- fixed in the walk's arm and the
   planned form alike. Folded too: an engine-text part inside a composite refused in a system-routed body
   (`holdsEngineText`); one family spelling for the vector forms (a new census row per vector assert, where the walk's
   arms counted no family -- deliberate, recorded); the walk's `run` judges a composite element by element as its
   unroll did (the program road reads every element's sides in one step: a named difference on a failing body); the
   gate reads the planned judgments; the pins; the javadocs. **Register** (the rule: every register change carries its
   reason here): `duckdb-database-host-compared-register.txt` and `h2-database-host-compared-register.txt` gain
   `meta::relational::testDataGeneration::tests::alloy::testAlloyTestDatGenWithQuotedColumnsForViews` -- the body's
   helper `createTableRowIdentifiers` carries the engine's guard idiom (a `map(assert)` with a computed message),
   spliced into the body as its own statements by the inliner, which item 5 unrolls and plans, so the body moves on
   both database lanes; its one written assert (`assertEquals` of a plan text) walls at planning on the generator's
   known gap ("view-backed relation: view slice pending") and the program carries the wall as its step after the
   guard's rows -- a decision outside a verdict row where the walk raised it at the assert's turn (M10b's registered
   mechanism for `testSubAggregationMultiLevelJoinString`); FAIL on both roads as before, outcome unchanged.
21. **Item 7 -- the spurious system reads (the mixed-bodies design note's (A)):** the largest walked bucket measured body
   by body (`docs/test-is-product-homework/MIXED_SYSTEM_USER_BODIES_DESIGN.md`): 136 of the 145 `assert,system-read`
   bodies after M10b are graphFetch tests whose only "system read" is a store element named inside `testRuntime()`'s
   `^Runtime(connectionStores = ^ConnectionStore(element = db, ...))` construction (or an inline Runtime literal),
   consumed by `execute`'s orchestration argument, which the walk reads in source form at planning; one such body
   (`graphFetch::tests::qualifier::testEnumParameter`) sends zero statements to the system session on both lanes
   (`statement-origins ... system=0`, measured). The rule: `BodyClass.bindsSystemElementsOnly` -- a let before the last
   statement whose value's reads of the system store are element references alone, through the user functions it calls
   and the constructions it builds, and no other read (no system class's `all()`, no system table, no system function,
   no navigation of an element's properties: `BodyClass.elementNavigation`, the independent audit's find -- `x::DB.schemas`
   reads the element's row, and the side kinds name only the reference inside it, so the first draft would have let a
   navigation consumed inside a frame's lambda pass as no read) -- generalizes M10b's direct-element rule
   (`bindsASystemElement`); such a let, when consumed (`bindingConsumed`), is no system read at the three sites (the
   routing, the frame program, the assert program), and the kinds census (`BodyKinds`) skips it as it skips a handle's
   let, so the stayed table's tags name no spurious read (the audit's LOW-4). A real metamodel read beside a user read
   keeps the body on the walk until M4 (the note's (B), proposed at M10d's start).
22. **Movement (item 7):** DuckDB host pass `moved=2782 -> 2,904` (2471 / 108, unchanged), database `2752 -> 2,875` (2473 / 108,
   unchanged); H2 host `2782 -> 2,904` (2289 / 295), database `2668 -> 2,781` (2233 / 353); 12 of 12 lane tests
   green, no register changed. The census: `assert,system-read` 137 -> 24 on the DuckDB host pass (8 on H2), and
   6 (5 on H2) once the kinds census skips the consumed let too (the audit's LOW-4 fold; the chain re-run on the folded
   code: the same 2,904 / 2,875 and 2,904 / 2,781, 18 of 18 lane tests green, no register changed), the
   `*-unplanned-assert,system-read` lines 44 -> 25 (host) / 44 -> 25 (database; 24 / 24 on H2); the effect and frame mixes
   carrying a system read unchanged (38 + 30 + 25 + 8: M10d's, or the real mixed bodies of the note's (B)).
23. **The checks (item 7):** the driver suite (`BodyRouterParityTest.consumedElementReferencePrograms`: the helper-built
   Runtime, the inline literal, the mapping as a let too, in the corpus's `.values` shape (an assert program, the audit's
   HIGH-1: the first draft's witnesses were all frame-shaped) and the frame shape (a frame program) -- not system-routed,
   moved on both roads under both judges, zero system-origin statements; a body with no user read not system-routed either;
   the element's navigation consumed inside the frame's lambda no class (the audit's MEDIUM-2); a real metamodel read
   beside the frame stays on the walk), root, architecture, judge,
   testplan, `//core:census` (no pin moved: `BodyClass` carries none); `//spec:corpus_duckdb` and `//spec:corpus_h2` uncached.
24. **Item 7b -- consumption through a chain of lets and through a helper's parameter (the design note's §6.4 rules 1-3;
   the user, 2026-11-02: burn to zero before the deletion, the rules "not a hack" where they spell the walk's own
   behaviour):** the run-time census (`docs/test-is-product-homework/MIXED_BODIES_RUNTIME_CENSUS_2026_11_02.tsv`: the
   204 stayed bodies tagged with a system read run with every statement dumped) read 146 sending NOTHING to the system
   store, 56 the test-data generator's one-row table lookup, 1 genuine mixed body, 1 the seed alone. One analysis,
   `testplan/ElementConsumption`, replaces `bindsSystemElementsOnly` + `bindingConsumed`: a let is ELEMENT-ONLY when its
   value mentions a tracked element reference or the variable of an element-only let before it and evaluates no other
   read; a binding is CONSUMED when no later statement reads its variable as a VALUE -- outside a lambda literal, a
   planning-time native's arguments (a handle's, a Java routine's, and the three planning-time effects
   `connectionByElement`, `setUpDataSQLs`, `setUpDataSQLsV2`: `NativeFn.Effect.readsArgumentsAtPlanning`, the model and the
   runtime value read at planning), an effect's orchestration arguments (a handle's or a tracked element's type), a
   `from()`'s mapping and runtime, and a user call's argument whose PARAMETER the callee consumes (the same analysis over
   the callee's body, the parameter seeded; the last statement's value is the caller's; a cycle scores not consumed) --
   and a read inside the value of a CARRIER let (element-only or an orchestration handle, itself consumed) is no read.
   The three class-rule sites and the kinds census take the one predicate; `BodyClass.readsStore` leaves the planning-time
   effects' arguments and a `from()`'s context aside. Not built: the replaceTables navigation (6 bodies: one reader's
   special case) and a helper's RESULT carrying its parameter into another helper's argument (no corpus body; pinned as
   the boundary). The independent audit (COMMIT WITH FIXES, folded): HIGH-1 -- the first draft's "mentions a carried
   variable" walked a planning-time native's arguments, so a let that only HANDS the runtime to `executionPlan(...)` or
   `toSQLString(...)` counted as element-only and, read as a value, flipped a store-free body to SYSTEM-ROUTED (the system
   database opened and seeded for nothing; an engine-text assert in it demoted to the walk) -- "carries" is now the
   value-read walk itself (`valueRead` per carried name), with the `.executionPlan(..., $rt, ...)` body witnessed not
   system-routed on the frame model and in the unit test; MEDIUM-2 -- the two seed forms' DATA argument is a value the
   walk evaluates when it is not a literal (`SeedSqlForms` through `evalStringArg`), so only their store and config
   arguments are planning-time (`NativeFn.Effect.argumentReadAtPlanning`; a navigation inside the data is a read,
   witnessed); MEDIUM-3 -- the unpinned branches witnessed (the corpus's `setupTestData` whole: `connectionByElement`,
   `setUpDataSQLs`, a `map` over `executeInDb`; an effect's element argument as its target, `dropAndCreateTableInDb`);
   LOW-4 -- the inherited lambda hole closed: a lambda's body is walked by the value-read and by the "no other read"
   half (`readsStore(..., throughLambdas)`), so `[1]->map(i | $db.schemas.tables.name)` is a read (witnessed), while a
   lambda handed to a planning-time native sits inside its excluded arguments; LOW-5 -- the unreachable in-progress
   marker in `consumed` deleted, the parameter table's cycle pessimism documented, the last binding of a name decides
   (as `Lets.bound` reads it), the javadoc counts corrected.
25. **Movement (item 7b):** DuckDB host pass `moved=2904 -> 2,929` (2471 / 108, unchanged), database `2875 -> 2,898`
   (2473 / 108, unchanged); H2 host `2904 -> 2,929` (2289 / 295), database `2781 -> 2,789` (2233 / 353); 18 of 18 lane
   tests green, no register changed (the first draft, before the audit's folds, measured 2,925 / 2,894 and 2,925 / 2,785:
   the lambda hole closed and the carrier rule narrowed moved four more). The statement-origin census the audit asked
   for: `system=121` on both DuckDB passes before and after the folds (120 on H2), the graph's one seed plus the real
   reads -- no body flipped to the system database. Stayed on the DuckDB host pass 254 -> 231: the 18 plain `assert`
   bodies (the runtime copies, F1) and the `assert,let-execute,system-read` one moved; the spurious tag left 4
   `host-unplanned-assert` and 6 `inline-seeds` bodies, which stay for their own shapes. The `setupTestData` bodies (F2, 48) have their lets consumed
   and stay on the EFFECT HELPER statement (a user call wrapping `setUpDataSQLsV2` and a `map` over `executeInDb`, the
   test door's refused `EffectfulMap`): the next item.
26. **The checks (item 7b):** `ElementConsumptionTest` (testplan: the chain consumed, the chain read as a value not, the
   helper's parameter consumed through `connectionByElement` and `executeInDb`'s connection, a navigating helper and a
   navigation in the body not, the result-carrying boundary), `BodyRouterParityTest.consumedElementReferencePrograms`
   (two chain bodies in the corpus's `.values` shape: assert programs, parity under both judges, zero system statements;
   the chain's end read as a value system-routed as before; a runtime handed to `executionPlan` not system-routed),
   root, architecture, judge, driver, testplan, `//core:census`
   (`ElementConsumption` registered in the testplan funnel register with its tenet argument, 2026-11-02);
   `//spec:corpus_duckdb` and `//spec:corpus_h2`.
27. **Item 7c -- the effect helpers unfolded: the seed-form effectful map on the program road (M9's T9 kind), the
   subsumed call's arguments and body (2026-11-02).** A probe over corpus bodies (`bazel run //spec:consumption_probe --
   <fqn>`, kept as a `manual` measurement target beside `corpus_one`: each statement's element-only and consumed
   verdicts, the kinds, the class, every call's catalog row; deciding nothing) read a `setupTestData` body as the walk
   sees it: the resolver's statement inliner (`compiler/StatementInline`) has already UNFOLDED the helper into the body,
   its lets renamed `_sN_` -- `let _s7_connection = $runtime.connectionByElement($db)->cast(...)` (the qualified property
   `Runtime$prop$connectionByElement`, a user call, a handle by its type), `let _s8_dbConfig =
   createDbConfig($_s7_connection.type)` (SUBSUMED, `builtin/Subsumed`), `let _s9_sqls =
   $csvs->joinStrings('\n-\n')->setUpDataSQLsV2($db, $dbConfig)`, `$sqls->map(sql | executeInDb($sql, $connection))`,
   `true`. Three things kept the 48 bodies on the walk, each named: (i) the subsumed call's ARGUMENT counted as a value
   read of `connection`, so `db` and `runtime` were not consumed -- a subsumed program is an opaque typed value never
   evaluated on any road, so its arguments are no read (`ElementConsumption.valueRead`); (ii) the subsumed call's BODY
   was reached by the query door's kinds scan (`StatementEffects.reaches` descended into it; the engine's `createDbConfig`
   asserts a DbExtension exists), so the config let carried an ASSERT kind and a value let with a kind keeps a body on the
   walk -- `reaches` now stops at a subsumed callee as `containsEffect` and `writesStore` already did (one `subsumed(uc)`
   helper for the three stops; the call node is still tested, its arguments still walked); (iii) the MAP statement, the
   T9 kind the test door refused (`PlanMaker.unplannedOnTheTestDoor`) and no class admitted. The walk runs it as
   `SeedSqlForms.mappedExecutionForm` (the texts `CsvSeed.sqls` over the folded CSV and the store's name, each bound into
   the lambda's statement and run as the effect); the program road now plans the same: ONE reader of the seed form for
   both roads (`testplan/Seeds.seedForm`, `seedFormCall`: the map's source and the store argument read through the lets
   that bind them, the data folded over the lets by `Literals.fold` -- null where it does not fold, which stays the
   walk's statement path and the program road's refusal by name, R14; `SeedSqlForms` calls it first), the lambda ONE db
   effect the door writes by the literal-effect rule (`Seeds.oneEffectMapper`: not `loadCsvToDbTable`, every String
   argument the parameter or a folded literal, the parameter read nowhere else -- the audit's B), `TestKinds.effect`
   binding each text into the RAW lambda's statement (`UserCallInliner.bindStringParam`, one inline and resolution in
   `prepare`) and adding its statements to the open script (one segment at the map's index; the last-statement answer the
   statement's own type), and the class rules admitting the map where they admit a literal effect (`frameProgram`,
   `effectProgram`; the effect program also admits the unfolded helper's consumed element lets and its seed-form let).
   The kinds census names a stayed effectful map (`effect-map-seed` / `effect-map-computed`).
28. **Movement (item 7c):** DuckDB host pass `moved=2929 -> 2,978` (2471 / 108 / 14 skipped, unchanged), database
   `2898 -> 2,945` (2473 / 108 / 14); H2 host `2929 -> 2,978` (2289 / 295 / 14), database `2789 -> 2,836` (2233 / 353 /
   14); 20 of 20 lane tests green, no register changed; `system=121` / `120` unchanged. Stayed on the DuckDB host pass
   231 -> 184: the 38 modelJoin bodies (`activities,assert,check,effect,let-execute`), the 6 temporal ones and the 3
   `assert,check,effect,let-execute` moved. The audit's MEDIUM-2 (a pass -> SKIPPED flip from `reaches` no longer
   seeing a subsumed body's assert): none -- `skipped=14` on every pass before and after. The third chain, on the
   audit-folded code: the same four moved counts, the same outcomes, 20 of 20 green; the census's new tag reads 34
   stayed bodies with an effectful map whose data does NOT fold (`effect-map-computed`: 30 test-data-generation bodies
   seeding the generator's own CSV string, 3 aggregationAware, 1 other) -- the generator's (T8), not this item's.
29. **The checks (item 7c):** `BodyRouterParityTest.seedFormEffectMapPrograms` (the frame model's `x::setupData`, spelled
   as the corpus's helper with the qualified property and `setUpDataSQLs($db)`, unfolded by the resolver: a frame
   program, parity under both judges with the same raw-SQL ledger -- `Drop table`, `Create Table`, `INSERT` -- zero
   system statements; the data computed stays; `x::seedOnly` ending in the map: an effect program, parity), the
   `ElementConsumptionTest` witnesses (`aSubsumedCallsArgumentIsNoRead`, `aSubsumedCallsBodyIsNoKindOfTheStatement`:
   the model's `createDbConfig` body asserts, the unfolded config let has no kind and the body is a frame program),
   root, architecture, judge, driver, testplan, planner, compiler, `//core:census`; `//spec:corpus_duckdb` and
   `//spec:corpus_h2`. The independent audit (COMMIT WITH FIXES, folded): MEDIUM-1 the mapper rule mirrors
   `literalEffect` (above); MEDIUM-2 the lanes run and the skipped roster read (none flipped); LOW the stranded `key`
   javadoc, the class javadocs and the register description widened, the else-branch wording, the parameter bound in
   the raw lambda (the store argument then read through its let too, or the ledger's DDL became the no-store DELETE
   form: the parity witness caught it), the census tag, the probe's license header, the import order, the one
   `subsumed(uc)` helper. The corpus's exact V2 shape (`setUpDataSQLsV2($db, createDbConfig(...))`) is witnessed at the
   class-rule level alone (the engine's `createDbConfig` needs a DbExtension the frame model does not declare); the lanes
   run the 48 real bodies.
30. **The unplanned-assert census (a measurement, 2026-11-02):** `Census.UNPLANNED_ASSERTS` (registered in
   `ArchitectureTest.staticCollectionStateIsImmutableOrRegistered` with its reason), appended by the host planner at each
   of its declines with the assert's SHAPE (`AssertVerdicts.shapeOf`: the callee and each argument's declared type and
   node kind) and a label naming the decline (the quantified contract, no callee, a helper root not reduced, the
   engine-text arm's `NOT_A_CONSTANT`, the dual-golden rewrite, the equals arm's three declines -- the engine-text arm,
   the cell pool, `planEquals` -- and an engine text in a system-routed body); the lanes write
   `corpus2-unplanned-asserts.tsv` (fqn, status, label) and print the histogram. The `AssertVerdicts` ledger pin moves
   1737 -> 1775 (stripped lines; the labels, nothing evaluated). The attribution of the 61 bodies the host planner
   refuses on the DuckDB host pass after item 7c (`assert,host-unplanned-assert`): 42 `text not a constant` in the
   equals arm -- a text side bound by a LET to a helper's or a routine's result (`let resultSQL =
   relationalMapperSqlQuery(...)`, 12), a PropertyAccess over a plan object or a pair (`$planWithString.second`,
   `$sqlComment`, `.supportsStream`, 18), `$result->sqlRemoveFormatting()` over a union or extend frame (7), two
   variables (5); 4 `assertEqualsH2Compatible` with a variable text; 9 the CELL POOL (`assertEquals([...],
   $result.rows.values->sort())`: a flat literal collection against a relation-typed side); 2 engine text in a
   system-routed body; 1 the quantified tolerance; 1 `assertSameSQL` over a computed text; 2 misc. The next item reads
   the first family: on the walk `prepareValue` inlines the statement with its lets and STAGES the Java routines
   (`NativeDispatch.stage`: `toSQLString`, `planToString` become constants) before the arm sees the side, where the host
   planner's arm reads the let's value raw and calls it not a constant -- a planning-time staging the planner lacks.
   **Corrected the same day by a finer label:** the not-a-constant answer now carries the side's KIND and PLANNED ROOT
   (`JudgePlans.evalSide`'s message; `SqlTextVerdicts.notAConstant`/`why` read it; the sentinel `NOT_A_CONSTANT` is gone),
   and the caller writes ONE census row per decline (the reason, then the shape) where the catch and the caller each
   wrote one before. The planner DOES stage: the 107 refused text asserts (49 bodies) on the DuckDB host pass are 72
   `VALUES TypedProject` -- a navigation over PLAN ROWS (a plan handle's `.sqlQuery`, a frame's activity through
   `->at(0)->cast(...)`, a helper's result bound by a let; 24 through a let, 24 a property access, 14 a Boolean `.supportsStream`
   the arm claims and declines after evaluating, 8 under `assertEqualsH2Compatible`, 2 a `String[*]`), 34 `VALUES
   TypedNativeCall replace` -- `replace` over a STAGED routine's text (`toSQLString(...)->replace(...)`, `$sql->replace('\n',
   '')`: the routine staged to a constant, the replace a statement the database computes), 1 `makeString`. Item 8 reads
   this. Ledger pins `SqlTextVerdicts` 1335 -> 1343, `AssertVerdicts` 1775 -> 1777 (the label).

31. **Item 8 -- the text side the plan reads at the verdict step (2026-11-02; the brief's item 8, written before the
   code).** The census (item 30, corrected) named every refused text assert on the DuckDB host pass an engine-text
   assert whose OUR side is a planned `VALUES` side: a navigation over the plan's registered rows (a plan handle's
   `.sqlQuery` through `->at(0)->cast(@SQLExecutionNode)`, a frame's activity, a helper's result bound by a let), or
   `replace` over a STAGED routine's text. M10b made both texts constants of the verdict step and refused any other
   side by name; the walk evaluated such a side BY A STATEMENT at the assert's turn, which a body planned before it runs
   cannot send. Built: (a) under the collector (`SqlTextVerdicts.plan`), `JudgePlans.evalSide` answers a constant as
   before and DEFERS our text (`Collector.defer`: the arm is reading our text, the side's kind is `VALUES`, it is
   declared a String to one, and it was planned under the environment the arm was given -- `tryArm`'s runtime-dialect
   form rebinds the frame and the table replaces and stays by name) as the verdict step's ASK (`HostSides.Ask`, the
   argument and flags the arm evaluated it with, planned at the step by `HostSides.plan` as the arm would have) with
   the statement origin the arm marked (`REFEREE_OURS` in `tryArm` and `tryArmPlanText`), answering the arm a text
   TOKEN compared by identity; the golden side is never deferred (the arms route on its text: `statementRoute`,
   `isPopulationGolden`, the plan replay's holes), one deferral per planned assert; (b) `Collected.ours` null for a
   deferred text, its APPEAL taking the texts it judges as parameters (`TextAppeal.appeal(ours, textEqual)`: the rows
   leg and the decline failures close over nothing the step reads; `decide` wraps it for the batch row), `plan` building
   the check with the golden's constant ask and the deferred ask, `judge` reading our text off the side the database
   answered (a null a failure by name), recomputing the equality the arm computed and deciding as the walk decides; (c)
   one reader of our text for every arm, `oursText`, gating the actual side by its declared type (R16: not a String or
   Any to one -- `Boolean[*] .supportsStream`, a `String[*]`, a count -- answers null on both roads with nothing sent,
   where the walk evaluated the side to learn it and declined after a statement; the arm then declines to the generic
   equality as before); (d) the verdict step of such a check sent under the origin the arm marked (`BodyRouter`'s sink
   maps the steps once, `HostAsserts.find`, `AssertVerdicts.deferredTextOrigin`) and the walk's `HostAssert.run`
   fetching under the same mark -- the walk plans through the collector too since M6, so its deferred side ran under the
   ambient origin until this (the parity witness caught it). Not built: a second fold after staging (`replace` over the
   staged text in Java) -- it would widen the user's ruling of 2026-10-30 (the compiler's three string operations over
   constants the test wrote) to a routine's text; the deferred statement needs no fold, the database computes the
   replace at the step as on the walk. `LiteralFold` unchanged. HOST JUDGE ONLY: under the database judge the batch row
   composes the text equality at planning (`VerdictSql.textEquals(golden, ours)`), so a deferred text would be read by
   a statement while the body is planned -- the database gate (`AssertVerdicts.gateOf`) refuses such an assert by name
   (`database: engine text read at the step`), exactly as it refused it before this item through the not-a-constant
   answer; carrying the side into the fused statement is a later design. An unrolled assert whose parts carry two
   statement origins is refused by name (`oneTextOrigin`: one step is sent under one origin). The census: the equals
   arm's decline named on a final decline alone (the generic path plans most such shapes); an `if` root named. Ledger
   pins `SqlTextVerdicts` 1343 -> 1405, `AssertVerdicts` 1777 -> 1815 with their reasons.
32. **Movement (item 8):** DuckDB host pass `moved=2978 -> 3,010` (2471 / 108 / 14 skipped, unchanged); H2 host
   `2978 -> 3,010` (2289 / 295 / 14, unchanged); database `2945 -> 2,952` (2473 / 108 / 14, unchanged); H2 database `2836 -> 2,843` (2233 / 353 / 14, unchanged) -- the 7 a pass are the `.supportsStream` bodies the type gate hands to the generic equality; 12 of 12 lane tests green
   (`//spec:corpus_duckdb`, `//spec:corpus_h2`), no register changed. The first measurement read database `2,977` /
   `2,868`: those 32 bodies per pass moved by reading the text while planning (the audit's finding 1), refused since. The 107 `text not a constant` asserts
   fall to 4 (two bodies: `testToSqlStringReplaceTablesPostProcessor` and `testDecimal`, the runtime-dialect
   `toSQLStringPretty(..., testRuntime(), ...)` form, by name); the 6 `.supportsStream` bodies move through the gate
   (the generic equality over the plan's rows); 15 bodies the arm now plans are refused next by M10b's S1 (`engine text
   in a system-routed body` 2 -> 17: the appeal needs the user session; M10d). Stayed on the DuckDB host pass 184 ->
   152; the host planner's refusals outside system reads: 9 the cell pool, 2 `testGetAll` (an `if` root), 1 the
   zip-tolerance `forAll`, 1 `testViewChainsWithBusinessDate` (system-routed engine text), 1 `testDecimal`.
33. **The checks (item 8):** `BodyRouterParityTest.deferredTextPrograms` (the frame model: a plan handle's SQL against
   its golden inline and through a let, under `assertEqualsH2Compatible`; `toSQLString(...)->replace(...)` under
   `assertEquals` and `assertSameSQL` -- equal texts hold at the step with no appeal; our text's one statement under
   `REFEREE_OURS` on both roads; another spelling with agreeing rows: the appeal at the step replays and the referee
   MATCHes, for the toSQLString arm and the plan-text arm; diverging rows fail with the arm's own message; a count over
   the plan's nodes under the arm's claim: the gate, the generic equality, no probe statement on either road; a golden
   that is no constant walked alike by name), the engine-text witnesses as before; `//core:census`, root, architecture,
   judge, driver, testplan; `//spec:corpus_duckdb`, `//spec:corpus_h2`. The deferred texts under the database judge
   walked alike (`assertWalkedAlike` now also pins the statements sent, in order: nothing sent while the router plans
   and refuses; the witness fails with the gate's refusal removed). The independent audit (COMMIT WITH FIXES, folded):
   HIGH-1 the database road read the deferred text by a statement while planning (`gateOf` waved an engine-text check
   through as text-only; `planDatabase`'s adjudicate then ran the arm with no collector) -- out of the walk's order
   behind an effect or a seed, twice where the planning pass gave the body back; outcomes stayed identical for the
   measured shapes, which is why the lanes did not see it; refused by name (above), the database numbers re-measured;
   LOW-2 one origin over an unroll with mixed marks: refused by name; LOW-3 the type gate's edges (a `String[0..1]`
   empty cell fails by name at the step where the walk's generic equality failed with another message; a Variant
   decoding to a String refused, which no arm's side is) written into `oursText`'s javadoc; LOW-4 the census label
   narrowed to an `if` root (the walk asks about every value statement); NIT the javadocs that said both texts are
   constants, this placeholder, the brief's pin list. Kept: the token compared by identity (`collect` checks it
   against the recorded deferral both ways; javac and NullAway raise nothing). Verified by the audit: every
   `oursText` call passes the prefix `plan` received (the Ask is planned over the same `before` and environment at the
   step and in the walk's run); the golden never deferred; no arm transforms our text before `decide`; every appeal
   reads its parameters; the gate's null for a Boolean, a collection or a count was already the walk's answer.

34. **Item 9 -- the cell pool planned (2026-11-02; the brief's item 9, written before the code).** The sorted
   flat-cells idiom (`assertEquals(['Atul Anand', 'David Scott'], $result1.rows.values->sort())`,
   `AssertVerdicts.bareSortOverCells`) was refused as "two stages": the walk fetched the pool's two sides and judged the
   cell multiset where either came back a grid, else fell through to the generic equality over other sides. A side
   comes back a grid (`TypedSide.Tabular`) exactly where it is planned as a table (`JudgePlans.Kind.TABULAR` or
   `KEYED`), a planning fact read with nothing sent: `HostJudge.planCellPool` plans the pool's two asks as the walk
   asks them and answers a check whose judgment is `HostJudgment.CellPool(name)` where either is a grid, null where
   neither is (the generic equality continues on both roads); `cellPoolOf` judges as the walk did and refuses by name a
   planned grid that read no grid; the walk's `HostJudge.cellPool` runs the plan (`HostSides.run`), so both roads run
   one function -- in the no-grid case the walk no longer sends the pool's two statements before the generic
   equality's (no corpus body reaches it); `planArm` plans the pool. Under the database judge the gate admits the
   shape and the database arm plans the pool as one statement under the batch (`DatabaseJudge.cellPool`, the
   `gridCells` form), reading nothing. Ledger pins `HostJudge` 1168 -> 1184, `HostJudgment` 162 -> 164,
   `AssertVerdicts` 1815 -> 1819 with their reasons.
35. **Movement (item 9):** DuckDB host pass `moved=3010 -> 3,017`, database `2952 -> 2,959`; H2 host `3010 -> 3,017`,
   database `2843 -> 2,850`; outcomes identical on all four passes (2471/108/14, 2473/108/14, 2289/295/14,
   2233/353/14); 12 of 12 lane tests green. The seven bodies the census named `cell pool` (nine asserts) all moved:
   the three `testFilterProjectBooleanInFilter`s, `testIfIncludingQualifiers`, `testQualifierWithIsolationAndExists`,
   the two dates `testProject`s.
36. **The checks (item 9):** `BodyRouterParityTest.cellPoolPrograms` (the frame model: the idiom through a value let and
   over a frame let, holding and failing, parity under both judges, the outcome asserted on both; a MIXED-kind pool --
   a name and its length, the corpus's own reason for the idiom -- which the generic equality's `sort()` cannot lower,
   so the witness fails with the pool disabled on both roads, not only with the program road's plan withheld; the
   host's failure the pool's own message), `//core:census`, root, architecture, judge, driver, testplan;
   `//spec:corpus_duckdb`, `//spec:corpus_h2`. The independent audit (COMMIT WITH FIXES, folded): MEDIUM-1 the
   witnesses could not tell the pool from the generic equality (one String column) and asserted no database outcome --
   the mixed-kind pool and the outcomes added (above); LOW-2/3 planning the pool's sides during classification sends
   nothing but for a side the prelude answers by running it (an effect, a store write, an effectful map) or the splice
   hook's eager inline execute, which no pool reaches and the engine-text arm's planning shares -- written into
   `planCellPool`'s javadoc; NIT the two javadocs that still listed the pool as unplanned; NIT the no-grid case's
   ordering (a raise reading the pool's sides used to surface before the generic equality; no corpus body reaches
   that branch) recorded in the brief. Verified by the audit: the grid decision exact (TABULAR and KEYED shape to
   `Tabular`, nothing else does); planning twice idempotent (the system route opened and cached once per graph); the
   walk's family, route and listener counts unchanged; the database gate's PLANS correct with nothing read at
   planning; a raise in the pool's planning raised at the assert's turn on every road, as before; the pins measured.

37. **The unplanned-assert census made truthful (2026-11-02, a measurement).** Two sources of noise found while reading
   item 9's residue: (a) the walk asks the host planner about EVERY statement root (`BodyCompiler`'s
   `tryAdjudicate`), so a `println`, a map of them, a computed value wrote refusal rows though no assert was refused --
   the planner's labels now go through `AssertVerdicts.unplanned`, written only where the statement reaches a verdict
   (`StatementEffects.callsVerdict`); (b) the router plans a body before the walk runs it, and the walk asks again
   about the assert the program road refused -- the lane writes one row per label per body. The DuckDB host pass's
   rows fall from 183 to 31 with the same outcomes and `moved=3017`: 17 engine text in a system-routed body (M10b's
   S1), 8 quantified maps in the test-data-generation bodies (T8), 2 `if` roots (`testGetAll` twice), 2
   runtime-dialect texts (`testDecimal`, `testToSqlStringReplaceTablesPostProcessor`), 1 zip-tolerance `forAll`
   (`stringToFloat::testProject`), 1 user assert helper over a variable (`compareSqls`). Ledger pin `AssertVerdicts`
   1819 -> 1824 with its reason.

38. **Item 10 -- the engine-text assert in a system-routed body (M10b's S1; 2026-11-02, the brief's item 10, written
   before the code).** A system-routed body's asserts are planned on the system database's session, the program's one
   target (M10a), so an engine-text assert's appeal -- the rows leg over the user's tables, harness Java run at the step
   on a failed text -- would read them on the wrong database; M10b refused the body by name. Built: the router hands
   `HostAsserts` the body's own environment beside the system one; an assert whose planned judgment holds engine text
   has its ARM planned again on the body's environment (`planAssert(..., env, program)`: the appeal closes over it and
   reads the user's tables on the body's session, as the walk's does) and its SIDES on the program's, so each names
   the program's one target; a guard refuses a frame in such a body by name (none can occur: a system-routed body is an
   assert program, so no splice hook binds the two environments). `DatabaseAsserts` keeps its refusal (the batch
   composes the equality at planning). **Found by the corpus:** the first build planned the sides on the body's
   environment too; the five datetime plan tests moved and failed ("a plan whose steps name different targets": their
   deferred text side, item 8, named the body's database; a system-store side would have too) -- 5 passes lost on the
   DuckDB host pass, 4 on H2, caught by the lanes before any commit; the split closes both, and the witness's deferred
   case fails without it.
39. **Movement (item 10):** DuckDB host pass `moved=3017 -> 3,034`, H2 host `3017 -> 3,034`; database `2,959` /
   `2,850` unchanged (the refusal stays); outcomes identical on all four passes; 12 of 12 lane tests green. The
   17 asserts the census named `engine text in a system-routed body` -- the ten relationalMapper tests, the five
   datetime plan tests, `testToSQLStringWithAbs`, `testViewChainsWithBusinessDate` -- all moved (two relationalMapper
   bodies fail on both roads, as before).
40. **The checks (item 10):** `BodyRouterParityTest.systemRoutedEngineTextPrograms` (a body made system-routed by a
   model read, with a `toSQLString` text equal, appealed -- the rows leg reading FIRM, which exists on the body's
   session alone, and the referee MATCHing -- and diverging; a deferred text, a plan's SQL through a navigation, equal,
   appealed and diverging; outcome, verdicts, census, ledger, database and statements compared, the body session's
   setup aside; the witness fails with the re-plan withheld and with the sides on the body's environment);
   `//core:census`, root, architecture, judge, driver, testplan; `//spec:corpus_duckdb`, `//spec:corpus_h2`. The
   independent audit (COMMIT WITH FIXES, on the split code after a mid-audit update, folded): LOW-1 the brief described
   the first build -- rewritten to the arm/sides split and the corpus's finding; NIT-2 the one-target check's rewrite
   was equivalent under the split -- reverted to the M9d form over the program's session; NIT-3 stale comments; LOW-4
   the item 8 x item 10 combination unwitnessed -- the deferred appealed and diverging cases added, ledger and database
   compared; LOW-5 the assert planned twice (the discarded pass writes the plan environment's run-scoped accumulators;
   noted in the javadoc, as item 8's double planning); NIT-6 the class-rule invariant behind the split -- the frame
   guard. Verified by the audit: the check equivalent everywhere; every side of a re-planned assert names the system
   target and runs there (the plan half is one object across the two environments); the body session set up before
   the appeal reads it (`PlanRunner.opened`); planning twice changes no census; no time zone lost on the system session
   (DuckDB's `SET TimeZone` runs on both; the datetime tests' zone lives in the plan-row texts and the rows leg's
   context); `DatabaseAsserts` unchanged.

41. **Item 11 -- a from()'s inline test data in a frame body's let, and the frame rule's let-bound query (2026-11-02;
   the brief's item 11).** The 12 bodies tagged `inline-seeds` carry the seeds on a LET (the corpus's
   `let func = {|...->from(mapping, $runtimeWithTestData)}`, a runtime copied with `testDataSetupCsv`) that a frame then
   runs; the frame rule admitted a value let only with no kind. The test door seeds a statement's sources before it
   (`TestKinds.seed`) as the walk establishes them, so the rule drops `INLINE_SEEDS` from such a let -- only before
   anything the body sends (an effect, a frame let, an assert): the walk orders a statement's seeds before closing an
   open effect script where the door closes it first, and under the database judge a segment's fused statement is
   placed at its last assert where the walk flushes it later (the M5 audit's B1; the item's audit F2/F3). **The first
   build moved the 12 and the lanes went red**: three XStore temporal graph fetches failed on the program road
   (`UnfoldableRef`: the frame's eager run lowers a graph tree whose qualifier reads the query lambda's parameters,
   which the walk's frame build resolves). The cause was older: the frame rule scanned a frame's query only as written
   (`call.args().get(0)`), so a LET-BOUND query (`execute($func, ...)`) showed no kind and frames whose query holds a
   kind planned another way moved through that hole; the seeds had hidden it here. The rule now reads the query
   through its let with the from() contexts stripped (`framesAndHandlesAsTheirQueries(Lets.bound(...))`: a from()'s
   mapping and runtime are its context, never a system read -- M10b's rule, now on the frame's query too). The other
   half of B1 -- the walk keys the session's seed memo by the seeds' sources, the runner by their content, so a moved
   body may re-seed where the walk skips and the reverse (identical content: statement counts, not rows) -- stands as
   a transitional difference the deletion ends (one keying left).
42. **Movement (item 11):** DuckDB host pass `moved=3034 -> 3,030`, database `2959 -> 2,956`; H2 host `3034 -> 3,030`,
   database `2850 -> 2,848`; outcomes identical on all four passes; 12 of 12 lane tests green. Moved: the six
   `fromMapping` frames over a from() (the context stripping). Stayed again: ten frames that had moved through the hole
   (the seven `objectReferenceIn` tests, `testSimpleGraphFetchWithQuoteIdentifiers`,
   `testInExecutionWithTempTableAndQueryChainingAndChainConnection`, `testCrossStoreWithCSVDataSource` which fails on
   both roads) -- each a frame whose let-bound query holds a kind planned another way. The 12 inline-seed bodies stay:
   every one is a graph-fetch frame (the frame-graph family, its own design). A net loss of four, taken for the rule's
   own contract: the three XStore failures show the hole can break a body.
43. **The checks (item 11):** `BodyRouterParityTest.inlineSeedFramePrograms` (the corpus's spelling on the frame model,
   the frame reading the seeded rows -- three firms where the fixture has two -- holding and failing, parity under both
   judges; a frame whose own query names the inline data; the walk's by name: a let-bound graph-fetch query, a seeded
   let after an assert, an assert holding the inline data; the witness fails with the seeds rule removed, and with the
   let chase removed), `//core:census`, root, architecture, judge, driver, testplan; `//spec:corpus_duckdb`,
   `//spec:corpus_h2`. The independent audit (DO NOT COMMIT on the first build, folded): HIGH-1 the let-bound query
   hole (above); MEDIUM-2/3 the seeds' order against an open script and a fused statement -- seeds admitted only before
   anything sent; LOW-4 the seed memo keyed two ways -- recorded above; LOW-5 the witness gaps -- the frame's own query,
   the three refusals added; NIT the javadocs (`FRAME_PROGRAM`, `TestKinds`' script comment).

44. **Item 12 -- graph frames, and a graph tree's qualifier arguments on the product's road (2026-11-02; the brief's
   item 12).** The frame rule kept a frame whose query is a graph fetch on the walk (`frameQueryKind`: `GRAPH`, MV6's
   D7). Measured first by a throwaway experiment (both judges, every in-process database): a graph FRAME's eager run
   is its one JSON value, and the two roads send byte-identical statements -- plain, let-bound, and the corpus's
   `executeLegendQuery` with a parameter in a filter; on the corpus, admitting the kind moved 30 bodies per host pass
   with three regressions, item 11's XStore milestoning graph fetches. Their cause, a PRODUCT defect:
   `ProductStatements.prepare` binds a consumed let (an executeLegendQuery lambda's parameter, bound from its pairs)
   only where the statement reads it free (`FreeVars.ofBody`), and a graph tree's qualifier arguments
   (`customer($processingDate, $businessDate)`: `TypedGraphTree.args`) are no child of the fetch or the serialize, so
   the scan never saw them and the lowering met an unbound variable; the walk's frame run resolves them from the
   frame's query lets. Built: the product's binding site reads a graph tree's arguments too
   (`FreeVars.ofBodyReadingTrees`: the plain walk with a flag, one definition of binders; the plain scan the inliner
   and the substitution read is unchanged), and `frameQueryKind` admits `GRAPH`. An object built in a frame's query
   (`OBJECT`) stays. **A walk defect found by the audit's witness:** the walk's frames write ONE environment's query
   lets (`ExecuteChainAssembly.chain`'s `putAll`), so two frames over lambdas binding one name -- an executeLegendQuery
   parameter bound from different pairs -- leave the earlier frame's readers reading the later binding (`$r1` reads
   `Acme?` where upstream reads `Acme!`). The program road must not copy it and cannot agree with it: a frame whose
   query lambda binds a name an earlier frame's lambda bound (its parameters, its top-level lets) is the walk's, by
   name (`BodyClass.frameProgram`), and `ProgramFrames.consumed` keeps the latest binding as the walk does for the
   frames it does plan. Per-frame bindings are M10d's to build before the walk goes (the residue below).
45. **Movement (item 12):** DuckDB host pass `moved=3030 -> 3,058`, database `2956 -> 2,983`; H2 host `3030 -> 3,058`,
   database `2848 -> 2,870`; outcomes identical on all four passes; 12 of 12 lane tests green. Before the audit's
   fold the passes read 3,060 / 2,985: the frame-name rule keeps `testPaginatedWithVariables` and
   `testSliceWithVariables` on the walk (five frames over lambdas binding one parameter `i`, each with its own pairs). Ten of the 12
   inline-seed bodies move (item 11's admission now reached: the XStore and m2m2r milestoning graph fetches,
   `testParametrizedEnumFilter`), the frame-graph bodies with them; `testSpecialUnion_m2m2r` and `testPaginated`
   stay (a let-bound frame read by another frame). Passing bodies on the walk, DuckDB host pass: 135 -> 108.
46. **The checks (item 12):** `BodyRouterParityTest.graphFramePrograms` (the frame model's `x::Firm` gains a qualified
   property `tagged(s)`: a graph frame inline, let-bound, under executeLegendQuery with a filter parameter and with a
   qualifier parameter, holding and failing, parity under both judges, the goldens read off a run; the witness fails
   with the tree's arguments unread; the value bound pinned -- `Acme!`; two frames over one lambda with different
   pairs the walk's by the class rule, the walk's shared binding recorded -- `$r1` reads `Acme?`; the PRODUCT's door
   planning a query whose graph tree reads a let, which raised before), `inlineSeedFramePrograms` (its let-bound
   refusal now an object build), `//core:census`, root, architecture, judge, driver, testplan, planner, compiler;
   `//spec:corpus_duckdb`, `//spec:corpus_h2`. The independent audit (COMMIT WITH FIXES, folded): MEDIUM-1 two frames
   binding one name -- the program road kept the first, the walk the latest; the witness then showed the walk itself
   wrong, so the shape is the walk's by name rather than copied (above); LOW-2 the binding site's scope counted only
   lambda parameters -- now the plain walk's binders (`ofBodyReadingTrees`); LOW-3 the witness gaps -- the two-frame
   case, the bound value, the product door; NIT-4 the class rule's scans do not read tree arguments (a frame read in a
   qualifier argument: an absurd shape, recorded); NIT-5 the inline fully-qualified names -- the helper gone. Verified
   by the audit: every `prepare` caller (the product's door, `PlanMaker`, the test door) -- a product query's `read`
   grows only by names already consumed, and every query whose SQL changes failed before; a graph frame's CTE is NONE
   (pasted); under the database judge the frames are the walk's machinery; the eager run lowers a graph root through
   `serializeGraph` with no streamed answer, so MV6's D7 does not move for frames; OBJECT, SYSTEM_READ and EXECUTE
   anywhere else in a frame's query still refuse.

47. **Item 13 -- an unread let in an effect program (2026-11-02; the brief's item 13).** Nine stayed rows tagged
   `effect` alone were package setups run under a test's name (the embedded mapping packages' `setUp`:
   `createTablesAndFillDb()`, `createTimeStamKeysTableAndFill()`, unfolded by the resolver). Instrumented once: every
   statement passed the effect rule but the last let, `let dataInTable = executeInDb('select * from
   DATA_WITH_TIMESTAMPS_KEYS ;', $connection)` -- a raw read no statement reads, refused as "a computed value". On the
   walk it is a VALUE let (`LetPlanner`: a raw read is staged only where a statement reads it after an effect), spliced
   into no reader, so nothing is sent; the test door rides a value let and sends nothing. The effect rule now admits a
   RAW READ bound by a let no later statement reads (`FreeVars.ofBodyReadingTrees` over the statements after it) whose
   let plans as a VALUE let by `LetPlanner`'s own kind -- once its kinds are empty and it reads no store (the rule's
   checks before it). A raw read has no children, so reducing it in a later statement's prefix does nothing either.
   Any other dead value stays a computed value; a raw read that IS read stays the walk's (T8). **Upstream runs the read
   at the let** (legend-engine evaluates lets eagerly); lite sends nothing for an unread value let on either road -- an
   older divergence (D75's execution model: a let is a staged table or a compile-time splice) that no row of
   `docs/SEMANTICS_REGISTER.md` records, now on the road that survives M10: posted to the user for a ruling.
48. **Movement (item 13):** DuckDB host pass `moved=3058 -> 3,067`, database `2983 -> 2,992`; H2 host `3058 -> 3,067`,
   database `2870 -> 2,879`; outcomes identical on all four passes; 12 of 12 lane tests green; the nine setups moved.
   Passing bodies on the walk, DuckDB host pass: 108 -> 99.
49. **The checks (item 13):** `BodyRouterParityTest.anUnreadLetInAnEffectProgram` (a dead raw read between two
   effects: an effect program, parity; the walk's by name: a dead computed value, a raw read a later lambda's
   parameter of the same name shadows after an effect; the witness fails with the rule removed), `//core:census`,
   root, architecture, judge, driver, testplan; `//spec:corpus_duckdb`, `//spec:corpus_h2` (the first run on the wider
   rule, and again on the narrowed rule: the same four counts). The independent audit (COMMIT WITH FIXES, folded): MEDIUM-1 a dead
   test-data generator or census-carrier let (no children: invisible to the store scan) was admitted, which the walk
   folds and runs; LOW-2 the two "is it read?" tests disagreed under shadowing (a lambda parameter of the same name
   after an effect: the walk stages the read, the door refuses a staged grid); LOW-3 a computed dead let is still
   reduced in every later prefix, so a raising reduction lands at different turns -- all three closed by narrowing
   the rule to a raw read planned as a VALUE let; MEDIUM-4 the unledgered upstream divergence -- posted (above); NIT
   the tree-reading definition of a read; LOW the witness's negative pins added.
