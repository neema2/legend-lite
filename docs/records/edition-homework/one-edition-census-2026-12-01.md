# One edition: every switch counted again, and the plan to make it one (2026-12-01)

*Written at the user's request (2026-12-01: "consolidate every flag or switch that changes behavior between
pure/engine/lite to be single consolidated way to pick between the three and how to change behavior"; then "I am
pulling it forward"). This is phase 3 of `WHAT-IS-LEFT-2026-11-30.md` (on `claude/peaceful-wright-7z5yr2`), moved ahead
of phases 1 and 2 by the user. It replaces the two censuses of 2026-11-30 (`edition-switch-census-2026-11-30.md`, eight
mechanisms; `after-step-9-plan-2026-11-30.md` section 5, sixteen) as the measure; both were taken before step 9 landed
and before step 8's part B, and parts of each are stale (below).*

*Measured on PR #143's head, `c5a639bea` (`claude/step8-part-b`: `main` at `69df6c71` plus step 8's part B round 1),
which is about to land. Read from the sources, not run: two read-only research passes and the author's own reading;
every claim the plan below leans on was re-read by the author (marked ✓). Round 2 of part B
(`claude/step8-r2-exists`, unlanded) changes some rows; each is noted.*

## 1. The target, as already ruled

AGENTS.md (tenet 6's one exception, the user, 2026-11-25) and `docs/records/edition-design-2026-11-25.md`:

- **One value.** An edition, `lite`, `pure` or `engine`, carried by the code: per project once projects declare one;
  until then set by the door that admits the code.
- **Read once.** Only the type-checker reads it, in one package, `compiler.spec.edition`. There it turns each construct
  whose meaning depends on the edition into an ordinary typed call that means the same in every edition (the pattern
  already built: legend-engine's equality is its own function, `Pure.Lite.EQUAL_AS_WRITTEN_IN_PLACE`, step 6B's slice 7).
- **Nothing after the type-checker can see it.** No edition field in a plan; an architecture test fails a reference to
  it outside the package.
- **Format follows the door.** How an answer is written for an audience (envelopes, error words, a print at the end)
  is the door's presenter, not the edition.
- **B5's measure:** "the switch counts read one".

**How behavior is picked and changed, once this is done** (the answer to the user's question):

- *To pick an edition:* the door (later, the project) hands the type-checker one value. Nothing else is handed in for
  meaning: no comparison setting, no style's table, no feature set, no placement flag.
- *To change what an edition means:* edit or add one row class in `compiler.spec.edition`, an exhaustive `switch` over
  the three editions with no `default`, with its register row, on the user's ruling. There is no other place a
  difference between lite, legend-pure and legend-engine may be written, and a guard says so.
- *To change how an answer is written for an audience:* the door's presenter, at the edge, never the core.

## 2. What a door hands the core today

A door's choice reaches the core as **four separate inputs at four stages**, plus the test runner's own bundle:

| Stage | Input | Set by |
|---|---|---|
| parse | `parser.GrammarLevel` (`LEGEND_PLATFORM`, `LEGEND_LITE`, `LEGEND_ENGINE`) | the compiler's entries, the engine grammar, the prelude |
| type-check | the comparison setting, `TypedQuery.comparing(CrossTypeRule)` ✓ | the edge (`PureComparisons`, `EngineComparisons`, `ModelInput`, `PureV1Routes`), compatibility (`UpstreamTestBodies`), PCT (`PctPlanRoute`) |
| plan | a feature set, `Set<platform.Feature>` (and the flags a query writes) ✓ | `ExecuteOptions.withFeatures` (only ever empty), a query's `withFeatureFlags` or execution context |
| plan | a plan style, `database.PlanStyle` ✓, which carries the planner's `Edition`, its table, 6 lowering forms, 7 other two-form kinds, 2 facets, a dialect, graph-key spellings and a trace cell | every door: `PlanStyle.PRODUCT` by default; the edge's 4 styles; the tests' harness's 2 |
| test run | an audience (`test.Audience`), an edge hook, a run hook and its host forms, a judge mode | the test runner, compatibility, the harnesses |

Two of these already encode the same choice and are checked against each other: the comparison setting and the style's
`Edition.setting()` (`PlanEnv.refuseAnothersSetting` exists only to catch them disagreeing) ✓.

## 3. The count

**21 mechanisms with about 65 values between them (not counting the table's 20 rules and 11 checks), read at every stage from the parser to the test runner.** The type-checker is the only stage the rule allows. "After" means
read after the type-checker.

### 3.1 In the core's pipeline

| # | Mechanism | Values | Read where | What it is | After? |
|---|---|---|---|---|---|
| 1 | The comparison setting `compiler.spec.CrossTypeRule` (`Comparing`: `LITES`, `BY_WRITTEN_FORM`, `BY_WRITTEN_FORM_IN_PLACE`) | 4: `LiteCrossTypeRule`, `edge.PureComparisons.RULE`, `edge.EngineComparisons.RULE`, `AS_WRITTEN` | the type-checker (`Typer`, `SpecCompiler`, 23 + 13 sites); checked by the planner (`PlanEnv`) | meaning | no (the check is) |
| 2 | The planner's edition `planner.Edition` | 5: `LiteEdition`, `PureTable.DOOR`, `EngineTable.DOOR`, `.TESTS`, `.PCT` ✓ | the planner: `EDITION_READS`' 10 listed reads (stamping, written flags, the table, the setting) | meaning, and placement (below) | **yes** |
| 3 | The lowering's table `lowering.EditionTable`, naming `lowering.NamedRule`s | 3 tables; 20 named rules (22 with round 2's R2); 11 raise checks legend-engine's table can drop ✓ | the lowering (`Scalars.lower`'s `doorsRule`, `CastPolicy`, `ListEncodings`, `NamedRules`) | meaning: `substring`, `round`, `dateDiff`, `indexOf`, `toOne` of empty, Float and DateTime `toString`, `isNumeric`, parses, `trim`, `splitPart`, `toDecimal`, sort and extreme ties, an empty cell's text, the checks written | **yes** |
| 4 | The stamp `TypedNativeCall.outsideStore` | on/off | written by the inliner and resolver, only when the edition asks; read by `EngineTable`, `Lowerer.written`, `DateShifts` (ratchet: 2) | placement: where legend-engine's runner would run the call | **yes** |
| 5 | The plan style `database.PlanStyle` | 7 ✓: `PRODUCT`; `edge.PureText.UPSTREAM` (legend-pure's PCT), `PURE_V1` (legend-engine's API), `ENGINE_TESTS` (a legend-engine project's tests), `ENGINE_PCT`; the harness's `compat.HarnessText.UPSTREAM`, `ENGINE_TESTS` | 19 reads in the planner, 10 in the test planner, 3 in the edge, 1 in compatibility; its forms then used 21 times in the lowering, once in the resolver, about 4 times in test-data generation, once by the dialect into exec | a bundle: see 3.2 | **yes** |
| 6 | Feature flags `platform.Feature` | 5 | the type-checker collects, the planner filters by the edition, the lowering reads (`FeatureRules`, `Lowerer.withFeatures`, `Scalars`), `EngineTable` | mixed: see 3.4 | **yes** |
| 7 | The grammar level `parser.GrammarLevel` | 3 | the parser, 63 sites | input (refused when parsed) | no |

### 3.2 What the plan style carries, part by part

| Part | Pure vs engine apart? | What it is |
|---|---|---|
| `twoForm(planner.Edition)` | yes, the only part that is | meaning (row 2) |
| `twoForm(LoweringForms)`: `parsedDecimal`, `parsedJson`, `executeValues`, `objectReferenceConnection` | **no: one edge form serves every style** ✓ | meaning (DECIMAL(5,2); `}{` read as `},{`; a one-element array as the bare object; legend-engine's H2 connection JSON) |
| `twoForm(LoweringForms)`: `existsJoin`, `whereZones` | no | SQL shape only, the same answer (`ProductLoweringForms`: "same answer") |
| `twoForm(DateTimeTexts)`, `twoForm(ListTexts)`, `facet(PureOnlyTexts)`, `traceCell()`, `twoForm(TestDataPlanner.Printing)` | no | upstream's spellings written in SQL; a value later code can compute with, so meaning by effect wherever it is not the last step |
| `twoForm(ActivityTexts)`, `twoForm(RoutedQueries)`, `facet(UpstreamPlans)` | `PURE_V1` refuses `UpstreamPlans`; otherwise no | upstream's plan text and activities as values |
| `twoForm(DatabaseSettingsForm)` | no; the edge's H2 asks `UPSTREAM` whatever style it was handed ✓ | H2's `MODE=LEGACY`, `DEFAULT_NULL_ORDERING=HIGH`: connection data |
| `dialect(type)` | no | 10 of 12 edge dialects are empty; the edge's SQLite runs a Decimal's arithmetic as REAL where the product refuses it ✓ (legend-engine has no SQLite, `PureText.java:49-52`); the harness's two rewrite legend-engine's H2 text |
| `graphKeyDate`, `graphKeyString` | no | format (a graph fetch key in the result JSON) |
| `answers(kind)`, `facet(EngineTestText)`, `isEdgeStyle`, `isHarnessStyle`, `style != PRODUCT` in `TestPlanner` | — | test harness only |

### 3.3 In the test runner, compatibility and the harnesses

| # | Mechanism | Values | What it is |
|---|---|---|---|
| 8 | `testexecutionplan.Edge` (`NoEdge.NONE`, `CompatEdge`) | 2 | harness: the referee's ledger |
| 9 | `testexec.EdgeRun` / `EdgeHearing` (`NoEdgeRun.NONE`, `NoEdgeRun.with(forms)`, `AppealRun`) | 3 | judge (appeals) and format (printed sides) |
| 10 | `testexec.HostForms` (`LiteHostForms.STRICT`, `CompiledPureHostForms`) | 2 | judge; its `exactNumbersByValue` is meaning read after the type-checker (`1 == 1D`) |
| 11 | `test.Audience` (`PRODUCT`, the corpus's, `EngineProjectAudience`) | 3 | a bundle of 8, 9, 10, 13 and the door |
| 12 | `testplan.PlanningOptions.JudgeMode` | 3 | which judge; not an edition, but `TestPlanner.java:74` ties it to the style |
| 13 | `compat.UpstreamTestBodies.admitted` / `admittedForPure` | 2 | input: the comparison setting (row 1 again) and rewrites of the typed body (S137, S144, order-free rows and joins, lineage lines) |
| 14 | `compat.UpstreamPrints.marked` | on/off | input and format (the print rule) |
| 15 | `edge.PrintedRelations.lift(query, values)` | a pure/engine bit | input and format (the print rule's second door) |
| 16 | The server's mount and route (`--engine`; `/api/lite/v1/`, `/api/pure/v1/`) | 2 | input: which door; no legend-pure door on the server |
| 17 | PCT's `PctPlanRoute.Audience` (`pct.audience`, `pct.channela.rules`) | 3 | harness, choosing rows 1, 5, 15 and the error words |
| 18 | PCT's channel B rules (`pct.channelb.rules`, `pct.channelb.judge`) | 2 + 3 | harness |
| 19 | `-Dlegend.edge.program.door` (`testing/EdgeProgram`) | 2 | harness, choosing rows 1 and 5 |
| 20 | `-Dlegend.test.judge` | 3 | harness: the judge matrix |
| 21 | `-Dlegend.judge.mode` | 1 accepted | dead |

### 3.4 The feature flags, one by one

| Flag | Today | Its place |
|---|---|---|
| `CORRECT_SQL_SUBSTRING_INDEXING` | does nothing in the lowering; live only through legend-engine's table (`EngineTable.java:344`), and the only written flag that door reads | an input to the `engine` edition's `substring` row, read by the type-checker |
| `LEGACY_SQL_NULL_UNSAFE_EQUALS` | live at every door when a query's execution context carries it (`ContextReading.contextFeatures` → `Lowerer.withFeatures`) ✓; no test sets it | an input to the `engine` edition's comparison row; refused by name at lite's own door (design §10c) |
| `PUSH_DOWN_ENUM_TRANSFORM` | changes only legend-engine's plan text (`EnginePlans`) | the presenter of legend-engine's plan text |
| `VARIANT_TYPE_AS_INPUT`, `USE_DB_NATIVE_IMPLICIT_NULL_ORDERING` | refused if set; nothing reads them | stay refused by name; their code goes |

### 3.5 What changed since the censuses of 2026-11-30

`ExecutedValues` and `ResultEnvelopes` are gone from the style (step 8's B8); `judgesEngineText()` became `answers()`;
`EngineTestText` is the harness's alone; the harness's two styles and `isHarnessStyle` are new (step 9's S11);
`-Dlegend.exec.engineScanOrder` is deleted (B9); `PURE_V1` and `ENGINE_PCT` are each a style of their own now. Round 2
(unlanded) moves `parsedDecimal` and `existsJoin` from the edge's lowering forms into the doors' tables as rows, and
deletes `ExistsSites`.

## 4. Defects the count found

1. **legend-engine's meanings reach legend-pure's door** ✓. One edge form of `LoweringForms` serves every style and
   legend-pure's table has no row for them, so at PCT's legend-pure door: the lenient `parseJSON`, `executeValues`'
   bare object, legend-engine's connection JSON; and through the other single-form kinds, its activities, routed
   queries and H2 settings. `parseDecimal`'s DECIMAL(5,2) is fixed by round 2's R2 (unlanded).
2. **The reverse:** legend-pure's texts (`PureOnlyTexts`: `%0Nd`, `@_id`, `toRepresentation`, `%r`) reach legend-engine's
   API, which delegates to legend-pure's style for everything but its edition ✓.
3. **The edge's H2 ignores the style it is handed** for its settings: it asks `UPSTREAM` ✓.
4. **A meaning with no upstream to match:** the edge's SQLite runs a Decimal's arithmetic as REAL; legend-engine has no
   SQLite ✓.
5. **The two engine-project paths judge differently:** `EngineProjectAudience` uses compiled legend-pure's host forms,
   `ServiceTestRunner` lite's.
6. **Channel B words an error as legend-pure does even under lite's rules** (`ChannelB.java:818-820`).
7. **The grammar level is not tied to the door:** legend-engine's door compiles model text at lite's level
   (`ModelInput` → `Compiler.compileModel`) ✓, its `grammarToJson` at legend-engine's.
8. **Dead or unread:** `-Dlegend.judge.mode`; `ExecuteOptions.withFeatures` (only ever given an empty set); two flags;
   `pct.channelb.judge` under compatibility's rules; a style parameter passed and never read in 7 places
   (`PlanMaker` 6, `JudgePlans.shapeOf`).
9. **The guard exempts the lowering and the edge whole** (`ArchitectureTest.EDITION_READS_ARE_LISTED`) ✓, and nothing
   lists the planner's 19 reads of the style.

## 5. Two findings that shape the design

**legend-engine's three planner editions differ only in placement** ✓. `EngineTable.DOOR`, `TESTS` and `PCT` hold the
same rows; they differ in two booleans: whether calls outside any store query are stamped, and whether a test body's
own code is. That is where legend-engine's runner runs a piece of code: in its Java (Pure's meaning) or in the
database. The PCT adapter sends the whole expression to the database; a legend-engine project's test runs its own code
in legend-pure; the API runs a store-free `let` in Java. Each is a fact about the door's runner, so it is door input,
not a fourth and fifth edition. Then the stamp can be computed from the program and that input alone, read only by
the functions the type-checker chose (as `EQUAL_AS_WRITTEN_IN_PLACE` already is), and the planner stops asking an
edition.

**Some of legend-engine's answers depend on the database** ✓. A row answers only on the databases where a lane has
read legend-engine's SQL and run it; elsewhere the call is refused by name, and `WHERE_WRITTEN`'s rows (`trim`,
`splitPart`, `toDecimal`, the parses) apply on some databases only. The type-checker does not know the database. So
when such a row becomes a typed call, which database it answers on must be decided after the type-checker, by the
database, never by the edition.

## 6. The plan, in slices

Each slice is measured as the comparisons were in slice 7: the grid, the PCT lanes, the corpus, the edge goldens;
every answer that moves is brought to the user with its register row. Round 2's files (`EngineTable`, `PureTable`,
`PureText`, `NamedRule(s)`, the `LoweringForms` classes, `Lowerer`, `Scalars`) are left until it lands.

| Slice | What | Touches round 2's files? |
|---|---|---|
| E-1 | **Stop the growth.** Every read of the edition, its table and the style after the type-checker listed, shrink-only, with no package exempt: the lowering's and the edge's reads, and the planner's 19 reads of the style | `ArchitectureTest` only |
| E-2 | **The one value.** `compiler.spec.edition.Edition { LITE, PURE, ENGINE }`, handed to the type-checker once in place of `TypedQuery.comparing(CrossTypeRule)`; the three comparison settings become the comparison row inside the package; `Edition.setting()` and `refuseAnothersSetting` deleted (the door hands one value, so there is nothing to disagree) | `PureTable` and `EngineTable` lightly (`setting()`) |
| E-3 | **`engine` is one edition** (the user, 2026-12-01): the database's answer inside a store query, Pure's outside. The planner marks where each call runs as a fact of the program, for every edition, asking none; only the functions `engine` chose read the mark. `EngineTable.DOOR`, `TESTS`, `PCT` and the edition's four placement questions are deleted, nothing added; PCT's legend-engine door hands its case as the store query legend-engine's adapter sends (an input rewrite). Measured first: the mark is part of a node's equality | yes (after round 2) |
| E-4 | **The table into the type-checker, one family at a time:** `substring`/`substr`/`indexOf`/`round`/`dateDiff`; the corrected `substring` with its flag; `toOne` of empty; Float and DateTime `toString`; `isNumeric`; the per-database rows; the ties and extremes; the raise checks | yes |
| E-5 | **The lowering forms:** the meaning ones made rows of `pure` or `engine` apart (fixing defect 1); the shape-only ones (`existsJoin`, `whereZones`) deleted unless a measured test needs them (design §10b-2, item 10) | yes |
| E-6 | **The feature flags** (3.4) | `FeatureRules`, `Lowerer` |
| E-7 | **The texts written in SQL for upstream** (3.2's fourth and fifth rows), under the print rule and the text rule: at the end, the edge's Java; in the middle of a computation, lite's text with a register row, or a ruled row of an edition | `Scalars` |
| E-8 | **Connection data and dialects:** H2's settings stated by the door as legend-engine's connection; the edge's SQLite override and the empty edge dialects deleted | `PureText` |
| E-9 | **`PlanStyle` deleted:** the formats to the door's presenters; the harness's styles and facets to compatibility; the test runner's audience becomes the edition, the door's presenter and the judge; the four harness properties read one value | yes |
| E-10 | **The guards:** only `compiler.spec.edition` references `Edition`; no edition field in a plan; the registry and its ceiling in code; the edition matrix test, every row in every edition, and a MIXED case (a lite query calling a function of an `engine` project: each body means what its own edition says; the user, 2026-12-01: "Will this way work when we want to mix project editions") | no |

**Done when** a door hands the core one value for meaning, read in one package; `PlanStyle`, `planner.Edition`,
`EditionTable`, the edition-dependent stamp and the lowering's `Feature` reads are deleted; and the guards hold.

## 7. For the user

Blocking nothing until E-3; asked now so the design is settled before the slices reach it.

1. **Placement (section 5):** answered by the user, 2026-12-01: "I actually think the 'engine' edition is ONE edition
   that means engine answers from database and pure answers outside". So `engine` is one edition whose rule is "the
   database's answer inside a store query, Pure's outside", and where a piece of code runs is a fact of the program,
   not a flag: no placement enum (option (a) of the draft, withdrawn), and the three engine variants go (E-3).
2. **Per-database answers (section 5):** the type-checker chooses "legend-engine's `trim`", and after it the statement's
   database decides whether that call answers or is refused by name, as data the edge's database owner keeps
   (today's `PureText` sets), never by edition. Recommended.
3. **Where the value lives first:** per typing (the door hands it with the query, as `comparing` does today, because
   the server holds one model for two doors), with per project later (design §4). Recommended.
4. **Round 2's door-read ceiling** (step 8, R2, waiting on the user): the EXISTS row is an answer-neutral SQL shape
   kept for byte-exact text (S367, 2026-11-17), which CP-4 (2026-11-19) stopped promising. Deleting it, measured,
   instead of raising the ceiling saves E-5 a move.

## 8. Progress

- **E-1, done (2026-12-01, `c4305df6f`):** `EditionReadsLedgerTest` counts every access to an edition carrier (the
  planner's edition and the lowering's table, the plan style and every kind `PlanStyleFacets` hands out, the comparison
  setting, the feature flags; since E-2 the edition and its rules) by every class outside the type-checker, each call
  site once, shrink-only; `SystemEditionReadsLedgerTest` adds the test runner's and compatibility's rows over the whole
  system. Measured on `main` at `ffe5acf73`: 107 kinds of read (150 call sites) in the core and its edge, 25 (28) in the
  test runner and compatibility. The three guard targets green.
- **E-2, done (2026-12-01, `d2226d553` to `c28a19606`):** `compiler.spec.edition.Edition` is the one value a door
  hands the type-checker for meaning (`TypedQuery.inEdition`, `Compiler.compileErrors`, `SpecCompiler`); `EditionRules`
  is where the type-checker reads it and holds the two rows that existed (what a comparison across types is: lite's
  setting, legend-pure's, moved from the edge, and legend-engine's, which is `CrossTypeRule.AS_WRITTEN`; which
  function a comparison is). `TypedQuery.comparing(CrossTypeRule)`, `CrossTypeRule.Comparing` and the edge's two
  settings are deleted; a reading with no compile check is `TypedQuery.unchecked()`. One reader after the
  type-checker remains, the planner's check that a query is typed in the edition of the style it is planned in
  (`PlanEnv.refuseAnothersEdition`, until E-9). The ledger: 150 to 140 call sites in the core (the settings' reads
  gone, a door naming its edition come), 28 to 25 in the test runner and compatibility; the core's contract with the
  test runner 1,361 to 1,360. An independent review found no behaviour change and no missed caller; its should-fixes
  are in. Checked: the three guard targets, the core's, the edge's, the test runner's and compatibility's suites (38
  targets), PCT on DuckDB (five suites) and the relational corpus on DuckDB (verdict 0, rosters unchanged): no answer
  moved.
