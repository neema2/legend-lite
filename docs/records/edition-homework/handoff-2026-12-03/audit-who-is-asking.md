# Audit: decisions by who is asking, e836a6b9a..a5f4140b7 (evidence tables)

Read only, through commit ids. Paths: `core/` = core/src/main/java/com/legend/, `tr/` = test-runner/src/main/java/com/legend/,
`ch/` = compatibility/test-harness/src/main/java/com/legend/compat/, `cr/` = compatibility/test-runner/src/main/java/com/legend/compat/.
Line numbers are at a5f4140b7 unless a commit is named.

## Method

1. Took the census's own unit (one line that branches on, selects by, or calls a hook whose implementation varies by
   door/edition/style/harness = one decision site; carry-through lines not counted; "after the type-checker" = planner,
   resolver, lowering, dialect, exec, writers, test runner, compatibility main that plans or runs a body).
2. Baseline = the census's own 199 (core 94, test runner 99, compatibility main 6), not recounted; its rows were spot-checked
   at e836a6b9a with the same greps used at a5f4140b7.
3. At a5f4140b7, every census row was re-checked in the code (greps of each mechanism's tokens, before/after, then reading
   the surviving sites), and every main-code commit's added lines were scanned for `if`/ternary/switch/instanceof/`==`/
   boolean/@Nullable (script output: adds-all.txt beside this file, 719 lines, read in full). Added lines were then read
   in context where they named a door, style, edition, harness, audience or a hook.
4. Limits: counts for rows untouched by the range (C09 test-runner lines, C26-C28, C30, C31) are the census's lines,
   confirmed present by token counts (e.g. EngineTextGates/AssertVerdicts/BodyDriver/EngineTextPlanning/HostSides/
   JudgePlans/TestPlanner mention counts identical before/after), not re-read line by line. Expect +/-3 on those rows.

## Table A: census rows, decision sites after the type-checker, e836a6b9a -> a5f4140b7

| Row | Mechanism | Before (census) | After | What happened (checked in code) | Class |
|---|---|---|---|---|---|
| C01 | PlanStyle dialect hook | 8 (core 6, tr 2) | 8 (core 6: PlanEnv:89, PlanMaker:552,1327, PlanAllocations:196, SystemCatalog:38, SystemRoutes:32; tr 2: TestPlanner:50, BodyDriver:182) | 10 empty edge dialect subclasses deleted (L2); the style still selects; only H2's settings and HarnessText's DuckDb/Postgres differ | still open (census: DELETED) |
| C02 | SQLite Decimal | 1 | 0 | refusesDecimalArithmetic gone; edge SQLite subclass gone | deleted |
| C03 | H2 settings form | 1 | 0 | DatabaseSettingsForm/Product/EngineDatabaseSettings gone; settings a list on `new H2(...)` (edge PureText:124-140) | (a) connection data |
| C04 | SqlDialect.raw | 3 | 3 (CsvSeed:54, AnsiSqlRenderer:671, EffectPlanner:106) | untouched (item 29 pending) | open |
| C05 | trace cell | 2 | 0 | edition row `traceWords`, typer writes `+` around the read (compiler.spec.edition.TraceComments) | (a) |
| C06 | graph-key text | 4 | 0 | GraphKeyText gone; presenter re-spells (edge Presenter) | (b) presenter |
| C07a/b | plan-text functions | 10 (core 6, tr 4-5) | 8 (core 3: StepAfterInlining:33 null check, :37 hook call, PlanAllocations:90 null check; tr 5: TestPlanner:275 ternary, BodyDriver:859, SeedSqlForms:58 null checks, SeedSqlForms hook calls x2) | style facet -> nullable `AfterInlining` in PlanEnv/ProgramKinds/ProgramFrames/TestKinds/TestDoor + `testplan.UpstreamPlans` (same name as the deleted planner one) in PlanningOptions, installed by `compatibility ? EnginePlanTexts.INSTANCE : null` (HarnessDoor:261) | (d) sideways; user ruled the "neutral step" form (item 35) |
| C08 | legend-pure-only texts | 5 | 0 | admitted/refused at the typer (compiler.spec.edition.PureOnlyTexts, Typer:402); lowering registers by function id | (a)/(b) |
| C09 | engine-text arm | 29 (tr 23, ch 6) | ~26 (tr 23, ch ~3) | identity gates isEdgeStyle/isHarnessStyle/PlanStyle.answers deleted (cc7f4d846); arm now `PlanningOptions.sqlTextArm` (@Nullable), installed by `compatibility && harness.assertsUpstreamsSqlText() ? INSTANCE : null` (HarnessDoor:260), read by EngineTextGates:26; the 23 downstream sites unchanged | (b) harness seam behind the setting (as the census planned), nullable form |
| C10 | list text | 3 | 0 | ListTexts gone; one list text in every edition (S316 ruled) | deleted |
| C11 | DateTime literal text | 2 | 0 | rule per function id (Scalars:1988/1993, dateTimeText vs dateTimeTextAsPure) | (a) |
| C12a,b | parseDecimal, parsedJson | 2 | 0 | ruled away / rows | deleted / (a) |
| C12c | executeValues | 2 | 0 | presenter (PrintedRelations/PrintedSides) | (b) |
| C12d | object reference connection | 1 | 0 branches, 1 value | LoweringForms gone; now `PlanStyle.objectReferenceConnection()` (new member on the style), PlanEnv:218/224 -> Lowerer:1913 writes it into SQL | (d) sideways onto the style (census: PRESENTER) |
| C12e,f, C12 sel | EXISTS forms | 5 | 0 | WhereZones/ExistsSites/EngineWhereZones gone | deleted |
| C13 | test-data timestamp text | 7 | 3 (GeneratedTestData:215 `LitePrinting.of(g.timestampsToTheSecond())`, LitePrinting:50 ternary, :55 if) | Printing two-form gone; typer reads the edition row and stores a boolean `timestampsToTheSecond` on TypedTestDataGen (:22), the test runner/testdatagen branch on it after the typer; door route passes TO_THE_SECOND (TestDataRoutes:251) | (d)/(c): the edition's value carried past the typer as a flag |
| C14, C15 | activity SQL, routing | 2 | 0 | product facts on every door | deleted |
| C16a | planner Edition vs typed edition | 2 | 2 (PlanEnv:188, :204) | `planner.Edition` (typedIn only), LiteEdition, edge PureEdition/EngineEdition, `PlanStyle.twoForm`, PlanStyleFacets.TWO_FORMS all kept for this one interim check | open (census: DELETED) |
| C16b, C19 | placement, outsideStore stamp | 13 | 0 | stamp field deleted; `StampedCode` now derived from shape (ProductStatements:203-208, planner.Placement) | (b) planner fact |
| C16c, C16d, C17, C18, C25 | flags, per-db, EditionTable, NamedRule, FeatureRules | 16 | 0 | edition rows (data maps in edge EngineEditionRows/PureEditionRows) + function-id swaps in compiler.spec.edition.OfTheDatabase/OutsideAStoreQuery, called from planner/resolver, keyed on function id and database, never on the edition | (a) |
| C26 | judge | 14 | 15 | TestPlanner:74 audience link deleted; new `PlanningOptions.judges` set + 2 refusals (PlanningOptions:48,52) | (a)/(b) |
| C27, C28, C30, C31 | recorder, run hook, audience, extensions | 40 | 40 | unchanged; now installed by HarnessDoor | (b) harness seam |
| C29a | host equality | 2 | 2 | keyed on `HostEquality.of(function name in the plan)` | (a) |
| C29b | caught words | 1 | 1 (BodyRun:53 `hearing.caught`) | through the run hook | (b) |
| C32 | print note | 7 | 8 (+HostJudge:381) | keyed on typed note | keep |
| C34, C35, C38, C39 | cell forms, sink hooks, compile words, store words | 13 | 0 | Answer record to every sink; typed failures/refusal record, door words them | (a)/(b) presenter |
| C40 | catalogPreloaded | 2 | 2 | unchanged | harness |
| C42, C43 | dead | 2 | 0 | deleted | deleted |
| **Total** | | **199** (core 94, tr 99, ch 6) | **~118** (core 17, tr ~98, ch ~3) | | |

Of the ~118, the census's target allows: judge choice (15), print note (8), harness seams behind the setting (C09/C27/C28/C30/C31/C40 ~70).
What remains that the target says must be 0: **core 17 -> of which 15 by who is asking** (C01 6, C04 2, C07 3, C13 2,
C16a 2) and **test runner ~10** (C01 2, C04 1, C07 5, C13 1, C29b 1). Of those 25, **10 were created in this range** (C07's
8 in their new nullable form, C13's 3 minus the door line) as replacements of old sites.

## Table B: decisions ADDED by who is asking, per step (main code)

| Commit | Step | Added site (file:line at a5f4140b7 unless noted) | Class |
|---|---|---|---|
| a5637056c, d367150e7, 7106ae6ba | L8.2 / L8 two axes | ch/HarnessDoor: `compatibility` boolean field :83; branches :151, :240, :305; Harness booleans wholeInTheStore/setupSqlIsUpstreams/marksPrints (Harness:33-36) read at :151, :172, :187; harnessStyle null checks :173, :229; door identity :111 (`current != door`), :144 (`this == harness.byDefault()`); Harness:85 (`door == byDefault`); judge :311-312 | (b) the one harness setting, but booleans + ternaries rather than table cells |
| cc7f4d846 | L8 C09 | HarnessDoor:260 `compatibility && harness.assertsUpstreamsSqlText() ? EdgeEngineTestText.INSTANCE : null`; new Harness boolean assertsUpstreamsSqlText; tr/testplan/PlanningOptions `@Nullable EngineTestText sqlTextArm` (:42), ExecuteOptions.withSqlTextArm; EngineTextGates:26 reads it | (b) at the seam, nullable hook downstream (replaces deleted identity checks: net good) |
| b8cb60379 | L8 audit | PlanningOptions `judges` (:43) and refusals :48, :52; ExecuteOptions.withJudges | (a) data set, checked in one place |
| 6b7f4cd67 | L8 C30 | HarnessDoor.HarnessAudience (:281-300); `audience(...)` | (b) |
| 19d226df0 | L8 F01 | cr/ProjectRun (new EdgeRun implementation); EngineProjectAudience.edgeRun -> ProjectRun | (b), but see duplication below |
| 5f3423944 .. 26dc65fe4 | P10 (proof) | Edition.programsRunInTheStore/marksOutsideStore, Placement.anyOutside, StampedCode.marks | transitional; all deleted by L4/L5 (verified 0) |
| f7ea44613 -> 50d6c541b | P7 -> L3 | BodyRun litesEquality boolean (P7) replaced by HostEquality enum keyed on plan's function name | (a) |
| 3d9f0559e | L7 C13(i) | GenerateTestDataChecker:40 reads edition row; TypedTestDataGen.timestampsToTheSecond (:22); LitePrinting `toTheSecond` field, :50 ternary, :55 if; GeneratedTestData:215 | (d)/(c) edition flag on the typed node, branched after the typer |
| e99d4fc8c, 7bc7451ec | L5 | HarnessDoor:187 `harness.wholeInTheStore() ? sends.of(...) : query` (replaced ENGINE_PCT style + programsRunInTheStore, both deleted) | (b) |
| c92dd0001 | C12d | `PlanStyle.objectReferenceConnection()` (new interface member), PlanEnv:223-224, Lowerer:207-210,1913 | (d) onto the style |
| c53cf79fc + a5f4140b7 | C07 WIP | planner/AfterInlining (nullable hook) carried in PlanEnv:45, ProgramKinds:79, ProgramFrames:95, ProgramState:75, ProductStatements:90-91; StepAfterInlining:33 `if (step == null)`; PlanAllocations:90 `if (env.afterInlining() == null)`; tr/testplan/UpstreamPlans (new interface, same name as the deleted planner one); PlanningOptions `@Nullable UpstreamPlans upstreamPlans` (:44); TestPlanner:275 `upstreamPlans() == null ? null : ...afterInlining()`; BodyDriver:859, SeedSqlForms:58 null checks; HarnessDoor:261 `compatibility ? EnginePlanTexts.INSTANCE : null`; EngineProjectAudience:52 | (d) the same facet moved from the style to a nullable option + a nullable planner hook; ruled form, but its presence is a who-is-asking switch in core |
| b64aa85f2, 0c36af683, 98a6a567c, 8909439f0, P1-P6, 3abf681f0 | L4/L6 | compiler.spec.edition: EditionRules switches on Edition (:43, :50, :59, :111, :119, :126, :133: each `LITE -> null/false; PURE, ENGINE -> rows(...)`), EditionRows (data), Editions (per package); OfTheDatabase/OutsideAStoreQuery (function-id swaps) | (a)/(b) the blessed home; the 7 LITE/else switches could be an empty LITE row |
| 82f1d9c64 | C05 | EditionRules.traceWords, TraceComments | (a) |
| 0784e1c79 | C10/C11 | Scalars:1988/1993 rule per function id | (a) |
| 4752edbc3, d7a7106f2 | C29b, C34, C35, C38, C39 | edge Presenter `respells` (:185, :215); Answer.Stated; SavedQueries.Answer.refusal | (b) presenter / (a) |
| 6df1b9bd8 | L4 WIP | ListTexts/DateTimeTexts two-forms restored in PureText (:136, :145) | later deleted by 0784e1c79 (verified 0) |

No step in the range added a new boolean/enum mode to the lowering, the dialects, exec or the result writers; the Lowerer
lost Styled, features, legacyNullUnsafeEquals, existsJoinable, whereZones and traceText (diff verified).

## Table C: HarnessDoor.java / Harness.java branches on their boolean (and nullable/identity) fields, at a5f4140b7

| Line | Code | Field read | Added by |
|---|---|---|---|
| HarnessDoor:111 | `if (current != door)` (require) | door identity | d367150e7 (L8 two axes) |
| HarnessDoor:121, :130 | named(): `named == null` default; doors().contains | property / harness set | a5637056c (L8.2), d367150e7 |
| HarnessDoor:144 | `this == harness.byDefault() ? "" : "-" + value()` | door identity | d367150e7 |
| HarnessDoor:151 | `compatibility && harness.marksPrints() ? UpstreamPrints.marked(admitted) : admitted` | compatibility, marksPrints | d367150e7 |
| HarnessDoor:172 | `if (harness.setupSqlIsUpstreams())` | setupSqlIsUpstreams | d367150e7 (as setupSqlIsH2s; renamed 7106ae6ba) |
| HarnessDoor:173, :229 | `if (harnessStyle == null)` refusals | nullable harnessStyle | d367150e7 |
| HarnessDoor:187 | `harness.wholeInTheStore() ? sends.of(query, runtime) : query` | wholeInTheStore | d367150e7 (chose a style), reshaped e99d4fc8c (L5) |
| HarnessDoor:240 | `compatibility ? ExecuteOptions.recording(new CompatEdge(...)) : ExecuteOptions.NONE` | compatibility | d367150e7 |
| HarnessDoor:260 | `compatibility && harness.assertsUpstreamsSqlText() ? EdgeEngineTestText.INSTANCE : null` | compatibility, assertsUpstreamsSqlText | cc7f4d846 (L8 C09) |
| HarnessDoor:261 | `compatibility ? EnginePlanTexts.INSTANCE : null` | compatibility | c53cf79fc (C07 WIP) |
| HarnessDoor:305 | `compatibility ? AppealRun.with(referee) : NoEdgeRun.NONE` | compatibility | d367150e7 |
| HarnessDoor:311-312 | `asked == null ? judge : ...`; `!judges.contains(mode)` | judge / judges set | d367150e7 |
| Harness:85 | `door == byDefault` | door identity | d367150e7 |

Count: 5 branches on `compatibility` (3 at d367150e7, +1 cc7f4d846, +1 c53cf79fc: one more per hook moved in), 4 on Harness
booleans, 2 null checks, 3 door-identity comparisons, 3 judge/naming checks. Two of the `compatibility` ternaries yield
`null` hooks that are null-checked downstream (sqlTextArm: EngineTextGates; upstreamPlans: TestPlanner:275,
BodyDriver:859, SeedSqlForms:58, and in core StepAfterInlining:33, PlanAllocations:90).

## Table D: claimed deletions checked at a5f4140b7 (non-comment code lines in main)

| Claimed deleted | Lines left | Reappears as |
|---|---|---|
| EditionTable, LiteEditionTable, NamedRule(s), EngineTable, PureTable | 0 | edition rows (data) — genuine |
| TypedNativeCall.outsideStore stamp | 0 | placement by shape (StampedCode from Placement) — genuine |
| FeatureRules, Lowerer feature flags | 0 | OfTheDatabase.flagged, function-id swap keyed on the query's written flags — genuine |
| LoweringForms (6 forms) | 0 | 5 genuinely gone; `objectReferenceConnection` became a PlanStyle member |
| ListTexts, DateTimeTexts, PureOnlyTexts (lowering) | 0 | one text / function-id rules / typer admission — genuine |
| ActivityTexts, RoutedQueries | 0 | product facts — genuine |
| CellText.Forms, ResultSink hooks, compileErrors words, SavedQueries words | 0 | presenters / Answer record — genuine |
| HostForms | 0 | HostEquality data keyed on the plan's function name — genuine |
| JsonGrammar, EngineQuirks, requirePureV1, ENGINE_PCT, programsRunInTheStore | 0 | genuine |
| PlanStyle.answers, PureText.isEdgeStyle, HarnessText.isHarnessStyle | 0 | `PlanningOptions.sqlTextArm` (nullable), installed by a ternary |
| TestDataPlanner.Printing | 0 | `TypedTestDataGen.timestampsToTheSecond` boolean + `LitePrinting.of(boolean)` |
| planner.UpstreamPlans, PlanTextRoutines, PlanStyle.facet | 0 | `testplan.UpstreamPlans` (same name, same three-method role) + `planner.AfterInlining` nullable hook |
| PlanStyle, planner.Edition (plan's finish-line row: "deleted") | still exist | PlanStyle: dialect, objectReferenceConnection, twoForm; planner.Edition: typedIn only, for refuseAnothersEdition; PlanStyleFacets.TWO_FORMS holds one kind |

## Other findings

- legend-engine's door for a test body is defined twice: `HarnessDoor.ENGINE` (style BODY_STYLE, run hook `AppealRun`,
  options via `dressed`: sqlTextArm when the harness asserts SQL text, upstreamPlans, judges) and
  `cr/EngineProjectAudience.options()/edgeRun()` (BODY_STYLE, upstreamPlans, judges, run hook `ProjectRun`, prints always
  marked). The L8 commit message says "defined once"; the run hook and print marking differ between the two.
- Harness test code still carries door booleans (pct ChannelB.typedAt(..., boolean door) :342-345; ChannelB:470), outside
  main code, measurement only.
- `PlanMaker:1327` memo key `dialect.getClass().getName()`: after L2 an edge H2 (LEGACY settings) and the product H2 share
  the class name, so the key no longer separates them; only HarnessText's DuckDb/Postgres differ. Latent, not verified to
  matter (the fill DDL is per dialect, not per settings).
