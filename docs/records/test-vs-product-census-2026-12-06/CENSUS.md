# Where a test and the product diverge: the census (2026-12-06)

*The user, 2026-12-06: "all the test stuff that still doesn't match between test and product like any
comparisons/equality still different or anything still happening in java as fall back or anywhere else these diverge".
The rule behind it (the user, 2026-11-29, AGENTS.md): "the tests actually reflect and TEST what the product/platform
actually does not its own implementation of what the product does (except the java host which is exactly explicitly
that carved out exception as a check on the product)".*

**Measure only.** Read on `origin/main` at `88ad08d1` (PR #152 merged). Nothing was fixed. Five independent read-only
sweeps were run, one lens each. Their claims were spot-checked against the code: `PlanMaker`'s 13 reads,
`HostSides.java:342`, `TestPlanner.java:177`, `HostJudgments.pairedOf`, `ExecuteOptions.java:32`,
`DatabaseAsserts.java:350`, `OneEqualityLedgerTest.java:242`.

**Measured with Bazel on this commit:**
- `//compatibility/test-runner:guardrails` with the filter `OneEqualityLedgerTest|CoreContractLedgerTest|SystemJavaEvalLedgerTest|SystemOneEqualityGuardTest`: 11 of 11 pass, so every measure equals its pin.
- `CoreContractLedgerTest`'s output files: 1,368 members, **254 test-only doors**, 480 test-only units. Section 5 groups the 254 doors from those files.

Anything else is "not measured" where it says so. Line numbers are on `88ad08d1` unless marked.

## The summary

| # | Category | Sites | Allowed by a written rule | To remove (or to rule) | Tests reached | Largest single item |
|---|---|---|---|---|---|---|
| 1 | Equality | 15: the two product comparison codes, 8 Java value comparisons on the test road, 5 routes where the host judge alone decides | 4 (H1, H5, J4, J5) | 11 (the two codes into one, J1-J3, J6-J8 to rule, H2, H3, H6) | Mostly not measured. The records give 80 of 1,733 bodies moved between an assert and `==` (2026-11-27), and up to 28 corpus tests on the referee's 2-ULP | Two comparison codes: the ledger is 13,857 lines. The old 20-file set is 12,112 against its old pin of 12,070 |
| 2 | Java computing, converting or deciding values | 29 | 17 (host judge, print rule, S118, S131, S139, S399, S463, the fold rule, Q-D) | 8 (and 4 that only carry values) | Referee 2-ULP ≤ 23 DuckDB + 5 H2; micro-floor ≤ 7 a lane; PCT channel A: the json-simple Float and the NULL drop (1 OTHER); the rest not measured | Referee 2-ULP float tolerance, `RefereeVerify.java:968-1056`, no register row (contradicts S15) |
| 3 | Fallbacks | 15 rows covering 25 code sites | 4 by a user ruling or a register row (F4, F5, F6, F15), 2 partly (F10c, F12) | 7 (F1, F2, F7, F9, F10a, F11, F14), and F3 and F10b could go too | 4 tests named; totals not measured | F1, `HostSides.writable` (`HostSides.java:199`, chosen at `:342`): two planners for one side |
| 4 | The planner asks "is this a test?" | 25: 13 `ProgramKinds` reads in `PlanMaker`, 7 downstream `testBody` reads, 3 `asATest` branches, 1 inliner mode, 1 test-only option | 2: the preload's mechanism (ruled to stay) and `DETERMINISTIC_AS_OF` (the user, 2026-11-07) | 21 (the item 3.1 questions), plus the harness-only setter of `catalogPreloaded` (needs a product caller) | Not measured (piece 2(b) asks for a spike first) | `answersAsATest` at `PlanMaker.java:455`: a test body is placed outside any store query |
| 5 | Test-only doors in the core | 254 doors (measured) in 9 groups; 480 test-only units; count 9 is 1,368 | Asserts (47) under the asserts tenet; the generator (19) | Compatibility nodes (11), comparison reach (31, with category 1), most of the planner entries (69, with category 4), the other 24 | Code reach, not tests | Planner and inliner entries for test bodies: 69 doors |
| 6 | Harness deviations | PCT: 37 rows covering BASELINE's 49. Corpus: 33 sites, themes B (37 tests) and D (24 tests). The referee's leaks: 15 classes (1,328 lines), 4 `records()` branches, 2 places that render DDL twice, 5 report fields | PCT 9; corpus 2, and #28 in part | About 50 | PCT: 17 OTHER of 1,249 (channel A). Corpus: 1,342 compared as a multiset, 255 judged by the differential only, 114 empty-against-empty matches (75 with nothing else), 61 of class (H) | Corpus: multiset order (#29, 1,342 tests) and the H2 golden oracle (#28) |
| 7 | Anything else | 14 | 6 | 8 | Not measured | The fused verdict statement and research-A-sides' differences (7.8, 7.10) |

The categories overlap in a few places, and each site is counted once in the table above:
- the referee's 2-ULP is J1 in section 1 and a row in section 2;
- `HostSides.writable` is H6 in section 1 and F1 in section 3;
- section 7's planner row is section 4.

---

## 1. Equality

### 1.1 The two product comparison codes

| Code | Files (`wc -l`) | Decides | Called from |
|---|---|---|---|
| Whole sides | `core/.../planner/RootComparison.java` (437) over `core/.../lowering/SideEqualities.java` (1,426) | `==` and `hasSameElements` of two whole sides as one statement. Tables at `RootComparison.tables` (`:340`). Rows in order or in any order (`SideEqualities.grids` `:1120`, `SAME_IN_ORDER`/`SAME_IN_ANY_ORDER` `:1166`). | `ProductStatements.java:425`; `BodyPlanner.java:185`. The test runner's `VerdictSql.java:108, 117, 128` and about 30 helper calls |
| Single values | `core/.../lowering/Equalities.java` (982) | `==`, membership, and empty sides where they stand | `Scalars.java:111`, `:2066`; `Lowerer.java:406-422, 477-498, 4026-4087`; `EqSame`, `EqMember`, `EqNot`, `EqTagged`; `AsWritten.java:116-191` (the doors' file) |

- **What differs:** two codes hold one rule. AGENTS.md says so itself: "Two codes still, until step 6B".
- **Fix:** L. No answer need move: the grid is the oracle.

### 1.2 The known disagreements (`step-6-closing-batch-2026-11-27.md`, `:186-209`), today

| # | Disagreement | Bodies | Today |
|---|---|---|---|
| K1 | `%2020-01-02T00:00 == [%2020-01-02, %2020-01-01T00:00]->at(0)` is true, against S399 | 1 | **Holds.** `SideEqualities.refuseMixedDays` (`:1414`) refuses only whole sides |
| K2 | SQLite compares date-times as written text | 8-12 | Not re-run |
| K3 | Decimals of two scales in a JSON list on H2 and SQLite | 3 | Not re-run (tied to H2 `listCall`, AGENTS mistake 12) |
| K4 | `0 == ''->ascii()` gives no value on H2 | 1 | **Holds.** `H2.java:781` writes `ascii` with no NULL-to-0 |
| K5 | `hasSameElements` of a list against a table is refused where the assert answered | 2 | **Holds.** `RootComparison.java:344` |
| K6 | B18: whole lists of a `Number` property, exact against Float | — | Recorded, not built |

### 1.3 `OneEqualityLedgerTest` (`compatibility/test-runner/src/test/java/com/legend/OneEqualityLedgerTest.java`)

| Pin | Value | Measured |
|---|---|---|
| `LINES` (`:242`) | 13,857 (24 files) | 13,857: the test passes; reproduced with `wc` too |
| `CLEAN_EQUALITY_CEILING` (`:248`) | 1,500 | 1,380 |
| `DOORS_RULES_LINES` (`:273`) | 314 | 314 |

- **The "12,112 against 12,070" of 2026-12-04.** `d47b6bb8` ("the user's 'Okay', batch 2, B8") widened the set by four SQL-text files and moved the pin to 13,857. The old 20 files still count **12,112, which is 42 over the old pin**. The 42 went into the widened pin and were never paid back.
- **`ONE-EQUALITY-FINISH-LINE.md`.** "Under 12,556" is met for the old set; the widened set has no target. `Comparisons.emptySideByPlace` is still pinned at 1 (`Lowerer.java:421`). "Classes writing a comparison: 1 family" is open: 8 equality classes, plus 148 pinned sites in core in 33 files and 15 in the system. The grid is built for 3 databases of 12.
- **The burndown.** Part D: D-G4 to D-G10 are still "to build". Part C (C1-C9) has no "done" mark.
- **A stale pin.** `SystemOneEqualityGuardTest` pins `VerdictSql` at 14; it holds 9 (PR #153 re-pins it to 9).

### 1.4 What the test checker writes itself (`OneEqualityGuardTest.java:241`, list at `:211`, extended by `SystemOneEqualityGuardTest.java:30`)

Of the 11 named methods, 9 compare bookkeeping (sizes, dashes, tags, the one Boolean answered). Two compare **user values**:
- `SideEqualities.grids` (`:1120`): this is the product's own table comparison;
- `VerdictSql.typedTdsEquivalent` (`:626`, `:666-684`): "both empty are alike" and the join by position are the checker's own. This is J7 below.

### 1.5 Java value comparisons on the test road, outside the host judge

| ID | file:line | What differs | Rule | Reached by | Fix |
|---|---|---|---|---|---|
| J1 | `spec/src/test/java/com/legend/harness/RefereeVerify.java`: multiset `:760-762`; fan-out collapse `:746, 766-767`; `norm` `:1452` (`stripTrailingZeros`); 2-ULP `:968`, `:1043` | The referee compares upstream's rows with lite's by its own rules | G6 allows the referee at the edge; S131 covers the multiset; C4 (2026-12-04) covers the row match. **The 2-ULP has no current row** (S132 names the deleted rendered-text arm) | Corpus SQL-text asserts. 2-ULP ≤ 23 DuckDB + 5 H2 (`MinimalCorpusTest:819, 829`) | S: a row, or delete. Moves corpus verdicts |
| J2 | `compat/CompiledPureHostForms.java:28` `withinUlps` | Its only caller is `RefereeVerify:1052`; its javadoc cites S132's printed texts | stale | via J1 | S: no answer moves |
| J3 | `compat/EqualToJson.java:85` (`compareTo == 0`), `:60-80` (arrays unordered) | legend-engine's service-test JSON comparator in Java. Its javadoc says 2-ULP; the body is exact | The orchestrator's ruling of 2026-11-17 only; no register row | `ServiceTestRunner.java:587` | S: a row and the javadoc. No answer moves |
| J4 | `compat/PrintedSides.java:351` (ties found by `Objects.equals`) | Tied rows are ordered as in the golden | Print rule 3's named exception, S131 | Compatibility lanes | none |
| J5 | `PrintedSides.java:463` (`sort` after a print) | `sort()` done in Java | Print rule 4 (`PLAIN_SORT`) | Compatibility doors | none |
| J6 | `testplan/JsonKeyOrder.java:48, 63` | Canonical JSON for `assertJsonStringsEqual` | Burndown §6, recorded, not user-ruled | Lite tests using that assert | M: a product function |
| J7 | `VerdictSql.java:666-684` | `assertTdsEquivalent`'s empty-alike and join by position | Burndown §6 (legend-pure's definition), recorded | 23 probed bodies | M |
| J8 | `testplan/DatabaseJudge.java:59` (kind gate), `:235`, `:240`, `:280` | The checker chooses which product condition an assert means (burndown C5: "made in five places") | Burndown §6, recorded | Every equality assert the database judges | M: one decision in the type-checker. Could move refusals |

### 1.6 Verdicts from the host judge alone

| ID | file:line | What | Rule | Fix |
|---|---|---|---|---|
| H1 | `compat/HarnessDoor.java:55, 64` (`JudgeMode.HOST`); `compat/HostJudgeAlone.java:24` | Every compatibility verdict is the host's | Tenet 5: "Compatibility uses the host judge alone" | none |
| H2 | `testdoor/ExecuteOptions.java:32` (`PlanningOptions.JudgeMode.HOST` in `NONE`) | *Corrected by M2: the judge matrix runs the judged packages under DATABASE and BOTH; 6 test methods stay host-alone.* **Lite's own tests built on `ExecuteOptions.NONE` are host-judged alone.** 23 files in `core` and `test-runner` name `ExecuteOptions.NONE` (grep, measured). Lite's harness door defaults to BOTH (`HarnessDoor.java:46`) | **none.** Tenet 5 says "Two judges in the product" | S: default to BOTH. May expose disagreements between the judges |
| H3 | `testplan/DatabaseAsserts.java:350-352` (null when `beforeTheArm() != null`), then `:266-269` "host-step", run at `testexec/TestRun.java:163` | Inside a database-judged plan, such an `assertError` is judged by the host alone. This contradicts burndown §6 ("assertError ... the product's `==`") and its own strict line (`:263-264`) | S135 / N3, ambiguous | S: refuse by name, or plan `raisedAs`. Could move verdicts |
| H5 | `testplan/HostJudge.java:97-127` (`readerGap`, `sameElementsGap`, `containsGap`) | The inverse: on these shapes the host reads the PRODUCT's comparison, so no independent host judge | F3, the user: "okay" | M: grow the host's readers |
| H6 | `testplan/HostSides.java:199` (`writable`) | Non-cell sides (instances, `Any`, List/Pair/Map, `Result`, type variables), effects, frames, prints and graphs stay on the judge's road | Piece 2A's second audit's fix 2 (2026-12-06); **no user ruling** | L: see F1 |

---

## 2. Java computing, converting or deciding values on the test road

### 2.1 The registered residue

Every pin equals its measure: re-measured by the sweep, and `SystemJavaEvalLedgerTest` passes on this commit.
- **Core ledger** (`core/.../JavaEvalLedgerTest.java`, `EVICT_SIZE` `:82`): 1,889 lines.
  - (a) carriage or orchestration: 1,464 (`BodyPlanner` 290, `LetPlanner` 191, `FramePlanner` 166, `ModelPacker` 318, `AggAwareActivities` 250, `PctExecuteNative` 94, ...);
  - (b) converts values: 425 (`ValueBridge`).
- **System ledger** (`SystemJavaEvalLedgerTest.java`, `:31`): 7,182 lines.
  - (d) decides a verdict: 1,230 (`Equality` 343, `HostJudgments` 624, `TdsCompare` 107, `PureAsserts` 99, `AssertErrorRuns` 57). This is the host judge, under tenet 5.
  - (b) converts values: 464 (`SideShapes` 281: `valueLane` trims timestamp digits `:329-347`; `AssertRuns` 121; `Verdicts` 62).
  - (a) carriage: 5,488 (`AssertVerdicts` 1,184, `DatabaseJudge` 891, `VerdictSql` 858, `SqlTextAtTheDoor` 864, `BodyDriver` 489, ...).
  - Computing (c) sits inside (a) and (d) files: the `zip` (2.4) and the literal joins (2.2).

### 2.2 What `HostSides.writable` keeps on the judge's road (`HostSides.java:199-225`, chosen at `:342`)

| Kind | Line | Then computed in Java? |
|---|---|---|
| A non-primitive side (instances, `Any`, List/Pair/Map, `Result`, a type variable) | 207-212 | The database computes the values. The host `Equality` compares by keys or identity (tenet 5) |
| A side that reads an effect | 215 (`readsAnEffect` 285-306) | Carried |
| An `execute(...)` run | 218 (`runsAFrame` 272-282) | Carried |
| A message of joined literals (`Fold.MESSAGE`) | 219 | **Computed in Java:** `Literals.joined` (`core/.../compiler/spec/typed/Literals.java:38`; `replace` at `:102-109`). Ruled, Q-D 2026-11-21 |
| A door's print or a graph | 222 (`readsAGraph` 229-244) | The print is spelled in Java (the print rule); the graph JSON is compared in Java |
| An `at` environment, or lets of its own | 223 | Carried |

### 2.3 The referee's conversions (`RefereeVerify.java`, 1,536 lines; `ReplayReferee.java`)

| Site | What | Row? | Reached |
|---|---|---|---|
| `norm` numbers, `:1459-1475` | A Decimal's scale and the Integer/Float spelling collapse. Our side is typed in the tabular compare (`ours`, `:407-457`, T1); **not** on the graph path (`:1201`) or the golden side | none | not measured |
| 2-ULP, `:968-1056` (via `CompiledPureHostForms.withinUlps`) | Two Floats within 2 ULP are equal | **none; contradicts S15** ("two Float values compare exactly on every route") | ≤ 23 DuckDB, 5 H2 |
| Date-times, `:1486-1520` | Floored to the microsecond (`micro-floor`) | none (a GATES ceiling only) | ≤ 7 a lane |
| Graph, `:631-641`, `:735-750` | Stitch keys dropped, fan-out collapsed | none (ceilings) | ceilings 8 and 1 |
| `ReplayReferee.inZone`, `:709-714` | A golden temp-table seed shifted to the connection's zone in Java | none | not measured |

### 2.4 Other value work in Java

| Site | What | Rule | Fix | Moves an answer? |
|---|---|---|---|---|
| `testexec/HostJudgments.java:744-762` (`pairedOf`), planned at `HostJudge.java:333-341` | **`zip` computed in Java**, truncated to `Math.min` (`:750`). The product's `zip` is the database's | none | M: plan the pairs as one side (as `planPerElement`, `HostJudge:322-328`) | Possibly, for uneven lengths |
| `pct/.../ValueBridge.java:590-604` (`engineValue`), fed by `PctPlanRoute.java:160-174` | A relation is re-read through legend-engine's JSON by json-simple. Any number with `.` or `e` becomes a Float, **so a Decimal is lost** | none | M: hand the bridge the typed rows | Yes, Decimal cells in PCT channel A |
| `ValueBridge.java:373-375` (`emptyCell`; used at 84, 92, 141, 161, 301, 519) | A NULL element is dropped; a NULL to-one becomes empty | none (a 2026-08-18 comment) | S: a row | 1 OTHER, with the adapter |
| `ValueBridge.java:68`, `348-360` | A timestamp's trailing zero fraction is trimmed | S118 (its pointer is stale: it names `JudgePlans.valueLane`, now `SideShapes.valueLane`) | S: fix the pointer | — |
| `core/src/test/.../testbackend/H2Backend.java:40-47` with `H2ExtensionFunctions` (9 functions) | The corpus's H2 sessions register Java functions the product's H2 lacks; only raw `executeInDb` text reaches them | none (S141 records only upstream's patch) | M: delete, record each body | Possibly, the H2 corpus |
| `core/.../edge/PureValueText.java:65`, `:118-128` | A Decimal under a `Number` or `Float` column is printed as a double | The print rule and the text rule 2 | S: check precision past 17 digits | — |
| `AssertVerdicts.isDecided` `:1000-1016`; `DatabaseJudge.instanceOf` `:1032-1057` | `assertIs` and `instanceOf` decided from types at planning | S463; the fold rule | Keep | — |
| `PrintedSides.Ties` (`:42`, `:333-400`) | Ties re-ordered to the golden | S131, print rule 3 | Keep (BURNDOWN F2 would delete it) | — |

---

## 3. Fallbacks (AGENTS.md invariant 4)

### 3.1 Sites that switch road

| # | Site | Road 1, then road 2 | Rule | Tests | Fix |
|---|---|---|---|---|---|
| F1 | `HostSides.java:342` (`writable`, `:199`) | Product-planned side (`PlanMaker.answer`), else the judge's road for six "no product meaning yet" causes (piece 2A BUILD.md §1). Branch sides and the assert inside an `assertError` are never written (`HostAsserts.java:260-264, 410`) | Only the build record and the orchestrator's go. The user's goal is the opposite: "PRODUCT AND TEST PLANNED ONE WAY" (close-out §6, row 2) | Named: `query::qualifier::testWithParameterToClassNestedSelect`, `getter::testGetterTwice`; totals not measured | L. Moves answers |
| F2 | `TestPlanner.java:177` (`judgesNothing ? JudgeMode.HOST : mode`) | A frame program with no assert, under the DATABASE judge, is planned by the host's planner | A dated comment only | `ExecuteFrameTest` | M. Turns a refusal into an answer |
| F3 | `TestPlanner.java:92-99` | BOTH asked for; the host's plan alone is run | An audit only | **Measured 2026-12-07, NOT built** (`docs/records/build-g1-fallbacks-2026-12-07/BUILD.md` §3): planning the database judge too refuses every assert-less FRAME program by F2's words; 12 test methods move (`ExecuteFrameTest` x7, `TaggedListProgramTest`, `ResolveDeepEmptinessProbeProgramTest`, `AssertVerdictSpliceTest`, `BodyRouterParityTest` on two backends). Every other assert-less body is no fallback: no judge's planner makes either plan | M: the user's word, or the database judge splices a frame into an answer |
| F4 | `DatabaseAsserts.java:249-269` | `assertError` re-planned as a database verdict; the host step is kept only where that returns null | S135; `:263` "the database judge has no fallback" | not measured | Keep, but see H3 |
| F5, F6 | `HostSides.java:120-128`; `AssertVerdicts.java:425` | The message's failure is deferred to the assert's turn | The user, 2026-11-21, item 3 | not measured | Keep |
| F7 | `HostAsserts.java:327-340` | An arm that declines is lowered as a statement expected to raise | A dated comment (2026-11-04) | not measured | S: refuse by name. Fails either way |
| F8 | `HostSideBatching.java:94, 126`; `VerdictBatch.java:526, 686, 729` | A fused statement the dialect cannot write is split | An audit (P1, 2026-11-07) | counted by `TestCensus.verdictFallback`; not in the records | Keep. Shape only |
| F9 | `BodyClass.java:376`; `SeededStores.java:92`; `ElementConsumption.java:251` | A `TypeInferenceException` defaults to "reads no store", "seeds nothing", "not consumed" | **none; breaks invariant 4** | not measured | S: refuse by name |
| F10a | `core/.../planner/OpSeeds.java` (`classOrNull`, deleted) | **Listed; a read of what did not compile is refused by name, by the existing refusal (the compiler's)** (2026-12-07, `build-g1-fallbacks-2026-12-07/BUILD.md` §1): the catalog lists every class by its DECLARATION (stored property names, superclasses), compiled or not; what did not compile (a property's type) is not in the catalog | The user, 2026-12-07 ~01:20Z: "Agree, we should add to the catalog" | Corpus: 374 classes listed that were left out (1,241 properties); both lanes' rosters unchanged; pinned by `CatalogListsUncompiledClassTest` | Done |
| F10b | `core/.../planner/PlanAllocations.java` (`activityOrRefused`) | **Refused by name** (2026-12-07, `build-g1-fallbacks-2026-12-07/BUILD.md` §4): "an execute()'s activity SQL the dialect cannot write, refused by name: ...", still a `DialectCapability` with the dialect's as its cause | An audit only (item 3.9); the orchestrator's go after the measurement | Measured first: reached zero times (both corpus lanes, core, the test runner, compatibility, PCT DuckDB A and B); pinned by `ActivityRefusalTest` | Done |
| F10c | `testexecutionplan/Failures.java:45-54` with `error/CompileKind.java:136` (`atRun()`) | An error code chooses between refusing at planning and raising at the turn | Partly (the user's item 3, 2026-11-21) | not measured | M |
| F11 | `compat/UpstreamPrints.java` (`holdsAPrintAsPlanned`; `throughHelpers`) | **Half.** The planner's form (`holdsAPrintAsPlanned`): main's "no print", no fallback -- where the body is planned the planner refuses the same helper by name, and where a later door rewrites the statement a refusal there would name a function the plan never runs. The statement read alone (`throughHelpers`): main's behaviour, the half left (2026-12-07, `build-g1-fallbacks-2026-12-07/BUILD.md` §2) | A comment only; the print rule says "however the test wrote it" | Both corpus lanes' rosters unchanged; pinned by `UpstreamPrintsTest` (two cases, one planning through the test door) | M: inline the first site in the planner's form without leaving its lets unread |
| F12, F13 | `compat/SqlTextAtTheDoor.java:155-163`; `SqlTextVerdicts.java:208-214`; `SqlTextAtTheDoor.java:943-949` | An unclaimed dual golden becomes `assertEquals(upgraded, actual)`; an inliner refusal makes it unclaimed | Partly: the user's C1 (2026-12-04) | census key `sql-text-unclaimed`; not in the records | M |
| F14 | `compat/ServiceTestRunner.java:210-212` | An assertion kind it does not judge is SKIPPED, not failed | none | not measured | S: report as refused |
| F15 | `compat/UpstreamTestBodies.java:1104-1125` | A stray trailing quote in an expected JSON is removed | S144 | not measured | Keep |

### 3.2 Declines that fail the test (neutral, checked)

- `SqlTextRuns.java:60-63`: the oracle declined.
- `DatabaseJudge.unjudged`, `:518-531`; `:1098` says "no host fallback".
- `IsolatedRun.java:111-130`: `JudgesDisagree` raises.
- `TestRun.java:328-339`: a rejected fused statement.
- PCT channel B's DECLINED is pinned.
- A stale javadoc: `CanonicalRenderSql.java:23-25` says "the caller falls back to the host lattice", and no caller does.

---

## 4. The planner asks "is this a test?"

### 4.1 `ProgramKinds` in `core/.../planner/PlanMaker.java`: 13 reads (counted)

A test's kinds come from `testplan/TestKinds.java:143, 150, 154-164`. The query door takes the defaults: false, false, and a null target.

| Line | Read | Changes |
|---|---|---|
| 435 | `ownsItsTarget` | the target (its own, repeatable, with no declared setup; else the runtime's) |
| 438, 463 | `catalogPreloaded` | the catalog target's name; no registration placed |
| 450 | `ownsItsTarget ? CatalogReads.ANY` | which statements may read the catalog (**a refusal can become a plan**) |
| **455** | `answersAsATest`, into `ProgramFrames.testBody` | **THE ANSWER.** Downstream: `ProductStatements.java:145`, `UserCallInliner.java:276`, `ProgramFrames.java:351, 385`, `FramePlanner.java:169, 206`, `ExecuteChainAssembly.java:539`. A test body's code is placed outside any store query, so a place-dependent function takes Pure's meaning |
| 468, 474, 490, 567 | `ownsItsTarget`, `plannedAhead`, `targetOf` (nullable) | plan shape and routing |
| 483 | `kinds.plan(...)` | the extension point, by design |
| **674** | `last && answersAsATest` | **THE ANSWER.** A last `execute(...)` of a relation-rooted query answers its frame's rows; the product door refuses it |
| **686** (→ 791, 793, 798) | `answerOf(..., answersAsATest)` | **THE ANSWER.** An empty constant answers no row where the product writes one null cell (`ProductStatements.asATestAnswers`, `:300`); a handle answers no value where the product refuses |
| 707 | `unplannedOnTheTestDoor` | only a refusal's wording |

PR #152's new `PlanMaker.answer` (about `:716`) asks nothing. Item 3.1 still holds: no read was removed.

### 4.2 The corpus's preload: `catalogPreloaded`

- **Set** by the harness alone: `spec/.../rcorpus/MinimalCorpus.java:359`, carried by `PureTestRunner.java:149` and `ExecuteOptions.java:103-109`.
- **Read** at `PlanMaker.java:438, 463, 980` and `BodyDriver.java:178, 597, 602-605`.
- It moves no answer.
- **The ruling stands** (close-out plan §6, row 2): "THE CORPUS'S PRELOAD STAYS EXACTLY AS IT IS ... What this program fixes is only that the option is the test harness's alone (item 3.2): the SAME mechanism gets a product caller ... No new mechanism." Open: only the product caller.

### 4.3 Other branches in core

| Site | What | Test against product |
|---|---|---|
| `core/.../compiler/spec/UserCallInliner.java:234` (`forVerdictSource`), read at `:1405`; only caller `AssertVerdicts.java:1188` | An inliner mode for a verdict's source | Plan shape (compile-time literals) |
| `core/.../platform/PlanOption.java:21` `DETERMINISTIC_AS_OF`, read at `Lowerer.java:234`; set at `ChannelB.java:364, 497`, `PctPlanRoute.java:85` | One row per as-of match in tests | **Answer** for tied as-of rows. Allowed: the user, 2026-11-07, "our tests should use the option" |

There is no `TestKind`, `isTest`, `forTest` or `Harness` branch in `core/src/main`. Items 3.2, 3.5, 3.7 and 3.9 of the comprehensive list all still hold. Item 3.9's three sites are F10a to F10c.

---

## 5. Test-only doors in the core (`CoreContractLedgerTest`)

Pins: `CONTRACT_MEMBERS = 1368` (`:192`), `TEST_ONLY_DOORS = 254` (`:259`).
- **A door** is a core unit that only the machinery's roots reach and that a test-runner or compat class calls directly (`:341-410`).
- **Measured on this commit:** 1,368 members, 254 doors and 480 test-only units, from the test's output files (`core-contract-*.txt`).
- The 254 doors are grouped below by the core class each one is in, matched by name.

| Group | Doors | Classes (doors) | Changes a test's answer or road? | Rule |
|---|---|---|---|---|
| 1. Asserts: meaning, messages, errors | 47 | `AssertConditions` 35, `AssertMessages` 4, `OrderedAsserts` 3, `AssertFailed` 3, `AssertKind` 2 | Yes: the verdict's meaning | The asserts tenet (a product feature, D7); not yet named as contract |
| 2. Comparison code the checker reaches | 31 | `SideEqualities` 20, `CanonicalRenderSql` 5, `EqForm` 2, `VariantEquality` 2, `EqualityKeys` 2 | Yes: the second comparison code | Goes with ONE EQUALITY (section 1) |
| 3. Planner and inliner entries for test bodies | 69 | `SidePlanner` 10, `PlanMaker` 7, `BodyPlanner` 7, `ProgramFrames` 5, `PlanEnv` 5, `FramePlanner` 5, `Literals` 4, `ProgramState` 3, `ProductStatements` 3, `LetPlanner` 3, `UserCallInliner` 3, ... | Road: frames, lets, sides placed by the test rule | Goes with section 4 and piece 2(b) |
| 4. Test-data generator | 19 | `TestDataPlanner` 9, `GeneratorSplice` 7, `TypedTestDataGen` 2, `TestDataGenerationNatives` 1 | Yes: `assertTestData` compares in its own code | Ruled product (D10 in the 2026-11-30 report); item 3.11 open |
| 5. Compatibility nodes in the core's tree | 11 | `TypedJudgedAtEdge` 8, `TypedPrinted` 3 | Yes: judged or printed at the edge | Item 3.4, waiting on the user |
| 6. Seeds, effects, setup | 20 | `CsvSeed` 7, `TypedCsvCensus` 2, `ExecutionContext` 2, `NativeFn` 2, `PureModelContext` 2, `RowLoad`, `LoadSteps`, ... | Road: seeds in a body | Work list (the 2026-11-30 group E) |
| 7. Exec, plan JSON, result plumbing | 22 | `PlanJson` 10, `ProgramRunner` 6, `Output`, `Batch`, `ResultShape`, `EnumMappings`, ... | Plumbing (the walker's callback, D6) | Ruled general |
| 8. Dialect and SQL facts | 11 | `SqlDialect` 8, `SqlExpr`, `SqlDml`, `Json` | Information | — |
| 9. Other | 24 | errors 8, `Diagnostics` 3, `Implementation` 2, `PlanStyle`, `SideOrdinal`, `TypedRows`, `SpecCompiler`, `NativeDispatch`, `StoreResolver`, `ChainNormalizer`, ... | Mostly information | — |

The only earlier classification by category (769 units at 240 doors) is
`docs/records/step-9-homework/contract-research-2026-11-30/count5-report.md`. Item 4.6's "253" was the doors.

---

## 6. Harness deviations (re-anchored on this commit)

### 6.1 PCT on DuckDB (`pct-duckdb-2026-12-05/BASELINE.md` §3: 49 sites, 45 active)

Changes since the baseline:
- **#12 and #26 resolved on DuckDB.** Expected failures and the ledger are now matched on the whole message (the honest-verdicts build's 1g; contains is kept on 9 other lanes, `NotPinnedYet.java:23-24`).
- **`ScanOrder` deleted** (#152).
- `DETERMINISTIC_AS_OF` moved to `ChannelB.java:493-499`.

Abbreviations: `PPR` = `PctPlanRoute.java`, `PEN` = `PctExecuteNative.java`, `VB` = `ValueBridge.java`, `CB` = `ChannelB.java`, `UTB` = `compat/UpstreamTestBodies.java`, `ADP` = `pct_adapter.pure`.

| # | Site, file:line now | Ch. | Rule | Moves an answer? | Fix |
|---|---|---|---|---|---|
| 1, 16 | Storeless runtime added: PPR:84, CB:123-127 | A, B | none | no | S |
| 2, 19 | `DETERMINISTIC_AS_OF`: PPR:85, CB:493-499 | A, B | the user, 2026-11-07 | possibly | — |
| 3 | `ModelPacker` rebuilds the model and drops qualified properties, constraints, defaults, stereotypes: PEN:123-124 | A | none | **yes, 1** (`testComplexClassToString`) | L |
| 4, 18 | Harness session, `EDGE_CONNECTION`: `PctBackend.java:66-67, 123`; CB:269, 286-289 | A, B | connection data (the one-seam goal) | possibly | S |
| 5 | Rows collected whole: PPR:86, 157-158 | A | AGENTS: collecting is the test runner's | no | M |
| 6 | legend-engine's result JSON written at legend-pure's door: PPR:160-174 | A | none | yes (spelling) | M |
| 7 | json-simple turns Decimals into Floats: VB:559-600 | A | none | **yes** | M |
| 8 | Timestamp trim: VB:63-68, 348-361 | A | S118 | spelling | — |
| 9 | NULL drop: VB:373-375 | A | none | **yes, 1** (with #36) | M |
| 10 | A literal's print written with nothing run: `edge/PrintedRelations.java:84-86, 269-276, 652-657` | A | the print rule; not a listed seam | possibly | S |
| 11 | Error source re-addressed: PEN:163-180 | A | none | **yes, 6** | M |
| 13 | Instance identity rebuilt: VB:377-430 | A | none | **yes, 8** | L |
| 14 | Platform tree at `LEGEND_PLATFORM`, parsed natives dropped: CB:137-158 | B | the reference-checkout tenet | no | — |
| 15 | A failing source file dropped: CB:160-172 | B | none | no (2 files, 0 tests) | M |
| 17 | Identity adapter (`eval` unwrapped): CB:254, 596-789 | B | none | no (0 DECLINED) | M |
| 20-22 | Order-free admit (UTB:54-57, 69-72, 96-113, 720, 946); S137/S144 (UTB:1077, 1090); `PrintedSides.Ties` | B | ruling 5 and S131; S137, S144; print rule 3 | yes, by design | — |
| 23 | A grid with no defined order is a multiset: `testexec/TdsCompare.java:76-81` | B | none for the host grid (S131 covers the door's rewrite) | yes | M |
| 24 | `EdgeHearing#caught` words `assertError`: `EdgeHearing.java:66`, `Appeals.java:66` | B | not a listed seam | possibly | M |
| 25 | Host judge alone | B | tenet 5 | no | — |
| 27, 29, 30 | Sides on the test planner's road (`TestPlanner.java:255-260`), fused verdicts (`HostSideBatching.java:90`), research-A-sides' 14 of 24 | B | the asserts tenet (27); none (29, 30) | not measured | L |
| 31-36 | The adapter: literals inlined (ADP:235-388), leading lets (249-279, 466-476), printer text (472), its own value printing (26-88), the relation round-tripped as text (540-562) | adapter | none | yes, 1-2 OTHER | M-L |
| 37 | One-plan compare, twice guard, recorders | A, B | off by default | no | — |

Channel A's 17 OTHER all come from #3, #9 with #36, #11, #13 and #31. Channel B has 4 (D) and no OTHER (BASELINE).

### 6.2 The corpus (`claude/corpus-duckdb-f4703r:docs/records/corpus-2026-12-05/`, at 648c4341, an ancestor of main)

Abbreviations: `MC` = `MinimalCorpus.java`, `MCT` = `MinimalCorpusTest.java`, `RV` = `RefereeVerify.java`, `RR` = `ReplayReferee.java`, `PTR` = `PureTestRunner.java`.

| # | Site now | Rule | Tests | Moves an answer? |
|---|---|---|---|---|
| 1-7 | Which tests and model enter: `PureTests.java:55, 84-87`; MC:137-139, 234-242, 266-283, 306, 380-424; PTR:420-425; no `AfterPackage` | none | 148 excluded; 5 skipped | mostly no |
| 9 | Parsed at `LEGEND_PLATFORM`: MC:270, 275, 288, 327, 382 | none | not measured | possibly |
| **10** | One undeclared connection for every Database: MC:308-320 | none | all | **yes** (a wrong table can find data) |
| **11, 12** | Every shared setup before every package; state carried between tests: MC:324-345, 415-419; PTR:197-207, 241-262 | none | all | **yes** |
| 13 | The catalog preloaded: MC:350 | **ruled to stay** | all | no |
| 14 | Seed SQL in legend-engine's text through `UpstreamPlans`: `HarnessDoor.java:358-362`; `compatibility/test-runner/.../compat/EnginePlanTexts.java:30-40` | item 35; a hook outside the four seams | not measured | no |
| 15 | H2 SQL rewritten with regexes: `HarnessText.java:70-80`, `RawSqlBoundary.java:110-141` | none | not measured | possibly (**deleted by PR #153**) |
| 16-18 | The referee's ledger through the `Edge` hook (`CompatEdge.java:34-147`); the H2 2.1.214 mirror (MC:568-580, RR:220-290; 89,000 statements); effects in a rolled-back transaction (MC:624-654, RR:104-152) | none | all | no / possibly |
| **28** | The oracle is H2's run of legend-engine's golden SQL, not Pure: `SqlTextRuns.java:42-63` | C4 rules the replay, not H2 as oracle | 1,596 MATCH, 13 DIVERGED, 28 DECLINED; **255 with no other witness** | **yes** |
| **29** | An unsorted chain compared as a multiset: RV:756-757, 923-924 | none | **1,342** | **yes** |
| 30 | Unmappable sort keys compared in sequence: RV:1091-1111 | the user, 2026-11-20 | 8 | possibly |
| 31, 32 | 2-ULP (RV:976-1017); micro-floor (RV:1503-1516) | none | 17 (ceiling 23); 7 | **yes** |
| 33 | `norm` drops the type: RV:1452 (our side typed since T1) | none | all refereed | yes (golden side) |
| 34-37 | Golden key columns dropped (RV:487-506, 615-628); stitch keys (631-642); fan-out collapsed (711-773); page membership (1214-1229) | none | –, 8, 1, 45 firings | yes |
| **39** | Empty replay against an empty answer is a MATCH: RR:452-458; MC:690-707 | none | **114; 75 with nothing else** | **yes** |
| 40 | Foreign dialect, rows underivable, oracle declined: these fail. `SqlTextAtTheDoor.java:1088-1110` | — | 21 + 7 + 33 | no (neutral) |
| 41 | Accepted roster by substring: **resolved** (T4, a whole-message witness, MCT:964) | — | 50 | — |
| 42 | Ceilings for text-decided verdicts: MCT:786-830 | none (gate) | reference lanes | no |

- **Theme B (37 tests, class H): SQL-text asserts the referee cannot judge.** Sites #28 and #40. No rule covers the referee's limit. Fix L, with piece 3.
- **Theme D (24 tests, class H): lite's SQL replayed against tables no setup created.** C4 (2026-12-04) allows the run; nothing rules what happens when the setup is missing. Fix M: refuse by name, or seed.

### 6.3 The referee inside the test runner (comprehensive list 4.1-4.3)

- **4.1: 15 whole classes, 1,328 lines, all still present.**
  - testplan: `RefereeCopy` 85, `UpstreamPlans` 45, `NoUpstreamPlans` 43, `SeedSqlForms` 97, `EdgeJudgedPlans` 86;
  - testexecutionplan: `Edge` 42, `NoEdge` 48, `Extension` 16, `ExtensionCodec` 23, `PrintedAnswer` 141;
  - testexec: `EdgeRun` 26, `EdgeHearing` 71, `NoEdgeRun` 70, `CanonicalDivergence` 488;
  - test: `Audience` 47.
  - Only `EdgeHearing` is a ruled seam.
- **4.2: the referee in the planner and the run.**
  - "Do you record?" is now 4 sites, down from 8: `TestDoor.java:246`; `TestRunner.java:157, 406, 433`.
  - Every DDL is rendered twice: `EffectPlanner.java:59-63, 251-254`.
  - **The referee's CSV copy (`EffectPlanner.java:224-232`) throws `DialectCapability`, so the referee can REFUSE a test.**
  - `TestRunner` names "edge" 25 times outside comments.
- **4.3: referee reporting in product types:**
  - `AssertListener.java:42` (`refereed`);
  - `PureTestRunner.java:72, 80-81` (`refereeOutcome`, `refereeMatched`) and `:395` (`"MATCH".equals(outcome)`);
  - `TestObserver.refereed`;
  - `IsolatedRun`'s `Report.REFEREED` (`:40, 73, 79, 121, 190`).
  - The only caller is `compat/SqlTextRuns.java:54`.

---

## 7. Anything else

| # | Where | What differs | Rule | Fix |
|---|---|---|---|---|
| 7.2 | `tools/junit/defs.bzl:57` `-Dlegend.plan.roundtrip=true` → `TypedQuery.java:299` | Test JVMs check the plan's JSON round trip; the in-memory plan is what runs | G11 | S: run the read-back plan |
| 7.3 | `defs.bzl:52-55` (GMT, `en_US`, UTF-8) | Tests pin the zone and locale; the server takes the host's. No reader of the defaults in `core/src/main`; JDBC drivers not measured | a comment | S: measure the drivers |
| 7.4 | Product `exec/ProductRun.java:68, 85, 123-124` (`PROJECT_DATABASES`, once) against `testexec/TestRunner.java:89`, `IsolatedRun.java:101` (fresh, per acquisition, per judge) | Setup lifetime and caching differ. PCT channel B opens a fresh DuckDB per test (24% of its time, BASELINE addendum 2) | none | M |
| 7.6 | `HostSides.Fold` (`:41`), `BodyDriver.planHostSide` (`:707-729`), `Literals.tokens`/`joined` | A literal side (String, Integer, lists, MESSAGE joins) is answered in Java with nothing sent. The product folds only a bare String or Boolean root (`ProductStatements.java:68, 268`) | Q-D 2026-11-21, Q-S7 2026-11-22 | M |
| 7.7 | `BodyDriver.java:687-697` (`SharedRelationsInPlace`) | The database judge rewrites shared relations in place; the product stages them | a CI comment, no ruling | M |
| 7.8 | `VerdictSql` (1,167 lines), `DatabaseAsserts` (694), `HostSideBatching` | Asserts fused into one statement a segment; the product plans one statement an expression | The orchestrator, 2026-11-17 (speed) | L |
| 7.9 | `compiler/spec/AssertLift.java:29` from `TestPlanner.java:257` | An assert bound by a `let` is lifted | asserts as plan nodes (2026-11-04) | none needed |
| 7.10 | `research-A-sides.md` §2 (24 rows) | Piece 2A cleared rows 1-13 and 17-24 for a WRITTEN host side (inferred from 2A's record, not row by row). Still holding where a side stays on the judge's road, and for the whole database judge: `EnumValueTables` never applied (15), `SharedRelationsInPlace` (16), `LiteralFold` (17), `Failures.atItsTurn` (22), `EqForm.held`/`VariantEquality.asItsVariant` (23; `AssertVerdicts.java:203, 216, 454-455, 831-832`) | the piece 2 design, not ruled | L |
| 7.11 | `core/src/test/.../testing/Collector.java` and its copy `testexec/Collector.java` | Tests read decoded cells; the product's answer is spelled by `JsonRowsWriter`/`CsvWriter`/`ArrowWriter` | the user, "Option A for Collector", 2026-11-30 | S |
| 7.12 | 28 `getProperty`/`getenv` reads in core main | `LL_SHADOW` installs a test probe (`DecisionProbe.java:79`); `LL_TMP_DEBUG` adds text to error messages (`StoreResolver.java:736`, `Anchors.java:406`); `LL_STAMP_COUNT` print-and-continue (`StampCensus.java:42-43`); tolerant parse sink (`Compiler.java:314`, passed by `MinimalCorpus.java:269`) | census pins only | S |
| 7.13 | `testing/LaneFloor.java:42`, `@KnownDefect` (11), the corpus fail rosters | A listed failing test counts as passing | Track T; D14 | S (shrink-only already) |
| 7.14 | `spec/.../edge/corpus_*_host_judge-host.tsv`, the door-parity goldens, channel B ledgers | A verdict is compared with its message text, so a message moves a golden with no verdict change (PR #153's `testToSQLStringWithPosition`) | none | S |
| 7.15 | `compat/HarnessDoor.java:113` | The door chosen by a system property | the one-seam goal, row 4 (the harness) | none |

(7.1 `DETERMINISTIC_AS_OF` and 7.5 `ProgramKinds` are in section 4.)

---

## What PR #153 (`claude/build-setup-sql-f4703r`, beb80345) changes in these categories

Before the PR, the harness rewrote a test's H2 setup SQL with regexes (`compat.RawSqlBoundary`, through
`compat.HarnessText`'s dialect subclasses and `SqlDialect.raw`). After it, the test planner reads that text into the
product's DDL/DML tree (`testplan.SetupTextReader`, 815 lines), and the target's own dialect writes it
(`testplan.ForeignSql`, 281 lines).

| Category | Change (pins: old → new) |
|---|---|
| 1. Equality | No comparison code added or deleted. Pins tightened: `TaggedLists` 32 → 29, `VerdictSql` 14 → 9 (the stale pin of 1.3). `ForeignSql.placed` compares database names (routing, not values) |
| 2. Java values | `EffectPlanner` 225 → 221; `BodyPlanner` 290 → 289. `ForeignSql` and `SetupTextReader` are added to the register as "no value computed", with two qualifications: `ForeignSql.check`/`refuseUnseen` (`:205-253`) count a date-time's fraction digits in Java under `Meaning.EVERY_DIGIT` (the product does the same for CSV rows, `RowLoad.java:217-227`), and `SetupTextReader` builds `PLUS`/`MINUS`/`TIMES`/`NOW` for the database to compute (`:661-682, 751`) and refuses `/`. `HarnessText` and `RawSqlBoundary` leave the compat register |
| 3. Fallbacks | **Deleted:** the regex translation (corpus deviation #15). New rule: H2 text is never sent as written to another database (`ForeignSql.java:158-161`; `SetupTextReader.Unread` refuses by name at `:313-397`). Left tolerant: `ForeignSql.check` skips a cell that is not ISO-shaped (`:219-221`). The strict refusal was reverted (304dfe1e: five `m2m2r::milestoning` DuckDB tests). **A known silent wrong value, reported, not fixed:** on SQLite, `CAST('2015-8-15' AS DATE)` becomes `date('2015-8-15')`, which is NULL, and the new ISO CHECK admits it |
| 4. Planner asks "is this a test?" | Deleted: `HarnessText`, `RawSqlBoundary`, `SqlDialect.raw`, `PlanStyle.Writers` (`PlanStyle` is now settings plus the object-reference connection). `OneSeamLedgerTest` loses `PlanStyle$Writers`, `AnsiSqlRenderer` 10, `SqlDialect` 110 and 12 capability methods. `ProgramKinds` is untouched. **New divergence: H2 setup text is read into the tree on the test road (`TestKinds.java:536-545`) and sent as written on the product road (`PlanMaker.java:1368` → `CsvSeed.planned`, `CsvSeed.java:94-102`).** Allowed by B4 (ii) and design B ("the reader is the test planner's alone"). **Checked afterwards (the orchestrator's question): not a divergence in answers.** On every product path, `writtenFor` equals the target: `declaredSteps` (`CsvSeed.java:576`) and `executesOn` (`Compiler.java:809-863`) read the same runtime's connections, and the dialect is `style.dialect(decided.type())` (`PlanMaker:547-551`); exec opens `Connectors.of(databaseType)` (`PlanSessions.java:405-406`); the TypeScript hosts refuse another type (`plan-runner.ts:994`). The one unguarded API is `Execution.run` with `SessionSource.given` (`ProductRun.java:97-98`, no type check), and it has no main caller. Fix S: a type check there, and a register row |
| 5. Test-only doors | Count 5: 254 → 255. In: `setup.CsvSeed$Step$Sql#writtenFor()` and `setup.CsvSeed$Step$Values#<init>(SqlDml$InsertValues)` (a new core step only the test planner builds). Out: `PlanStyle#withWriters`. Count 9: 1,368 → 1,400 (the reader's reach into `SqlDdl`, `SqlDml`, `SqlExpr`, `SqlFn`, `NameQuoting`) |
| 6. Harness | S478: `ddl::dropAndCreateTable` goes from pass to fail on DuckDB (the raw read's label is `count_star()`); it was added to the fail roster. `testToSQLStringWithPosition`'s message moved with no verdict change (7.14). `EngineH2VersionPinTest` deleted. New manual tool `pct:setup_replay` (measures, not a gate). `RefereeCopy` still runs the author's H2 text (`TestKinds.java:543-545`) |

---

### PR #153's setup-SQL split, checked (2026-12-06, the orchestrator's question)

**A difference in mechanism, not a reachable difference in answers.** The test road reads a connection's H2 setup text
into the tree; the product road sends it as written. On every product path, though, the text's `writtenFor` equals the
target's database. Read at beb80345:

1. **Where a `Step.Sql` with a `writtenFor` comes from.** It is built in two places in main code. `CsvSeed.java:576`
   (`new Step.Sql(sql, cd.databaseType().name())`, in `declaredSteps`) is the product's. `LoadPlanner.java:456`
   (`executeInDb`'s raw language, in `statementSeeds`) is reached only from `TestKinds.java:540`. `CsvSeed.steps`
   (CSV blocks) makes no `Sql` step.
2. **One product caller.** `declaredSteps` is called only by `LoadPlanner.declared` (`:430`), and that only at
   `PlanMaker.java:1368`, inside `target(...)`. `target(...)` is called from `PlanMaker` `:158` (a query), `:442` (a
   program; only where `ownsItsTarget` is false) and `:528` (`runtimeTarget`, which has no main caller).
3. **The dialect is the connections' own type.** `decide` (`PlanMaker:547-551`) is
   `Compiler.executesOn(ctx, runtime)`, then `style.dialect(decided.type())`. `executesOn` (`Compiler.java:809-863`)
   reads the declared types of the same runtime's connections, refuses a mix (`:852-854`), and returns
   `Target.Declared` of the one type. `Target.Platform` comes back only where no database connection exists
   (`:858-860`), and then `declaredSteps` finds none either. `PlanStyle.dialect` and the doors' `PureText.dialect`
   (`EDGE_CONNECTION.dialect(type)`) change only the settings, never the type. A program routed to the system catalog
   gets `SystemCatalog.forQuery`, which has no runtime loads.
4. **Exec opens the target's own type.** The server and `Execution.runOnProjectDatabases` reach
   `PlanSessions.projectDatabase`, which opens `Connectors.of(d.connection().databaseType())` (`PlanSessions.java:405-406`).
   A PCT lane's held session takes a target with loads through `openShared(target)` (`:166-168`).
   - The browser and Python hosts refuse a plan of another type (`engine-client/src/plan-runner.ts:994`).
   - The WebAssembly module plans through `TypedQuery::executionPlan` (`wasm/.../Boundary.java:79, 109`).
   - The warehouse server does not use the planner.

**Follow-ups:**
1. **`Execution.run` with a given session checks no type (S).** `Execution.run(model, query, runtime, sessions, ...)`
   (`Execution.java:124-140`) is public and uses `DECLARED_SETUP`. With `SessionSource.given(session)`,
   `ProductRun.java:97-98` establishes the target's loads on the caller's session (`PlanSessions.java:257-292`), and
   nothing checks that the session's database is the target's.
   - No main code reaches it. `SessionSource.given` is called only by `testexec/TestRunner.java:89` and
     `compat/ServiceTestRunner.java:302`; the latter's overlay connection carries CSV only (`carryingTestData`).
     `Execution.run` has 29 call sites, all in tests.
   - If a session of another database were handed in, the H2 text would be sent as written. What it would do there
     is NOT measured.
   - Fix: refuse by name, as `plan-runner.ts:994` does.
2. **A connection declared as one database with H2-written setup text is sent as written.** An example is
   `LocalH2 { testDataSetupSqls }` under `type: DuckDB`. `writtenFor` is the DECLARED type, so this is consistent
   with D2 ("written in the database the connection declares"). How many models do this is NOT measured.

## The three items measured (2026-12-06, the same day)

**How.** Print-only probes (never committed) were added in three places:
- `HostSides.writable`: the cause, or "written";
- `HostSides`' planning loop: a side never asked, where `written` is false;
- `TestPlanner.plan`: the judge mode.

Each line was keyed by `legend.test.current`. The probe printed each key of `RefereeVerify.LENIENCY_CENSUS` too.

**Run on `88ad08d1`:** `bazel test //test-runner:runner_tests`, the seven `runner_tests_*_judge_database` lanes,
`//pct:pct_channel_b` (legend-pure's edition and lite's) and `//spec:corpus_duckdb`. **37 of 37 targets pass.** The
corpus summary line reads `pass=2207 unwitnessed=75 fail=276 skipped=5 of 2613 in 160s`.

The lists are beside this file:
- `writable-causes-by-body.tsv`;
- `runner-judge-modes-by-test.tsv`;
- `corpus-duckdb-leniency-by-test.txt`;
- `corpus-duckdb-empty-match-only.txt`;
- `corpus-duckdb-unwitnessed.txt`.

### M1. `HostSides.writable`: bodies by cause

A body counts once under each cause any of its sides takes. "Not asked" is a side planned with `written` false (a
branch's side, the assert inside an `assertError`).

| Lane | Bodies with a side | Written (some side) | Kept on the judge's road (any side) | Instances | Identity (instances) | A print or a graph | Message's literals joined | Not asked | `at` | Effect | A frame run |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Corpus, DuckDB | 2,540 | 2,416 | **1,305** | 259 | 188 | **788** | 78 | 2 | 3 | 3 | 1 |
| PCT channel B, legend-pure's edition | 1,244 | 1,171 | **617** | 108 | 64 | **423** | 0 | 22 | 0 | 0 | 0 |
| PCT channel B, lite's edition | 1,227 | 1,154 | **194** | 108 | 64 | 0 | 0 | 22 | 0 | 0 | 0 |
| Test runner's own tests, host lanes (test METHODS, not bodies) | 72 | 54 | 39 | 12 | 26 | 0 | 5 | 4 | 0 | 0 | 1 |

**What it says:**
- **The print or graph cause dominates at the compatibility doors.**
  - In the corpus, 788 bodies, about 31% of those with a side.
  - In PCT B, 423 bodies in legend-pure's edition, and none in lite's.
  - The print rule rules the print half. The graph half (cause G) is not split out here.
- **Instances, with or without identity, are the cause on every door, lite's own included.** 172 bodies in PCT B
  (both editions alike), 447 in the corpus.
  - They have no product meaning yet (H6/F1).
  - They are the largest cause where the print rule does not apply.
- **The message join (Q-D, ruled) reaches 78 corpus bodies.**
- **`at`, the effect cause and the frame run are rare:** 3, 3 and 1 corpus bodies.

### M2. Lite's tests judged by the host alone (`ExecuteOptions.NONE`)

**Correction to H2.** `ExecuteOptions.NONE` does default to HOST (`ExecuteOptions.java:32`). But the test door's
helper reads `-Dlegend.test.judge` (`test-runner/src/test/java/com/legend/testing/Program.java:56, 63, 70-71`). The
JUDGE MATRIX (`test-runner/BUILD.bazel`, `runner_tests_<pkg>_judge_{database,both}`: the asserts-as-plan-nodes
program, step 7, 2026-11-04) runs the judged packages again under DATABASE and under BOTH.

- **Measured.** Of the 114 test methods of the test runner's tests that planned a body (the host lanes and the
  database lanes together), **108 are planned under another judge on some lane, and 6 under the host alone everywhere:**
  - `CatalogOnEveryDatabaseProgramTest#aStatementReadingTheStoreAloneIsRoutedToTheCatalogBesideItsBody`
  - `CatalogOnEveryDatabaseProgramTest#aUsersTableNamedAsAnyMetamodelTableIsTheUsers`
  - `CatalogPreloadTest#theOneModelsCatalogIsMadeOnce_itsBodiesReadIt_andEveryMistakeIsRefusedByTheCatalogsName`
  - `PureTestRunnerTest#discoversAndRunsAUsersTests`
  - `TestDoorTest#aTestPlanCarriesTheBodysFactsAsTheDoorStatesThem`
  - `WeekStartTest#firstDayOfWeekIsTheMondayOnEveryDatabase`
- The packages `catalogpreload`, `test`, `ladder` and `executionplan` have no judge lane.
- PCT channel B in lite's edition plans every body under HOST, DATABASE and BOTH: 1,249, 1,232 and 1,249 plans by
  suite totals.
- **Two caveats.**
  - The matrix's lanes are tagged `ci-linux-only`, so a local run of `runner_tests` judges by the host alone.
  - The BOTH lanes were not run here, so whether every BOTH run agrees was not measured.
  - `compatibility/test-runner`'s 19 files on `NONE` are compatibility's, host-alone by tenet 5. Not counted.
- **H2 is reduced:** from "lite's own tests are host-judged alone" to "6 test methods, and the default where the
  matrix does not run". Fix: S, as before.

### M3. The corpus's 2-ULP, micro-floor and empty-match paths, by name (DuckDB)

- **2-ULP (`float-2ulp`): 17 tests.**
  - 14 are `calendarAggregations::test*Value`. **All 14 are on the fail roster anyway** (theme J, a Float's last digits
    in a printed assert), so the leniency decides none of their verdicts.
  - **3 pass with it:** `groupBy::testGroupByWithWavgAggregation`, `tds::groupBy::testGroupByWithWavgAggregation`,
    `tds::groupBy::testGroupByWithMultipleWavgAggregation`.
- **Micro-floor: 7 tests, all passing.**
  - `dates::adjust::testAdjustWithMicroseconds`, `filter::lessThan::testLessThan`,
    `filter::lessThanEqual::testLessThanEqual`, `function::atan2::testFilterUsingArcTan2Function`,
    `function::sign::testFilterUsingSignFunction`, `function::sqrt::testFilterUsingSqrtFunction`,
    `function::testFilterUsingQuarterNumberFunction`.
  - So **10 passing tests rest on a leniency with no register row** (section 2.3). These 10 are the answers that
    deleting them, or ruling them, would move.
- **Empty against empty: 114 tests, every one PASS.** 39 of them have other verdicts too.
  - **75 have nothing else. Since T3 they are no longer counted as passes: the corpus reports them as `UNWITNESSED`**
    (`MinimalCorpus.java:698-704`; the run's line `unwitnessed=75`).
  - The census's earlier "75 pass on empty against empty alone" is therefore already out of the pass count. What
    remains is that they witness nothing.
  - By package, the largest groups: `relational::validation::tests::milestoning` 12;
    `aggregationAware::testRewrite::objectGroupBy` 9; `executionPlan::tests` 9; `dates::firstDay` 7;
    `milestoning::businessdate` 7; `postProcessor::filterPushDown` 6.

## A proposed order of work

1. **Write down what is unruled, and fix what is stale (S, no answer moves).**
   - Register rows, or a deletion, for: the referee's 2-ULP, micro-floor, fan-out, stitch keys, `inZone` and `norm`'s graph path; `ValueBridge`'s NULL drop and json-simple Float; `EqualToJson`.
   - Re-point S132 and S118.
   - Re-pin `VerdictSql` 14 → 9 (PR #153 does it).
   - Settle the 42 lines folded into `OneEqualityLedgerTest`'s widened pin.

   *Why first:* every later step is judged against the register. Today several of the largest leniencies have no row, so nobody can tell a fix from a regression.
2. **Two judges for lite's own tests (H2: `ExecuteOptions.NONE` defaults to HOST; S).** Make BOTH the default, or name the host-only users. Refuse H3's host-step by name.

   *Why second:* tenet 5 says "two judges in the product", and this is one line. It also tells, cheaply, where the judges disagree before the bigger moves change both.
3. **Fallbacks that default (F9, F10a, F7, F14, F2; S-M).** Turn each into a refusal by name.

   *Why:* invariant 4. Each is small and local, and a refusal shows what the next steps must cover.
4. **Piece 2(b): the planner's test questions (section 4, L).**
   - Start with the spike the close-out plan asks for.
   - Then one rule each for `PlanMaker.java:455, 674, 686` (the answer) and the target reads.
   - Then the preload's product caller (the ruled mechanism, unchanged).

   *Why here:* it is already next in the queue of record, and it changes ANSWERS, which steps 5 and 6 need to be stable.
5. **The judge's road down to the product's (F1/H6 `HostSides.writable`, the `zip` in Java, the literal folds 7.6, research-A-sides 7.10; L).** Each `writable` cause gets a product meaning, or a ruled refusal.

   *Why after 4:* a side planned by the product inherits whatever step 4 decides about a test body's placement.
6. **Piece 3, the referee rebuilt (6.2 #28, #29, #33, #39, themes B and D; 6.3's 15 classes, `records()`, the DDL rendered twice, the report fields; L).**

   *Why:* it holds the largest verdict leniencies by test count (1,342 compared as a multiset, 114 empty matches, 255 with no other witness). Its spike already says the plumbing (two databases in one program) comes first.
7. **PCT channel A's route (6.1 #3, #6, #7, #9, #11, #13, the adapter; M-L).** Hand typed rows to the bridge, not legend-engine's JSON.

   *Why:* the 17 OTHER are all the route's, not the product's (BASELINE), and GOAL.md's finish line names them.
8. **ONE EQUALITY: the two codes into one (section 1, L).**

   *Why last:* steps 2, 5 and 6 delete the checker's own comparisons (J6-J8, group 2's 31 doors). What is left is the product's own two codes, and the burndown's parts C and D say how.

*Not measured, and worth measuring before steps 4 to 6:*
- how many bodies take each `writable` cause;
- how many lite tests run on `ExecuteOptions.NONE` (host only);
- which corpus tests take the 2-ULP, micro-floor and empty-match paths, by name (the ceilings give upper bounds only).
