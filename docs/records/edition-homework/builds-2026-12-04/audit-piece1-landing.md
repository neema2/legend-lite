# Independent audit: piece 1's landing step (`bd8194dc..origin/claude/piece1-landing-f4703r`, 14 commits)

Read-only. No Bazel run. Two read-only executions: the merge-base's copy and the head's copy of `tools/guards/shrink_only.py`,
run with `--repo /home/user/legend-lite --head origin/claude/piece1-landing-f4703r --base origin/main`. Both copies run
read-only git commands only, and both were run from copies in the scratchpad. The spec is `FOR-THE-USER.md` at `bd8194dc`
(its RULED sections). Paths are repository-relative at the head `740d5c42` unless a revision is named.

## Verdict up front

**push** (to the pull request's branch). Nothing in the diff changes an answer that no ruled row covers. The comparison
ledger, the two sentences, the re-pin and the round-D test fix all check out. Two things need doing:
1. **Before the PR can merge**, the shrink-only list change has to land on `main` first (Q7). Until it does, CI's
   required `gates green` job stays red. Note that a merge with bypass would also turn `main`'s own push run red.
2. **In the next commit (comment and document text only)**, fix the honesty defects in the guard marks (Q1). Five of
   them read as the owner's words where they are the orchestrator's reading. Two marks from this program still say
   pending, although commit f2529f8 says none of this program's are left.

No MUST-FIX.

---

## Q1. The marks (c5ae59b, 724ebc1, f2529f8)

### Quotes checked against `FOR-THE-USER.md`'s RULED sections

| Quote used in the marks | In the ruled sections? | Attached to | Covered? |
|---|---|---|---|
| "F fine" (batch 1, A6) | yes, batch 1 row A6 | commit Y's marks: `Typer.java:404`, `PlanHandles.java`, `NativeFn.java:42`, `edge_tests.bzl:36`, `PlanHandleEditionTest`, `PlanHandleOnLitesDoorTest:26`, `PlanHandleOnLitesTestDoorTest`, `ElementConsumptionTest`, `ElementConsumptionEditionTest`, `BodyRouterParityTest` x2, `DatabaseHalfDe5Test` | yes |
| "Hmm okay" (batch 2, B1/B6/B7) | yes, batch 2 row 1 | `OneSeamLedgerTest` (Judgment), `OpenClassMembersTest` floor 100->80, `TypedSpecChildrenTest` exemption, `SystemErrorShapeGuardrailTest` moved catch, `SystemOneEditionFinishLineTest` C09 fate and `Extension` row, `PlanTypesAreDataTest` `Judged.spellings` | yes. All are named in that row: the node, the lowered floor, the exemptions, the moved catch, the plan-data fields of the door's record |
| "Hmm okay" (B1) on `PlanTypesAreDataTest`'s `Appeal$InListSeed.zone` (line ~296) | quote yes | a field of `Appeal$InListSeed`, not of the door's record (`SqlTextAtTheDoor$Judged`) | **doubtful**. The row says "the four new plan-data fields of the door's record". No record says which four. NOTE |
| "Okay" (batch 2, B2) | yes, batch 2 row 2 | `CoreContractLedgerTest` (1,368 / 253), `SqlTextAtTheDoor` census-member note, `SystemJavaEvalLedgerTest` door 766->797->865 (pin 864) and the NEW file rows, `SystemOneEditionFinishLineTest` `PctPlanRouteAudienceTest`/`DoorEditionsTest` | yes |
| "Okay" (B10) | yes | `SpecBodyCensusTest` 26->28 | yes |
| "Okay" (batch 3, row 4) | yes | `SystemJavaEvalLedgerTest` UpstreamDdlTexts row; S427 | yes |
| "Okay" (B3) **AS TEMPORARY: build 8 deletes PlanStyle.Writers by the user's ruling of the same day, "Only makes sense to do both I think"** | "Okay" and "temporary" yes. The second quote is **not** in FOR-THE-USER.md: it is the owner's, in `PROGRESS.md:812` at `bd8194dc` | `HookLambdasTest:49`, `HookRulingTest:206-213`, `OneSeamLedgerTest:182`, `SystemEditionReadsLedgerTest:59`, `SystemOneEditionFinishLineTest:207`, `OneEditionFinishLineTest:308`, `EditionReadsLedgerTest:170`, `PlanStyle.java:34-36` | yes, all about `PlanStyle.Writers`. NOTE: cite PROGRESS.md |

### The marks that claim more than was said (the orchestrator's decision (ii))

| Mark | What it says | Why it overclaims |
|---|---|---|
| `PlanStyleSurfaceTest.java:61` and `:188`; `core/src/test/java/com/legend/EditionReadsLedgerTest.java:172` | "RULED by the user 2026-12-04, "Okay", AS TEMPORARY (one of PlanStyle's twelve guard rows the user accepted as temporary, B3): the record goes whole in piece 3" | B3 as ruled names `PlanStyle.Writers` only. "Twelve guard rows" and "piece 3" appear in no record at `bd8194dc` or at the head (searched). The other marks say "build 8", not "piece 3". These rows are the record's other members: `settings()`, `writers()`, `withWriters`, `equals`/`hashCode`/`toString`, the constructor. |
| `SystemEditionReadsLedgerTest.java:88-89` | "RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, the door-edition test lists: the "two more rows")" | "two more rows" is quoted but appears in no record. c5ae59b's own message lists these rows among the "six this program's that no ruling names as said". |
| `SystemJavaEvalLedgerTest.java:652` (SqlTextVerdicts 294->315->317) | "RULED by the user ... (B2: the SQL-text door's size ceiling and its files; this file was not named to the user one by one)" | Honest in part. B2 names the door and "four new files". SqlTextVerdicts is neither, yet the mark still opens with "RULED by the user". |

**Judgment on (ii): not honestly recorded in the files.** Only f2529f8's commit message says "the orchestrator's reading".
Every mark in the files opens with "RULED by the user". The instruction for this step was "never widened". **SHOULD-FIX**
(comment-only, no ledger counts these files): reword each as "the orchestrator's reading (2026-12-04) of the user's
"Okay" to batch 2, which did not name this row". Drop "twelve guard rows" and "piece 3", or record them in FOR-THE-USER.md.

### Marks from this program still pending (missed: the wording is wrapped across two lines)
- `compatibility/test-runner/src/test/java/com/legend/PlanTypesAreDataTest.java:292-293`: "(Appeal$Rows.planBindings and
  .sortKeys: the door's record's since 2026-12-04, build 1 ... a new row as a code, PENDING THE / USER'S WORD:
  Appeal.contract was prose residue until then)". `Judged.contract` is one of the door record's new fields, so B1 covers it.
- `core/src/test/java/com/legend/integration/PlanHandleOnLitesDoorTest.java:85-86`: "(commit Y, pending the / user's
  word; ...)". A6 rules it ("F fine").
- Stale word: `SystemJavaEvalLedgerTest.java:670`, "under build 1's pending 865".

f2529f8's message says "The marks left are older than this program", and c5ae59b's title says "every pending mark of
this program replaced". **Both claim more than the diff does.** SHOULD-FIX.

### Numeric pins in the code-and-docs diff (comments stripped, every changed .java/.py/.bzl compared)

| Pin | Before -> after | Ruling |
|---|---|---|
| `OneEqualityLedgerTest.LINES` (and `COMPARISON_CODE` +4 files) | 12,070 -> 13,857 | B8 "Okay" (widen), the orchestrator's reading; the user was told 13,831 |
| `CatalogUpstreamDiffTest.NOT_UPSTREAM_MAX` | 179 -> 181 | B9 "Okay"; C10/C11's "Okay let's do it" |
| `tools/guards/shrink_only.py` WATCHED | -3 pins (`TWO_FORM_CALLERS`; `TWO_FORM_EXCEPTIONS`, `OVERRIDERS`) | a dated note each, as the script requires; their constants were deleted by build 4 |
| `HookRulingTest` HOOK_ENTRIES value text | reason string reworded | B3. A value, not a key; no test reads it |

No other number in a guard file moved; every other change is in comments. The generated pins (ratchets.tsv Body 2018->2016,
Refused 131->133; the lean-SQL baselines; the cast-case census; door parity) are covered in Q5.

### (i) and (iii)
- (i) The S427 ending is recorded honestly in the register (S427: "decided for the user by the orchestrator ... the
  ending first put ... is untrue where commit Y raises the sentence, at TYPE"). `NativeFn.java:46-49` and
  `pure_v1_sql_text.tsv:5` say "decided for the user" without naming the orchestrator: acceptable, but clearer if they do
  (NOTE). The ruling of row 1 said "a place where it is not comes back to the user". That did not happen, on the owner's
  general instruction. Name it in the PR description (NOTE).
- (iii) Recorded honestly at `OneEqualityLedgerTest.java:231-240`, but the reconciliation does not add up. The note says
  13,831 -144 +172, which is 13,859, not 13,857. The missing -2 is SqlTextVerdicts 430 -> 428 (B8 counted it at 430).
  d47b6bb's message repeats the same sum. NOTE: fix the sentence, and give the owner 13,857 in the PR, because this
  ledger's rule is "up only on the user's own word".

## Q2. The widened ledger (d47b6bb)

Recounted with `git show | splitlines` (equal to `Files.readAllLines` sizes):
- **At `2a4d5ed`:** the 20 original files come to 12,070. SqlTextVerdicts 1,609, SqlTextRuns 281, Appeals 341
  (2,231), and the twelve deleted classes 778 (EdgeEngineTestText 160, EngineTextJudgment 18, NotAConstant 23,
  PlannedAppeals 56, EngineTestText 53, EngineTextGates 79, EngineTextPlanning 203, NoEngineTestText 52,
  NumberedExtensions 55, TextAsk 27, TextCollector 39, TextPlanned 13). Total **15,079**, which matches.
- **At `bd8194dc` and at the head:** the original list (with EdgeJudgedPlans 86 and SqlTextReads 144) comes to 12,112.
  SqlTextAtTheDoor 1,154, SqlTextVerdicts 428, SqlTextRuns 91, Appeals 72 (1,745). Total **13,857**, which matches.
  724ebc1 put the door's note back on one line, keeping the door at 1,154.
- **No double count:** SqlTextReads is listed once. The "13,831" put to the owner had counted it twice.
- **Shrink-only:** in aggregate only, through the exact `assertEquals(LINES, ...)`. A file can grow if another shrinks.
  `SystemJavaEvalLedgerTest` also pins evaluation-line ceilings on the door (864), SqlTextVerdicts (312), SqlTextReads
  (116) and SqlTextRuns (62), but not on Appeals. NOTE.
- **Left out but compares rows:** `compat/SqlTextReferee.java` (236), `compat/SqlReplayReferee.java` (172),
  `compat/Appeal.java` (68), `AppealJson.java` (125), `AppealRun.java` (36), and the spec harness's
  `RefereeVerify.java` (1,417, test code). None grew since `2a4d5ed`; Appeal and AppealJson shrank by 235 lines, which
  the ledger does not credit. This matches the set put to the owner (3,009 -> 1,719). NOTE: worth naming the boundary.

## Q3. The two sentences (f6ec9fd, 0af33a58)

- `NativeFn.NOT_A_USERS_TO_CALL` (`NativeFn.java:50-55`) now ends "...(\"Function does not exist\"), and lite refuses
  this call".
- `NativeFn.PLAN_NOT_A_VALUE` (`:66-69`) reads "an execution plan is not a value lite computes: lite never reads,
  compares or navigates one; in legend-engine's and legend-pure's code it runs meta::pure::executionPlan::execute of a
  plan meta::pure::executionPlan::executionPlan builds, with no parameter values, as that plan's query". This is
  **identical** to batch 3 row 2.

Raise sites of NOT_A_USERS_TO_CALL:
- `compiler/spec/edition/PlanHandles.java:32`: ModelException at TYPE, lite's edition.
- `planner/StepAfterInlining.java:48` (`refusal()`), reached through `refusalOf` from `checked` (`BodyPlanner:221`,
  `ProductStatements:168`, test-runner `BodyDriver:281`), `BodyPlanner:320` and `FramePlanner:144`.
- test-runner `NoUpstreamPlans.java:31,37`.
- `Seeds.java:154`.

"and lite refuses this call" is true at each of them.

Raise sites of PLAN_NOT_A_VALUE: `StepAfterInlining.refusalOf:57` and `resolver/StoreResolver.java:661`. The sentence
is true at both.

NOTE, older than this step: the first clause, "legend-engine refuses a query or a model that calls one when it compiles
it", is literally true of legend-engine's compile route. It reads oddly where the corpus door raises it on
legend-engine's OWN tests, which legend-engine runs (53 door-refused bodies; three of S467's eight). B13 fixed the same
problem for plans; row 1's "checked true at every place" covered only the ending.

Pinned by:
- PLAN_NOT_A_VALUE, whole text: `PlanHandleAtACompatibilityDoorTest:67-70` (`assertEquals`, updated to the new text).
- NOT_A_USERS_TO_CALL, whole text: `pure_v1_sql_text.tsv:7` (re-recorded; the message ends as written).
- By the constant: `PlanHandleOnLitesDoorTest:82`, `PlanHandleOnLitesTestDoorTest:84`, `UpstreamDdlTextsTest:137`.
- By the opening words: `BodyRouterParityTest:2069,2092,2105`, `DatabaseHalfDe5Test:128,165`, `ProductStatementsTest`,
  `ProductStatementsEdgeTest`, `PlanHandleEditionTest`, `PureMeaningEngineTest`, `EdgeSpellingHookTest`,
  `ElementConsumptionTest`, and the accepted rosters' witness.

None of these assertions changed in this diff, so **no test was weakened**. The accepted roster's witness changed from
"2014-11-30" to "are not a user's to call", a new reason, not a narrowed one.

## Q4. AGENTS.md and the register (c5ddffe)

### AGENTS.md: every changed sentence
1. Reference-checkout tenet: the guard pointer now names `MinimalCorpus.refusePlatformNamespace`, held by
   `LibraryPlatformNamespaceGuardTest` (both exist under `spec/src/test/java/com/legend/rcorpus/`). D6. True.
2. One-seam table: the fifth row is replaced by a parenthetical on its deletion. Batch 3 row 5 / C5.
3. Hook definition: `StepAfterInlining.REFUSING` is marked deleted. A fact.
4. Amendment 1 is marked SUPERSEDED.
5. "every hook type belongs to exactly ONE of the places (five ... four since ...)".
6. The three-folders paragraph gains C1's line, plus C4: the 2026-09-21 ruling is superseded by "Even if the texts are
   equal, ...". The quote is the owner's (it appears in `SqlTextAtTheDoor.java:1056`, `build-1.md:334` and
   `CLEAN-SHEET:204` at `bd8194dc`).

No rule changed beyond what the rulings say.

NOTE: "a byte-equal text is the verdict, no replay" is a paraphrase shown in quotes. The original is
`BLOCK_COMPILER_HOMEWORK_2026_09_21.md:189`.

**SHOULD-FIX:** C1 names "the goals of record's line", and `docs/GOALS_OF_RECORD_2026_11_07.md:221` still says "the
appeal plans and runs its own statements at the edge after the body's run". AGENTS.md was brought in line; the goals of
record were not.

### The register
**S467-S470** are each true at the head:
- S467's split was verified against the door-parity findings. Five fail by the plan's sentence (`testSQLCommentsInPlan`,
  `testDatabaseConnectionSQLPopulation` and `...Legacy`, `testPersonToFirmUsingFromProject`,
  `testPersonToFirmUsingProject`). Three fail by S427's (`testToSqlGenerationMonth`,
  `testToSqlGenerationFirstDayOfWeek`, `twoDBRenameColumns`).
- S470's six tests and its sentence are in `door-parity-duckdb.tsv.findings.txt:505-511`, all in the fail roster
  before and after.
- S469's message comes from `AnsiSqlRenderer.java:1115-1116`.

Each row quotes the ruling that covers it (batch 3 row 6).

Problems:
- **S427** (`SEMANTICS_REGISTER.md:287`) now reads "RULED by the user ... row 4 ...; a narrowing at legend-engine's own
  door that no row rules". The last clause is left over from the PENDING text and contradicts the ruling now in front
  of it. SHOULD-FIX.
- **S468:** legend-engine's line order is "not read" and was not ASKED of the engine runner, which the
  upstream-fidelity tenet expects. The row is honest that it is unknown. NOTE.
- **S362's** lite cell was re-pointed (`database.PlanStyle#objectReferenceConnection`, `PlanStyle.PRODUCT`,
  `PureText.EDGE_CONNECTION`, all of which exist). This is a factual fix that no row of batch 3 names. NOTE.
- **DIFFERENCES gap (`DIFFERENCES_FROM_LEGEND_ENGINE.md:662-664`):** "A legend-engine test that reads legend-engine's
  plan or SQL text ... is not offered" is broader than S467. In the corpus, most SQL-text asserts are offered and judged
  by rows. NOTE.
- Entry 38 sits before the "Gaps" section while 33-37 sit after "What is the same". Cosmetic.

**No register row for H2's null order:** confirmed. No `+` line in the register or DIFFERENCES diff mentions null.
`H2OrderedListAggregateTest` exists.

## Q5. The re-pin

### (a) Rosters (both lanes, every name)
- **fail-roster OUT, both lanes (A1's ten):** `simpleExpressionWithMultipleVariables`, `simpleExpressionWithVariable`,
  `testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes`,
  `testFilterEqualsWithOptionalParameterDateTimeWithTimeZone`, `testFilterWithOpenVariable`,
  `testMapWithOpenVariable`, `twoExpressionWithConstant`, `twoRoutedExpressions`,
  `testSortByLambda_QueryWithParameters_Plan`, `tdsExtend::testFunctionOnVariable`.
- **fail-roster OUT, DuckDB only (recorded 2026-12-02, A1's twelve):** `testSubAggregationMultiLevelJoinString`,
  `base64::testBase64H2`.
- **fail-roster IN, both lanes (S467):** `testPersonToFirmUsingFromProject`, `testPersonToFirmUsingProject`,
  `testSQLCommentsInPlan`, `testDatabaseConnectionSQLPopulation`, `...Legacy`, `twoDBRenameColumns`,
  `testToSqlGenerationMonth`.
- **fail-roster IN, DuckDB only (A7):** `testAdjustDateTranslationInMappingAndQuery`,
  `testQualifierFunctionConsistencyWithDataTypeProperty`.
- **skipped-roster OUT, both lanes (A10):** `twoDBRenameColumns`, `testPersonToFirmUsingProject`.
- **accepted-roster, both lanes (A8):** `testToSqlGenerationFirstDayOfWeek` re-worded.
- **unordered-register IN:**
  - DuckDB (12): `testCrossDb...`, `testMapWithOpenVariable`, `withPlatform`, `testIsDistinctSQLGeneration`,
    `...JoinStringsSimpleConcat`, `...Reverse`, `...WithLength`, `...WithRepeatString`,
    `testSubAggregationMultiLevelJoinString`, `testBase64H2`, `trim::testTriminNotSybaseASE`, `testFunctionOnVariable`.
  - H2 (8): the same minus `withPlatform`, `Reverse`, `MultiLevelJoinString` and `Base64H2`.
- **unordered-register OUT:** `FirstDayOfWeek` and `Month` on both lanes, plus `AdjustDate...` on DuckDB.

All are on ruled rows, and all match GATES.md. **No name matches nothing.**

The unordered register is a census (a chain with no sort compares as a multiset), not a loosening.

NOTE: GATES.md:178-180 lists `testToSqlGenerationFirstDayOfWeek` among the eight that go IN the fail roster. Only seven
do; it is in the accepted roster (as the next bullet says).

### (b) Edge goldens
Every changed line was classified by key (test, index, assert):
- **DuckDB:** 55 FAIL->FAIL, 44 new FAIL rows, 27 new PASS, 24 gone PASS, 18 gone FAIL, 1 PASS->FAIL.
- **H2:** 53 / 44 / 15 / 20 / 18 / 0.

What each kind is:
- **The one PASS->FAIL** is `testQualifierFunctionConsistencyWithDataTypeProperty #3`, on DuckDB only (A7).
- **New PASS rows:** A1's tests, plus #0 of the SQL-text asserts that were refused whole before. Those asserts now get
  per-assert rows, failing at the DB2/Composite assert "no reference database replays this dialect" (A2). Each test was
  in the fail roster before and after.
- **Gone PASS/FAIL rows:** S467's tests; A9's datetime x3; A7's AdjustDate; and failing bodies now refused by name
  because they print our plan text. Those are the alloy test-data generation tests, `legacyNullUnsafeEquals` x2,
  `testPreeavalOnSort`, `testSubstringIndexingCorrectedByFeatureFlag`, `testParseDate`, and others, all failing before
  and after (build 3, B13).
- **FAIL->FAIL rows:** failure wording only. "sql-text, rows underivable — X: expected ..." becomes "X" raised as
  itself, and "whatever the text said" is dropped (A2).

About 60 lines were read in detail; **no new failure or verdict change off a ruled row**. The H2 lane is the DuckDB
lane minus DuckDB's own tests. No test moved here is in `rcorpus/overlay_macos.tsv`.

### (c) Lean SQL and the census
- **Core:** only family `let` moved, on every database: DuckDB +47 characters, ClickHouse +1,464, subselects up on
  five databases; H2 one statement refused (44 -> 45). That is A12 / C10/C11.
- **Cast census:** carrier +1/+2 and print -2/-4 per database, plus a `database_text 0 0` row per database (explained in
  213f37b's message).
- **Corpus families that grew:**
  - `advanced::resultSourcing` (16 -> 23 statements, both lanes): the measure's fix.
  - `objectReferenceIn` (+5 characters): S465.
  - Refused counts: `modelJoins::test` 0->2 (S467); `datetime` 3->6 (A9/S470, which e666eec does not name);
    `execution` 2->3 (S467); `testDataGeneration::alloy` 8->13, `m2m2r` 2->3 and `legacyNullUnsafeEquals` 2->4
    (build 3's plan-text refusals); DuckDB `mapping::sqlFunction` 0->1 (A7).
  - **`query::function` +1 statement** is listed under "ruled rows" with no row named. It is probably
    `testJoinStringFunction`'s carried side (build 1 / A2). NOTE.
  - Totals shrink on both lanes (refused 194->167 DuckDB, 335->307 H2).

### (d) Door parity
The headers read: DuckDB IDENTICAL 591->2,241, UNEXPLAINED 1,096->189, DOOR_REFUSES 212->183, PRODUCT_REFUSES 714->0;
H2 597->2,252, 997->54, 335->307, 684->0. That fits 6c156f02's fix. No held body changed verdict.

However, 22 bodies on DuckDB and 15 on H2 are newly held as UNEXPLAINED, and **the "beyond the style" rows (no part
accounts for them) grew 36 -> 54 on each lane**. The 18 new ones on each lane:
- the ten chained-unions tests, which use `trim`;
- `testTriminNotSybaseASE`;
- `testToSQLStringParseIntegerinH2` (CAST AS BIGINT);
- `testModelConnection{Agg,DeepFunction,MultipleAgg}` (substr/strpos);
- `testQualifierWithForkAndOrWithInlineWithOffset{,Explosion}`;
- `testRewriteSwitchToSalesTableWithQualifiedProperty` (a cast to text).

These were not held at base; the old measure refused or skipped them. They look like legend-engine's edition meanings
(the print rule's item 6: trim and plain casts, L4). e666eec explains them with one blanket sentence; GATES.md does not
list them, so per-body evidence is missing. SHOULD-FIX (a list in GATES.md).

### (e) GATES.md
GATES.md covers the rosters, the registers and the edge goldens, and matches what moved (98/127 and 91/112 verified).
The lean-SQL, census, ratchets and door-parity re-pins are explained only in commit messages and file headers. Add the
FirstDayOfWeek correction from (a).

## Q6. 740d5c42

The change is test setup only. `PlanHandleAtACompatibilityDoorTest` opened `LaneFloor.backend().open()`, which on H2 is
a session with the product's settings. It now opens `open(PureText.EDGE_CONNECTION)`. The settings read-back
(`JdbcStatements.java:232-243`, `verifySettings:255`) is the designed guard of invariant 3(c): it refuses to run a plan
under other semantics. The test is the only `EdgeProgram.run` user that opens on the lane's backend; the others open
`TestBackends.platform()`. **No product defect is hidden.**

## Q7. The shrink-only red

**The explanation is right.**
- CI's job (`.github/workflows/gate.yml:126-156`) and the Bazel target (`tools/guards/shrink_only_check.py`) both run
  `shrink_only.py` as it is at merge-base(head, origin/main). That is `f9d7c7c5` in the local refs.
- That copy reads its OWN WATCHED list (`own_lists`), so the head's edit to the list cannot help.
- Run read-only, the merge-base's copy reports **exactly three failures**: `HookLambdasTest`'s `TWO_FORM_CALLERS` and
  `PlanStyleSurfaceTest`'s `OVERRIDERS` and `TWO_FORM_EXCEPTIONS` "not found at the head". Exit 1, 49 pins in 23 files.
- **No other watched pin went up without a dated note** across all 398 commits since the merge-base.
- The head's copy passes against the same merge-base (exit 0, 46 pins in 22 files).

`gates green` needs `shrink-only` (gate.yml:162-165), so the PR's required check will be red.

**What has to happen:** a separate small change on `main` FIRST. It carries only `shrink_only.py`'s WATCHED edit: drop
the three pins, with a dated note naming each, which is 1d38bf7b's hunk. Word the notes as "to be deleted with
PR #148", because the pins still exist on `main` and 92e780c is not there. `main`'s copy then judges that change and
accepts it: a drop with a dated note, and its own-files note. After it lands, the PR branch must **merge `main` (or
rebase)** so its merge-base includes the change. CI computes merge-base(PR head, origin/main).

Merging the PR with bypass instead would make `main`'s push run fail the same check (BASE = the tip before the push).

Pushing to `main` needs the owner's word.

## Q8. CI lanes the round did not cover

The round as described did not run:
- `pct_channel_b`;
- `edge_net` (`//pct:edge_net`: `update_edge_contract_tests`, `//core:update_edge_pure_v1_tests`,
  `//compatibility/test-runner:update_edge_cases_tests`);
- `parser_equivalence`;
- `stress` (`stress_suites`, `_h2`), unless it was part of "compatibility tests";
- `warehouse` (native, Python, `postgres_live`);
- the product `bazel build`;
- every lane on macOS, Windows and linux-arm.

What this diff could turn red there:
- **Certain:** the shrink-only job (Q7).
- **Low:** the sentence and plan text appear in no golden outside the files re-pinned here (searched every non-doc
  file). `update_edge_pure_v1` diffs only `pure_v1_answers.tsv` and `pure_v1_plan_text.tsv`. Line endings are pinned
  (`.gitattributes`: `* text=auto eol=lf`). No test moved here is in the corpus's macOS overlay. The float-bearing
  golden lines only lost a prefix.
- **Low-moderate:** A1's newly passing tests and the new edge-golden lines were measured on Linux only. The corpus
  lanes on macOS and Windows are their first cross-platform run, `testFilterEqualsWithOptionalParameterDateTimeWithTimeZone`
  above all (it depends on the time zone).

## Q9. Other findings
- **51ee681** (re-pin 1) also deletes `pct/.../door-parity-pct-duckdb.tsv.findings.txt`, which its message does not
  mention. ae8943b's message discloses the slip. NOTE.
- **c5ae59b's title and f2529f8's last line** overclaim (Q1). SHOULD-FIX, with the marks.
- **The orchestrator's decisions are recorded only in commit messages, the register and the ledger comment.**
  FOR-THE-USER.md and PROGRESS.md were not updated with (i) to (iii), or with the five marks it took for covered. NOTE:
  add them there or in the PR description, so the owner sees them in one place.
- **The guard marks quote "Only makes sense to do both I think"** without pointing to its source (PROGRESS.md:812).
  NOTE.

## Grades
- **MUST-FIX:** none.
- **SHOULD-FIX (next commit):**
  1. The five over-attributed marks (Q1).
  2. The two missed pending marks of this program and the stale "pending 865".
  3. S427's contradictory leftover clause.
  4. `GOALS_OF_RECORD_2026_11_07.md:221` (C1).
  5. A GATES.md list of the 18 new "beyond the style" door-parity bodies per lane, and the FirstDayOfWeek line.
- **PROCESS, before merge:** land the shrink-only list change on `main` first (needs the owner's word), then merge
  `main` into the branch.
- **NOTE:** the -2 in the 13,857 reconciliation; S468 not asked of the engine runner; the S362 pointer fix not named in
  a ruling; the DIFFERENCES gap wording; the ledger's uncounted referee files; the cross-platform first run of A1's
  passes; the first clause of S427's sentence at the corpus door.
