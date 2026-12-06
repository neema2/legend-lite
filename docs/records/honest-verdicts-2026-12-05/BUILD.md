# The honest-verdicts build (2026-12-05)

Branch `claude/honest-verdicts-build-f4703r`, from `main` (837c14a5). The brief is the orchestrator's, written on the
spike `claude/honest-verdicts-spike-f4703r` (09a9e355), its audit and the user's rulings (`audit-SPIKE.md` and
`RULINGS.md` on `claude/c07-wip-z7trsb`). No spike switch is copied: each honest form is the only behaviour.

## The numbers

**Corpus**, each lane's whole run (2613 tests):

| Lane | | pass | unwitnessed | fail | accepted | skipped |
|---|---|---|---|---|---|---|
| DuckDB | main | 2282 | (counted as pass) | 276 | 50 | 5 |
| DuckDB | this branch | 2207 | 75 | 276 | 50 | 5 |
| H2 | main | 2153 | (counted as pass) | 411 | 44 | 5 |
| H2 | this branch | 2078 | 75 | 411 | 44 | 5 |

**Verdicts moved: none.** The two fail rosters are main's, line for line. The 75 tests a lane that leave the pass
column are part 4's new count, not failures.

**PCT:** channel A (`//pct:pct_duckdb`) green, the five suites, as on main; channel B (`//pct:pct_channel_b`) green, every suite, and its census as on main (essential 341 PASS / 4 ERROR, grammar 137; DuckDB lite essential 332, grammar 130, relation 439). The 8 identity pins are
checked by value now, and 8 of 8 hold.

**Lean SQL** (`//spec:lean_sql_corpus_duckdb`): green, no SQL size pin moved.

**Pins moved:**
- UP, on the user's ruling: `CatalogUpstreamDiffTest.NOT_UPSTREAM_MAX` 181 -> 182, the one new overload
  ("Yes on the new function"), with its justification beside it.
- Measured ratchets that move with the code they count, each in its commit: `ratchets.tsv`
  `implementation.kinds.Form` 228 -> 229 (that overload) and parser-equivalence's `own_corpus.matched` 3416 -> 3417
  (one more matched Pure snippet: part 2's new core test).
- Nothing else moved. `CoreContractLedgerTest` stays at 1368, `SystemJavaEvalLedgerTest` stays at 864 for
  `SqlTextAtTheDoor`, and `OneEqualityLedgerTest` stays at 13857.

**Net lines:** +814 / -127 over 27 files before this record (Java +557 / -29 over 17 files, most of it tests; rosters, register and ratchets +255 / -97). Most of the roster growth is part 3's whole messages.

**Guards red:** none (`//core:guardrails`, `//test-runner:guardrails`, `//compatibility/test-runner:guardrails`).

**Commits**, one per part, in order:

| Commit | Part |
|---|---|
| 2ff6fbc3 | 5: the sorted chain's fallback is strict |
| b85e74d1 | 1, first form (an added check, its door data); replaced by d1296e89 |
| b0684600 | 3 (T4): accepted failures pinned on our side |
| 166b118b | 4 (T3): "unwitnessed" is its own count |
| 26c614c3 | 3, fix: `ReturnedInstances`' slot is written (the dangling-state guard) |
| d1296e89 | 1, rework (T1): a replacement in the referee's own spelling of our cells |
| fa558586 | 2a: castAsDeclared's String target, its own overload |
| 725e7a2c | 2b (M1): a String property over a column of another kind, per edition |
| 9579db6a | a product fix: a graph fetch's plan declares the chain's own class (its class half taken out, 2026-12-06; its multiplicity kept) |
| 157b07ee | the seven register rows (S471-S477), the accepted rows pointing at them, this record |

## Part 1: the referee compares types honestly (T1)

**Built (commit d1296e89, replacing b85e74d1).** The referee spells each cell of OUR rows by its value only where the
cell holds the kind our plan declares for its column (`RefereeVerify.ours`, used in place of `norm` in the one rows
compare). A cell of another kind is spelled as the mismatch it is, which no golden cell spells, so the same compare
diverges. There is no second comparison, no door data and no change to the SPI. The door, `Appeal`, the codec and the
replay referee are main's again.
- An Integer is told apart from a Decimal and from a Float. Number, the abstract Date and Any take the kind their column
  holds, one kind a column. A type the spelling does not know fails by name.
- legend-engine's meaning, at its door alone: a String column's cell is what the database delivers. So a String column
  takes the kind the golden's own column delivers (an integer, where a String property is mapped to an INT column).
- The 2-ULP float tolerance is untouched.
- `RefereeVerifyNormTest` bites on each of these: an Integer under Float, a Decimal under Integer, a second kind in a
  Number column, an integer String where the golden delivers text, and an unknown type.

**(i) tabular alone, against (ii) tabular plus the object graph**, measured as the orchestrator asked:

| | CoreContract (pin 1368) | JavaEval `SqlTextAtTheDoor` (pin 864) | OneEquality (pin 13857) | movers |
|---|---|---|---|---|
| (ii) tabular + graph, the first form (b85e74d1) | 1374 | 944 | 13955 | 3 |
| (i) tabular alone, the rework (d1296e89) | 1368 | 864 | at or under | 0 |

(i) holds every pin, so (i) is kept. The graph half was **measured once and found 0 movers (round 2), and is not kept as
a check.** Keeping it would cost three pins: the door reading each class's property types from the model (+80 stripped
lines at the door, six new reaches into the core) and +98 lines of comparison code.

The 3 movers of (ii) were real. In `map::testFilter`, `testFilterPostMapWithObject` and
`testFilterThenMapAndReturnObject` (`Firm.all()->map(f | $f.employees->filter(...))`), our graph side was declared
`Firm` and held `Person` objects. The cause was in the core, not the harness: see the product fix below.

## Part 2: a String property mapped to a column of another kind (M1)

**Built (commits fa558586 and 725e7a2c), option (A), the orchestrator's ruling.**
- **The overload.** castAsDeclared's String target is its own one-argument overload,
  `meta::legend::lite::castAsDeclared(value:Any[0..1]):String[0..1]`. The user's word: "Yes on the new function". One
  catalog count, pinned with that ruling. **A deviation, flagged:** the ruling was worded with a two-argument form
  `(value, type:String[1])`. The one-argument form cannot be ambiguous with the generic overload, and it is the same one
  function and one count.
- The normalizer writes it for a plain column, and now for a join path's terminal column too
  (`DeclaredCoercions.declaredAssertion`). A Boolean target keeps the generic form.
- The type-checker types it as its own call and passes it through the edition rows (`Typer.doorsOwn`). There is no new
  Fact and no flag.
  - In lite's and legend-pure's editions it is the REAL cast to the declared String: the property holds the text.
  - In legend-engine's edition, the row (`EngineEditionRows`) maps it to the generic castAsDeclared, which is the WIRE
    cast: typed String, cast where the value is consumed, the raw cell at a projection's root.
- **The brief is corrected:** `CastPolicy.cellRootUnwrapWire` STAYS. It is how legend-engine's meaning answers at a
  projection's root, and it decides by the typed node (a wire cast), never by the edition. After the type-checker, only
  legend-engine's code holds a String wire cast. Deleting it, with an identity row in its place, moved
  `validateComplexValidation3` (both lanes) and `validateComplexValidation8` (DuckDB: `starts_with(INTEGER, ...)`),
  measured.
- `ArchitectureTest`'s `nothingDecidesByWhatAnEditionSwapped` stays green: the type-checker reads the swap where it makes
  it, and nothing after it does.
- **validate in lite's edition**, checked: the new core test reads `"11"` for `P.number : String` over INT, lite's JSON
  prints `"11"` (never a bare `11`), and a String function over it (`startsWith('12')`) reads the text
  (`RelationalMappingIntegrationTest.testStringPropertyOverIntegerColumn`).
- Measured: no corpus verdict moves on either lane.

## Part 3: accepted failures pinned on our side (T4)

Commits b0684600 and 26c614c3.
- **Corpus.**
  - Each accepted roster row's witness is now the failure's whole message, both sides, matched by equality.
  - What changes from run to run is normalized away (`MinimalCorpusTest.pinnedMessage`): an interpreter's object ids
    `@_...`, an execution id, and white space.
  - Until now the witness was a fragment the message had to contain, and 36 of DuckDB's 50 fragments were the golden's
    half alone, so any other wrong answer of ours would have been accepted.
  - 50 DuckDB rows and 44 H2 rows were re-pinned from the run and matched again on a second run. No verdict moves.
- **The h2-literal-coercion description is corrected.** The bucket is renamed
  `engine-golden-defect:expects-a-sibling-tests-seed`: the pinned H2 2.1.214 does not coerce (1 row on every probe, round
  3's case sheet), and the golden's two rows fit the sibling dates test's seed (`.123456789`).
- **The seven register rows** (the user: "Yes on the 7"): S471 to S477 in `docs/SEMANTICS_REGISTER.md`, PROVISIONAL, one
  for each test of round 3's case sheet. Each says what lite answers (Pure's answer), what legend-engine answers and why,
  and that nothing in lite imitates it. Every accepted row of those tests names its register row in its bucket.
- **PCT channel A, the 8 identity tests** (find x2, head, first, filter, map x3).
  - Each is still an expected failure under legend-pure's runner, because identity cannot cross the wire (S436).
  - Each is now also held to the instances lite returned, by class and properties, as its own source writes the instance
    it expects (`IdentityPins`).
  - The instances are recorded where the bridge builds them (`ReturnedInstances`: per thread, insertion order, nothing
    sorted, so `PctDisciplineTest` stays green; the slot is set, not mutated, so `SystemDanglingStateGuardTest` stays
    green).
  - A wrong instance fails the pin. 8 of 8 hold.
  - Note for the audit: the pin check is a Java equality of two by-value spellings in the PCT module. It is of the same
    kind as an expected failure's message match, not a judge's comparison.

## Part 4: "unwitnessed" is its own count (T3)

Commit 166b118b.
- A corpus test whose every judging assert is a rows leg the referee matched empty against empty, with no other verdict,
  is `UNWITNESSED`.
  - That is the harness's own status (`MinimalCorpus.Status`), never the test runner's `PureTestRunner.Status`.
  - Each lane lists them in a measured roster (`rcorpus/<lane>-unwitnessed-roster.txt`, generated by the pass and
    diff-tested like the fail roster), and the summary line counts them.
- 75 per lane. No fail moves.
- The differential strength count drops by the same 75 (DuckDB 1460 -> 1385, H2 1440 -> 1365). It stays above its
  floors (990 and 944), so no pin moves.

**The referee data (the 22 seeds): PARKED, on the orchestrator's ruling.** Nothing of it is committed: not `SeedRows`,
not the door's argument, not the seed file.
- **What was tried.** The rows go in as data through the corpus door: `HarnessDoor.audience(..., SeedRows)` hands the
  admit the rows, never a test's name, and the door writes each row as an ordinary `executeInDb` in the body. So the rows
  run on the product's road and land in the raw ledger the referee replays. `FixtureWriteCensusTest`,
  `DataMechanismCensusTest` and `JdbcSurfaceCensusTest` do not grow.
- **What held.** The rows plan and run, written after the admit (written before it, the planner refuses "a query whose
  body was rewritten is not typed again"). With a DELETE-then-INSERT at the body's head, the 2 product defects show as
  expected on both lanes (`aggregationAware...testRewriteWithMilestonedDescriptionPropertyAccess` and
  `businessdate...MappedToView`).
- **The leak.** The cleanup cannot follow the body: no body class admits a write after the last assert (`ASSERT_PROGRAM`
  and `FRAME_PROGRAM`: "the last statement an assert or a statement that sends nothing"). Seeded at the head alone, the
  rows stay for the later tests of the package: `query::sort::testSortSimple`, which is not seeded, fails, and so do 2
  seeded aggregationAware tests.
- **What it would take.** A body class that admits a trailing effect: a write after the last assert, planned as an
  effect step of the test plan and run after the verdict steps whatever they answer (a cleanup the runner sends even on
  a failed assert, or the next test inherits the rows). That is a test-runner change (`testplan.BodyClass`, the test
  plan's step order, and `testexec.TestRunner` sending the cleanup in a `finally`-like step). Or a ruling that seeds go
  in each package's setup instead.
- Until then the 22 stay among the unwitnessed.

## Part 5: the sorted chain's fallback is strict

Commit 2ff6fbc3.
- An ordered chain whose sort keys our rows do not carry is compared in sequence.
- A difference is now a divergence named as such (`RefereeVerify.unmappableOrder`), never the multiset compare it rode.
  The ord register's tag still counts it.
- Measured: the fallback is reached 0 times on each lane (8 and 7 chains agree in sequence). No verdict moves.

## A product fix: a graph fetch's plan declares the chain's own class (TAKEN OUT, 2026-12-06)

Commit 9579db6a, approved by the orchestrator as its own commit. **Its class half was taken out of step 1 on
2026-12-06** (the orchestrator's option (d), after PR #151's core lane went red): with the chain's own class, a
metamodel query's side (a `SetImplementation`, a `Table`) reached the database judge as a keyless class with no
identity and was declined (`AssertBarTest.aMetamodelPairOfSeveralSetsIsOneOutcome`,
`MetamodelMappingStoreAssertsTest`'s `witnessMainTableForB1` and `instanceFailureMessageRenders`; bisected to this
commit). On main the side took the extent's class, `Mapping`, a tracked classifier, and the judge compared its
documents' text as an element's name: the right verdicts by accident. The graph node's class is the extent's again, as on
main; the wrong class is pre-existing, so leaving it is no regression. KEPT: its multiplicity is the chain's
(`first()` `[0..1]`, `toOne()` `[1]`; `GraphAnswerTypeTest.aChainThatEndsInOneObjectDeclaresItsMultiplicity`, and the
JSON pinned as main writes it, `RelationalMappingIntegrationTest.GraphFetchOfOneObject`), which the metamodel sides do
not depend on. The class half lands with the metamodel documents' identity (the follow-up below). The record of the
fix as it was:
- **The defect.** `StoreResolver`'s graph terminal typed the serialized node with the extent's type (`g.info()`, the
  `getAll`'s class). A chain that maps to another class, such as `Firm.all()->map(f | $f.employees->filter(...))`,
  serializes Persons, and its plan said Firm.
- **The fix.** The node takes the type the type-checker gave the chain under the graph fetch (an explicit serialize's
  source, or the root itself for an implicit one: `StoreResolver.serializedChain`). It is not a type built from the
  class source.
- **The test.** `planner.GraphAnswerTypeTest` plans `Firm.all()->map(f|$f.employees->filter(...))->graphFetch(...)
  ->serialize(...)` and reads `s::Person` from the plan's objects column, plus a control (a filter, no change of class)
  that stays `s::Firm`. With the old line, the first test fails (`expected s::Person but was s::Firm`) and the control
  passes.
- **Who reads that type, and what each sees now** (only chains that change class see anything new):
  - The plan's objects column (`PlanMaker.typed`, the GRAPH arm): its type path, multiplicity, precision and decimal
    digits. Now the chain's class and multiplicity.
  - The plan JSON (`PlanJson`, written from that column) and the server's host route (`HostAnswers`: `resultColumns`,
    beside the builder `{"_type": "json"}`). The column's type there now names the chain's class.
  - The test planner's side wrap (`testplan.SideWrap.wrap`: `ResultShape.valueInfo(root.info())` of the resolved
    root) and what it feeds:
    - the side shape's type name (`JudgePlans`), which is the SQL-text referee's declared type for a graph side. This
      is where the build found it.
    - the database judge's canon wrap of a graph side (`CanonWrapSql.wrapWithCanon`): the equality keys and the
      classifier it resolves for that type, now the chain's class (a Person's keys, where they were a Firm's).
  - `GraphEmission.withChecked` and `withTypeKey` carry it unchanged onto the checked and typed nodes.
  - Not read by the lowering (`Lowerer.serializeGraph` reads the tree, never the node's type), and not by the edge's
    JSON envelope of a graph answer, which writes the objects as the database built them.
- **Measured:** `//core:core_tests`, `//core:edge_tests`, `//compatibility/test-runner:tests` and `:tests_as_legend_engine`, `//test-runner:runner_tests_integration`, both corpus lanes (rosters main's, line for line; the unordered registers unchanged) and `//pct:pct_duckdb` green. No recorded answer or golden moved, the edge's JSON included. One guard caught the first draft: `CodeShapeGuardrailTest` (a method at most 250 lines) read `resolveObject` at 252 with the explanation inline; the explanation moved to the helper's javadoc (248), the limit unmoved.

## The pre-landing audit's fixes (2026-12-05)

The orchestrator's xhigh audit of 4a6ac4e0 (`audit-BUILD.md` on `claude/c07-wip-z7trsb`, e2fe509e): land after fixes, 0
paths looser than main. M1 (the one-argument `castAsDeclared`) is with the user, and its signature is unchanged. The
fixes, by the audit's numbering:

1. **S1 / 7a, a String property over a Boolean or a binary column** (a product risk). In lite's and legend-pure's
   editions the String target's cast now goes through `CastChecker.declaredText`, beside the cast rule:
   - a column whose kind converts to text by a cast (a number, a date, a text) takes that cast;
   - where a cast of it to a String can never succeed (`Type.castNeverSucceeds`), the edition's rule for such a cast
     first (`EditionRules.castIsItsOwnFunction`, as `CastChecker.check` reads it), then a Boolean's text by the
     product's own spelling of it (`toString`), and any other kind (binary) refused by name in the type-checker;
   - legend-engine's wire cast is unchanged;
   - core tests in lite's edition: a String over a BIT column reads `"true"`/`"false"` and a String function over it
     reads the text; a String over a VARBINARY column is refused by name
     (`RelationalMappingIntegrationTest.testStringPropertyOverBitColumn`, `...OverBinaryColumnIsRefused`).
2. **S2, the paged path.** `pageMembership`'s population is spelled by `ours`, in the same column kinds as the page
   (one `held` array), so T1 holds there.
3. **S3.** The dated comment lines for `own_corpus.matched` 3416 -> 3417 and, measured again, 3417 -> 3426 (the new
   tests' models and the S472 model; the standing "parser bumps are always okay").
4. **S4 and 1e, whole pins.**
   - `RefereeVerify.head` keeps its readable 5 rows and, when there are more, adds their count and a SHA-256 of every
     row, sorted (`RefereeVerifyNormTest.aTruncatedListIsDigestedWhole`). testHashFunctions and
     testToSQLStringForTDSStringJoin now pin all 7 differing rows on both lanes.
   - `pinnedMessage` normalizes only line breaks (with the frame's indentation around them, written `<NL>`) beside the
     ids; white space inside a line is kept (`AcceptedWitnessTest`). 24 rows a lane re-pinned from a run.
5. **S5, the 19 S193 rows a lane.** A witness ending `actual: <lite's SQL text>` pins upstream's side and the kind of
   the difference: everything before it equal, and our actual a query of lite's (`WITH` or `SELECT`)
   (`MinimalCorpusTest.witnessed`, `AcceptedWitnessTest`). No SQL text of ours is pinned.
6. **1g, whole messages in all three places**, as the orchestrator ruled: one generic mechanism, whole normalized
   message equality after upstream's `contains` accepts, no fallback, and the lanes not yet pinned on ONE shrink-only
   named list.
   - **The list:** `pct/.../NotPinnedYet.LANES`, read by both channels; a lane on it keeps legend-pure's `contains` and
     its runs print "NOT PINNED WHOLE YET" by name. Starting size **9**: postgres, mariadb, mysql, clickhouse, trino,
     mongodb, databricks, snowflake, bigquery (the embedded-server and cloud lanes, whose sessions capture them when all
     databases run). It is pinned exactly (`ChannelBLedgerTest.theNotPinnedYetListOnlyShrinks`): a lane leaves it with
     its pins, and the ceiling moves down with it.
   - **Channel A:** `WholeFailures.buildPCTTestSuite` builds each suite as legend-pure's builder does (the same test
     collection, the same exclusions' validation, legend-pure's executor's logic) and, where the executor accepts an
     expected failure by `contains`, holds its whole message, normalized (`WholeFailures.pinned`: per-run ids, line
     breaks `<NL>`, tabs `<TAB>`), to the lane's row in `whole-failures.tsv`; a failure with no row fails by name. All 66
     suite classes build through it. Captured from a run of this container: 324 pins, duckdb 22, duckdb-lite 44, h2 224, sqlite 34; every failure of that run was a capture (none another failure), and a second run held them.
   - **Channel B:** `ChannelBLedger` holds a row to the failure's whole detail, normalized the same way, on every lane
     not on the list (`ChannelBLedgerTest.aWholeRowIsTheWholeDetail`). duckdb (4), duckdb-lite (59), h2 (29) and sqlite
     (17) are whole: 51 captured from a run, 58 already the whole text; a second run held all of them. The other eight
     lanes' 125 rows match by `contains`, named by the list.
   - **The identity tests on other lanes:** SQLite's suites hold the DuckDB lane's 8 by-value pins; H2's the 6 it fails
     on identity alone (its two find tests and testMapInstance fail earlier, on lite's H2 dialect gaps). Both lanes pass.
7. **The guard blind spot (audit point 3).** `TypedCast` carries the chosen cast FUNCTION, not a boolean
   (`TypedCast.function`, as `TypedSlice` carries its own): `wire()` is read off it (the generic `castAsDeclared`,
   `Pure.CAST_AS_DECLARED_WIRE`). The type-checker no longer works a boolean out of the edition's choice; casts the
   compiler makes of its own carry Pure's `cast` (`TypedCast.PURE_CAST`).
8. **The register.**
   - **S472, asked of legend-engine itself** with the engine runner (4.145.0's plan and execution, H2 2.2.224, over
     the test's own mapping and seed rows): it answers ONE row, `21:00`, as lite and Pure do; with the bound written
     `.123` it answers the two rows the test expects. The row now says the test's expectation is the defect, not a
     departure (`core/src/test/resources/upstream-api/s472-datetime-inclusive-range.pure` and `.txt`).
   - S474 to S476 carry the case sheet's UNSURE about legend-engine's server half.
   - `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md` has the seven, entry 39.
9. **7f, a join path's String read in legend-engine's edition.** legend-engine's own SQL reads the column bare there
   (the corpus's one such property, `sqlQueryMerging`'s `A.p3`, in `testUnionForSQLQueryMerging.pure`'s golden). So
   legend-engine's edition keeps main's form, the type-only assertion (the normalizer reads no edition). **Closed by S4
   below:** lite's and legend-pure's editions cast to the text there (typeAsDeclared's String overload, RULINGS item
   17); the corpus has one such property, at legend-engine's door, unmoved.
10. **Small items.** The stale comments (`Pure.java`, `DeclaredCoercions.java`) are corrected. `ReturnedInstances`
    records only while a pinned test runs (`start`/`stop` around it), so it no longer grows with the suite. A graph
    chain ending in `first()` declares `s::Firm[0..1]` and one in `toOne()` `[1]`, and an extent `[*]`
    (`GraphAnswerTypeTest.aChainThatEndsInOneObjectDeclaresItsMultiplicity`).

**The focused round:** on 25608e61, 85 of 85 green: //core:core_tests, :edge_tests, :guardrails; //test-runner:guardrails, runner_tests_integration; //compatibility/test-runner:guardrails, :tests, :tests_as_legend_engine; //spec:spec_tests, corpus_duckdb, corpus_h2, lean_sql_corpus_duckdb; //pct:pct_duckdb, pct_duckdb_lite, pct_h2, pct_sqlite, pct_channel_b, pct_channel_b_h2, pct_channel_b_sqlite, pct_channel_b_ledger_test, pct_discipline; //parser-equivalence:update_ratchets_test, parser_parity. Against 4a6ac4e0: no verdict moves (corpus DuckDB pass 2207 / unwitnessed 75 / fail 276 / accepted 50, H2 2078 / 75 / 411 / 44, the fail rosters untouched; the accepted rosters' witnesses re-pinned, 24 rows a lane, none leaving). Pins: none moved up but the parser floor 3417 -> 3426 (the standing word); one new pin, the not-pinned-yet list's size, 9. The first round on these fixes caught four guards: SystemEditionReadsLedgerTest (CastChecker's reads of EditionRules.castIsItsOwnFunction, 1 -> 2), OneSeamLedgerTest (the call sites of EditionRows, 26 -> 27, the same second read), SystemHarnessDisciplineTest (RefereeVerify's sort sites, 11 -> 12) and OneEqualityLedgerTest (13857 -> 13859, AssertConditions). None moved. Two of the four first fixes were wrong, as the confirming audit found: the second read was hidden behind a wrapper, not removed, and AssertConditions' lines were joined to keep the count; both are corrected below. Net since main: +2195 / -350 over 114 files (324 of the lines are channel A's whole pins).

## The confirming audit's fixes (2026-12-05)

The confirming audit of bc6de52f (`audit-FIXES.md` on `claude/c07-wip-z7trsb`): land after fixes.

- **M1, the engine lane.** `WholeFailures.lane()` asked for channel B's harness (`PCT_BODIES`), which the engine door
  refuses, so every engine-lane suite threw while it was built (`//gates:pct_duckdb`, `//gates:pct_h2`). It asks for
  channel A's, `PCT_CASES`: the engine lane is `duckdb-engine` and `h2-engine`, with no expected failures. The two
  `//gates:` suites are run, not only `//pct:pct_duckdb` and `pct_h2`.
- **S1.** `WholeFailures.pinned` writes H2's quotation of a refused statement as `; SQL statement: <lite's SQL> [nnnnn-nnn]`
  (H2's own error code kept): the 21 H2 pins that held lite's SQL text now hold none.
- **S2.** `CastChecker.declaredText`'s branch to the edition's impossible-cast rule could never run (only legend-engine's
  edition answers yes, and its row makes the call the wire cast first); it and its wrapper are deleted, and
  `CastChecker.check` is main's form again (it carries its function's id). The edition reads are main's: CastChecker
  reads `castIsItsOwnFunction` once.
- **S3.** `NotPinnedYet` is pinned by its lanes' names, not only their number.
- **S4, join paths, built as (a)** (the user's ruling "Yes to both +1s", RULINGS item 17; folded into step 1 on the
  orchestrator's recommendation). A String property read through a JOIN from a column of another kind is
  `typeAsDeclared(value)`, typeAsDeclared's String target, its own overload (`Pure.TYPE_AS_DECLARED__ANY_01`): lite's and
  legend-pure's editions take it as the cast to the text (`CastChecker.declaredText`, as `castAsDeclared(value)`);
  legend-engine's row maps it to the generic typeAsDeclared, the value as its own SQL reads it, bare (the node main typed,
  `Pure.TYPE_AS_DECLARED_ALONE`). `NOT_UPSTREAM_MAX` 182 -> 183, dated, citing item 17. Tests: lite's edition answers the
  text (`RelationalMappingIntegrationTest.testStringPropertyThroughAJoinOverIntegerColumn`, `"11"`, and a String
  function over it); the SQL each edition plans (`DeclaredTextEditionsTest`: lite's and legend-pure's cast the column to
  text, legend-engine's reads it bare). The corpus's one such property (`A.p3`) runs at legend-engine's door: no verdict moved on either lane (the fold's round,
  728cf44f). The gap's register row, S481, is CLOSED: deleted with the gap.
  The fold's audit (`audit-FOLD.md`, 1d91e057) added: outside a store query `EditionRules.puresOwn` inverts the new
  engine row, so a generic typeAsDeclared (a numeric target too) becomes the String overload with its type kept; the
  answer is the value's because `Scalars` gives both overloads one rule, now commented as load-bearing and pinned
  (`DeclaredTextEditionsTest.aNumericTypeAsDeclaredOutsideAStoreQueryKeepsItsTypeAndItsSql`); and a join's read over
  a BIT column answers "true"/"false", over a binary column is refused by name
  (`RelationalMappingIntegrationTest.testStringPropertyThroughAJoinOver{Bit,Binary}Column...`).
- **S5.** `pageMembership`'s javadoc says what it spells (ours for our page and population); the guards above are named.
- **S6.** A whole pin whose test is no longer an expected failure is refused by name when its suite is built, the
  converse channel B already checks.
- **The three-argument `ChannelBLedger.judge`** is deleted: its default (whole) was a fallback. The reference lane's five
  suites name their lane.
- **AssertConditions** wraps normally: with the `ExprType` and `Multiplicity` the file already imports, each cast is three
  lines of normal width, main's count. OneEquality's ceiling holds without a joined line.

**The round:** the code of c3050b88 (later commits are docs), 96 of 96 green: //gates:pct_duckdb and //gates:pct_h2 (the engine lane's diff tests, duckdb 0-6 and h2 0-4, and the batteries), //pct:pct_duckdb_lite, pct_sqlite, pct_channel_b, pct_channel_b_h2, pct_channel_b_sqlite, pct_channel_b_ledger_test, pct_discipline; //core:core_tests, :edge_tests, :guardrails; //test-runner:guardrails; //compatibility/test-runner:guardrails, :tests, :tests_as_legend_engine; //spec:spec_tests, corpus_duckdb, corpus_h2; //parser-equivalence:update_ratchets_test. Against bc6de52f: 0 moves (corpus DuckDB pass 2207 / unwitnessed 75 / fail 276 / accepted 50, H2 2078 / 75 / 411 / 44). Every guard at its pin, none moved: CoreContract 1368, JavaEval (SqlTextAtTheDoor) 864, OneEquality 13857, OneSeam unchanged, EditionReads main's (CastChecker reads castIsItsOwnFunction once), the harness discipline's sort sites as pinned, NOT_UPSTREAM_MAX 182, the parser floor 3426, NotPinnedYet its 9 names.

## PR #151's pre-landing audit (2026-12-06)

The independent xhigh audit of 837c14a5...71331562 (`audit-PR151.md`, beside this record): land after fixes. Its one
blocking item, B1 (the edge golden net's corpus ledgers held main's messages for the tests whose differing rows the
referee now digests whole), is fixed by the regeneration (af9ce638: `bazel run //spec:update_edge_corpus`, message text
only, every verdict column as before; `//gates:corpus_duckdb` and `//gates:corpus_h2` green). Its CI-platform risk,
`//gates:edge_net` never run, is run before the push. Its follow-up 1 is register row S484; follow-ups 2 to 4 and 7
are the lines (a) to (d) below.

## Follow-ups (after step 1)

- **The object graph's type check** (measured in Part 1: 0 movers once the core's graph plan fix landed; keeping it
  costs three pins), kept off. Revisit only if a graph-typed defect appears; with the class fix taken out (above), it
  would see the three corpus map tests' Firm-typed sides again.
- **The graph plan's class fix (9579db6a) and the metamodel documents' identity, landed together** (the orchestrator,
  2026-12-06): `SetImplementation`'s document carries its owner mapping, `Table`'s its schema and database, so both
  judges compare Pure's identity; then the database judge reads graph sides of keyless metamodel objects by their
  documents, with a typed marker. Today both judges compare these documents without the owner (a set implementation's
  document is `{id, root, superSetImplementationId, distinct, userDefinedPrimaryKey}`, a table's `{name}`), so two set
  implementations with the same id in unrelated mappings, or two tables of one name in two schemas, compare equal where
  Pure says they differ: a pre-existing difference of the host's, to record as a register row in that follow-up. (A
  narrower database-judge canon, keyed on the class being the system mapping's, was built and set aside on 2026-12-06:
  local branch `local/system-documents-81b80ea3`, never pushed.)
- **(a) The edition rows work backwards outside a store query:** `EditionRules.puresOwn` inverts the new rows, so a
  generic typeAsDeclared becomes the String overload while the node keeps its numeric type; held only by
  `DeclaredTextEditionsTest` and the `Scalars` comment (the spirit of invariant 1).
- **(b) `TypedCast`'s record equality now includes `function`:** a structural merge of a `cast` with a `to` may stop
  merging (no test moved).
- **(c) `WholeFailures`' stale-pin check is per suite:** it misses a pin naming a test that moved to another suite.
- **(d) The heavy session's results** go in the PR body (the orchestrator adds them).
- **The whole pins of the lanes on `NotPinnedYet`** (9 lanes): each lane's session captures its channel A pins and its
  channel B rows when all databases run, and the lane leaves the list.
- **The referee data for the unwitnessed tests** (part 4): the private-database seeding spike.
- **Notes the audits left open:** the transcript replay (1c), the strength label (1f), a tie order Part 5 can refuse
  when the keys cannot be mapped (0 cases measured), and the to-one graph's `arrayWrap` with a `[0..1]` or `[1]` declared
  type, pinned since by `RelationalMappingIntegrationTest.GraphFetchOfOneObject` (main's JSON, measured on 837c14a5, unchanged). The channel A whole pins were captured on Linux; the other operating systems' CI lanes will show
  whether any message differs there.

## How it was measured

- Main: `bazel test //spec:corpus_duckdb //spec:corpus_h2 //pct:pct_duckdb //pct:pct_channel_b //core:core_tests
  //core:guardrails //compatibility/test-runner:guardrails //test-runner:guardrails //spec:lean_sql_corpus_duckdb` on
  837c14a5: 55 of 55 green.
- Each part: the two corpus passes first (`bazel build //spec:judge_host_duckdb //spec:judge_host_h2`, about 2 minutes
  each), then the lanes it touches.
- The product fix: `//core:core_tests`, `//core:edge_tests`, `//compatibility/test-runner:tests` and `:tests_as_legend_engine`,
  `//test-runner:runner_tests_integration`, the three guard targets, then `//spec:corpus_duckdb`, `//spec:corpus_h2` and
  `//pct:pct_duckdb`.
- The whole stack: the same set as main, on the final commit: 157b07ee, 57 of 57 green.
