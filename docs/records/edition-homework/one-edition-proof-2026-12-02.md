# One edition: the proof, end to end (2026-12-02)

*The user, 2026-12-02: "Yes let's update the doc first, and then do as many spikes as necessary to prove out the whole
thesis end to end holistically". The thesis is `one-edition-holistic-design-2026-12-02.md` (revision 2). Its section
"Proving it" lists spikes P1 to P9. This record says what each one built, what the suites answered, and what is still
open.*

The code is throwaway, not for landing: branch `claude/edition-proof-z7trsb` (pushed as a scratch branch), on
`claude/jolly-dirac-z7trsb` at `50d96724a`, which carries `main` at `f9d7c7c53`. Spikes 1 to 4 were cherry-picked first.
Each P is one commit on top, followed by the fixes from an independent audit. In all, 848 lines were added and 126
removed across 45 main files, plus 355 and 56 across 22 test files.

## Verdict

**The thesis holds.** Every kind of difference the design names was built at its own home:

- placement, settled into plain functions by the inliner and the store resolver;
- the database, settled by the planner;
- the editions, as data the edge contributes;
- mixing, with each body in its own edition;
- a lasting rule shared by legend-pure and legend-engine;
- the tests' meaning, read from the code;
- the connection, as the door's data.

Every answer-level suite gives the same answers as `main`:
- PCT at legend-pure's door on DuckDB;
- PCT's legend-engine lane on DuckDB and H2;
- the relational corpus on DuckDB and H2;
- the core's, the edge's, the test runner's and compatibility's tests;
- the SQL-size pins.

Nothing after the type-checker reads who is asking for the functions these spikes cover. Two answers move by design and
need your ruling (below).

## What each spike built

| # | Commit | What it built | Its own test |
|---|---|---|---|
| P1 | `13b527ca4` | **Where legend-engine runs code, settled into plain functions.** The type-checker writes legend-engine's `substring`, `divide` and an impossible cast as "as the database" functions (`substringAsTheDatabase`, `divideAsTheDatabase`, `castAsTheDatabase`). Two places learn where code runs, and they turn each of these into Pure's own function where it is outside a store query (`compiler.spec.edition.OutsideAStoreQuery`): the inliner (a query's `let`, a test's own code) and the store resolver (a model-to-model transform under a graph fetch, a checked graph fetch's constraint). Inside a store query the functions stay, each lowered as the database's: `divide` with no zero check, the cast as the value itself. The lowering reads no mark for them. | `EngineTablePlacementTest`, including a new impossible-cast case |
| P2 | `e076e8250` | **Which database, settled by a planner step.** Once the statement's database is known, legend-engine's `substring` and `trim` are settled for it (`compiler.spec.edition.OfTheDatabase`). Where someone has checked legend-engine's answer on that database, they become the database's own plain function (`substringOfTheDatabase`, `trimOfTheDatabase`). For `trim` elsewhere, they become Pure's `trim`. For `substring` elsewhere, the query is refused with a message naming the user's call. The door's table loses its `substring` and `trim` rows. | `EngineTablePlacementTest` (the refusal) |
| P6 | `5b1971a50` | **The comparisons on the same mechanism.** legend-engine's equality ("as written, in place") is settled the same way: outside a store query it becomes legend-pure's "as written". `Lowerer.written` stops reading the mark. The only reader left is the door's table, at 3 sites, for the rows not yet moved (`round`, `indexOf`, `dateDiff`, ...). | the edge's comparison tests |
| P3 | `1761a87b0` | **Editions as data the edge contributes.** `compiler.spec.edition.EditionRows` is a service. The edge registers `PureEditionRows` and `EngineEditionRows` through `META-INF/services` in `//core:edge`, and each row names one of the core's functions or rules. The core holds only lite's edition. It refuses an edition the build does not install, by name: "the engine edition is not installed in this build". `PureCrossTypes` moves to the edge. | `EditionRowsTest` (new); `CrossTypeRuleTest` (the refusal in a core-only build) |
| P4 | `9b4bb222a` | **Mixing.** `compiler.spec.edition.Editions` holds the admitted edition plus an edition per package. The type-checker types each function body in its own package's edition (`Typer.inEditionOf`); this includes a generic body typed into its call. Entry: `TypedQuery.inEditions`. | `EditionMixingTest` (new) |
| P5 | `9b4bb222a` | **A rule both legend-pure and legend-engine have.** In their editions a plain `sort` becomes the core's lasting `sortKeepingTies`. The type-checker writes it only where the list's type can hold a tie of value (Number, the abstract Date, Any, a type variable), so a list of one type keeps the plain sort. Both editions' rows name it (`EditionRows.tieFunctions`). `NamedRule.SORT_TIES_AS_WRITTEN` is deleted. | `EditionRowsTest`; `UpstreamTiesTest` (the answers) |
| P7 | `bc86d2d0f` | **Tests read meaning from the code.** Whether `1 == 1D` was asked of the run's audience (`HostForms.exactNumbersByValue`). It is now the body's own equality: the function its code compares by (`SpecCompiler.comparesByLitesEquality`), stated in the test plan's facts (`BodyFacts.litesEquality`). `HostForms` keeps only the words. | `PureAssertsTest`; the corpus and PCT verdicts |
| P8 | `ae2c1a24a` | **The connection as the door's data.** legend-engine's H2 settings (`MODE=LEGACY`, `DEFAULT_NULL_ORDERING=HIGH`) were a two-form style kind that the edge's H2 dialect read. The edge's H2 dialect now takes them as its connection's settings, with no style read, and the kind leaves the style. | `HookRulingTest` |

## The independent audit, and what it changed

An auditor read the diff with the rules and not the author's conclusions (2026-12-02). Its correctness findings:

- **B1 (fixed).** `->trim()` after a print at legend-engine's door is legend-engine's `trim` in that edition, which the
  door's print tail did not recognise. `PrintTail` now takes legend-engine's `trim` as Pure's: after a print it is the
  test's own code.
- **B2 (fixed).** A caller's argument written into a body of another edition was typed again in the body's edition. It
  is now kept as the caller typed it. The first fix asked whose edition it was after the body's edition had been taken
  up, so it never fired; the last commit asks before (`EditionMixingTest.aCallersArgumentStaysItsAuthorsEdition`).
- **B3 (fixed).** A comparison that is kept until its call stands in the query was answered by the admitted edition's
  rule. It is now answered by the edition of the function it was written in.
- **B7 (fixed).** The planner asked for the statement's database on every statement, lite's included. It now asks only
  where a function needs it, so lite's planning is untouched.
- **B4 (a question, below).** When code of legend-engine's edition is called from a lite query, it keeps legend-engine's
  "as the database" meaning.
- **B5 (the moved answers, below).**
- **B6 (unverified, open).** An impossible cast around an aggregate, in legend-engine's edition, is now a function, and
  the lowering's aggregate-cast unwrapping matches a cast node only.

The audit also listed the guards the diff would trip. Each was moved with a dated note marked as proof only. One was
avoided instead of moved: `OneEqualityLedgerTest` (+11 lines in `builtin/Comparisons.java`). The lookup was moved out of
the counted comparison code, so the pin stays at 12,100.

## What the suites answered (P9: everything together)

Three runs on the main tree's warm Bazel. Run 1 was at `d03408d45` (P1 to P8). Run 2 was at `726859337`, after the
audit's fixes. Run 3 re-ran the three targets still red, at `f86eb8469` and `71f63c203`, the branch's head. The changes after run 2 touch only mixed editions and the guards, so run 2's answer suites stand for the head.

| Suite | Answer |
|---|---|
| PCT at legend-pure's door, DuckDB (5 suites) | pass, every run |
| PCT's legend-engine lane, DuckDB (7) and H2 (5) | pass, every run: outcomes identical to the pins |
| The relational corpus, DuckDB and H2 | pass, every run: rosters identical |
| SQL size: the product's baseline, the corpus on DuckDB | pass, every run |
| The core's tests (21 suites, e.g. 1,962 integration, 656 compiler) | pass |
| The test runner's tests (12 suites) | pass |
| Compatibility's tests | 351 of 351 (run 1: 349; the edge's H2 dialect was not a subclass, put back) |
| The edge's tests | 758 of 758 (run 1: 754 of 757 -- two new tests' wrong expectations, one test of a deleted row) |
| The guards (core, edge, test runner, compatibility, census) | pass at `71f63c203` once their pins moved (below); compatibility's 294 of 294 |

## The guards the proof moved (proof only; each is the user's before anything lands)

- **Grew:**
  - `EditionReadsLedgerTest`: +6 reads, -4 reads. The new reads are the editions' rows (P3) and the corrected-substring
    flag read where `substring` is settled (P2). The reads that left are the H2 settings (P8).
  - `CoreContractLedgerTest`: count 9 1,360 to 1,361 and count 5 240 to 241 (`SpecCompiler.comparesByLitesEquality`, P7).
  - `JavaEvalLedgerTest`: `BodyPlanner` 313 to 315 lines.
  - `NativeCallStampGuardTest`: two new stampless constructions.
- **Named:**
  - `NativeCatalogGovernanceTest`: the 7 new core functions, as a named set `Pure.EDITIONS_FUNCTIONS`.
  - the mutable-state allowlist: `Typer.edition`, `Typer.crossTypes`, `StoreResolver.settled`.
  - `ServiceLoaderSitesTest`: the editions' loader and the edge's services file.
  - `EdgeOnlyMembersTest`: three read-API members.
  - `PlannerSurfaceTest`: `TypedQuery#inEditions`.
  - the census's funnel register: `PureEditionRows`, `PureCrossTypes`.
- **Shrank:**
  - `ComparisonDoorReadsRatchetTest`: reads of the mark 2 to 1.
  - `ArchitectureTest`: the planner's entries lose `TRIM_AS_GIVEN` and `SUBSTRING_AS_GIVEN`.
  - `HookRulingTest`: the two-form kinds lose `DatabaseSettingsForm`, and pure/v1's plain raises lose `CAST_IMPOSSIBLE`.
  - `HookLambdasTest`: the H2 settings' hook.
  - `SystemArchitectureTest`: `PlanStyleFacets` writes no SQL.

## What the proof shows

1. **Each kind of difference has one home, and each home was enough.** The type-checker chose every meaning. The two
   places that learn where code runs settled the placement-dependent functions, and the planner settled the
   database-dependent ones. Nothing else needed a hook: no lowering rule asks who is asking for `substring`, `trim`,
   `divide`, an impossible cast, legend-engine's equality, `sort`'s ties, the host judge's number rule, or H2's settings.
2. **Lite is untouched.** Lite's code meets none of the new functions. The one place the proof reached lite's planning
   (B7) was fixed.
3. **Functions are cheap when the type-checker writes them only where the meaning can differ.** The design estimated 5
   passes for `sort` (that "estimate" was the spikes record's count of passes that recognise `sort`). Because the
   type-checker writes `sortKeepingTies` only for a list that can hold a tie of value, only `OrderView` and
   `HeldValues` had to learn it. legend-engine's `trim` had to be taught to one edge pass, the door's print tail (B1).
   The same rule, "write the function where the types say the meaning can differ", should hold for the extremes'
   ties (28 overloads) in E-4.
4. **Mixing needs three things inside the type-checker, and nothing outside it.** Each body is typed in its own
   edition. A caller's lambda or argument stays its author's. A comparison kept for its call is answered by its own
   function's edition.
5. **The rest of legend-engine's table moves the same way.** P6 left one reader of the mark: the door's table, at 3
   sites, for `round`, `indexOf`, `dateDiff` and the others. Each becomes a function the same way (E-4 of the census),
   and then the mark is deleted.

## Waiting on the user

1. **Two answers move, both for a cast that can never succeed at legend-engine's doors.** Each needs a register row
   and your word.
   - legend-engine's API, in a host-side `let`: it raises, as legend-engine's own Java does; today it answers the value.
   - legend-engine's tests' door, inside a store query: it answers the value, as legend-engine's SQL does; today it
     raises.
2. **legend-engine's code called from a lite query (B4).** Lite runs the whole query in the database, so legend-engine's
   functions there keep the database's meaning, and are refused by name where nobody has checked legend-engine's answer
   on that database. The other reading would be to apply legend-engine's own placement inside a lite query; that needs
   a host lite does not have.
3. **Where a project declares its edition.** The proof's `Editions` maps package to edition as a stand-in.
4. **The open questions already in the design doc:** editions as edge data, grammar by edition.
5. **Unverified:**
   - `EditionRules` loads its rows with a `ServiceLoader` in a static initializer; check that the browser build (TeaVM)
     supports it.
   - B6, an impossible cast around an aggregate in legend-engine's edition.
