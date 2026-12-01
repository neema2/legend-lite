# After steps 8 and 9: the order of everything that remains (2026-11-30)

*Written at the user's request (2026-11-30: "lets put a full end to end plan together for after step 9"), with the
order the user set the same hour (section 1). It replaces the ORDER of section 2 of
`remaining-work-2026-11-30.md`; that page's items (B1 to B9, C, D, E, F, G), its open questions (section 3) and its
way of working (section 4) keep their content and are referenced here, not repeated.*

*2026-12-01: **the running list is `WHAT-IS-LEFT-2026-11-30.md`** (section 3 there: these phases in the user's order, with step 9's follow-ups placed in them). This page holds each phase's detail; where the two disagree, fix the older.*

*What it was built from, all of 2026-11-30: the holistic audit of PR #141 (`audits/holistic-pr141-2026-11-30.md`);
two read-only censuses of `main` at `8d6bc27c` (every switch that makes lite, legend-pure and legend-engine behave
differently; how the system database is seeded); step 8's burn-down list (`step8/BURNDOWN.md` on
`claude/edition-step8`, at `183d32082`).*

## 1. The order, as the user set it

The user, 2026-11-30, answering the draft order:

- "i would move P1 to P7 where we fix all the types together" (the audit's two wrong answers go with the other type
  work, after the foundations; section 7 says why that is sound);
- "after step 8 and 9, we should try to do one session for corpus fast again (and measure core tests and PCT, maybe
  they also ballooned? to for same reasons) - this needs a design bc for small product queries we probably do not want
  too different plans we probably DO want everything inlined MAYBE but for corpus we obviously want to run it exactly
  ONE time in the right way";
- "then right after that P3, P4 as the highest priorities" (B, then one edition);
- "then P5 as you say" (one equality as code);
- "even though wrong answer feel bad right now and Part 2 class instances/tables/mixed list - i would do those all
  after P3, P4 with solid foundations".

| Phase | What | Its items |
|---|---|---|
| 0 | Land steps 8 and 9 | section 2 |
| 1 | The test suites fast again: the system database seeded once, by a design | section 3 |
| 2 | B: the test machinery orchestrates and decides nothing | section 4; `remaining-work` B1 to B9 |
| 3 | One edition | section 5; `remaining-work` F |
| 4 | One equality as code | section 6; `remaining-work` C |
| 5 | The types together: the audit's two wrong answers, part 2, the wrong answers by database | section 7; `remaining-work` D and E |
| 6 | Lean SQL on every database | section 8 |
| 7 | Close: a guard for every convention rule, full rounds, an outside audit, one pull request, the user's word | section 9; `remaining-work` F (step 10) and G |

Every phase keeps `remaining-work` section 4's cadence (measure first, the fast loop, one independent audit given the
diff and the rules, the database lanes at each milestone, every moved answer to the user with its register row).

## 2. Phase 0: land steps 8 and 9

Both are being built in other sessions of this account (branches `claude/step8-*` and `claude/step9-*`, pushed
2026-11-30). Step 8's state (its burn-down list at `183d32082`, 92 commits ahead of `main`, PR #141 merged in):

- **Part A, the print rule:** mostly in progress (A3, A5 to A10, A12); A4 (delete the product's old rendered-text
  path) and A11 (a second independent audit) not started.
- **Part B, what legend-engine sends to the database:** B4 (the `TDSNull` word) pulled into part A; B5 in progress;
  open: B1 (a DateTime's text as the database's own cast), B2 (record what B1 leaves different), B3 (Snowflake's
  nine digits), B6 (`trim`, one function per meaning), B7 (the Float rows on the lanes), B8 (legend-engine's result
  JSON composed in SQL), B9 (whether `edge/StableScanOrder`, 598 lines, is still needed).
- **Landing (E1 to E7):** not started.
- **The audit's finding 5 closes with it:** the read before the body (the lift) is deleted on that branch
  (`3bae0e2f`) and `ArchitectureTest.thePrintDoorPlansAndRunsNothing` holds it.

**B8 and B9 stay in step 8** (the user, 2026-11-30: "step 8 should keep those I think, i think the session already
has done both"; the branches `claude/step8-b8b`, `claude/step8-b8-pins` and `claude/step8-b9` were pushed that
afternoon).

When they land, `remaining-work` A applies: merge, never rebase; the grid, both guard groups and the probe sets
against their baselines before anything else changes.

## 3. Phase 1: the test suites fast again (one session, a design first)

### What is true today (the census of 2026-11-30, file and line at `8d6bc27c`)

- The catalog's tables and the platform's rows are made ONCE per process: `planner/SystemCatalog.target()` (:48-65),
  a `ONCE` load the runner sends once (`exec/SystemDatabase.java:146-155`).
- A model's OWN rows are a `PER_TRANSACTION` load placed in the plan ahead of every step that reads the catalog
  (`SystemCatalog.seeds()` :71-83, `planner/PlanMaker.java:459-484`, `planner/ProgramState.java:240-260`). Every run
  is a new lease and turn (`testexec/TestRunner.java:108-113`) rolled back at its end, so the rows are sent again on
  every catalog-reading run. For the corpus "a model's own rows" is the whole corpus graph (one `ModelContext`,
  `spec/.../rcorpus/MinimalCorpus.java:295-308`). A product query carries them as a `PER_ACQUISITION` load
  (`SystemCatalog.forQuery()` :244-260).
- Since A2 (`20cd0a197`, 2026-11-10) the rows go as literal `INSERT ... VALUES`, 1,000 a statement
  (`setup/RowLoad.java:39`); the catalog design had measured 114K rows at 41,274 ms that way against 350 ms through a
  staged load (`docs/SYSTEM_CATALOG_DESIGN_2026_11_08.md:89-94`).
- Every test plan is written to JSON and read back while it is planned (`testplan/TestPlanner.java:219`), every blob
  re-hashed on read (`executionplan/PlanJson.java:955-965`).
- `exec/SystemDatabase`'s javadoc (:12-24, "nothing is seeded per execution") describes the design of 2026-09-02 and
  is no longer true.

**Timings recorded:** `corpus_duckdb` 36.6 s (2026-09-23, GATES.md); 76.9 s and 81.9 s DuckDB and H2 (2026-09-27);
185 s and 213 s (2026-10-30); a corpus regeneration about 40 minutes (2026-11-24). Nothing has been measured since
the per-run registration landed (L4b, 2026-11-09): it is the likely cause, not a measured one.

### Already found (2026-11-29, not on `main`)

`docs/records/corpus-speed-2026-11-29.md` on `claude/system-store-once-wip` (and `claude/system-store-once`, 14 commits beside `main`): the DuckDB lane measured at 533 s alone; 82% of it 224 tests that read the model itself, each registering the corpus model's rows again and rolling them back (9,746 catalog statements); 9% the test door's JSON round trip of every plan; about 15% lite's own planning. A kept turn plus the round trip as a gate measured 180 s (DuckDB) and 139 s (H2), then the kept turn was taken back (`595aebacd`); a runner-owned hold on the catalog is work in progress (`CatalogHoldTest`, 5 tests). Not done: the model's rows still ride inline in the plans; when the lane went from 77 s to nine minutes was never established. The session starts by reading that record and those branches.

### The session's work

1. **Measure first, all three suites** (the user: "measure core tests and PCT, maybe they also ballooned?"): each
   corpus lane, each core package suite and the PCT lanes; wall time, the statements by origin (the corpus prints
   `[corpus2] statement-origins` and `slow` lines, `MinimalCorpusTest.java:375-416`), `-Dlegend.diagnostics=sql-sizes`;
   each against the last recorded numbers above. Say where the time goes before designing.
2. **A design record, ruled by the user before anything is built.** The user's brief: "for small product queries we
   probably do not want too different plans we probably DO want everything inlined MAYBE but for corpus we obviously
   want to run it exactly ONE time in the right way". The questions it must answer:
   - One shape of plan for a product query and a test body, or two; what "the same plan" means if a small product
     query carries its rows inline and a test run does not.
   - How a model's catalog rows enter a database exactly once per model: the plan declaring a load by content key
     (`docs/DATA_IN_THE_PLAN_2026_11_09.md`: data enters through a load, a reference with a digest) and registering
     being idempotent by that key, or a registration plan of its own run when a model is held
     (`DATA_IN_THE_PLAN` L4's product half, :412-421; `docs/PLAN_AS_DATA_2026_11_07.md` hole 7, :940-956); who checks
     that a key is present, and how that stays within G4 (exec runs only the plan's statements).
   - The delivery per database and size (inline, batched, staged), chosen at planning, and the staged load A2 deleted.
   - Test isolation: which bodies need the rolled-back transaction (the ones that write), and what the others share.
   - The product's lifecycle: register when a model is held, replace on reload, delete on unload.
   - What the catalog design already settled: read its section 3 (the rejected options, among them a cache in exec:
     the user, "we have already lost if we are designing cache eviction strategies"), sections 4.3 to 4.6 (one
     registration plan per model keyed by its rows' content, never embedded in a query plan), and section 8 (the
     checks owed: H2 commits on DDL, reload, server databases).
3. **Build it, in both product and test** (the user: "do it right across product and test"), the JSON round trip
   measured and kept only if it pays for itself.

**Guards it must keep:** `ArchitectureTest.theRunnerIsTheOneCallerOfTheSessionsStatements`,
`onlyTheLoadPlannerMakesALoad`, `staticStateIsConstantOrRegistered` (`SystemDatabase.CURRENT` is registered),
`execReachesNoPlanning`.

**Done when:** a guard holds that no system-database rows travel in a query plan or a test plan except as the
design rules; the corpus runs each model's registration once (counted by its statement origins); every suite's time
is back near its September numbers or the measured reason why not is written down; `SystemDatabase`'s javadoc is true.

## 4. Phase 2: B, the test machinery decides nothing

`remaining-work` B1 to B9 as written (forward the database checker's reports; delete the verdict-only lane and the
canon wrapper; run the product functions the asserts name; `assertIs` and `assertInstanceOf`; delete what no longer
runs; the small re-encodings; widen `OneEqualityGuardTest`; the test environments' converters; the host checker's
enumeration leniency). Added:

- **The audit's finding 9:** step 9 moved about 2,476 lines (`core/src/edge_harness`, among them `Appeals`,
  `SqlReplayReferee`, `SqlTextRuns`) out of `JavaEvalLedgerTest`'s and the shape guards' scan instead of deleting
  them. Bring that code back under a guard, so a "guard moved down" there means a deletion.

## 5. Phase 3: one edition

### What is true today (the census of 2026-11-30)

**16 separate mechanisms** decide how lite, legend-pure and legend-engine differ (22 rows once `PlanStyle` is split
into its parts), about 60 decision points in all; **8 of the 16 are read after the type-checker**. There is no
`compiler.spec.edition` package, no edition value on the model or a project, no registry with its ceiling of 5
(it exists only in `docs/records/compat-rules-of-record-2026-11-19.md`), and no edition matrix test.

| Mechanism | Read by | What it decides |
|---|---|---|
| `CrossTypeRule` and its `Comparing` setting (the door sets it: `TypedQuery.comparing`) | the type-checker | comparisons across types; `Typer.doorsOwn` picks each door's comparison function |
| The doors' comparison functions (`builtin/Comparisons`, `lowering/AsWritten`) | the type-checker chooses, the lowering lowers | the doors' `==`, `eq`, `<`, `contains`, `in`, `indexOf`, `removeDuplicates`: the shape the design wants |
| `planner/Edition` (`LiteEdition`, `PureTable.DOOR`, `EngineTable.DOOR/TESTS/PCT`) | the planner (10 listed reads) | the stamps, the written flags read, the table, the comparison setting |
| `lowering/EditionTable` (`lowersAs`, `checks`) | the lowering (`Scalars`, `CastPolicy`, `ListEncodings`) | 15 named rules (substring, round, sort ties, extremes, parses, ...) and 11 raise checks |
| The `outsideStore` stamp on `TypedNativeCall` | written by the inliner and resolver; read by `EngineTable` and `Lowerer.written` | which side of legend-engine's table answers; its empty-side equality |
| `platform.Feature` (`withFeatureFlags`, `ExecuteOptions.withFeatures`) | the type-checker collects, the planner filters, the lowering reads | `LEGACY_SQL_NULL_UNSAFE_EQUALS`, `CORRECT_SQL_SUBSTRING_INDEXING` (read twice, one a no-op), `PUSH_DOWN_ENUM_TRANSFORM` (changes nothing at run) |
| `database/PlanStyle` (`PRODUCT`; the edge's `UPSTREAM`, `PURE_V1`, `ENGINE_TESTS`, `ENGINE_PCT`) with 9 two-form kinds and 4 facets | planner, lowering, dialect, test planner (30 files) | the edge's dialect subclasses (`PureText.dialect`), `LoweringForms` (DECIMAL(5,2), lenient `parseJSON`, the JSON builder), H2's session settings, the date-time and list texts, upstream text used as values |
| `-Dlegend.exec.engineScanOrder` | the dialect | DuckDB's scan order for the corpus replay |
| `testexecutionplan.Edge`, `testexec.EdgeRun` / `EdgeHearing` / `HostForms` | the test door and runner | the referee's ledger; the host judge's answer for `1 == 1D` (`HostForms.exactNumbersByValue`) and the error words `assertError` matches |
| `test.Audience`, `PctPlanRoute.Audience`, `ChannelB`'s rules, `-Dpct.*`, `-Dlegend.judge.mode` | the harnesses | three audience bundles, "recorded, not unified" (`Audience`'s own javadoc) |
| `parser/GrammarLevel` | the parser | refusing lite's or the platform's grammar; one date-literal leniency |
| The door rewrites of test bodies, the presenters, the server's `--engine` mount | the doors, the result writer | allowed by the switch rule (input and output) |

**It grew the wrong way during PR #141:** styles went from 3 to 5, two-form kinds from 8 to 9, and the door's
substitutes moved from the door INTO the lowering (`EditionTable`, `NamedRule`, the stamp), where the design says
only the type-checker reads the edition and no edition field reaches the plan.

**Two mechanisms decide the same thing:** the door's comparison setting and `Edition.setting()`
(`PlanEnv.refuseAnothersSetting` exists only to catch them disagreeing); the `Edition` (which tells legend-pure from
legend-engine) and `PlanStyle`'s forms (which do not: one edge form serves all four edge styles), so **legend-engine's
meanings reach legend-pure's door** (DECIMAL(5,2) for `parseDecimal`, the lenient `parseJSON`): a defect to fix here.

**Its guard exempts the lowering and the edge whole** (`ArchitectureTest.EDITION_READS_ARE_LISTED`, around
:3691-3693; the audit's finding 4). `ModeBranchCensusTest` counts and fails on nothing.

**A second census, of the same day:** `edition-switch-census-2026-11-30.md` (step 9's branch) counts eight mechanisms with about thirty values; the table above counts sixteen because it also lists `platform.Feature`, the `outsideStore` stamp, `GrammarLevel`, the server's door, the presenters and the harness properties. Read both; the phase is done when both read one.

### The work, in order

1. **Stop the growth first:** a shrink-only list of the lowering's and the edge's edition reads, as strict as the
   planner's (`EDITION_READS_ARE_LISTED` with no package exempt).
2. **The plumbing:** an edition value on the code (set by the door that admits it until projects declare one), read
   in one package, `compiler.spec.edition`; the door's comparison setting and `Edition.setting()` made one.
3. **Every reader after the type-checker becomes an ordinary typed call the type-checker chooses**, one at a time,
   each measured, as the comparisons became in step 6B's slice 7: `EditionTable`'s rules and raise checks (this is
   `remaining-work` F), the `outsideStore` stamp, the live `Feature` flags (the dead ones deleted),
   `LoweringForms`' meaning methods (legend-pure's and legend-engine's apart), H2's session settings, the date-time and
   list texts, `HostForms`' number rule.
4. **`PlanStyle` deleted:** the formats move to the edge's presenters; the harness switches leave main code
   (`engineScanOrder`, `Edge` and `EdgeRun`); the three audience bundles become the edition and the door.
5. **The guards:** the registry with its ceiling, written in code; no edition read after the type-checker (an
   architecture rule); no edition field in a plan; the edition matrix test.

**Done when:** one edition value, read in one package; nothing after the type-checker reads it; `PlanStyle`,
`EditionTable`, the stamp and the lowering's `Feature` reads are deleted; the guards hold.

## 6. Phase 4: one equality as code

`remaining-work` C as written (fold `Equalities`, `TaggedLists`, `SideEqualities`' value half, `InstanceEquality` and
`MixedEncoding`'s comparisons into the clean classes, one carrier at a time, the grid identical after each move; the
landing audit's deferred items). Added from the holistic audit:

- **Finding 6, dependencies one way:** the clean classes call the old ones (`EqTagged` about 57 calls into
  `TaggedLists`, `MixedEncoding`, `Equalities`, `Scalars`, `SideEqualities`; `EqMember` about 31) and the old call
  the clean (`Equalities` 23 calls into `Eq*`, `SideEqualities` 12), and the run-time kinds are still strings
  (`MixedEncoding`, `KindFamilies.canEqual(String, String)`) beside `EqualityFacts` on types. Old may call clean,
  never the reverse, held by an architecture rule; the string kinds move onto `Type`.
- **Finding 3, one type rule:** `lowering/HeldKinds` with `MixedEncoding.kindOfValue` reads Pure kinds back from SQL
  column types and refuses at planning (invariant 2), a second copy of the type-checker's rule that already disagrees
  with it (probed: `$x.amount == 2.5` over a Decimal property answers; the same literal against a `Number` property
  over the same DECIMAL column is refused, and so is `<`). Three registries of which functions compare
  (`EqualityClasses.COMPARISONS`, `HeldKinds.READ`, `builtin.Comparisons`; `HeldKinds.READ` leaves out `max`, `min`,
  `compare`, `indexOf`, `hasSameElements`). One rule in `compiler/spec`, reading the column's type the store resolver
  annotates on the typed node; one registry.
- **Finding 7, the ledger counts everything:** the same 34 comparison files went from 10,276 lines at PR #141's base
  to 15,816 at its merge (`Lowerer` +557 besides), while `OneEqualityLedgerTest` counts from a mid-program 12,556 and
  pins new code in separate buckets. One total pin across every bucket, reported against a stated base. (Its pins
  still move up only on the user's own word.)
- **Finding 8, no silent fallback:** a `Lowerer` made without the whole-side planner takes the plain comparison
  (`Lowerer.java:451`, `542`, `671`, `684`; `lowering/SeedableLets` makes one so). The planner a required part of
  every lowerer that lowers a comparison, or the comparison decided before lowering.

## 7. Phase 5: the types together

**Why here (the user's order, and the reason it is sound):** the audit's two wrong answers come from how the rule
decides WHICH comparisons it reads: by the SQL shape a comparison lowered to, and by whether it has a source position,
instead of by the typed comparison. Phases 3 and 4 rebuild exactly that (the type rule into the type-checker, the
authorship explicit, the comparison decided once). Fixed now, both would be patched in code those phases rewrite.
Neither is a regression: `main` answered both the same way before PR #141.

1. **A comparison in a function's body over properties declared `Date` or `Number`, given columns, is answered by
   the database's implicit conversion, differently per database** (the audit's finding 1, run 2026-11-30 on DuckDB,
   H2 and SQLite; the probe is `audits/holistic-pr141-probe-2026-11-30.java.txt`). With
   `function p::same(a: Date[1], b: Date[1]): Boolean[1] { $a == $b }` over a DATE and a TIMESTAMP column:
   `$x.day == $x.at` written in the query is refused; `p::same($x.day, $x.at)` is TRUE for 2020-01-01 against
   2020-01-01T00:00 on DuckDB and H2 and FALSE on SQLite; `p::later` (`<`) answers differently on SQLite too; the same
   function given literals (`->cast(@Date)`) answers false. `p::sameN($x.n, $x.m)` over an INTEGER 1 and a DOUBLE 1.0
   is true on all three, where exact against Float is never equal. The cause: `EqualityClasses.notTheQuerys` (from
   `UserCallInliner.java:450`) marks a body's comparison by clearing its source position, and both run-time checks
   skip a call with none (`HeldKinds.java:89`, `Equalities.java:426`). **Already ruled, nothing to decide** (the
   user, 2026-11-30: "didnt we already rule that these should become runtime?"; yes): `AGENTS.md`'s equality rule,
   "Inside a function whose types the caller gives" (the user, 2026-11-27, "the split with compile error when we
   know"): a parameter declared `Any`, `Number` or the abstract `Date` is compared when the query runs, and "Types
   known only at run time ... carry their type beside the value; equal means the same type and the same value". So
   `p::same($x.day, $x.at)` and `p::sameN($x.n, $x.m)` answer false, as the same function given literals already
   does. The fix is not costly: the two columns' kinds are known when the query is planned (the lowering reads them
   today for `HeldKinds`), so a pair that can never be equal answers false with no work per row; the defect is only
   that a body's comparison over columns drops that type and falls back to SQL `=`. The orderings (`p::later`) follow
   the same run-time rule; probe the literal path's answer for `<` and match it.
2. **An enumeration value mapped from several source codes misses the empty-side rule** (the audit's finding 2, same
   probe, all three databases). With `CONTRACT: ['FTC', 'FTO']` over a nullable column:
   `filter(e | $e.type != p::T.CONTRACT)` drops the row with no type (Pure keeps it; legend-engine's `processNotIn`
   keeps it too), while `!= p::T.FTE` (one source code) keeps it; `project(c: e | $e.type == p::T.CONTRACT)` answers
   null for that row where Pure says false. The cause: `EqEnum` lowers the comparison to an `OR` of the source
   conditions, and `Equalities.emptySidesAsPure` and `EqNot.negate` recognise only a plain `=`.
3. **Part 2:** class instances, tables and mixed lists (parked on `claude/step-6b-next`), read against the code after
   phases 3 and 4 (`remaining-work` E).
4. **The wrong answers by database** (`remaining-work` D): DuckDB's 123 and H2's 416 places in the grid, ClickHouse's
   grid errors and its three parked dialect fixes (`claude/one-equality-parked`), Postgres's empty side bound as text.

## 8. Phase 6: lean SQL on every database

`docs/records/database-recheck-2026-11-26/START_HERE.md`: researched, nothing built; fourteen fixes ranked with
estimates (ClickHouse sends about 3.3 times DuckDB's SQL for the same channel A set). Its fixes touch only dialects
and list encodings, so it may run in a session of its own beside phase 5 if the user wants.

## 9. Phase 7: close

- **A guard for every rule `AGENTS.md` still marks "convention"** (step 10's other half): invariants 1, 2 and 4;
  invariant 3a's "no `toSql`, no SQL-encoding String field" half; invariant 5 (lazy loading has had no guard since the
  engine module's deletion); invariant 6; the six tenets ("until B5's guards"); the equality rule ("until B3 step 3").
- **`AGENTS.md` rewritten to what is true.** Sessions follow it as rules, and parts are now false (among them "two
  codes still, until step 6B" and the edition's "nothing after the typer can see it").
- **The scratch branches** (about 30: `claude/one-equality-*`, `claude/step-6b-*`, `claude/step-8-*`,
  `claude/slice7-*`) deleted or named as kept.
- Full rounds on every database, an outside audit, one pull request to `main`, the user's word (`remaining-work` G).

## 10. Open for the user

- Phase 1's design record (section 3), before anything is built.
- **The register rows with no ruling recorded: RULED** (the user, 2026-11-30: "Yes to recommendations"; each row of
  `docs/SEMANTICS_REGISTER.md` carries the ruling). Found by a text search, each row then read (`AGENTS.md`: "a row
  the user did not rule is a defect too"). The recommendation the user accepted:
  - *Accept as written:* S8 (legend-pure's type-inference quirk its own source calls a bug: not copied), S13 (external
    formats out of scope), S34 (older protocol JSON's variable types, agreeing in every sample), S125 (lite's Arrow
    columns exact where legend-engine's round or drop digits), S381 (a DuckDB test session single-threaded, so a body
    with two failing expressions fails the same way every run: G10), S382 (a Double's last digit by the operating
    system: the database computes it, tenet 1), S385 (lite answers with Pure's meaning where legend-engine refuses).
  - *Already ruled in substance, mark them so:* S25 (mixed Integer and Float arithmetic typed Float: the equality
    rule's "arithmetic keeps its typed promotion"), S384 (`toOne()` of an empty list raises Pure's error; legend-
    engine's door answers its own way, the user, 2026-11-20).
  - *Superseded, close it:* S17 (`splitPart` differing between DuckDB and H2): S426 (ruled 2026-11-26, "Yes match
    split fully") makes it Pure's on every database at lite's doors.
  - *Presentation, for step 8 to settle or record:* S121 (four print forms: a date's zone from a minute, an anonymous
    instance's id, an element's printed name), S390 (legend-engine's error envelope: lite writes legend-pure's
    sentence with no assert location or trace).
  - *Accept, with the small fix each names kept as a follow-up:* S391 (a missing database's wording at a query's
    accessor), S396 (the TypeScript host loses an Integer's digits past 2^53 in an error's text), S397 (a match
    failure prints a date literal as `<computed>`).
- `remaining-work` section 3's five (`is`; "the same JSON document"; `eq` over two Pairs or Lists, and `eq(1, 1D)`;
  the recorded `abs` inconsistency; slice 7's pins and its scratch branches).
- The build rebuild program (`docs/build-inventory/program/START_HERE.md`, October's Bazel rebuild and upstream bump,
  untouched since 2026-11-01) is still named "current work" in `AGENTS.md`'s standing documents. The user, 2026-11-30:
  "Ah eventually we want automated upgrade but later". So it is LATER work, after this plan (section 12): phase 7's
  rewrite of `AGENTS.md` names it parked, not current.

## 11. Kept so they are not lost

From `remaining-work` section 4: about sixty time-series words whose refusal check sits on rows a later filter drops;
the `map` guard's gap inside nested filters; step 8's decisions D7 to D10. And the lanes' known instabilities:
MariaDB channel B's list order; Postgres's `stddev` one unit in the last place (S421); the 15 DuckDB corpus tests
recorded as newly failing with PR #141 (14 `calendarAggregations` goldens, S131/S132; `testToSQLStringSplitPart`, S426).

## 12. Later, after this plan

- **The automated upstream upgrade** (the user, 2026-11-30: "Ah eventually we want automated upgrade but later"):
  moving to a new legend-engine or legend-pure release by moving the pins alone, reading only upstream's files. Its
  plan and research are October's build rebuild program (`docs/REBUILD_PROGRAM_2026_10_06.md`, section 0;
  `docs/build-inventory/program/START_HERE.md`, part 2, "the bump as a standalone piece"), to be read against the code
  as it is then before anything is restarted.
