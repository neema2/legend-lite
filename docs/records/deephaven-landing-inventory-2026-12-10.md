# What the Deephaven branch changes on `main`: the inventory (2026-12-10)

**Why this exists.** The user, 2026-12-10, after the landing design's audit failed (PR #209) and asked "Why do we keep
changing the plan? What's the real worry": "Yes" to one inventory, from the files, of everything
`claude/deephaven-3-browser` changes on `main`, before any slice is drawn. The slice order is derived from this page,
never the other way round.

**What was compared.** The merge-base `8348b1f9` (what `main` held when the branch last merged it) against the branch
at `506cc31f`: 489 files, 201 added, 288 modified, none deleted. `main` has moved 20 commits since; they overlap the
branch on six CI files only (`gates/BUILD.bazel`, `gates-run.yml`, the four shard maps). The clone is shallow: the
branch's history before 2026-11-15 is squashed into `1a9707de` ("Deployment design: the end-to-end example ..."), so a
change older than that is dated by its code's own notes, not by a commit.

**How.** Four reads in parallel, each from the refs alone: the stress corpus's expectations; every test that exists
on `main` and changes; every changed path of `core/` that `main` already runs; the same outside `core/`. Plus the pins,
the register, the rule texts and the new mechanisms. Nothing below is from memory.

**Classes.** **R** ruled: the user's words are on record (cited). **U** unruled: an answer, error, refusal or
something a person sees changes for a program `main` already runs, or a new difference from upstream, with no ruling;
each is a merge-flow §2 escalation. **D** needs a design: a mechanism or a change to a ruling. **X** a defect to fix.
**A** additive only: reached only through a construct `main` does not have.

## 1. Answers `main` already gives that change (core)

| # | What changes | Where | Reach | Class |
|---|---|---|---|---|
| 1.1 | `take`/`drop`/`slice`/`first` before a projection through a to-many property counts the class's objects, not joined rows: `Person.all()->sortBy(..)->take(1)->project(name, addresses.city)` gave 1 row, now 2 | `resolver/CutBeforeFanOut.java`, `StoreResolver.java:3311-3407` | every database | U (Pure's meaning; no row) |
| 1.2 | A reducer under a cast (`$y->corr()->toOne()->cast(@Float)->round(4)`) lowers; `main` failed | `lowering/Lowerer.java:2578-2635` | every database | U (was an error) |
| 1.3 | `sortBy(..)->reverse()` on a class query plans as the descending sort; `main` raised an internal error | `resolver/ClassSorts.java:40-51` | every database | U (was an error) |
| 1.4 | `asOfJoin` over two class (mapped) queries resolves; `main` refused it by name | `StoreResolver.java:650` | every database | U (was a refusal) |
| 1.5 | A key widened through a join (a second sibling hop off a routed union or a filtered mapping); `main` failed. No unit test: only the stress corpus pins it | `resolver/StackBuilder.java:1895-1910` | every database | U, and a test is owed |
| 1.6 | A class-typed property read as a value (`$a.person.firm == ...`): MappingResolutionException "not mapped" becomes NotImplementedException "an instance of a class ... not supported yet" | `resolver/Substitution.java:2639-2647` | every database | U (error kind and text) |
| 1.7 | `include Ingest x::Y` in a `###Relational` store is read; `main` dropped it silently | `model/FromProtocol.java:139-146` | every database | U (silent drop becomes a read) |
| 1.8 | A data space's `mappingProvider` is checked (must name a data product); `main` parsed and dropped it | `NameResolver`, `ModelIntegrity`, `DataSpaceDefinition` | every database | R (`data-product-shape`, the user, 2026-11-15) |
| 1.9 | SQLite connections written and read as JSON; `main` refused | `ConnectionEmitters.java:203-214`, `DatasourceReader.java:27` | SQLite | R (`docs/ONE_CONNECTION_DESK_2026_10_28.md` D1, the user, 2026-10-28) |
| 1.10 | Two refusal texts list four more database types (Deephaven, Kafka, Files, Simulated) | `Databases.named`, `FromProtocol.java:741` | every database | U (text only) |
| 1.11 | H2 writes `timeBucket` (DATEADD/DATEDIFF from the epoch); `main` refused. 11 PCT and 7 lane tests now pass | `sql/dialect/H2.java:850, 890-930` | H2 | U (Pure's answer) |
| 1.12 | H2 `maxBy`/`minBy`, aggregate and window, run (`ARRAY_GET(ARRAY_AGG(..) FILTER (..), 1)`); `main` sent ARG_MAX, which H2 2.5.252 lacks. 2 PCT and 6 lane tests now pass | `H2.java:1226-1277` | H2 | U (Pure's answer); and a pin up, §4 |
| 1.13 | DuckDB computes a repeated subtree of 50+ nodes once, as a helper column; the SQL changes, the answers should not. Unproven: whether a LIMIT or the order of two raises can differ | `DuckDb.java:972-1056`, `SharedSubtrees.java` | DuckDB | U (SQL only; one unproven edge) |

## 2. What a person sees that changes (outside core)

| # | What changes | Where | Class |
|---|---|---|---|
| 2.1 | Query's config: `projects[]` deleted; projects come only from the model home's `depot` and a `releases/` index; Query refuses to boot without `depot`. No Query test pins it | `query/src/app/context.ts:54`, `query/demo/*` | R (ONE_CONNECTION D5, 2026-10-28); a test owed |
| 2.2 | Query's Version picker shows for every project | `query/src/ui/editor.ts:100` | R (D5); unpinned |
| 2.3 | DataCube's config: `projects[]` deleted; `depot.releases`, `vault`, `contexts`; saved queries open through the model home only; a project shows as `g:a:v` | `datacube/src/services/sources.ts`, `demo/page-config.ts` | R (D5) |
| 2.4 | Bundles: DataCube start 440,594 -> 451,906, engine page 426,192 -> 435,105, widget 454,563 -> 464,160 bytes; three chart budgets raised. Not measured: the planner and SDLC wasm, which now carry Deephaven planning and released versions | `datacube/test/bundle-budget.test.ts` | R (D12, 2026-12-10, "Bundle yes"); the wasm sizes owed |
| 2.5 | DataCube's menu: Open, Save, Save As, Share, Create always listed, greyed where unavailable; a new "Open With" | `datacube/src/app/datacube-app.ts:86, 636-641` | R (the user, 2026-10-29, "greyed out") |
| 2.6 | Open's examples no longer filtered by project: the markets example is offered where it cannot open; a "trading desk" example first; Candlestick and News feed tiles | `datacube-app.ts:1350`, `charts-gallery.ts:120` | U (an example that fails to open) |
| 2.7 | A chart on a sheet not shown runs no query until shown. Unproven: whether an export asks for its picture | `cube-page.ts:2553`, `chart-panel.ts:582` | R (the user, 2026-10-26) |
| 2.8 | Intraday grains (second, minute, 5/15/30 min, hour) in the grid's and chart's period menus and Python's `Grid.grain`; refused on a StrictDate | `menu.ts:578`, `calc-presets.ts`, `grid-presets.ts:46` | A, on 1.11 for H2 |
| 2.9 | **Chart Properties shows "Labels:" and "Turn labels:" twice** (main's `labelFields` at `chart-form.ts:427` and the branch's `lookFields` at `:442`, both under `looks`): a merge defect | `datacube/src/ui/chart-form.ts` | X |
| 2.10 | New chart kinds and options; a page saved with them is refused by an older DataCube | `chart-spec.ts:762` | A (K3-K15) |
| 2.11 | Heatmap labels and hover use the column's grid format | `chart-option.ts:440` | U (what a person sees) |
| 2.12 | Threshold layers bounded (fixes ECharts 6 gradients) | `chart-option.ts:1236` | U (a fix; K14) |
| 2.13 | App windows take focus when opened | `app.ts:5376` | U (A1) |
| 2.14 | A tree's levels fetched concurrently. Unpinned | `treeview.ts:189` | U (N1); a test owed |
| 2.15 | Format code `ss.000` writes the fraction; the grid redraws on a height change; an undeclared runtime refused by name; a reopened saved grid reads its query twice (cost unproven) | `format-code.ts:154`, `grid.ts:387`, `browser.ts:161` | U |
| 2.16 | SDLC/Depot with `--releases`: released versions listed first, 409 at a released version's coordinates, a workspace made from a released version. No register row for lite's own SDLC extension | `sdlc-server/.../Sdlc.java:233, 1196` | R (D5); a row owed |

## 3. The stress corpus's expectations

About 1,600 expectations of tests on `main` change, and every one is a **choice, not a correction**: the old answers
were right for the old data and queries.
- **Why:** the trader screens grew the model (`Rfq`, `MarketTrade`, `NewsStory`, quote sizes, nine associations,
  `Equity_Instrument` mapped, `tape.py`'s market day); the seed, regenerated by unchanged code, shifted (the clone book
  `BK-CREDIT-SP1` gone, a trader clone `TRD-002-SP1` added, generated values one step); the generators re-picked
  paths. The milestoning filters (latest version on 26 class mappings) change no answer.
- **Counts:** about 1,120 same-query answers changed (94-fanout 1,061; 99-unreached 48; 99-m2m 5; 94-gap, 99-relmap 3
  each; 99-vocab 2; 92-services, 99-mapping-tests 1 each); 428 tests re-picked their query; 4 services removed
  (`AA_TraderCounts`, `D_CorporateActionDense`, `SP_defClearedTradeEmpty`, `SP_defDailyPnLEmpty`).
- **New files:** `29-desk-sources.pure` (nine ingests; needs the ingest grammar, no Deephaven); `99-trader-services.pure`
  (26 services over the market day: `wavg`, `maxBy`/`minBy`, statistics, windows, `timeBucket`, `ema`, as-of joins;
  unverified: `TF_TapeEma` refused on H2).
- **Class:** U, as one item: the user rules on the corpus change as a whole. An alternative that moves nothing: keep
  `main`'s generated files and add the market day as new files only.

## 4. Pins, guards and ledgers

Every move carries a dated note unless said. Up-moves without the user's word:
- **lean SQL baseline, H2 TypedGroupBy 18,617 -> 18,840 characters (up)**, against "the SQL size pins only go down";
  justified in commit 17aa7f34 only (ARG_MAX fails on H2). U.
- **spec generator ratchet `implementation.kinds.Intrinsic` 846 -> 847 (up)**, with no note in the file (commit
  ac48bfaf only). U, and a note owed.
- **Unproven user's word:** ArchitectureTest's 28 boundary entries for DeploymentPlanner, IngestPlanner and
  IngestTopics; JavaEvalLedgerTest's rows for DeploymentPlanner and DataProducts; one-api-ledger's L1_GRID and
  L1_ROUTES 5 -> 6. U.
- With a ruling or a dated design note: DialectBoundaryTest (Databases 15 -> 21, connection grammar 12 -> 16, ...),
  PlatformNamesGuardrailTest 188 -> 201, NativeCatalogGovernanceTest LITE_SURFACE 10 -> 11 and CatalogUpstreamDiffTest
  186 -> 187 (both `ema`, R 2026-10-25), FixtureWriteCensusTest 951 -> 960, PlannerSurfaceTest (the two new doors, the
  user's go 2026-11-14, 2026-11-16), the parser-equivalence census and ratchets (OWN_CORPUS §15, §16), the bundle
  budgets (R D12; their in-file notes still say "await the user's word": stale), SystemOneEditionFinishLineTest (R).
- Narrowed: ConnectorsTest, ConnectionWireTest and ReservedNamesGenerationTest loops skip databases no query runs on;
  only Kafka, Files and Simulated drop out.
- Untouched: OneEqualityLedgerTest, OneSeamLedgerTest. No test deleted, disabled or skipped.

## 5. The register and the rule texts

- **Twelve new register rows.** Nine record the user's words. **Three do not:** `batch-milestoned-columns`,
  `ingest-column-types`, `ingest-function-dataset` (U). **Kafka has no row at all** (U). S48 says Deephaven's target
  is "not built yet" (true on `main`, false once the dialect lands).
- **`docs/TENET_CHARTER.md` A3 and `docs/decisions/the-invariants.md`** gain the run side's sentence (R, 2026-11-16),
  but both name `DeephavenSteps`, the packed steps inside one statement that the run-side ruling's 2026-11-17
  correction and the plan's D5 say are deleted. The sentence is ruled; its "Code:" is not. D.
- **Licence.** `DEEPHAVEN_START_HERE.md`'s rule (the user, 2026-10-24: nothing reaches `main` before the licence
  answer) is answered: the user, 2026-12-10, "We had license discussion and got DeepHaven to release the proto as apache
  2". The proto pin is still 42.7, from before the Apache release (v42.9, 2026-11-11), and D8 (who may define an input
  table's schema) is open.

## 6. New mechanisms

- **Grammar:** the `###Lakehouse` and `###DataProduct` sections; Kafka, Files and Simulated connections; `include
  Ingest`. R (§2 of the plan's rows), Kafka U (no row).
- **The function `ema`** (`SqlAgg.Fn.EMA`, the one new SQL-tree function). R.
- **The planner's browser door:** `deephaven(op)` with `topics`, `plan`, `holds`, `validate`; `ingestPlans`. R in part
  (PlannerSurfaceTest cites the user's go of 2026-11-14 and 2026-11-16); its shape is D2's and D5's to settle. D.
- **The Deephaven statement:** a `legend-deephaven-steps` document inside one statement's text, with the plan format's
  version still 62. Ruled out (RUN_SIDE §2 corrected 2026-11-17; plan D5). D.
- **The layer `deephaven_wire`** and the package `com.legend.deephaven`; the planner reaches it. D (with D5, D6).
- **Build:** `@embedded_deephaven` (the server, test only) and `@deephaven_proto_jar` 42.7 (test input). R (DH11),
  the pin's version D (D6/D7).

## 7. Defects and debts found on the way

- **X** Chart Properties' duplicated label controls (2.9): a merge defect.
- **Owed tests:** 1.5 (the key widened through a join), 2.1 (Query's config), 2.14 (concurrent tree levels).
- **Owed measurements:** the planner and SDLC wasm sizes (2.4).
- **Owed notes:** the spec ratchet's 847 (§4); the bundle notes' stale "await the user's word" (§4).
- **Unproven:** 1.13's LIMIT and raise ordering; whether `ema` as a bare name shadows a user function named `ema`;
  2.7's export of an unshown chart.

## 8. What goes to the user, once

1. **Core answers (§1, all databases):** 1.1 the cut counts objects; 1.2-1.4 three errors or refusals that now answer;
   1.5 a failing query that now answers; 1.6 a new error kind and text; 1.7 a silent drop that now reads; 1.10 two
   refusal texts. Each moves a program `main` runs today.
2. **H2 (1.11, 1.12):** 13 PCT tests pass with Pure's answer; the TypedGroupBy size pin rises 223 characters.
3. **DuckDB's shared subtrees (1.13):** the SQL changes; the answers are expected not to.
4. **The stress corpus (§3):** about 1,600 expectations, all choices, or keep `main`'s files and add new ones only.
5. **DataCube and Query (§2):** what a person sees: 2.6 an example offered where it fails, 2.11-2.15.
6. **The register (§5):** three rows without the user's words, and Kafka's missing row.
7. **Pins up (§4):** the lean SQL +223, the spec ratchet 847, and the unproven ledger and boundary entries.
8. **Designs owed:** D5 (the kept base, and what replaces the packed steps; A3's and invariant 3's "Code:"), D6/D7
   (the wire and an Apache-licensed proto pin), D2 and D4 (DataCube on lite API v1), D8 (input-table schemas, before
   any write reaches Deephaven).

## 9. The general fix wave (2026-12-11)

The user, 2026-12-10: "Start the general fix wave, if they fix bugs or make things better we should just do them".
§1's general fixes land on `main` alone, one PR each, off `main`:

| PR | Items | State, 2026-12-11 |
|---|---|---|
| #212 | 1.11, 1.12 (H2 `timeBucket`, `maxBy`/`minBy`) | its third audit round running: the first failed on four must-fixes, the second on a computed quantity (now refused on H2: only an integer literal of at least 1 is spelled) |
| #213 | 1.2 (a reducer under a cast) | its third round passed; `run-heavy` on its head; a third round was needed, so it merges on the user's word |
| #214 | 1.1, 1.3 (the cut counts objects; `sortBy->reverse`) | its audit passed; the should-fix round pushed; waits on the user's ruling of a register row, `class-cut-before-project` (legend-engine raises on the shape; lite answers Pure's way) |
| #215 | 1.4, 1.6 (an `asOfJoin` of class queries; an instance compared as a value) | its audit running |

- **1.5 (the key widened through a join) is not in the wave.** No shape on `main`'s models reproduces it (five shapes
  of sibling hops off a `~filter`-ed class, one and two hops deep, answer on `main`): it is needed with this branch's
  latest-version filters across the stress model, and lands with them, its test the stress corpus or a unit test then.
- **This branch carries 1.2's first version**, which regressed a reduce body with an `if` beside a reducer (#213's
  first audit). #213's version is one guarded arm in `Lowerer.overReducers`; at this branch's next merge of `main`,
  `main`'s `overReducers` wins and this branch's walker goes.
- 1.13 (DuckDB's shared subtrees) waits on its LIMIT and raise-ordering edge being shown first.
