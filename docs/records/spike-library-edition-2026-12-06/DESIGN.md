# Spike: a library per edition (theme L) -- the design, priced (2026-12-06)

Measure only. Nothing here is built. The branch `claude/spike-library-edition-f4703r` holds one prototype commit (the
prelude generator's demand tally and the edge-exclusion switch), never to land. Base: `main` at `bd53fe44`.

Marks: **[measured]** with the command in section 6; **[read]** from code; **[estimated]** a judgement, with its basis.

## 1. One screen

**Recommendation: (c), keep ONE library, frozen and guarded, plus the two cheap halves.** The halves are a guard that
the edge's Java adds no declaration (0 today, measured), and the deletion of the seven plan tables that nothing writes
(row D3, already priced). Keep (b) as the named next step, for functions only, if the user wants lite's code refused by
name earlier. Do not do (a).

Why, in five facts:
1. **The edge leak is already zero.** Excluding `com/legend/edge` from the generator's "Java demand" changes the
   generated library by 0 lines **[measured]**. The pull comes from the core's own Java (`Pure.java`, `PlatformTypes`,
   `SystemMetamodel`), which names 74 legend-engine declarations **[measured]**. So "Java demand limited to the core's
   product packages" buys nothing today. Its value is a guard that keeps it zero.
2. **Most upstream-only names are already refused for lite's code, later in the pipeline.** 11 plan, SQL and DDL text
   natives are refused by name (S427; `PlanHandles` at the type-checker). Effects and raw SQL (`executeInDb`,
   `setUpDataSQLs`, `createTempTable`...) are refused by kind on the product door (`planner.QueryDoor`, EFFECT and
   RAW_SQL). The 66 upstream natives in the prelude are declared but not implemented: a call fails at lowering
   **[read]**. A split, or a tag, mostly moves a refusal earlier and rewords it. It changes few answers.
3. **(a) collapses into (b) when editions mix.** The user's rule is that projects of different editions are typed
   together (`Editions`, by package; `EditionMixingTest`). A graph that holds legend-engine code and lite code needs
   the union of both libraries. "Lite's code cannot see this name" is then a check per piece of code, which is (b). So
   (a) costs (b) plus a library per edition, a boot layer per edition, and moving native signatures out of `Pure.java`.
4. **(b) fits the one-seam rule at zero cost in the guard's numbers** if it is one more static row in the edition
   package, called from the place that already calls `PlanHandles` and `PureOnlyTexts` (`Typer.doorsOwn`,
   `Typer.java:402-405`). Its honest limit: the type-checker sees calls, casts, `new` and `getAll`, but not a class
   property or a function signature (phase F, which reads no edition). Covering those means an edition read outside
   the type-checker, which B1b's zero rule forbids.
5. **The roster answers do not move under (b) or (c), by construction, not by a run.** The corpus runs at legend-engine's
   door (`Harness.CORPUS`, by default ENGINE), and PCT at legend-pure's by default. (b) changes lite's edition only.
   **Not run**, so not claimed as "nothing moved": the PCT lanes at lite's door and the core's own tests would move.

| | (a) SPLIT: a library per edition | (b) ONE LIBRARY, TAGGED | (c) ONE LIBRARY, FROZEN | Leak guard (any option) |
|---|---|---|---|---|
| **Buys** | Lite's build carries no upstream declaration. Lite's code naming one gets "unknown". | Lite's code naming an upstream-only function, or a type in a cast, `new` or `getAll`, is refused by name at TYPE. Upstream doors unchanged. | The upstream-only set can only shrink. A register row says lite's code can see the names. No behaviour change. | The edge can never add a core declaration. No behaviour change. |
| **Costs** | Per-edition boot layer and cache; the edge supplies library text; upstream native signatures leave `Pure.java` while their lowering stays; 107 sites in 33 core files re-done (census); every mixed graph needs the union anyway | A generated tag list (one TSV, about 160-200 rows); one reader in `compiler.spec.edition`; 3-5 call points inside the type-checker; the 36 unsure types ruled; tests moved | One guard test reading `prelude.pure` and `SystemMetamodel`'s tables, pins and one list file; one register row | 1 line in the generator, 1 test |
| **One-seam guard** (166 / 4 / 22 today) | +1 call from outside a hook's place at least (the boot layer, outside the type-checker); +1 hook type or method; a new ServiceLoader seam | 0 / 0 / 0 if it is a static edition row like `PlanHandles` **[estimated]** | 0 / 0 / 0 | 0 / 0 / 0 |
| **Edition-reads ledgers** | +1 or more read outside the compiler (boot) | 0 outside the compiler | 0 | 0 |
| **Answers moved** | Rosters: 0 expected if the edge supplies the same set to its doors. Lite's lanes and core tests: tens of files **[estimated]**. Mixed graphs: at risk | Rosters: 0 by construction (not run). PCT lite lanes: messages only where an upstream native was hit (now LOWER, would be TYPE). Core tests: up to about 40 files **[estimated]** | 0 | 0 **[measured: the generated file is identical]** |
| **Size** | L, 15-25 days **[estimated]** | M, 4-7 days **[estimated]** | S, 1 day | S, under half a day |

**Questions for the user:**
1. Keep ONE library (option c), with a guard that pins the upstream-only set to shrink only and a register row that
   lite's code can see those names? (Recommended.)
2. Add the leak guard: the generator's "Java demand" never reads the edge's Java (0 declarations move today)?
3. Delete the seven plan tables that nothing writes (D3: 7 declarations and 1 function go; nine failing tests change
   from a refusal by name to "unknown function"; the system store's load is 21 statements shorter)?
4. Later, if wanted: (b) for FUNCTIONS only, that is, lite's code calling an upstream-only function refused by name
   where it is typed? It needs your ruling on the 36 "unsure" types first (connections, JSON, lineage, test-data
   generation).

## 2. What the library is, re-measured

- 687 declarations in `prelude.pure`: 240 from legend-engine, 447 from legend-pure **[measured]**. This matches the
  census. By kind: legend-engine has 164 classes, 10 enums, 30 profiles, 2 functions and 34 natives; legend-pure has
  321, 13, 13, 68 and 32.
- **Why each of the 551 types is in** (the prototype's tally, the generator's own sets) **[measured]**:

  | origin | named by the core's Java | named by the system store | legend-pure platform root | engine profile (rule 4) | engine native signature | closure |
  |---|---|---|---|---|---|---|
  | legend-engine (204) | 59 | 15 | -- | 30 | 8 | 92 |
  | legend-pure (347) | 68 | 66 | 213 | -- | -- | -- |

  Of legend-engine's 59 Java-named types, about 20 are the product's own (TDS 11, the relation helpers, JSON 8 is
  unsure). The 15 named by the system store include the 7 plan classes behind the dead plan tables.
- **The edge's Java names 4 library names** (`AggregationAwareActivity`, `Relation`, `Any`, `Variant`). The product's
  own Java names all 4 too **[measured]**. With the edge excluded, the generated file is byte-identical **[measured]**.
- **The system store:** 33 tables. The 7 plan tables (`plans`, `plan_nodes`, `plan_template_functions`,
  `plan_function_parameters`, `plan_node_closure`, `plan_connections`, `plan_connection_sqls`) have no writer on main
  (`MetamodelSeeds` gives them none; `PlanRows`' javadoc: "no plan handle is answered now") **[read]**. Their mapping
  is still built (`SystemMetamodel.planSets`, `PLAN_NODE_KINDS`, `CONNECTION_KINDS`, `DATASOURCE_KINDS`, 7 joins).
  A table is reached only through its mapped class, so tables follow their classes under every option.
- **What the core names:** 75 uses of the upstream constants in 30 files outside the edge, for a narrower set of
  constants than the census's (107 in 33 files) **[measured]**.

## 3. The options

### (a) SPLIT: an edition has a library

**Design.** The boot layer becomes one per edition. The core's holds lite's and the platform's. The edge supplies
legend-engine's and legend-pure's extra declarations, as library text held like the timeseries library
(`Compiler.compileModel(model, library)`, a layer compiled once and held). Pure-only natives leave `Pure.java`.

**What it buys.** A lite-only build has no upstream declaration. Lite's code naming one gets "unknown type" or
"unknown function".

**What it costs.**
- `Compiler.boot()` becomes per edition. Its cache key, and every graph's join, take the edition. That is an edition
  read in the compiler's root, outside the type-checker: +1 call from outside a hook's place, and against B1b's zero rule.
- The edge needs a way to hand a library to the core: a new method on `EditionRows` or a new ServiceLoader seam. Either
  way it is +1 hook method or type (`ServiceLoaderSitesTest`, `OneSeamScoreboardTest`).
- The upstream natives' signatures live in `Pure.java` (the 1,020-overload catalog), not in the prelude. Moving them
  means the edge declares signatures while the core keeps their lowering and the test road keeps running them
  (`executeInDb`, `setUpDataSQLs`): the core implements functions whose declarations it no longer owns.
- The census's 107 sites in 33 core files, most of them the core refusing or reading through these names, are re-done.
- **Mixed editions defeat it.** A graph with code of two editions needs both libraries loaded, so the per-code check of
  (b) is still needed. (a) is (b) plus everything above.

**Risk.** Corpus models that name engine classes the prelude supplies today (the 128 "T4 receipts") must get them from
the edge's library at the corpus's door; a missed one is a roster failure. Size L, 15-25 days **[estimated]**.

### (b) ONE LIBRARY, TAGGED

**Design** (against B1b's end state: every edition read inside the type-checker, a guard on imports of
`compiler.spec.edition` after it).
- The generator writes one data file beside `native-claims.tsv`: each upstream-only FQN, with the editions it exists in.
  The rule is the census's: legend-engine's declarations, minus a named product list (TDS, the relation helpers,
  `AlloySerializationConfig`), plus legend-pure's PCT harness packages. The 36 unsure types need a ruling first.
- One static reader in `compiler.spec.edition` (say `LibraryEditions.admit(edition, call)`), an exhaustive switch over
  the three editions, as `PlanHandles` and `PureOnlyTexts` are. Lite's edition refuses by name. legend-pure's and
  legend-engine's admit.
- It is called where `PlanHandles` is (`Typer.doorsOwn`), and at the type-checker's few type-naming nodes: a cast, a
  `new`, a `getAll`. Code the library itself declares (the prelude's bodies, the system store's 35 functions) is
  exempt, because it is typed in the caller's edition (`Editions.of` falls back to the admitted edition).

**What it buys.** Lite's code calling an upstream-only function, or naming an upstream-only type in a body, is refused
by name at TYPE. Today the same code fails at LOWER ("not implemented"), at the planner (`QueryDoor`'s EFFECT and
RAW_SQL), or not at all for a type in a cast. legend-engine's and legend-pure's doors lose and gain nothing.

**What it does not cover.** A class property or a function parameter of an upstream-only type in lite's model.
Those are compiled in phase F, which reads no edition. Covering them means an edition read outside the type-checker.
Stereotypes are not typed either: the PCT bodies' `<<PCT.test>>` stays visible to lite's code, which is what PCT's
lanes at lite's door need.

**Guard numbers.** 0 / 0 / 0, and 0 edition reads outside the compiler, as long as it is a static row of the edition
package and not a hook the edge implements **[estimated: `PlanHandles` is the precedent and is not one of the 22 hook
types]**. It depends on B1b in one way: B1b's import guard must count the new row as inside the type-checker.

**Answers moved.** The rosters run legend-engine's door (corpus) and legend-pure's (PCT): 0 by construction, not run.
Lite's edition moves in three places:
- the PCT lanes at lite's door: the wording and phase of refusals that are refusals already;
- the core's tests that name these functions in lite's edition. Files that name them **[measured]**: `executeInDb` 6,
  `setUpDataSQLs` 7, `generateTestData` 7, `router::execute` 6, `withFeatureFlags` 5, `scanRelations` 2. Some run at
  an edge door. Up to about 40 files **[estimated]**;
- the server's lite routes.

**Size.** M, 4-7 days **[estimated]**: 1 day generator and data file, 1 day reader and calls, 2-4 days test moves and
register rows, plus the user's ruling on the unsure set.

### (c) ONE LIBRARY AS TODAY, frozen

**Design.** One guard test (core guards):
- it reads `prelude.pure` and pins the legend-engine declarations (240) and the upstream-only list (a checked-in file of
  about 160-200 FQNs);
- it reads `SystemMetamodel`'s tables and pins them (33).

All pins are shrink-only and move up only on the user's word, as every ledger does. One register row records that
lite's code can see legend-engine's and legend-pure's declarations, and how each kind already fails: S427 by name, an
effect at the product door, an unimplemented native at lowering.

**What it buys.** The set cannot grow by accident: a new engine profile upstream, a new Java name. "No guard reads the
library file or the tables" is closed. No behaviour changes.

**Guard numbers** 0 / 0 / 0. **Answers moved** 0. **Size** S, 1 day.

### The generator's leak, priced alone

- **Change:** the generator's Java-demand scan skips `com/legend/edge/` (1 line), and a test asserts it does.
- **Effect today:** none. The generated library is byte-identical **[measured]**.
- **Value:** the edge can never put a declaration into the core. That is the user's catch, closed for the future.
- **Size:** under half a day. 0 / 0 / 0.

"Limited to the core's product packages" more widely (dropping `Pure.java`'s upstream natives from demand) is not
cheap. It removes declarations that the corpus and PCT models need through the closure, and is in effect option (a).

## 4. Where this depends on other work

- **B1b** (`claude/build-theme-e-b-f4703r`): (b) assumes its end state, with every edition read inside the type-checker
  and a guard on imports after it. (a) would break that rule. (c) and the leak guard do not touch it.
- **PlanStyle** (`claude/build-planstyle-delete-f4703r`): no overlap found; none of the options touch plan styles.
- **D3** (the seven plan tables): independent, and cheaper once B1b lands, since nothing reads the plan classes.

## 5. What was not done

- No corpus or PCT run. The "0 by construction" for (b) comes from the harness's door table
  (`compat/Harness.java`: `CORPUS` by default ENGINE, `PCT_*` by default PURE), not from a roster diff.
- The 36 unsure types are not re-classified. The upstream-only list in this spike is the census's, re-derived by
  package prefix: 213 FQNs including functions, 166 types, which is wider than the census's 156 because it does not yet
  take out the unsure connection kinds (`RelationalDatabaseConnection` among them).
- The core-test counts for (b) are file greps, not a prototype run.

## 6. How each number was measured

- Declarations by origin: a parse of `prelude.pure`'s `###Pure` headers and declarations (script in the session's
  scratchpad, `decls.py`): 687, of which 240 are legend-engine's.
- The demand tally and the edge leak: the prototype commit on this branch prints the generator's own reason for each
  type (`[spike-tally]`). Then `bazel build //spec:gen_prelude`, once as committed and once with `com/legend/edge/`
  skipped. Each time the output was compared with `diff bazel-bin/spec/generated/com/legend/builtin/prelude.pure
  core/src/main/resources/com/legend/builtin/prelude.pure`: the baseline reproduces the committed file, and the edge
  exclusion gives 0 lines of difference.
- The edge's library names: the FQN tokens on non-comment lines of `core/src/main/java/com/legend/edge`, intersected
  with the prelude's declarations, against the same for the rest of `core/src/main/java`.
- Constant uses: `grep -rEn` for `PlatformTypes.(EXECUTION_PLAN|SCAN_*|EXECUTE_IN_DB*|SET_UP_DATA_SQLS*|TO_CSV*|
  ROUTER_EXECUTE*|EXECUTE_LEGEND_QUERY*)` and `NativeFn.(Handle|JavaRoutine|DdlStatement|ContextOption|PlanWrapper|
  ObjectReference|Carrier)` outside the edge: 75 in 30 files.
- Test files: `grep -rlF '<name>' core/src/test test-runner/src/test`.
