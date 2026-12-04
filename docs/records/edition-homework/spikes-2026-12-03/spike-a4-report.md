# Spike A4: what is left of `PlanStyle` (2026-12-04)

Throwaway code; the product is the answer. Branch `claude/spike-a4-style-f4703r`, base `ef1c129` (the head of
`claude/c07-wip-z7trsb`), code `f1d1ba8`. Nothing of spike A1 ported: the H2 setup SQL translation stays a dialect the
harness supplies (the user's direction).

## Answer: PARTIAL

`PlanStyle` ends as connection data plus ONE named part that is not data, its SQL writers.

1. **`twoForm`:** one kind, `planner.Edition`, asked at one site (`PlanEnv.edition`) for one check
   (`refuseAnothersEdition`, called from `ProductStatements.prepared` and `TestPlanner`). It was a check that a query
   was typed in the edition of the style it is planned in. The type-checker already holds the edition, set by the
   door that types the code (`TypedQuery.inEdition`). Deleted: `twoForm`, `TWO_FORMS`' entry, `planner.Edition`,
   `LiteEdition`, `PureEdition`, `EngineEdition`, `PlanEnv.edition`, `refuseAnothersEdition`. No leftover.
2. **The dialect:** not chosen by connection data alone. The product's per-database plug-in point (`exec.Connectors`,
   `ServiceLoader`) refuses two plug-ins for one database, so a harness DuckDB registered by a name the door writes
   would be a hook under another name (checklist lines 1, 2, 6). Built instead: `PlanStyle.Writers`,
   `(type, h2Settings) -> SqlDialect`, a NEW instance per use; the product's `Databases::dialect` (a new overload, H2
   given the connection's settings), the harness's `HarnessText::writer` (its DuckDB and Postgres, else the
   product's), registered once in `HarnessText`'s two constants. `Writers` IS a hook, named so it is counted.
3. **What is left:** `record PlanStyle(List<Setting> h2Settings, String objectReferenceConnection, Writers writers)`;
   `PRODUCT = (H2.PRODUCT_SETTINGS, "", PRODUCTS)`; `PureText.UPSTREAM = PURE_V1 = ENGINE_TESTS`, one value.

## Measured

- Corpus: DuckDB 2,277 / 279 / 7, H2 2,148 / 414 / 7. The three rosters and every failure message are identical to
  `spike-baseline`.
- PCT channel B on DuckDB at legend-pure's door, all five suites: PASS against the committed ledgers.
- Verdicts moved: none.
- `OneSeamLedgerTest`: hooks 33 -> 32, call sites 294 -> 277 (`PlanStyle` 17 and `planner.Edition` 1 gone;
  `PlanStyle$Writers` new, 1 call). The ~17 planner calls of `PlanStyle.dialect` still reach the harness's writer
  through that instance method, which the guard does not follow.
- Guards red (none re-pinned): those on the deleted style mechanism (PlanStyleSurface, HookLambdas, HookRuling,
  UpstreamBranches, ProductFormsUseTheirArguments, the planted-style bites, SystemOneEditionFinishLine,
  SystemEditionReadsLedger, SystemDoorInputsRegistry, GuardNamesExist, CoreContractLedger 1366 -> 1365); and small
  placement faults of the spike's own (DialectBoundary core and system, SystemDialectLeakRatchet,
  SystemDialectOwnerExclusivity).

## Follow-up: the VALUE form (the orchestrator's steer; not built)

**Asked:** no `Writers` at all; the record carries the dialects themselves, a map from `DatabaseType` to a `SqlDialect`
instance built once where the door builds the record (the harness's map with its DuckDB and Postgres replaced by its
subclasses), the planner's one read a lookup, a missing type refused by name.

**Why not, today:** a map of instances SHARES them across every statement of a run and every thread of the server, and
the product's dialects hold writing state on the instance:
- `AnsiSqlRenderer.inlineMode` (field at :2500, set and restored at :116 and :2489);
- `Snowflake.fresh` (:436);
- the per-render counters in `ExplosionMarkers` (:167) and `MongoDbPipeline` (:56).
The code's own rule: "one dialect per use ... a dialect keeps state while it writes, so none is shared statically"
(`DuckDbHostOperations`:30, `EffectPlanner.refereeDdl`). On one thread, `inlineMode` is restored after each use, so
DuckDB and H2 would probably pass the corpus by luck of ordering; the server's concurrent planning and Snowflake's fresh
names would not. Not measured: the form is not correct, by the stop rule.

**Conceded:** my second objection does not hold against the map. A statement routed to the system catalog is written in
the catalog engine's dialect (`PlanMaker`:430, `SystemCatalog`:38, `SystemRoutes`:32 and :70,
`BodyDriver.withTarget`:182), but that engine is another database type, which a map keyed by type covers.

**Judgement (checklist line 1):** once a dialect is a value, the map is the plainer and truer form. A map from type to
dialect has nothing to implement; the one thing that differs by who is asking is then the harness's subclass of the
product's own dialects, which `AGENTS.md` already names and allows. `Writers` is a new interface whose whole purpose is
to let the harness vary behaviour, exactly what line 1 describes, and it hides the subclass one level deeper. But until
a dialect holds no writing state, the map is not "the same hook hidden as data": it is a latent sharing defect, worse
than `Writers`.

**The order, recorded as a follow-up outside this program:** (1) the product's dialects made stateless (their writing
state into the per-render `SqlWriter`; four classes; measured on every lane, Snowflake included); (2) then
`PlanStyle(h2Settings, objectReferenceConnection, Map<DatabaseType, SqlDialect>)`, and `Writers` goes (the guard: 32 ->
31 hooks; the subclass keeps `SqlDialect` and `AnsiSqlRenderer` counted, the layer question for the user and build 5).

**The one thing that differs by who is asking, plainly:** `compat.HarnessText.DuckDb` extends `sql.dialect.DuckDb` and
`compat.HarnessText.Postgres` extends `sql.dialect.Postgres`, each overriding ONE arm, `raw(statement, writtenFor)`
(translation through `RawSqlBoundary.translated`). Product call sites reaching the dialect types: 125 from outside by
the scoreboard at `6e8cd3b0` (`SqlDialect` 112, `AnsiSqlRenderer` 11, `DuckDb` 2, `Postgres` 0); `raw` itself is called
from 3 places (`CsvSeed.Step.Sql#runOn`, `EffectPlanner#statements`, the `SqlSource.RawSql` arm), and every other call
reaches the subclass only because it is the dialect in hand.
