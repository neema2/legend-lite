# Deleting PlanStyle: the map, and two decisions before building (2026-12-06)

The build: delete `database.PlanStyle` (the user, 2026-12-06 ~22:00Z: "agree on b - lets delete the code and remove that
from going through all the pipleine at all!"). Branch `claude/build-planstyle-delete-f4703r`, from
`claude/build-theme-e-a-f4703r` at dd6255a4. **Status: both decisions RULED (below), the build under way.**

## The map

**What it is.** `PlanStyle(settings, objectReferenceConnection)`, two values minted twice:
- `PlanStyle.PRODUCT` = (the product's settings, `""`);
- `PureText.EDGE_CONNECTION` = (H2's `MODE=LEGACY`, `DEFAULT_NULL_ORDERING=HIGH`; legend-engine's test connection as
  its connection JSON in GMT).

**Its two reads, and only two:**
1. `style.dialect(type)` = `Databases.dialect(type, settings)`: the dialect a statement is written in, with the session
   settings it declares on the plan's target (`ExecutionPlan.DatabaseSettings`, which exec compares with the session's,
   `JdbcStatements.verifySettings`). Read at `PlanEnv.of`, `PlanAllocations`, `PlanMaker.decide`, `SystemCatalog`,
   `SystemRoutes.Route.dialect`, `TestPlanner` (2), `BodyDriver` (2), and `PureText.dialect`.
2. `style.objectReferenceConnection()`: the connection segment of a graph fetch's object reference
   (`PlanEnv.configure` -> `Lowerer.withObjectReferenceConnection` -> `SnapshotEnvelope.asorWrap`), written by the
   DATABASE into the reference's base64 text (`objectReference` of each graph-fetched object). Read back by the product:
   `resolver.ObjectReferenceDecode` decodes a reference to its keys (`objectReferenceIn`). Plus `Compiler.java:956`
   (PRODUCT's, for the root lowering).

**Where it travels (the parameter):** main code, 28 files, 118 code lines:
- core: `Compiler`, `TypedQuery` (5 entries take a style), `Execution` (2), `PlanEnv`, `PlanMaker` (12 signatures, 10
  reads of `state.style()`), `ProgramState`, `ProductStatements` (7 signatures), `OutputPlan`, `PlanAllocations`,
  `SystemCatalog`, `SystemRoutes`, `Lowerer`, `AsorRef`; the edge's `PureText`, `PureV1Routes` (3), `HostAnswers` (2),
  `EdgeServer`, `Presenter`, `PureEditionRows`.
- the test runner: `ExecuteOptions.withStyle`, `PlanningOptions` (field, constructor, `withStyle`), `TestDoor` (4),
  `TestPlanner`, `TestKinds` (8 passes), `GeneratedTestData` (3), `JudgePlans` (2), `DatabaseAsserts`, `BodyDriver`
  (2), `UpstreamPlans`, `AssertErrorNative`.
- compatibility: `HarnessDoor` (the field `bodyStyle`, the doors' constructor argument, `dressed`'s `withStyle`),
  `EngineProjectAudience`, `EnginePlanTexts`.
- Tests: 94 files, 463 references (`withStyle`, `bodyStyle`, `EDGE_CONNECTION`, `PlanStyle`), most of them
  `ExecuteOptions.NONE.withStyle(...)` at a compatibility door and PCT's `PctBackend.connect(style)`.

**Size: more than M.** The signatures alone are about 40 in main code, the tests about 94 files. And both values need a
new home first, each a design choice (below).

## Decision 1: where H2's legend-engine settings come from

The settings decide how the plan is written (H2's `MODE=LEGACY`, `DEFAULT_NULL_ORDERING=HIGH` change NULL ordering and
LEGACY's semantics) and which session exec accepts. They are connection data. Today they ride the planner as a
parameter; the target ("connection data enters with the connection alone") needs them on the connection.

- **(1a) On the connection definition.** `model.ConnectionDefinition` (or its `ConnectionSpecification`) carries the
  settings; `Compiler.executesOn(ctx, runtime)` already hands the planner the connection, so every `dialect(type)`
  read becomes `Databases.dialect(connection)`. A door's connection data is then an execution overlay of the runtime's
  connection (as the corpus's `MinimalCorpus.withExecutionOverlay` already makes one), set where the door makes its
  model, never passed through the planner. Cost: a field on a model record (no grammar: Pure text declares no H2
  mode, so only a door sets it), every door making its overlay, and the system catalog's routes (which plan on the
  catalog's own engine) reading the catalog connection's settings. Clean; L.
- **(1b) On the session.** The planner writes the product's settings always, and the door's session is opened with
  legend-engine's. Not possible as is: `MODE=LEGACY` changes what the SQL means, and exec refuses a plan whose declared
  settings the session does not have (by design, C2/A3(c)).
- **(1c) Drop legend-engine's H2 settings.** The compatibility doors plan with the product's H2 settings. Moves answers
  (NULL ordering on H2 for legend-engine's tests, the H2 corpus and PCT on H2 at the legend-pure door): a meaning
  change, the user's word, and rosters would move.

Recommendation: **1a**.

## Decision 2: the object reference's connection segment

legend-engine's object reference is `MARKER + base64(prefix + len:connection: + len:pkJson)`, the database writing it
per row. The product writes an empty connection (S362); legend-engine's tests expect their test connection's JSON.

- **(2a) The edition (the type-checker).** In legend-engine's edition, the type-checker writes legend-engine's connection
  into the typed graph fetch (`TypedSerializeGraph`, beside `objectRefPrefix`), and the lowerer reads it from the node.
  Meaning follows the code: what a legend-engine program's reference contains is legend-engine's meaning. No planner
  parameter, no door. But the edition rows gain a read, and the text is legend-engine's test connection, not the
  runtime's (it names H2 "whatever database a lane runs on").
- **(2b) The connection (as 1a).** The connection definition carries how its references name it; legend-engine's doors
  overlay their connection with legend-engine's JSON. Rides with 1a at no extra plumbing; but it is a spelling of the
  connection, stored as connection data.
- **(2c) The presenter.** The product writes its reference; the edge rewrites each `objectReference` in the answer's JSON
  (decode, insert the connection, re-encode) after the run. Fails tenet 1's line for a value the program goes on
  computing with: a reference read back in the same program (`objectReferenceIn`, `ObjectReferenceDecode`) or compared
  would see the product's text, and the edge would have to re-spell inside a computation.

Recommendation: **2b with 1a** (one home for connection data, the reference's connection being the connection's own
name for itself); 2a if the user would rather it be meaning.

## Proposed order once ruled (time-box: 1 day)

1. Settings and the reference's connection on the connection (1a/2b); doors make their overlay.
2. Every `style.dialect(type)` read becomes the connection's; `PlanEnv`, `ProgramState`, `PlanMaker`, `ProductStatements`,
   `TypedQuery`, `Execution` lose the parameter.
3. The test runner's `PlanningOptions.style`, `ExecuteOptions.withStyle`, `HarnessDoor.bodyStyle` deleted; PCT opens a
   session with its connection's settings.
4. `PlanStyle` and `EDGE_CONNECTION` deleted; the tests moved; the guards and ledgers re-measured (shrinks pinned down).

## The rulings (2026-12-06)

- **Decision 1: 1a.** The user, ~22:10Z: "yes put settings on the connection".
- **Decision 2: a product feature, not 2a-2d.** The user, ~22:20Z: "no we should not delete it, im not saying lite
  should match engine but if there is a feature in engine that people use - why dont we have a cheap version of that in
  the product too - unless you think the feature itself is not useful feature". The orchestrator's brief: an object
  reference names the connection it was read from by the connection's MODEL NAME (never its details); the connection
  carries how its references name it (1a's home); legend-engine's door overlays its test connection's JSON; no default
  and no fallback.

## What was built

- `model.ConnectionData(sessionSettings, objectReferenceName)`: a component of `model.ConnectionDefinition`. A
  connection the model declares carries no session settings and its MODEL NAME (`ConnectionDefinition.modelName`).
- A door's connection data is a view of its model, `PureModelContext.withConnectionData`, handed with its query:
  `TypedQuery.withConnectionData` (legend-engine's and legend-pure's doors, the pure/v1 routes, the hosts' plan
  routes, the edge server's runner, legend-engine's project audience, the tests' harness doors). Lite's own door
  overlays nothing.
- The planner reads the query's connection: `Compiler.executesOn(ctx, runtime)` gives a `Target` with its
  `sessionSettings()` and its `objectReferenceName()`; `Databases.dialect(target)`. No method of the planner, the
  lowering, exec or the test runner takes a style; `PlanStyle`, `EDGE_CONNECTION` (now
  `PureText.ENGINE_CONNECTION_DATA`, connection data), `ExecuteOptions.withStyle`, `PlanningOptions.style`,
  `HarnessDoor.bodyStyle` and the styled overloads of `TypedQuery` and `Execution` are deleted.

## The connection's model name (decision 2's map)

- A connection ELEMENT: its path, e.g. `store::Conn`.
- A connection WRITTEN INSIDE A RUNTIME (`connections: [ store::DB: [ c1: #{ ... }# ] ]`): it has no element path;
  `FromProtocol.toRuntimeElement` hoists it under the reserved name `runtime$store$id`. Its model name is
  `runtime::RT[store::DB: c1]` -- the runtime's path, the store's path and the binding id, as the runtime's grammar
  writes them. Unique in a model (one id per store per runtime), resolvable by a project, and no detail of the
  connection. **Proposed; the orchestrator's brief suggested (runtime path, store path), the id is what makes it
  unique where a runtime binds two inline connections to one store.**
- No default and no fallback: a query on model data alone (no connection) refuses an object reference by name; a
  runtime binding connections of two different names refuses it by name ("which one a reference names is not decided
  yet").

## Register row S362, new wording (applied to the register 2026-12-07: ruled by the user, ~03:45Z, "I'm good with PlanStyle delete")

> | S362 | representation (an object reference's bytes) (RULED by the user, 2026-11-17 ~23:05: "Yes to the rule";
> AMENDED by the user, 2026-12-06 ~22:20Z: "no we should not delete it, im not saying lite should match engine but if
> there is a feature in engine that people use - why dont we have a cheap version of that in the product too") |
> legend-engine's ASOR object reference carries, as its fifth segment, the protocol JSON of its H2 test connection
> (`RelationalDatabaseConnection`, `h2Default`, `h2Local`, timeZone GMT, type H2), whatever database the query ran on
> | the product's reference keeps the layout (`001:010:`, len10 segments) and names, in that segment, the connection the
> object was read from by its MODEL NAME (an element's path; a connection written inside a runtime as
> `runtime[store: id]`), never its details (no host, port, database, user or credential); a query with no one connection
> to name refuses a reference by name | the user's rule: a cheap version of a feature people use, the product's own
> definition, the same on every database; legend-engine's bytes stay at its door, byte-exact, as that door's connection
> data | lite: `model.ConnectionData#objectReferenceName` (on the connection since 2026-12-06: until then
> `database.PlanStyle#objectReferenceConnection`, empty for the product), `model.ConnectionData#declared` and
> `model.ConnectionDefinition#inRuntime` (the name carried from where the connection is declared),
> `database.Target#objectReferenceName`; the SQL decoder `lowering/AsorReaders` (a model name in the connection
> segment); `lowering/AsorSqlDecodeTest`; legend-engine's door: `edge/PureText.ENGINE_CONNECTION_DATA`;
> `model/AsorRef.head`, `lowering/SnapshotEnvelope.asorWrap`; `lowering/AsorRefRoundTripTest` | E-SQL (J12) |

## The independent audit's fixes (2026-12-06, fix forward; the orchestrator's ruling: land after fixes)

- **MUST-FIX 1, the SQL decoder.** `lowering/AsorReaders`' framing regex read a connection segment that was a JSON
  object or empty, so the product's own reference (a model name since this build) decoded to empty segments in SQL.
  It reads a model name now (`[^{}]*`: a model name holds no brace). `lowering/AsorSqlDecodeTest` decodes a product
  reference in SQL from a column with the decode natives the resolver plans: red before the fix on DuckDB and SQLite
  (`{"pathToMapping":"","pkMap":null,"setId":""}`, and a malformed-JSON error for the key), green after; H2 refuses the
  decoding by name (no `from_base64()`), pinned, as the round trip's encode is.
- **MUST-FIX 2, LITE-PCT channel A.** `PctPlanRoute` overlaid `door.connectionData()` again (null for lite's door);
  the calls are gone with the accessor (below).
- **MUST-FIX 3, C01 closes.** `OneEditionFinishLineTest`'s C01 row is closed (`CORE_TO_GO` 1 -> 0, dated, citing
  AGENTS.md's "Connection data (which database, its settings) is data the dialect reads, not a hook" and the user's "yes
  put settings on the connection"), on the condition below (4b). The mechanical rename's damage is undone: the deleted
  anchors (`PlanStyle#traceCell`, `#graphKeyDate`, `JudgePlans#shapeOf(PlanStyle)`) and the history comments name
  `database.PlanStyle` again.
- **MUST-FIX 4a, no empty-means-the-product's.** `ConnectionData` refuses no session settings by name; the product's
  are a named value, `ConnectionData.PRODUCT_SESSION_SETTINGS` (the values of `H2.PRODUCT_SETTINGS`, which the SQL
  layer declares for itself), carried by every connection the model declares (`ConnectionData.declared(name)`) and by
  the platform's target. `Databases.settings` refuses none by name.
- **MUST-FIX 4b, the overlay at the door's input.** A compatibility door's admit sets its connection data:
  `edge.EngineComparisons.asTheDatabases` (and `query`, through it) and `edge.PureComparisons.asPures`. Every route of
  those doors types its code through them (the pure/v1 routes, the hosts' routes, the test-data routes, legend-engine's
  project door, the harness's doors, PCT), so the per-route overlays are deleted (`PureV1Routes` 3, `HostAnswers` 2,
  `EdgeServer` 1, `EngineProjectAudience` 1, `HarnessDoor`'s branch, `PctPlanRoute` 2) and so are
  `HarnessDoor.connectionData()` and its field: lite's door has no overlay step and nothing asks a door for its data.
  `DoorEditionsTest.eachDoorsAdmitSetsItsConnectionData` holds every admit to its door's data.
- **SHOULD, the surface.** `SystemArchitectureTest`'s connection-data rule now holds who MAKES it (the edge; the model
  where it declares a connection, `ConnectionDefinition` and `FromProtocol`, through `ConnectionData.declared`) and who
  OVERLAYS it (a door's admit at the edge; the overlay's own carriers, `TypedQuery`, `PureModelContext`,
  `ConnectionDefinition`, `FromProtocol`), bitten by `testexec.PlantedConnectionDataMaker` (makes and overlays).
- **SHOULD, the model name a field.** Carried from where the connection is declared (`ConnectionDefinition`'s
  constructor for an element, `FromProtocol` for a runtime's own, `ConnectionDefinition.inRuntime`), never parsed back
  from the reserved `$` name; `NameResolver.resolveConnection` keeps a connection's data.
- **SHOULD, the measurements.** `PctPlanRoute.onePlan` plans the product's side on the storeless runtime's connection
  as the model declares it (it compared the edge with itself); `DoorParity` reads the product's data from the product's
  query (a null name stood for the product's) and reads both inside the refusal's net (it could abort the run).
- **SHOULD, two named connections: kept as a refusal, for the user.** A runtime binding connections of two names
  refuses an object reference by name (`Target.objectReferenceName`), where the product's empty segment always worked
  before: naming the connection of the store the class's mapping reads needs the store at the reference's lowering
  (the graph's set, `SnapshotEnvelope.asorWrap`), not cheap in this build.

## For the user (with S362)

RULED by the user, 2026-12-07 ~03:45Z: "I'm good with PlanStyle delete" (all six items, S362's wording and the
two-connection refusal among them).

1. S362's new wording (above).
2. The two-connection answer: a refusal by name until the reference names its own store's connection.
3. The connection-data guard widened: the model makes the product's data where it declares a connection
   (`ConnectionDefinition`, `FromProtocol`), beside the edge.
4. The one-seam scoreboard's DATA row renamed, not added: `PlanStyle.dialect(DatabaseType)` ->
   `Databases.dialect(DatabaseType, List)` from `edge.PureText`; the rows stay 47.
5. C01 closed by the orchestrator's ruling (above).
6. The edge-only rows: two, `TypedQuery#withConnectionData` and `ModelContext#withConnectionData`, in place of the two
   deleted `withStyle` rows (each with its reason in `EdgeOnlyMembersTest`; `ConnectionData$SessionSetting#<init>`'s
   row, added with the build, went with the audit's fixes).

## Follow-ups (the narrow audit of #161 at 748f63d4, 2026-12-07; not changed here: each would change what the heavy lanes run)

1. `doorparity.DoorParity.dataOf` turns any exception from `objectReferenceName()` into a null name, and a failure to
   read the product's data then reads as DOOR_REFUSES. It should report the error by name.
2. `pct.channelb.ChannelB.sessionData` admits a dummy `|1` query to read its door's session settings back. The door's
   settings should be read without planning a query of its own.
