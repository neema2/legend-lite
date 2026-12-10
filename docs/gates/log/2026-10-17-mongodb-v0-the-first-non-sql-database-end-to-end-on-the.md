# 2026-10-17 — MongoDB v0: the first non-SQL database, end to end on the embedded MongoDB 8.0

The plan: `docs/MONGODB_PLAN_2026_10_16.md` (the user's fourteen decisions, 2026-10-16; the record of what landed in
its §11.1). The line: `docs/IN_FLIGHT.md`, the twelfth line.

What changed:
1. **The vocabulary**: `DatabaseType.MongoDB`; legend-engine's `MongoDBConnection` and `###MongoDB` store read into
   the model (`model/MongoDeclarations`: collections as tables, columns from the declared schema, nothing inferred);
   `StorelessRuntime.onMongo`; every type switch exhaustive, each refusal by name.
2. **The target**: `sql/dialect/MongoDb` with `MongoDbPipeline` and `MongoJson` -- the one compiler's render target
   whose text is an `aggregate` command in Extended JSON (the stages, the null guard, the markers for parameters, the
   raise envelope, the JSON wire written as text by the pipeline). The capability matrix regenerated with its column.
3. **The seam**: `exec/Statements`, `JdbcStatements`, `DatabaseConnector`, `Connectors`; `PlanRunner` through the
   session's statements; `PlanSessions` asking the connectors first. The legacy executor untouched.
4. **The connector and the server**: `core/src/main/mongodb` (`//core:mongodb_connector`, with `//core:drivers`), the
   driver 5.13.0 (four jars, `tools/deps/jars_table.bzl`), `tools/mongodb/` (MongoDB 8.0.17 pinned by sha256,
   `@embedded_mongodb`), `testing/EmbeddedMongoDb` (access control on; the user made through the localhost
   exception).

What judges it: `//core:mongodb_plan_test` (manual, `//gates:heavy`): six cases green on the real server (a
filtered, sorted select streamed; an absent field as null; a bound parameter; a group; the JSON and CSV wires; a
storeless expression). `MongoDbDialectTest` in `//core:core_tests`. Measured on the branch in a cloud container
(root, behind the proxy): `//core:core_tests` (27 lanes), `//core:guardrails`, `//core:census`,
`//docs:update_dialect_capability_test`, `//tools/deps:core_closure_test`, `//tools/deps:core_layering_test`,
`//core:mongodb_plan_test` all pass; `//pct:pct_tests_lib` builds. Not run here: the spec lanes and the parser
equivalence lanes that need the pinned upstream checkouts (GitHub archives refused by the proxy, `docs/CLOUD_SESSIONS.md`)
and the Windows jobs -- CI's. One measured fact of the server's: its optimizer folds a constant `$convert` in a branch
not taken and fails the pipeline before any row, so every raise the target writes depends on the row.

Pins moved, each with its dated reason: `DialectBoundaryTest` (Databases 11 -> 12 constructions, 20 -> 21 arms;
Sessions 24 -> 26 arms; StorelessRuntime 5 -> 6; MappingProtocolParser's wire discriminator now counted), the leak
ledger (Sessions 65 -> 69, StorelessRuntime 6 -> 8, the end-to-end test's rows), `JdbcSurfaceCensusTest` and
`JavaEvalLedgerTest` (the seam's classes, the connector's), `TenetRatchetTest` (the driver's packages, the connector's
source set walked; the accessor count unchanged at 15), `ArchitectureTest` (the connector a product library; the
driver funnelled), `CoreClosureTest` (the four jars), `CodeShapeGuardrailTest` (the pipeline's stage counter),
`DatabaseOwners` (the connector's source set an owner). The semantics register: S72 to S75.
