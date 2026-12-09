# 2026-10-22 — main (bff1c703f, PR #65 and the dialect program's Phases 5 to 7) merged into the plan path branch

The Studio session relayed the user's word, "Merged, tell parity": PR #65 is on main, and this branch merges main
before it goes there. 39 files conflicted. The resolution keeps main's designs and moves the branch onto them:

- **Connectors (main's Phase 5).** MongoDB joins main's registry. `Connectors.of(MongoDB)` finds its connector beside
  the drivers by ServiceLoader (core compiles against no Mongo jar); with none on the class path it is an `Unbuilt`
  that refuses by name. `DatabaseConnector` gains `ownSessions()` and `open(def)` for a database whose sessions are not
  JDBC's, and `PlanSessions` asks them before `Sessions.openingFor`. The branch's Trino opening (step 9: the URL, the
  test user, `explicitPrepare=false`) is `TrinoConnector`'s. Its user comes from the model (`AuthenticationSpec.testUser`),
  so the connector names no other database. The Trino specification's codec is `ConnectionWire`'s.
- **Plan facts (main's Phase 5).** The branch's `Databases.inProcess` is the dialect's (`SqlDialect.inProcess`), as
  main made server versions and bulk loading. `ConnectorsTest` holds it equal to the connector's. `serversFor` moved to
  `PlanMaker`, since the database owner no longer reaches the plan's types.
- **Test backends (main's Phase 6).** The PCT harness's lane enum and `CloudLane` are gone. `PctBackend` keeps the
  branch's plan route (`planSessions`, `serverVersion`, `throughThePlan`) over `TestBackend`. The held cloud system
  session (eee1e560) is `CloudBackend.heldSystem`. MongoDB has `MongoDbBackend`, which owns its storeless runtime's text
  (`StorelessRuntime` names no database).
- **Every type with a dialect is implemented.** That includes MongoDB, so tests that declare a
  `RelationalDatabaseConnection` on every database iterate `Databases.relational()`. That is the implemented types whose
  dialect is relational (`SqlDialect.relational`, false for MongoDB's aggregation pipeline).
- **The absolute database-name ban (main's D11).** The branch's tests that named databases now take the platform's
  engine, every in-process database, every relational database, or a dialect's fact (`needsStaticPivot`, `inProcess`,
  `temporaryTables`). A case that is one database's moved to a test named for it:
  - `PlanMakerH2Test` (NaN);
  - `JudgesOnPlansH2Test`;
  - `ObjectIdentitySqliteTest`;
  - `OutputMatrixH2Test`;
  - `JdbcDecodeDuckDbTest` and `JdbcDecodeH2Test`;
  - `SeamBenchmarkDuckDbTest` and `SeamBenchmarkH2Test`.

  `DatabaseOwners` registers `core/src/main/postgres` as Postgres's own source set, as the DuckDB and MongoDB ones are.
- **Kept from both sides.**
  - `readOnce` (main) replaces the branch's narrower `refuseUndissolvable`: a draw read twice, random or GUID, is
    refused by name.
  - Main's `withSortOutputs` is applied in the renderers beside the branch's `liftOrder`.
  - `ModelPacker` skips only the platform's primitives (`Type.Primitive`). A test's own primitive is declared.
  - Main's `typeVariableValues` stays.
- **The register.** The branch's rows S76 to S80 and S83 to S85 took numbers main had used. They are now S104 to S111,
  with every citation renumbered. The branch's retired S81 and S82 are named in a note under the table.

Guards: each pin moved with a dated reason in its file.
- Ledger: `StatementExecutor` 2326; `ModelPacker` 318.
- Exec into planning: `InstanceIds` 1, `JdbcStatements` 2, `Sessions` 3 -> 2.
- JDBC accessor sites: 21.
- `DialectBoundaryTest`: Databases 15, Connectors 13, ConnectionWire 5.
- `NAME_COMPARE`: 204.
- Function-FQN literals: 338.
- `SqlFn.LIST_`: 149.
- `PlanMakerTest`'s register: 35 rows. Eight are SQLite list refusals on the TDS text output. The Decimal JSON rows
  moved (S104). Four date rows were removed because SQLite now answers as today.

Fixed in code rather than re-pinned:
- `SideOrdinal`'s star frame reads its source's outputs (withOutputs back to 3).
- `InstanceEquality` takes the canon's empty array (ArrayLit back to 40).
- `UserCallInliner`'s instantiation path is a final list.
- `Lowerer.scalarValueTailArms`, `Postgres.call` and `BigQuery.call` are under the shape limit, by arms moved into named
  methods. The SQL is byte-identical.

Main's `PostgresDialectTest` unnest case now reads a list the database computes, because a literal list's filter and
size unroll to CASEs on this branch. `ConnectorsTest` gained rows for the Trino specification and MongoDB.

Found, not fixed: on SQLite the judges' store read of a `BIT` column hands back the text `false`, which the typed seam
refuses ("a java.lang.String false"). The judges test never ran there before: it named DuckDB and H2, as its H2 test
now does.

Local gate: `bazel test --lockfile_mode=error //gates:local`, 375 of 385 passed and 1 skipped. Every one of the other 9 then
passed on its own: the eight Postgres-backed targets and `//datacube:verify_app_test`, run as an unprivileged user
(`tools/postgres/as_unprivileged.sh`, the container is root and initdb refuses root), and
`//docs:update_dialect_capability_test`, after its files were regenerated. Generated files regenerated:
- `//core:update_generated` and `update_ladder`;
- `//docs:update_dialect_capability` and `update_generated`;
- `//parser-equivalence:update_generated` and `update_ratchets` (own corpus 2,993 matched).

`//spec:update_reference_lane_test` was not re-blessed: it is red on main already. The lanes re-measure channels A and
B on the merged head next: Snowflake, BigQuery, Databricks and the warehouse.

MongoDB, measured here on 78bd5da3:
- `//core:mongodb_plan_test` passed, the differential included. Its reference and subject are now their test backends'.
- `//pct:pct_mongodb`: all five suites passed (essential 345, grammar 137, relation 469, standard 205,
  unclassified 93).
- The suites' tests passed on the first run. Only main's census gate refused: it had no ceilings row for the lane.
  Every count was measured zero on every suite, and the row (`ALL_ZERO`) landed with that date.
- The standard suite was killed once by the container when two 4 GB JVMs ran beside each other. It passed alone.
