# A2, `//spec:corpus_warehouse_verdict`: the root cause (2026-12-10)

Worker A2 of the heavy-failures program (branch `claude/heavy-a2-warehouse`). The report in the brief's format.

## 1. Root cause

The warehouse's JDBC driver (`//warehouse:client`, `com.legend.warehouse.client.jdbc.WhStatement`) implements no
`PreparedStatement` parameter binding: every `setXxx` and `getParameterMetaData` throws `Unsupported`. Since early
November, the DuckDB plans core makes bind values at `?`s more and more often. Four kinds of slot do it:

- a `data:` payload (the JSON pass, 2026-11-11);
- a CSV file's admitted path (2026-11-10);
- a per-key region's key text;
- the run's trace stamp, `#stamp.letN` (the execution id, one per `execute()`).

On in-process DuckDB, the driver binds them and the tests pass. Through the warehouse, the driver refuses the first
bind, so the test fails. The warehouse's server has taken positional parameters since `a9a6ac4b5` (2026-11-17:
String, Long, Double, Boolean, null, bound through DuckDB's `duckdb_bind_*`), but its JDBC client was never wired to
send them. The lane is manual and heavy, so nothing ran it between its last recorded green (gate log 2026-10-17) and
the heavy attribution of 2026-11-26.

This is **warehouse-only**: the same 41 pass on `//spec:corpus_duckdb` (none is in DuckDB's fail roster). The front
end is not involved.

## 2. Evidence

- **Reproduced locally on `main` (`caa99b35`):** `bazel build //spec:judge_host_warehouse`. Its `host.log` ends with
  the same message, `LOST 41 ... GAINED 0`, and the same 41 names as CI's job 148831336529.
- **Each of the 41's own error, from that `host.log`:**

  | Family | n | Error |
  |---|---|---|
  | aggregationAware `testRewriteAsNOP::nonAggregationAware` | 8 | `the warehouse JDBC driver does not support PreparedStatement.setObject` |
  | aggregationAware `testRewriteAsNOP::nonGroupBy` | 5 | same, `setObject` |
  | aggregationAware `testRewrite::objectGroupBy` | 4 | same, `setObject` |
  | `query::simple::testSQLComments` | 1 | same, `setObject` |
  | graphFetch `XStore::ordered` | 8 | `the statement reading the data: payload ... was refused: ... does not support PreparedStatement.setString` |
  | `XStore::inMemoryAndRelational` 2, `XStoreUnion::inMemoryAndRelational` 4 | 6 | same, `data:` payload, `setString` |
  | `XStore::milestoning` | 2 | same, `data:` payload, `setString` |
  | `graphFetch::tests::resultSourcing` | 4 | same, `data:` payload, `setString` |
  | `ddl::dropAndCreateTempTable` | 1 | `... does not support PreparedStatement.setString` |
  | `metamodel::execute::tests::testExecuteInDbToTDS` | 1 | same, `setString` |
  | `loadCsv::testLoadCsv` | 1 | `the file '.../employees.csv': ... does not support PreparedStatement.getParameterMetaData` |

  The totals: `setObject` 18, `setString` 22, `getParameterMetaData` 1. Every one of the 41 is a refused bind.
- **Which slot each binds:** a temporary probe in `JdbcStatements.bindAll`, never committed, over
  `bazel run //spec:corpus_one -- duckdb <fqn>`:
  - `testSQLComments`: `#stamp.let0` (`Binding.One`, a UUID), bound by `setObject`.
  - aggregationAware `nonGroupBy::testRewriteFilter`: `#stamp.let3` (`Binding.One`, a UUID), bound by `setObject`.
  - `dropAndCreateTempTable` and `testExecuteInDbToTDS`: a `Binding.Key` (`COL`, `Count`), bound by `setString`.
  - The XStore and resultSourcing families: `Binding.Payload`, bound by `setString`.
  - `testLoadCsv`: `readsFile`, which asks `getParameterMetaData().getParameterCount()`.
- **The commits that put each binding into a plan** (`git log -S`):
  - `eb5ff81fd` (2026-11-10): the CSV file read by its database, the `getParameterMetaData` check.
  - `fba0a0f18` and `101b557bf` (2026-11-11): every `data:` payload bound.
  - `e743dadad` (2026-11-12): the execution id, one per `execute()`, minted by the door (the `#stamp` value);
    `a599d2a84` (2026-11-01) is the trace stamp's first form.
  - `Binding.Key` first appears in `037038be1` (2026-10-20); which later commit brought it into these two tests'
    plans is not pinned.
- **No single breaking commit:** the lane broke step by step as each kind of bound slot reached these tests' plans.
  Each step was correct for every in-process driver. A bisect per family (about 7 minutes of native warehouse pass a
  step) can pin each family's exact commit if the user wants it. It would not change the cause or the fix.

## 3. The proposed fix

Give the warehouse's JDBC driver the parameter binding its server already has, in `//warehouse` only. Core does not
change.

- **`WhStatement` keeps the bound values per index**, and sends them with the statement through
  `StatementRequest.withParameters`.
- **The setters:**
  - `setString`, `setLong`, `setInt`, `setShort` and `setByte` (as a Long), `setDouble`, `setFloat`, `setBoolean`.
  - `setNull(index, type)`.
  - `setObject` for a `String`, an `Integer` or `Long`, a `Double`, a `Boolean`, or null. Every other class is refused
    by name, never stringified: a date or a timestamp, a `BigDecimal`, a `UUID`, an array.
  - `clearParameters`.
  - A refused value says which class, as the API's own `bindable` does.
- **`getParameterMetaData`:** the parameter count comes from the server, not from parsing the SQL in the client. The
  server's describe answers DuckDB's `duckdb_nparams` of the prepared statement. That is one more FFM signature, so
  `//warehouse:update_reachability_metadata` re-records the native image's metadata, for that cause.
- **The `#stamp` value is a `String`** (`PlanRunner.executionsBound`: the run's id `toString()`), so the client's
  `setObject` of a String covers it. Core needs no change.
- **Tests:**
  - `WarehouseJdbcTest` gets cases for each setter, the null, the refusal, and the parameter count.
  - The proof is `bazel test //spec:corpus_warehouse_verdict` green, by its own exit code, and `//warehouse:tests` and
    `//warehouse:tests_native` green.

## 4. What moves

- **Tests whose answers change:** the 41 pass through the warehouse, as they already do on in-process DuckDB.
- **Baselines:** none. The lane commits no roster of its own, and DuckDB's committed rosters stay as they are.
- **Register rows:** none. No answer differs from legend-engine's; the warehouse becomes able to run what DuckDB runs.
- **Native image metadata:** `warehouse/src/main/resources/META-INF/native-image/.../reachability-metadata.json`,
  re-recorded for `duckdb_nparams`, and only if that route is taken.
- **The known-red entry** `//spec:corpus_warehouse_verdict` can come off once the fix is on `main` (the CI session
  or the user takes it off).

## 5. What needs the user's ruling

- Nothing on answers.
- **One design choice:** the parameter count from the server (proposed), or a client-side count of `?`s outside
  quotes and comments. The second is smaller but is SQL parsing in a client.
- **Whether to pin each family's breaking commit by bisect.** Proposed: no; the mechanism is shown directly.
- **A CI gap, seen in passing:** this lane, manual and heavy, was the only thing that exercises the warehouse driver
  against what core's plans bind. It was red from some point after 2026-10-17 to 2026-11-26 without anyone seeing it.
  The CI session's.

## 6. Outcome (2026-12-10)

- **The driver fix** (go from the orchestrator): `f1fe27d2d`, with the audit's fixes in `5b364a6c2`. A whole double
  stays a double. The parameter count is DuckDB's, from the server's describe. Where a result's columns await their
  parameters, the describe says so (`columnsAwaitParameters`), and `getMetaData` refuses rather than guess. The
  native image metadata does not move, since `duckdb_nparams`'s call shape is already registered.
- **Fixed by it:** 40 of the 41.
- **The census:** `e5fbb3db0`. `FixtureWriteCensusTest` pins `WarehouseJdbcTest` 12 -> 15, with a dated note.
- **A second cause, A2b:** the 41st, `testLoadCsv`, was then refused by the warehouse's file fence. Core staged the
  CSV in the client's temporary directory, and the server read only its own `<data>/import`. The user ruled "A2b
  okay" (2026-12-10) for reading (ii) of the 2026-11-10 ruling: "the server fences by default: its startup settings
  name the folders".
  - **The server:** `--import DIR` (`87b500ab2`). With the audit's fixes (`2f341676f`), the folder must exist, must
    not be the root, and must neither be nor hold the data directory.
  - **First designs, replaced:** the lane fenced the JVM's temporary directory itself (`87b500ab2`), then core
    staged every load in a fixed shared folder, `<java.io.tmpdir>/legend-staging` (`2f341676f`, hardened in
    `e0919e65a`). The user and the orchestrator rejected it as a global for every load,
    to let one lane's server read a file. It is deleted.
  - **The design that stands** (`48c6864fa`, the user's and the orchestrator's redesign): the folder is a fact of the
    database connection.
    - **Core:** a typed, closed `Sessions.FileFolder(Path)`, absolute. A JDBC session holds it when made with
      `Sessions.owned(connection, folder)`, absent by default; its views, locked and lazy forms give their owner's,
      and a MongoDB session has none. It is not in the plan (G4) and not a system property.
    - **Exec:** `PlanRunner` asks the session only where a file is staged. With a folder, the copy is a fresh
      owner-only file inside it, and the database reads its absolute path. Without one, the copy is the private
      temporary file, exactly as on `main`.
    - **The lane's harness:** `DuckDbWarehouseBackend` makes a FRESH private folder (`Files.createTempDirectory`),
      starts the server with `--import` set to it, and reports it (`TestBackend.fileFolder`, then; since the
      follow-up, #194, it registers each connection it opens, `TestSessions.readsFilesFrom`, so every session made
      over one carries it). No fixed name anywhere.
    - **So, unlike the driver fix, A2b changes core's exec:** `Sessions`, `PlanRunner`, `DataLoads` and the MongoDB
      connector's session.
  - **Follow-ups for the user,** recorded, not done: (i) refuse by name for a database that cannot read the runner's
    files; (iii) a native upload loader for the warehouse.
- **Proof of the earlier heads** (the replaced design), superseded by the final commit's proof in PR #182's
  description:
  - Local on `2f341676f`: `//spec:corpus_warehouse_verdict`, `//warehouse:tests`, `//warehouse:tests_native` and
    `//core:census` all PASSED.
  - Gates run 48499608100: green.
  - The `run-heavy` run 48501100848, job 148998150085: `//spec:corpus_warehouse_verdict PASSED in 1.3s`.
- **The landing audit** (xhigh, the whole PR diff, at `48c6864fa`): LAND AFTER FIXES. Its four should-fix findings
  are taken in `2b9215e79` and `8f9a7ae83` (the second: the fence test names no database, a test backend owning its
  fence, `TestBackend.fenceTo`), and its re-audit (xhigh, at `8f9a7ae83`) found them closed but for S2 and this
  record's residue:
  - S1: this section rewritten for the redesign;
  - S2: `run-heavy` on the final commit, its line in PR #182's description;
  - S3: `DataLoadsTest` proves a session's folder is honoured by a fenced DuckDB, and that a session without one is
    refused;
  - S4: `WarehouseImportFolderTest` reads through `--import`'s fence and is refused outside it.
- **The known-red entry `//spec:corpus_warehouse_verdict` can come off** once this lands. The CI session or the user
  takes it off.
