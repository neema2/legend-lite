# Step 8a of the serving path: DuckDB through its C library, the homework and the spike (2026-12-12)

**The brief:** the serving path's plan, step 8, 8a (`docs/records/serving-path-2026-12-11/PLAN.md`, section 8, "Step 8";
on main since #255 merged as `c102f31eda`; step 8's text is the same as on #255's branch at `9de47527ac`). The plan's
sections 10 ("How to work") and 12 ("Traps") applied, with one difference: section 10 records a spike in `HOMEWORK.md`,
and this one is too long for a section there, so it has its own folder. `HOMEWORK.md` section 13 and the plan's
progress line for step 8 point here. Nothing here changes the product. The spike branch is never merged.

**Where:** macOS arm64, one machine. Bazel 9.3.3 with its JDK 25; the probes compiled by JDK 27's `javac --release 25`.
The libraries are the native files inside the pinned jars: core's `duckdb_jdbc` 1.5.6.0 (`duckdb_library_version`
v1.5.6) and the warehouse's 1.5.5.1 (v1.5.5). The C API's text is DuckDB's `duckdb.h` at tags v1.5.6 and v1.5.5. Code
and counts are from main at `c4513ae8df`, where the work began. Main's head when this was written, `df616950b0`, has
the same call-site counts.

**What is here:**
- `probes/`: the programs. `CProbe.java` calls the C API through `java.lang.foreign` with nothing but the JDK.
  `JdbcRead.java` reads through JDBC with a getter per cell. `JdbcMeta.java` prints JDBC's metadata and runs the trap.
  `JdbcIsolation.java` asks DuckDB's driver for each isolation level.
- `sort/sites.csv`: the 446 test call sites of section 3, one row each, with the evidence for the group given. Its
  line numbers are those at `c4513ae8df`.
- The spike branch, `rafaelbey/legend-lite` `claude/serving-8a-duckdb-c-spike`: `c5663ac517` (variant A) and
  `38b8796bdc` (variant B), on `c4513ae8df`.

The owner (the plan's and AGENTS.md's "the user") rules each decision. Every choice here that the owner has not ruled
is marked **PROPOSED**.

## The answer in brief

- **D16, go or no-go: GO, PROPOSED, on six conditions** (section 7).
- **The spike:** the main test targets of core, the test runner, compatibility, `spec` and `pct` ran with DuckDB's
  connector on the C binding, through a
  `java.sql` facade over a copy of the warehouse's binding. That is core's 23 package targets and its edge tests, the
  test runner's 11, compatibility's tests at both doors, `spec_tests`, and PCT's ten DuckDB suites: 9,854 tests, 36,374
  of the product's statements on the binding. They are 50 of the 314 lane tests that carry DuckDB's jar; section 5
  lists the rest, which did not run. All pass but two of core's tests, which are the tests' own
  JDBC reads, and the scorecard's two allocation pins (next bullets; section 5). Core's send and decode logic is
  unchanged: the spike switched the openings and added a counter.
- **PCT:** the five DuckDB suites answer the same on the binding as on JDBC, test by test. On each, the same tests
  start and every one passes, 1,249 in all (section 5).
- **The scorecard** answers the same bytes (`arrow.same_answer` 1). Its two allocation rows are worse by 28%. That
  cost is the facade's: it boxes every cell into `Object[]` rows that `JdbcDecode` then reads again. It is why 8b and
  8d come before the connector moves.
- **Core needs no callback from DuckDB.** The spike removed `AuthenticatedUser` and every downcall its callbacks use,
  and nothing missed them. So, PROPOSED (D17), the lookup by name stays in the warehouse.
- **The trap goes away when the tests' fixtures move with the connector.** The tests' platform connection already
  comes from the product's connector (`InProcessBackend.open` calls `Connectors.of(t).openPrivate`). With the
  connector on the binding, the fixtures and the product's read share one engine (variant B, section 4).
- **Streaming exists only through calls DuckDB deprecated.** `duckdb_execute_prepared_streaming` is "deprecated:
  v1.0.0" and "scheduled for removal". It is the only route that keeps step 4's memory bound: 262-273 MB at peak,
  against 716-722 MB materialized.
- **DuckDB's Arrow export leaves garbage under null slots.** In one process it held another database's earlier
  doubles. 8d must zero what lies under a null before an answer is framed.
- **D20's three ways cost the same** within noise on 10M rows: 14 to 18 ms. The cost does not decide it.
- **Served over HTTP** (the timing scorecard, one run each on macOS): the answer on the binding took 57% of the time
  of JDBC's own raw read of the same rows, against 130% today (section 5). That is a direction, not a pin.
- **Size:** 8b to 8f is about seven PRs. 8b, 8d and 8e are the large ones (section 8).

## 1. Core's DuckDB use, against what the warehouse's binding gives

The binding is `warehouse/src/main/java/com/legend/warehouse/server/duck/`: 13 files, 2,223 lines. Core's use is
`exec/JdbcStatements.java`, `exec/JdbcDecode.java`, `exec/Sessions.java`, `exec/DuckDbConnector.java`,
`exec/SystemDatabase.java` and the DuckDB dialect.

| Need | What core does today | The binding | Found | Step |
|---|---|---|---|---|
| Binding slot types (`ExecutionPlan.Binding`, `PlanParameters`) | `One`: `setObject` of Long, Double, BigDecimal, String, Boolean, LocalDate, LocalDateTime (a date or date-time in a cast slot as its text); `None`: `setNull` of the slot's null type; `Array`: `createArrayOf(element type)`, a fraction refused past the kept digits; `Key`, `Payload`, `Source`: their text | `duckdb_bind_varchar`, `_int64`, `_double`, `_boolean`, `_null`; anything else refused by name | every one binds through `duckdb_bind_value` and the `duckdb_create_*` values, all stable: DECIMAL(18,2), date, timestamp in microseconds, a BIGINT list, a typed empty list and a typed NULL (probe `bind`) | 8c adds `bind_value` |
| **An empty list (a crash)** | `createArrayOf(type, [])` | not bound | `duckdb_create_list_value(type, NULL, 0)` returns NULL, and binding that NULL killed the JVM (SIGSEGV in `LogicalType`'s copy). An empty list needs a non-NULL values pointer with a count of 0 | 8c, with a test |
| Answered types (`JdbcDecode.Kind`) | `getObject`: java.time, Long/Integer/Short/Byte/BigInteger, Double/Float, BigDecimal, Boolean, String; JSON as DuckDB's `JsonNode`, turned into text by `DuckDbCells`; lists as `java.sql.Array` or `List`; structs as `java.sql.Struct` or `Object[]`; maps as `Map` | chunks to Arrow, then copied into the warehouse's `Columnar` (depends on `warehouse.sqlapi`, `json`, `arrow_ipc`) | the export's formats on both libraries: TIMESTAMP `tsu:`, TIMESTAMP_NS `tsn:`, TIMESTAMPTZ `tsu:<session TimeZone>`, DATE `tdD`, TIME `ttu`, DECIMAL `d:p,s,128` at every width, HUGEINT and UHUGEINT `d:38,0`, UBIGINT `L`, JSON and UUID `u`, LIST `+l`, STRUCT `+s`, MAP `+m`, BLOB `z`, INTERVAL `tin`, INTEGER[2] `+w:2`. A bare NULL column is INTEGER, as in JDBC. The spike's readers decode every one of these but INTERVAL, TIME WITH TIME ZONE, BIT, UNION and VARINT, which refuse by name; no test of core reached a refusal | 8d reads the buffers |
| Arrow options | none | the session's defaults | `arrow_lossless_conversion=true` turns BOOLEAN into `c` (an int8) and HUGEINT and UUID into `w:16`, so, PROPOSED, it is pinned to false, not to true. The defaults on both libraries: `arrow_output_version` 1.0, `produce_arrow_string_view` false, `arrow_large_buffer_size` false (true makes VARCHAR `U` and LIST `+L`) | 8d pins all four, PROPOSED at the defaults above: the values today's answers were read with |
| The session's setup | the dialect's plan statements: `SET TimeZone='UTC'`, and `SET threads TO 1` where repeatable | `connect` sends its own: `SET SESSION TimeZone = 'UTC'` and two TEMP MACROs, `current_user()` and `session_user()`, over the warehouse's identity function; `open` runs `SELECT keyword_name FROM duckdb_keywords()`; `lockDown` and `attach` send more | core's sessions must send nothing beyond the plan's statements and charter A3's three acts. The spike's copy sends nothing on connect and keeps the keyword read at open (below) | 8c: the warehouse's statements move behind hooks |
| Type names, and the keyword read | `ResultSetMetaData.getColumnTypeName`; `WireTypes.pureTypeNameOf` reads it for a pivot's columns | `TypeNames` renders JDBC's names, and quotes a STRUCT field named like a keyword, so it reads DuckDB's keywords once a database | the C API has no call that writes a logical type's name, so the keyword read stays, or the quoting goes. The spike kept it. It is a statement the binding sends that is not plan text: the same A3 question as the transaction verbs (next rows) | 8e decides, with the transactions |
| Columns and `describe` | `getColumnLabel`, `getColumnTypeName`, `WireTypes.sqlTypeOf(getColumnType, getPrecision, getScale)`, `isNullable` | names and DuckDB type names; no JDBC code | the spike reproduced JDBC's codes and precisions, measured from 1.5.6.0 (TIMESTAMP 93/29, DATE 91/13, TIME 92/15, BIGINT -5/19, DECIMAL 3/p/s, VARCHAR 12/2147483647, BOOLEAN 16/5, HUGEINT and JSON 1111; `isNullable` always 1). 8e can map DuckDB's type ids to `SqlType` directly, with no JDBC codes between. A prepared statement's column whose type waits on its parameters reports INVALID (the binding's `Description` says so) | 8e |
| Loads (`ExecutionPlan.LoadStep`) | `Delivery.Reads`: `read_csv(?)`, `read_json_objects(?)` and the rest, the copy's path bound to the `?`; `readsFile` asks `getParameterMetaData().getParameterCount()` | `duckdb_nparams` | works: `DataLoadsTest` passed on the binding, 22 statements | 8e |
| Transactions | `setAutoCommit(false)`, the isolation, `commit` and `rollback` (`JdbcStatements.inSnapshot`, `Sessions.beginTurn` and `endTurn`, `turned`) | none: the C API has no transaction call | `BEGIN TRANSACTION`, `COMMIT` and `ROLLBACK` are statements. After a failure DuckDB refuses all but ROLLBACK ("Current transaction is aborted (please ROLLBACK)"), as through JDBC. Through JDBC, `getTransactionIsolation()` answers 4 (REPEATABLE_READ), the driver's default. Two ways: **(1)** the binding's session sends the three statements itself, as DuckDB's JDBC driver does inside `setAutoCommit` today. They are a driver's verbs, which the owner would have to read as within A3. **(2)** exec sends the target's declared transaction, which the plan already carries as data: `ExecutionPlan.Transaction` ("what a host sends to open one, commit it and roll it back"), filled by `Targets.transaction` from `DuckDbHostOperations.transaction()`. Exec then sends only plan statements, and A3 needs no new reading. Today "a run never asks for it" (`Targets.transaction`'s comment, the re-audit's S8), so (2) changes that for DuckDB's sessions. **The isolation:** `inSnapshot` also sets REPEATABLE_READ or SERIALIZABLE for a `Keyed.Snapshot` and restores the old level, and `ExecutionPlan.Transaction` holds no level. DuckDB's driver answers REPEATABLE_READ (4), refuses SERIALIZABLE, and leaves READ_COMMITTED at 4 without a word (`probes/JdbcIsolation.java`). So on the binding, REPEATABLE_READ and TRANSACTION need nothing beyond the begin statement, and SERIALIZABLE is refused by name, as the driver refuses it today. The spike's facade stored any level, so it proves nothing here. The session also tracks the transaction it opened, which `ownsTransaction` reads from `getAutoCommit` today. **PROPOSED: (2)** | 8e |
| Cancel | exec cancels nothing today: no `Statement.cancel`, no `setQueryTimeout` in `core/src/main/java` | `Conn.interrupt` (`duckdb_interrupt`), callable from any thread | from a second thread, a long query stopped 0 to 5 ms later with "INTERRUPT Error: Interrupted!", and the same connection answered the next query (probe `cancel`). This is D21's mechanism on the binding | step 3 and 8e |
| `duckdb_cells`' JSON | `DuckDbCells` (the side module `core/src/main/duckdb`, a `ServiceLoader` provider of `DriverCells`): `JsonNode.toString()` | — | the export gives JSON as `u` text, with the column's alias JSON. The module and its provider row go | 8e deletes them |
| Streaming | the JDBC driver materializes by default; step 4 turns on `jdbc_stream_results` (HOMEWORK 6 and 7) | `duckdb_execute_prepared` only (materialized) | `duckdb_execute_prepared_streaming`, `duckdb_pending_prepared_streaming`, `duckdb_stream_fetch_chunk` and `duckdb_result_is_streaming` are all "deprecated: v1.0.0, scheduled for removal" in 1.5.6's header. No call that is not deprecated returns a streamed result, but the stable `duckdb_fetch_chunk` reads one. 10M x 5, a file, `-Xmx256m`, peak RSS: streamed 262-273 MB (first chunk 4 ms), materialized 716-722 MB (first chunk 19-21 ms). The spike streamed every query and no test failed for it | 8c adds it; a risk to watch at every DuckDB bump |
| The export calls themselves | — | `duckdb_data_chunk_to_arrow`, `duckdb_to_arrow_schema` | "unstable: v1.4.0, stable: v1.5.6": the warehouse calls them on 1.5.5, while they were still unstable. One version for both (8c) settles it | 8c |
| A callback from DuckDB | none: nothing in `core/src/main` registers one | `AuthenticatedUser`: three Java callbacks found with `MethodHandles.lookup().findStatic` | **core needs none.** The spike's copy has no `AuthenticatedUser` and none of the 21 downcalls its callbacks use (16 scalar-function, 3 client-context, and 2 that write a callback's answer), and core's tests passed (section 5) | D17 |
| Extensions and built-in functions | core plans `INSTALL` and `LOAD` only in a host's own load (`DuckDbHostOperations`' `Extensions` operation; `LoadPlanner.remoteMount`, for `httpfs` and `iceberg`). That is a `HOST_SESSION` load, which exec refuses (`ProgramRunner.refuseTargetCadence`, `PlanRunner`). Core's own DuckDB SQL relies on built-in functions: the dialect's `read_csv` and `read_json_objects`, a host's readers (`read_parquet`, `read_json`; and `iceberg_scan`, from the iceberg extension that a host's load installs), and the `TimeZone` setting | `attach` loads one by path | the binding's library is the very file inside the JDBC jar, so its built-in functions and extensions are the same by construction. `DataLoadsTest`'s loads ran on it (above). A host's extensions were not run | — |
| One engine per file | DuckDB JDBC shares one database per path in a process | one `Database` per `open` | in one copy of the library, the same file opened twice SUCCEEDS: two engines on one file. The spike keeps one database per path, counted, as JDBC's cache does. `duckdb_create_instance_cache` and `duckdb_get_or_create_from_cache` exist for it | 8e |
| A cell's text | `Statements.query` reads `getString(1)`; DuckDB's JDBC writes any type as DuckDB's text | — | the binding has text only for VARCHAR. The spike answers text for strings, numbers, booleans and dates, and refuses the rest by name; no test reached the refusal. For any other type, the text must come from DuckDB (a cast in the SQL, or `duckdb_get_varchar` on a value as `DuckValues` does), never from Java (tenet 1 of the six) | 8e |

## 2. D20: a TIMESTAMP and a TIMESTAMP_NS column

- **What the export gives** (1.5.6 and 1.5.5 alike): `TIMESTAMP '2024-01-01 00:00:00.123456'` comes out as `tsu:`
  1704067200123456 (microseconds). `TIMESTAMP_NS '... .123456789'` comes out as `tsn:`, in nanoseconds, so it needs
  no conversion, as the plan read from the dialect. TIMESTAMPTZ
  comes out as `tsu:` followed by the session's TimeZone: the machine's zone (`America/New_York` here) unless the
  session sets one. The dialect's `SET TimeZone='UTC'` therefore also fixes the schema's text. TIMESTAMP_S and
  TIMESTAMP_MS would come out as `tss:` and `tsm:`.
- **The cost of each way**, 10M TIMESTAMP rows in memory, materialized, median of 5 runs after 2 warm-ups, in ms:

| Way | 1.5.6 | 1.5.5 |
|---|---|---|
| framed as it is (read the buffers only) | 14 [11..16] | 16 |
| copied to a heap `long[]` | 15 [13..17] | 15 |
| bulk conversion to nanoseconds (`multiplyExact` by 1,000 into a `long[]`) | 18 [15..18] | 20 |
| cast in SQL (`::TIMESTAMP_NS`) | 16 [11..18] | 18 |

  The conversion alone, over 10M longs on the heap, takes 2 to 3 ms after warm-up. These are times only: the probe
  reuses one heap array, so allocation, which step 8's proof pins, was not measured. 8d measures it on the scorecard.
- **PROPOSED, as the plan recommends:** step 8 moves no answer. The writer converts in bulk what it now converts a cell
  at a time, and keeps today's refusal of an instant outside the 64-bit nanosecond range (`multiplyExact`). The unit
  itself stays its own question, ruled with S125. The cost does not decide between the ways, so the ruling can rest on
  the tenets alone.

## 3. The tests, sorted

A subagent did the sort. Its 446 rows are in `sort/sites.csv`, with each row's evidence. Twenty rows chosen at random
were checked against the source, two of them in depth, and none disagreed.

| Call | Sites | (a) runs only SQL, or opens nothing | (b) hands the connection to the product | (c) needs JDBC itself |
|---|---|---|---|---|
| `TestBackends.platform()` | 332 | 108 (72 open nothing, 36 open a connection) | 221 | 3 |
| `TestBackends.platformFile(...)` | 2 | 1 | 0 | 1 |
| `TestSessions.over(...)` | 112 | 1 | 105 | 6 |
| **All** | **446** | **110** | **326** | **10** |

The counts are the plan's (332 and 112, from main at `9db5e751`), with `platformFile` counted apart. They are the same
at `c4513ae8df` and `df616950b0`.

- **By module:** core 316 (56 open nothing, 37 open a connection, 218 hand it over, 5 need JDBC); compatibility 72
  (10, 0, 62, 0); the test runner 49 (2, 1, 41, 5); `pct` 5 (1, 0, 4, 0); `spec` 4 (3, 0, 1, 0).
- **(a)**, 110 sites:
  - 72 open nothing: they read a backend's model text or dialect.
  - 38 open a connection and hand the product nothing. 27 run the product's rendered SQL on it and read the values
    back, 9 never use it, 1 sends setup that is never read, and 1 is the scorecard's file.
- **(b)** and **(c)** through a helper: 181 of (b)'s 326 sites, and 5 of (c)'s, reach the product through one. The
  helpers are core's `testing/Lean.java`, `testing/LaneFloor.java`, `testcases/PlanCases.java`,
  `integration/DeliveryFixtures.java` and `exec/JdbcDecodeCases.java`; the test runner's `testing/Program.java`;
  compatibility's `testing/EdgeProgram.java`; and the PCT and service harnesses.
- **(b)** and **(c)** with their own SQL: 76 of (b)'s sites and 4 of (c)'s run their own SQL first and then hand the
  connection over. Of those 80, 55 are always on DuckDB, 18 sometimes, and 7 never.
- **(c)** has 10 sites:
  - Five hand the product a JDBC wrapper. A `java.lang.reflect.Proxy` or a recording connection counts the statements
    or `next()` calls (`StreamingIntegrationTest` :130 and :131, `ExecuteInDbProbeCountTest`:43,
    `SentStatementsAreThePlansTest` :143 and :186).
  - `SentStatementsAreThePlansTest`:222 tests that wrapper itself.
  - `WritePlansTest`:157 asserts that `getAutoCommit()` is restored.
  - `SessionStatementsOnceH2Test`:79 runs on H2.
  - `ArrowScorecardTimingTest`:157 reads the scorecard's file through JDBC as its speed reference.
  - `LadderRender`:196 is a tool, not a test.
- **The engines of the 112 `over` sites:** DuckDB 42; a single other engine 19 (14 H2, 2 PostgreSQL, ClickHouse, the
  server list, the cloud set); per lane 34; several engines with DuckDB among them 15; unknown 2.
- **Not sorted, and below the sites:**
  - 25 test files name `jdbc:duckdb` themselves (66 lines).
  - `TestBackends.of(` appears on 143 lines, and `inProcess()` and `all()` on 77.
  - The corpus's workspaces (`DuckDbBackend.openWorkspace` and `readerOn`) use `DuckDBConnection.duplicate()` and
    `unwrap`.
  - `TestBackends.of(Connection)` reads `getMetaData()`.
  - `LaneFloor.java:58` stands for about 59 files, and `PctBackend.java:37` for every PCT suite. The test-side method
    list is therefore a lower bound.

## 4. The trap: two copies of DuckDB in one process

- **Measured:**
  - With two copies, JDBC's unpacked library and the C binding's library loaded by path in one JVM, both load.
  - The C copy opens a file that JDBC holds open (state 0), and JDBC still writes to it afterwards.
  - Within one copy, two in-memory opens are two databases.
  - Within one copy, the same file opened twice is two engines on that file.
  - `DuckDBConnection` keeps its native handles (`connRef`, `dbAddress`) package-private, and no public method hands
    them out. Sharing one engine between JDBC and the binding would need reflection, so it is ruled out.
- **What decides it:** the tests' platform connection already comes from the product's connector.
  `TestBackends.platform()` is `DuckDbBackend`, an `InProcessBackend`, whose `open` calls
  `Connectors.of(t).openPrivate`. So when the connector's private database moves to the binding, the fixtures move
  with it.
  - The spike's variant B did exactly that: 404 of core's test classes then ran with their fixtures and the product's
    read on the same engine.
  - Three classes stayed on DuckDB's JDBC because they open `jdbc:duckdb` themselves: `CatalogModelTest`,
    `DuckDBIntegrationTest` and `JdbcDecodeDuckDbTest`, with 18 product statements between them. Each passed, because
    none shares a database with the product.
- **How 8b to 8f handle it, PROPOSED:**
  1. **8b to 8d leave the openings alone.** The binding is not yet the product's.
  2. **8e moves the connector, and the tests' platform connection with it.** After 8e the connector hands the product
     a `Statements` on the binding, not a `java.sql.Connection`. The test backends keep handing the tests a
     `java.sql.Connection`: a test-only facade over the binding's session (the spike's `DuckCJdbc` is its proof and
     its size). `TestSessions.over` takes such a connection apart and hands the product the binding's session itself,
     so the product runs its own path on the test's engine.
     - Test code changes only where a test needs JDBC itself: group (c), 10 sites, of which the five wrappers and the
       wrapper's own test count statements through JDBC and need a recorder at the session.
     - The two classes the spike found are also test code that changes (section 5).
  3. **8e moves what holds a database outside the connector:**
     - The corpus's workspaces move to the binding: `duplicate()` becomes another `connect()` on the same `Database`,
       and the `unwrap` goes.
     - The 25 files that name `jdbc:duckdb` are each moved, or kept only where they share no database with the
       product.
     - The scorecard writes its file through JDBC and closes it before the product opens it, so that stays safe.
     - `ArrowScorecardTimingTest`'s raw read opens the file after the served requests. Whether the product's
       database on that file is still open then was not measured (in the spike's run, section 5, it may have been).
       Both only read. The raw read may stay on JDBC as the speed reference, or read through the binding.
  4. **8e adds a guard** that no product class opens `jdbc:duckdb`, as the plan says. `duckdb_jdbc` leaves the
     product's driver list and stays in tests only for the cases in 3.
- **Counts for the ways:**
  - **The test-only facade (PROPOSED, and the owner's to rule under D16):** test code changes at the 10 sites of group
    (c), at the 2 classes the spike failed (unless the facade matches JDBC's carriers there, section 7), and in the
    backends: `DuckDbBackend`, `InProcessBackend`, `TestSessions`, and wherever `TestBackends.of` reads `getMetaData()`.
    The 436 other sites stay as they are:
    - 360 are in test classes that ran on the facade and passed, and 20 in helpers those tests use (`Lean` 9,
      `PlanCases` 4, `PctBackend` 3, `DeliveryFixtures` 2, `LaneFloor`, `Program`). For these 380, "no change" is
      shown with the product itself reading through the facade. 8e's arrangement (the product on its own
      `Statements`, `TestSessions.over` taking the facade apart) was not built, so for it this is projected.
    - 56 are in suites not run here: 37 in test classes (`TsIslandTest` 12, the other timeseries and parity suites,
      `MinimalCorpusTest` 3, PostgreSQL's and MongoDB's own) and 19 in their helpers (the stress suites 12, `ChannelB`
      2, `ResolvedSql` 2, `SqlStressOnPostgres` 2, `MinimalCorpus`). For these 56 it is projected.
  - **Moving the sites to a session handle on the binding:** the tests' own SQL is rewritten at (a)'s 38 sites that
    open a connection and at the 80 that run their own SQL before handing over (76 in (b), 4 in (c)). The helpers
    behind the 186 harness sites (181 in (b), 5 in (c)) move too: the seven classes named in section 3, and the PCT
    and service harnesses.
  - **Sites that can keep JDBC:** the 72 that open nothing; the 19 single-engine `over` sites on another engine; and
    sites on a JDBC DuckDB that hands the product nothing.
  - **The facade's methods:** the spike implements 83 methods, 76 by name: Connection 15, Statement 10,
    PreparedStatement 24, ResultSet 20 (13 by name), ResultSetMetaData 8, ParameterMetaData 1, DatabaseMetaData 2,
    Array 3. Every other method refuses by name. With them, core's tests ran on the binding but for one call,
    `DatabaseMetaData.getColumns`, and one carrier, `java.sql.Timestamp` (section 5).

## 5. The spike

**The branch:** `rafaelbey/legend-lite`, `claude/serving-8a-duckdb-c-spike`, on `c4513ae8df`. Never merged.
- **What it holds:**
  - A copy of the binding in `com.legend.exec`, its classes renamed: `Duck`, `Database`, `Conn`, `Result`,
    `DuckException` and `TypeNames` became `DuckC`, `DuckCDatabase`, `DuckCConn`, `DuckCResult`, `DuckCException` and
    `DuckCTypeNames`.
  - In that copy, `AuthenticatedUser`, its calls and every scalar-function and client-context downcall are taken
    out. Connecting sends no statement. `duckdb_bind_value`, `duckdb_execute_prepared_streaming`, a decimal type and a
    list type are added.
  - A `java.sql` facade over the copy, `DuckCJdbc`. It reads each chunk's Arrow arrays into the Java values
    `JdbcDecode` takes. `DuckCStubs` is generated from `javap`: every method the facade does not implement refuses by
    name, with no reflection and no proxy.
  - Per test class, at exit, it prints the binding's opens, the product's statements on the binding, the product's
    statements on a DuckDB JDBC connection, and the rows read.
  - The library is core's own 1.5.6.0, taken out of `@duckdb_jdbc` by the warehouse's `jar_entry`. Core's 22 package
    targets and the two scorecard targets get it as `-Dlegend.duckdb.library=$(rlocationpath ...)`, with
    `--enable-native-access=ALL-UNNAMED`, from the spike's `core/BUILD.bazel`. Every other target run here (core's root,
    edge and timing targets, the test runner, compatibility, `spec`, `pct`) got the same file, taken out of the same
    jar, by an absolute path through `--jvmopt`.
  - Queries stream (the deprecated call).
- **Variant A, `c5663ac517`** (`-Dlegend.duckc=true`): the product's own openings go through the binding. These are
  `Sessions.open` of a `jdbc:duckdb:` URL (a file), `Sessions.openHeld` (an in-memory database) and
  `Sessions.openPrivate` (the system database).
- **Variant B, `38b8796bdc`** (variant A plus `--jvmopt=-Dlegend.duckc.tests=true`): `DuckDbConnector.openPrivate`
  itself opens on the binding, so the tests' platform connections do too.

| Run | Targets | Result | Reached the binding |
|---|---|---|---|
| baseline, main | the four of the brief | 4 of 4 pass | — |
| A | the four of the brief | 3 of 4 pass: exec 229 of 229, server 92 of 92, the capped heap 1 of 1; the scorecard fails its two allocation pins | 10 classes, 387 product statements (exec 3 classes, 172; server 5, 189; the two scorecards 26). 25 exec classes sent 2,162 product statements on DuckDB's JDBC, on connections the tests opened themselves (`PlanRunnerTest` sent 21 on the binding and 2 of these on JDBC) |
| B | the four of the brief | as A | 35 classes, 2,535 product statements (exec 28 classes, 2,320). DuckDB's JDBC is left in one class (`JdbcDecodeDuckDbTest`, 14 statements) |
| B | core's 22 package targets (`core_tests_<package>`, without `core_tests_root`) | 20 of 22 pass; 5,319 of 5,321 tests | 404 classes; 9,347 product statements; 2,793 opens; 16,274 rows. DuckDB's JDBC is left in 3 classes, 18 statements |

**Every class that fails** (variant B. Variant A ran only the four targets, where nothing failed but the scorecard):

| Class | Target | Why | On JDBC |
|---|---|---|---|
| `LowerRelationDuckDbTest` (`asOfJoin`) | `//core:core_tests_lowering` | the test's own read: `getObject` on a TIMESTAMP gives JDBC's `java.sql.Timestamp` (`2024-01-01 10:30:00.0`), but the facade's `LocalDateTime` (`2024-01-01T10:30`), and the test compares the text | passes (`--jvmopt=-Dlegend.duckc=false`) |
| `ResultLabelsTest` | `//core:core_tests_planner` | the test calls `DatabaseMetaData.getColumns` on its own connection; the facade refuses it by name | passes |
| `ArrowScorecardTest` | `//core:arrow_scorecard_test` | two allocation rows over their limits (below) | passes |

**The scorecard's rows** (1,000,000 rows, `Mac OS X/aarch64`):

| Row | Main | A | B | Pin | Gate |
|---|---|---|---|---|---|
| `arrow.alloc_bytes_per_row` | 1397 | **1788** | **1788** | 1398 | <= 1537 |
| `arrow.alloc_x100_per_answer_byte` | 2570 | **3289** | **3289** | 2573 | <= 2830 |
| `arrow.same_answer` | 1 | 1 | 1 | — | must be 1 |
| the planted check (eight more copies) | 3370 | 4090 | 4090 | — | must exceed the limit |
| `ArrowScorecardHeapTest` (10M rows in a 256 MB heap) | pass | pass | pass | — | — |

- **Why the allocation rises:** the facade boxes every cell, holds a chunk's rows as `Object[]`s, and then
  `JdbcDecode` reads them as it reads JDBC's. The +28% is the facade's. The spike says nothing about what the binding
  itself allocates once 8b's batch seam and 8d's Arrow-backed batch read its buffers, which is the plan's order.
- **Why `same_answer` holds:** the facade decodes values, so the garbage under a null slot (section 6) never reaches
  a frame. Framing the buffers as they are (8d) would expose it.

**D17's evidence, the guards on the spike:** one run of `//core:guardrails`, `//core:census`, `//core:guardrails_edge`
and `//compatibility/test-runner:guardrails` on variant B, with the binding's copy inside the judged jars (in
`exec`). All four objected. `GUARDS.md` beside this record gives every objection with its details.
- **The reflection rule** (`reflectionIsBannedInProduction`, F1.11, `REFLECTION_BANNED`): 217 violations, every one
  `java.lang.invoke.MethodHandle`. 117 are `invokeExact` calls, and the rest are `MethodHandle` fields and method
  signatures in the downcall table. Nothing else in the copy or the facade was named: no `Lookup`, no `Class.forName`.
  That is S3's finding at the scale of the whole binding. Any FFM binding inside the judged jars needs a pardon the
  rule refuses, so the binding belongs outside them (D17).
- **The facade, as `java.sql` in exec:**
  - `javaSqlIsFunnelledToTheCharteredSeam` (1,445 violations), `JdbcSurfaceCensusTest` (its register and acts), and
    `TenetRatchetTest` (JDBC value-accessor sites 9 to 12).
  - `DialectBoundaryTest` and `DialectLeakRatchetTest`: a `jdbc:duckdb` URL and DuckDB's name outside the connector.
  - 8e's `Statements` on the binding implements `Statements`, not `java.sql`, so none of these would apply to it. The
    binding's module would join `DatabaseOwners`, a guard's list, moved with a dated note naming the step (the
    guard-files rule).
- **The readers deciding representation:** `WriterCarriageGuardTest` names `Math.*` (18), `longValue`,
  `BigDecimal.valueOf`, `atOffset` and others in the facade's readers. In 8d these become framing, plus the widening
  and D20's conversion, each registered by name, as the plan says.
- **The binding's own SQL:** `SqlTextRatchetTest` names the keyword read in `DuckCDatabase` as a new shadow SQL
  producer (section 1). The transaction verbs were not named, and that pattern-based ratchet may not see them.
- **The code shape of a copied binding:**
  - 30 broad catches in six files, and a `throw` inside a `finally` (`DuckCResult`).
  - A mutable instance field (`DuckCConn.closed`), two non-final statics (`DuckC.loaded`, the facade's `api`), and the
    facade's counters, a mutable static map.
  - A salted copy (`Set.copyOf` of the keywords) and `UUID.fromString` (`execMakesNoValueOfItsOwn`).
  - New environment reads (`RUNFILES_DIR`, `TEST_SRCDIR`) and four new harness properties (`legend.duckc`,
    `legend.duckc.streaming`, `legend.duckc.tests`, `legend.duckdb.library`).
  - One more default to a literal, and three sort or distinct sites in the facade, which the harness discipline counts.
  - In its own module under its own rule, these are the module's to meet (8c).

**The timing scorecard** (`//core:arrow_scorecard_timing_test`, alone, `--local_test_jobs=1`, one run each; the same
1,000,000 rows served over HTTP from a DuckDB file):

| Row | JDBC (main's code) | Variant A | Pin, and the limit that gates it on Linux x86-64 only (reported on macOS) |
|---|---|---|---|
| `arrow.first_byte_x100` | 2 | 5 | pin 10, limit 12 |
| `arrow.speed_x100` | 130 | **57** | no pin: reported (P2's target: 130 or less) |
| `arrow.concurrent_x100` | 33 | 28 | pin 50, limit 57 |
| `arrow.run_ahead_x100` | 4 | 3 | pin 25, limit 27 |

- `speed_x100` is the served answer's time over the test's raw read, times 100. The raw read is a getter per cell
  through DuckDB's JDBC in both runs (`TestBackends.platformFile` uses `DriverManager`). So on the binding, the
  served answer took 57% of JDBC's own read of the same rows, against 130% today. The served answer still goes
  through the facade's boxed values and today's row seam.
- One run each on macOS arm64. Timing rows gate on Linux x86-64 only, and their spread between runs is wide
  (`PLAN.md` section 6). So these figures are a direction, not a measurement to pin.
- In that run the raw read's DuckDB (JDBC's copy) and the product's (the binding's) were two engines whenever both
  had the file open, as section 4 measured. Whether the product's was still open during the raw read was not
  measured. Both only read.

**PCT on the binding** (variant B; `//pct:pct_duckdb_<suite>`, each run once with the binding and once without, on the
spike's code; the default door):

| Suite | Tests found | Started and passed, binding | Started and passed, JDBC | Product statements (all on the binding) | Opens | Rows read |
|---|---|---|---|---|---|---|
| Essential | 348 | 345 | 345 | 1,630 | 815 | 931 |
| Grammar | 142 | 137 | 137 | 883 | 384 | 435 |
| Relation | 469 | 469 | 469 | 958 | 474 | 3,549 |
| Standard | 205 | 205 | 205 | 1,378 | 689 | 1,040 |
| Unclassified | 93 | 93 | 93 | 244 | 122 | 126 |
| **All** | **1,257** | **1,249** | **1,249** | **5,093** | **2,484** | **6,081** |

- Each target passes on both roads. No test failed or was skipped on either.
- The 8 found but not started (Essential 3, Grammar 5) are the identity pins' checks by value
  (`IdentityPins.ByValue`). The runner reports such a check as a test only when it fails, so on both roads all 8 held.
- Compared test by test, not only in total: each of the 1,097 tests that sent a product statement sent the same number
  on both roads.
- On JDBC the same 5,093 product statements went to DuckDB's JDBC driver.

**The other targets on the binding** (variant B, one run each, all passing):

| Targets | Tests | Classes or tests that reached the binding | Product statements on the binding | Left on DuckDB's JDBC |
|---|---|---|---|---|
| `//core:core_tests_root` | 134 | 11 | 447 | — |
| `//core:core_edge_tests` | 787 | 24 | 1,212 | — |
| `//test-runner:runner_tests` (11 package targets) | 285 | 33 | 10,328 | `ExecuteInDbDuckDbTest`, 28 |
| `//compatibility/test-runner:tests` | 393 | 37 | 2,479 | `ExecuteInDbDuckDbEdgeTest`, 7 |
| `//compatibility/test-runner:tests_as_legend_engine` | 393 | 37 | 2,479 | `ExecuteInDbDuckDbEdgeTest`, 7 |
| `//spec:spec_tests` | 43 | 0 | 0 | — |
| `//pct:pct_duckdb_lite_*` (the five suites, lite's rules) | 1,249 | 1,109 | 4,989 | — |

- With core's 22 package targets (5,321 tests, 9,347 statements) and PCT's default suites (1,249 tests, 5,093
  statements), that is 9,854 tests and 36,374 product statements on the binding.
- The two classes left on JDBC open `jdbc:duckdb` themselves (two of the 25 files of section 3), as core's three do.

**Not run on the binding.** 314 tests in `//gates:lanes` carry DuckDB's jar (`rdeps` of `@duckdb_jdbc//jar`). 50 of
them ran above, and these 264 did not:

| Kind | Tests | Among them |
|---|---|---|
| Other databases' lanes | 113 | H2, SQLite, PostgreSQL, MariaDB, MySQL, Trino, ClickHouse and MongoDB lanes of PCT and of core's suites. DuckDB's jar is on their classpath, and some may still reach the platform's DuckDB |
| PCT on DuckDB | 63 | channel B (`pct_channel_b_*`, its lite and twice runs, its ledger), `door_parity_pct`, the route and planted tests, and the regenerated goldens (`update_edge_contract_*` 33, `update_engine_lane_duckdb_*` 7, `update_batteries_*` 2) |
| Core's DuckDB suites | 36 | the parity suites (`iq_parity_test`, `sql_parity_test`, `cypher_parity_test`, `cypher_parity_native_test`), the timeseries suites (`ts_*`, `timeseries_library_test`), `lean_sql_baseline_test`, `cast_case_census_test`, `arrow_writer_test`, the ladder's and edge goldens (`update_ladder_*` 12, `update_edge_pure_v1_*` 2, `update_edge_cases_test`), `stress_suites`, `door_parity_canary_test`, `equality_positions_pin_test`, and 5 more |
| The corpus | 24 | `spec`'s corpus verdicts, parity, lean-SQL, reference lane and regenerated goldens, and `core:corpus_differential_test` |
| Guards and build tools | 18 | the guards (four of them ran on the spike as D17's evidence, and objected, as section 5 says), `tools/` and `docs/` |
| Apps and servers | 10 | `datacube`, `query`, `query-store`, `engine-client` and `fixtures/saved-queries` |

- The corpus's workspaces open their root with `DriverManager.getConnection("jdbc:duckdb:")` and the rest by
  `duplicate()` and `unwrap` (`DuckDbBackend`), so the corpus would stay on JDBC until 8e moves them. That is read from
  the code, not run.
- The lanes of the table's Bazel targets can run on the spike's variant B now, as the suites above did, with the
  flags and the library's path through `--jvmopt`. That is read, not run. The apps and servers start the server
  through their own launchers (`query-store/test/lite-server.ts` spawns it, for one), which `--jvmopt` does not reach:
  each would need the flags added to its launcher. The guards are D17's evidence, not a condition: they object to the
  binding inside the judged jars by design.

## 6. What P1's spikes gave, reused or measured again

P1's records are on `rafaelbey/legend-lite` `claude/arrow-p1-spikes` (`docs/records/arrow-p1-spikes-2026-12-08/`,
`1d1c1ba7fa`).

- **S1's speed:** 10M x 5 framed in 247.7 ms against JDBC's 4,915.2 ms, the quiet re-run's medians. S1 went through
  DuckDB's ADBC driver and framed into IPC.
  - Measured again here on the binding's route (`duckdb_execute_prepared`, `duckdb_fetch_chunk`,
    `duckdb_data_chunk_to_arrow`), stopping at the Arrow buffers, with nothing copied or framed: 149-159 ms
    materialized, 221-224 ms streamed; JDBC with a getter per cell 4,977-5,059 ms (streamed 5,169-5,324 ms).
  - The routes differ, so the two sets agree only in kind: the C read is about 20 to 30 times JDBC's.
- **Memory, measured here** (10M x 5 from a DuckDB file, `-Xmx256m`; the C read by `probes/CProbe.java`, the JDBC read
  by `probes/JdbcRead.java` with a getter per cell; peak resident size from `/usr/bin/time -l`; macOS arm64; the range
  over repeated runs):

  | Read | First chunk or row | Last | Peak resident |
  |---|---|---|---|
  | C, materialized | 19-21 ms | 149-159 ms | 716-722 MB |
  | C, streamed | 4 ms | 221-224 ms | 262-273 MB |
  | JDBC, default | 24-26 ms | 4,977-5,059 ms | 813-814 MB |
  | JDBC, streamed results (`jdbc_stream_results`) | 8 ms | 5,169-5,324 ms | 358 MB |

  HOMEWORK 6's JDBC figures are lower (718-719 MB by default, 293-294 MB streamed), in part because they are Linux's
  `/proc` figures, from another machine. On macOS the peak also counts freed pages that can be reused (S6's note).
  Compare within one table only.
- **Every array, schema and stream released exactly once:** S1 measured it on ADBC. The spike's facade releases each
  chunk once in a `finally`, but it was not counted on this route. 8d needs that leak witness, and S1's README asks
  for a longer one on Linux.
- **The bytes under null slots:** S1 found they differ from run to run on ADBC. Measured again on the C API route,
  100,000 rows sorted, four nullable columns, three fresh databases a run:
  - The values with null slots masked are identical across runs and processes, on both libraries.
  - The bytes under null slots differ: 3 of 3 runs on 1.5.6, twice; 2 of 3 on 1.5.5.
  - In a small fresh query, the INTEGER values under nulls read 0, -613566757, 1227133513, -1227133513: the bit
    patterns of an earlier query's doubles, on ANOTHER database in the same process.
  - So framing the buffers as they are would break `arrow.same_answer`, and could carry one database's values into
    another's answer. **8d must zero what lies under a null and the validity bits past the length** (PROPOSED: a
    test with a planted dirty buffer).
- **S2's `Batch` accessor:** a `Batch.Representation` in `//core:result`, with `ByteBuffer`s and no FFM type, and the
  Arrow-backed implementation exec-side. It is 8d's starting shape, reused as recorded, not run again.
- **S3's home for the downcalls:** `REFLECTION_BANNED` bans `java.lang.invoke..` whole. With the binding judged, it
  named the two `MethodHandle.invokeExact` calls and nothing else; no rule bans `java.lang.foreign` as such. S3 placed
  the binding outside the judged jars and made seven guard edits, one of them a loosened rule (`EXEC_MAY_REACH`
  widened by a package). It also listed what no guard sees (section 4.6 there). Reused for D17, with this spike's
  guard run beside it (section 5).

## 7. The decisions, each PROPOSED

**D16, go or no-go: GO, on six conditions.**
- **The evidence for going:**
  - Correctness: every target section 5 lists as run passes on the binding, with core's own decode unchanged, save two
    of core's tests that read through JDBC themselves and the scorecard's allocation pins (condition 1).
    `same_answer` holds. PCT's five DuckDB suites give the same verdicts on both roads, test by test.
  - Speed: the C read of 10M x 5 takes 0.15 to 0.22 s, against JDBC's 5 s.
  - Memory: streamed, the peak is 262-273 MB, against 813-814 MB through JDBC by default and 358 MB with its
    streamed results (macOS, section 6).
  - The trap: the tests' fixtures follow the connector, so it is solved by moving the connector, with no shared engine
    and no reflection.
  - Core needs no callback.
  - Served over HTTP, still boxed behind today's seam, the answer took 57% of JDBC's raw read (one run, section 5).
- **The conditions:**
  1. **8b and 8d land before 8e.** Read through today's row seam, the spike's facade allocated 28% more on the
     scorecard. The gain needs 8b's batch seam and 8d's buffers.
  2. **8d writes zeros where a null slot's bytes would go,** with a planted dirty buffer as its test. This departs
     from the design's text ("`ArrowWriter` frames them as they are"), so it is the owner's to rule here. Three ways:
     - zero DuckDB's buffers in place, against the Arrow C data interface (a consumer "SHOULD consider the exported
       data ... to be immutable");
     - copy each buffer and zero the copy, whose allocation is what step 8's proof pins falling;
     - **PROPOSED:** the writer writes zeros in place of each null's bytes as it frames, reading the validity bitmap,
       with no copy and no change to DuckDB's buffers. A null carries no value, so the zeros are how the answer is
       written, never what it is (tenet 2 of the six). Its cost was not measured: 8d measures it on the scorecard.
  3. **The streaming calls are accepted as deprecated,** watched at every DuckDB bump, with step 4's memory row as the
     guard. DuckDB has no other streamed route: materialized, the peak is 716-722 MB.
  4. **The transactions take section 1's way (2),** the plan's declared statements, with the snapshot's level checked
     against DuckDB's one (SERIALIZABLE refused, as today). The keyword read is settled the same way: it becomes plan
     data or goes. If the owner prefers way (1), the driver's verbs are read as within A3. If the owner reads them as
     a fourth act, 8e changes A3 first.
  5. **Every lane of section 5's "not run" table runs green on the binding,** but the guards (D17's evidence). That
     is PCT's channel B and door parity, core's parity, timeseries and stress suites, the regenerated goldens, the
     other databases' lanes, and the apps and servers (their launchers given the flags). They need nothing 8b to 8e
     builds, so they run on the spike's variant B before 8b starts. The corpus can run only once 8e moves its
     workspaces.
  6. **The test-only `java.sql` facade is accepted** as how the tests keep their JDBC connection after 8e (section 4).
     On the spike it is about 2,060 lines (`DuckCJdbc` 1,419, `DuckCStubs` 645). It decodes DuckDB's answers into Java
     values for the tests' own reads only, never for the product's. Against the design's "no second route, no new
     reader", the owner rules it. The alternative is section 4's second way (the tests on a session handle): 118 sites
     rewritten, and the helpers behind 186 more. PROPOSED too: the facade matches JDBC's carriers where the two failing
     classes need them (`java.sql.Timestamp` from `getObject` on a TIMESTAMP, and `DatabaseMetaData.getColumns`), so
     core's tests pass unchanged, as the design's proof asks.
- **What would turn it to no-go:** one of those lanes showing on the binding a difference the suites run here did not,
  the owner refusing the deprecated streaming call, or the owner refusing both the facade and section 4's second way.

**D17, where the binding lives: as the plan recommends.**
- The moved module stays outside the judged jars, with a narrow ArchUnit rule of its own: `java.lang.foreign` and
  `MethodHandle.invokeExact` only; no `MethodHandles.Lookup`, no `Class.forName`, no `getDeclared*`, no
  `setAccessible`.
- It is never a pardon in `REFLECTION_BANNED`.
- `AuthenticatedUser` and its registration stay in the warehouse. The spike shows core needs no callback, so nothing
  core uses looks a Java member up by name.
- The module gives the warehouse hooks for registering its function, binding and forgetting a principal, and its
  session macros, and names none of them.
- S3's lesson applies: pin exec's reach to the glue's own classes, never widen `EXEC_MAY_REACH` by a package.

**D18, shipping the library: as the plan recommends, and from the same pin.**
- The library sits beside the server's jar by default, with `--duckdb-library` to override. It is never unpacked
  from a jar at run time.
- The file is the one inside the pinned `duckdb_jdbc` jar, taken out at build time by `jar_entry`, as the warehouse
  and S3 do. The tests' JDBC and the server's binding then run the same bytes and the same version, from one pin
  (`tools/deps/jars_table.bzl`'s `duckdb_jdbc`; the warehouse's `duckdb_jdbc_warehouse`, 1.5.5.1, goes).
- It is 107,640,704 bytes on macOS (universal). One version for core and the warehouse: 1.5.6.0.
- `Enable-Native-Access: ALL-UNNAMED` goes in the executable jar's manifest, which no target sets yet
  (`deploy_manifest_lines`), and `--enable-native-access` goes on `bazel run`'s flags.
- The three launchers follow: `query-store/test/lite-server.ts`, `query/demo/verify.mjs` and
  `fixtures/saved-queries/make.mjs`.
- S3 found that no guard watches JVM flags. A test that starts the server's jar as shipped would catch a missing
  manifest line.

**D20, the timestamp: as the plan recommends.** See section 2: convert in bulk, keep today's answer and its refusal,
and rule the unit with S125. The cost is the same for all three ways.
- The reading the plan leaves to the owner, PROPOSED: a microsecond count multiplied by 1,000 is the same instant
  written in a finer unit, and widening a 32-bit integer is the same number in a wider slot. By tenet 2's test ("does
  this Java change what a value is, or only how it is written on the wire?"), both are writing, not deciding. Each is
  registered by name in `WriterCarriageGuardTest`, which names such operations today (section 5).
- An instant outside the 64-bit nanosecond range stays an error, as today. It is never wrapped or clamped.

## 8. A size for 8b to 8f

| Step | What | Size | PRs | What it rests on, and the main risk |
|---|---|---|---|---|
| 8b | `Statements` hands on a whole batch; JDBC fills primitive columns a column at a time; every database | L | 1 | not spiked here. It touches `JdbcStatements`, `JdbcDecode`, `PlanRunner`'s sinks, `result.Batch` and MongoDB's statements. The allocation pins move down |
| 8c | the binding becomes its own module: one DuckDB version (the warehouse moves to 1.5.6.0); `bind_value` for every slot type; the streaming call; the empty-list guard; hooks for the warehouse; its own rule (D17) | M | 1 | the spike's copy: about 1,270 of the folder's 2,223 lines move (`Duck`, `Database`, `Conn`, `Result`, `TypeNames`, `DuckLibrary`, `DuckException`, with `AuthenticatedUser`'s calls taken out). The 782 that depend on the warehouse's own packages (`Collect`, `ColumnData`, `ArrowStreams`, `DuckValues`, `TypeTree`) and `AuthenticatedUser`'s 172 stay. Risk: the warehouse's own tests on 1.5.6 |
| 8d | the Arrow-backed batch behind the accessor; `ArrowWriter` frames buffers; null slots zeroed; narrower integers widened; D20's conversion; the session's Arrow options pinned | L | 1 to 2 | S2's shape; the spike's readers (every type core answers, as boxed values today). Risk: the writers' carriage guard (`WriterCarriageGuardTest`) and D20's ruling |
| 8e | `DuckDbConnector.ownSessions()` on the binding: a `Statements` of 13 methods; `SystemDatabase`'s catalog turn and `Sessions`' JDBC-only paths (`beginTurn`, `endTurn`, `check`, `product`, `openPrivate`'s `Connection`); one database per file (`PlanSessions` opens a file or URL database anew per use; an in-memory one is kept by the target's content); step 6's keeper for kept in-memory databases; the test facade and backends, the corpus's workspaces, the 25 files; `DuckDbCells` deleted; the guard; `duckdb_jdbc` out of the drivers | L | 2 | the spike: every `java.sql` call core makes maps to the binding, and variant B. Risk: the DuckDB lanes not run on the binding here (section 5), the corpus among them |
| 8f | the library beside the jar, the flag, the manifest line, the launchers, packaging per platform | S | 1 | the warehouse's packaging (`warehouse_folder`). Risk: the four other platforms' libraries, built but not run here |

About seven PRs. The order is the plan's: 8b, then 8c and 8d (8c can go beside 8b), then 8e, then 8f.

## 9. Limits of this record

- One machine, macOS arm64. The memory figures are `/usr/bin/time -l`'s peak resident size, which on macOS also
  counts freed pages that can be reused (S6's note). HOMEWORK 6's Linux figures are `/proc`'s.
- The timings are this machine's, while other agents' builds may have run. They are medians of short runs, not a quiet
  re-run.
- Every suite on the binding, the timing scorecard and the guards ran once each.
- The spike's facade is test-shaped: it decodes to boxed Java values. It proves the mapping and the correctness, not
  8d's speed or allocation.
- The spike's counters, per test class: the product's statements, counted in `JdbcStatements.send` (a test's own
  statements on its connection are not counted); every open on the binding; and every row read through the facade,
  the tests' own reads included. A few opens fell outside any test (in a class's setup): 2 to 24 a target, with no
  statements or rows. The totals above leave them out.
