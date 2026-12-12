# The serving path: the plan of work, start here (2026-12-12)

**For a session from any account.** Everything needed to do this work is here or linked from here: the goal, the
user's words, how an answer travels today (with file and line), the research and its numbers, each step's brief, what
the user must rule, how to land, and the traps already found. The design is `docs/designs/2026-12-11-serving-path.md`
(one page; read it second). The measurements and the programs that made them are `HOMEWORK.md` and `probes/` beside
this file.

**Status, 2026-12-12.** The design is **not yet signed off**: no step below starts until the user signs it (its
"Signed off" line, in their words). Nothing of this plan is built. Main is at `93005e7c81` (PR #165, the Arrow data
path's P0, merged 2026-12-11; main's CI green for it). This folder and the design live on the branch
`claude/sweet-mendel-0cnjcc` of `neems2/legend-lite` until step B lands them. Progress goes in section 10, one line a
PR.

## 1. The goal

Between a database and a client, lite's server computes nothing: it carries the answer. So the serving path should cost
what the database and the network cost, and stay healthy whatever clients do. Four measures:

- **Speed:** lite adds little over the database's own best export. DuckDB, 10,000,000 rows by 5 columns: today the JDBC
  read alone is 3.7 s; DuckDB's own Arrow export is 0.28 to 0.35 s (`HOMEWORK.md`, section 1).
- **Memory:** bounded by one batch per request, in every format.
- **Isolation:** a slow or stalled client costs only itself; an overloaded server says "busy" at once; health and
  control routes always answer.
- **Ending:** every answer ends saying whether it is whole, and if not, why.

And with the fewest outside jars, each behind a wall that cannot leak into the planner.

## 2. Read first, in this order

1. `AGENTS.md` (the rules; it overrides any default), then the rulings its sections link for the areas you touch.
2. This file, then the design (`docs/designs/2026-12-11-serving-path.md`), then `HOMEWORK.md`.
3. How to land: `docs/decisions/merge-flow-2026-12-10.md`, `tools/ci/AUDIT_BRIEF.md`, `docs/GATES.md`; Bazel in a cloud
   session: `docs/CLOUD_SESSIONS.md`.
4. P0 as built: `docs/ARROW_DATA_PATH_PLAN_2026_12_06.md`, section 3 (the scorecard), section 4 ("P0 as built"),
   section 5 (decisions 1 to 10). Its P1 to P6 are replaced by this plan (step B records that).
5. On GitHub (`gh api`): PR #165 (the review `6230368155` of 2026-12-07; the rulings comment `7550226716` of
   2026-12-09; the audit record `7631557549` of 2026-12-11), issue #171 (the first clean-sheet design: its five
   guarantees and its proposals for "busy" and an end-of-answer status are reused below), PR #217 (a contributor's
   draft design for connection pools: `git fetch origin pull/217/head`).
6. For step 5: `warehouse/src/main/java/com/legend/warehouse/server/duck/` and
   `docs/WAREHOUSE_FFM_HOMEWORK_2026_09_26.md`.
7. The rulings this rests on: `docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md`, R8 and R9 (section 1) and section 2.

## 3. The user's words (what governs, verbatim)

- **2026-10-26, R9** (no third-party dependency in the compiler, the WebAssembly planner or the native image): "I don't
  want to compromise on that". The same program's section 2: "If a measured gap ever shows on a route that could hand
  over Arrow buffers as they are (DuckDB through the foreign-function API in core, a cloud driver's Arrow results), an
  Arrow-backed batch implements the same accessor and no writer changes."; its section 8, of that route: "never in the
  compiler or the native image, never the default".
- **2026-12-09, on PR #165** (from the plan document, section 5, and the rulings comment): the plan "lands as a draft";
  "Decision 2 (the JDK server now; Jetty only if spike S4 measures a gap): accepted."; of the thread pool, "accepted. A
  bounded queue that answers 'busy, retry later', per-database limits and a separate pool for control routes are
  wanted, together, in the follow-up (#171), not in this PR."; the direction "One streaming mode": every answer, on
  every door and in every format, is written by its writer to the response as the run produces it (the plan's top
  note has the full text).
- **2026-12-11, of the 30 s wait PR #165 dropped:** "we shouldn't optimize probably for multiple connections to same in
  process database - we can spin up multiple but probably always only one reader each - that was kind of a simplifying
  assumption in my mind not to make this a huge refactor and huge machinery for a case that is not going to happen".
- **2026-12-11, merging PR #165:** "I'd like to get this merged if you don't have crazy bad reaction to it and then we
  can work on it here to make it better".
- **2026-12-11, the step back:** "I'm also very happy to rewrite the code we just merged if gets to a better outcome for
  the product. How do you think we should attack the problem clean sheet with no constraints? Don't let prior rulings
  or my ideas cloud your judgement".
- **2026-12-11, dependencies:** "We can let very select and slimmed down dependencies into the serving part - that
  should be a super walled off space that can never leak"; "I think we are going to have to allow for jetty if we want
  a enterprise grade server but it should be the most most slimmed down possible version of the jar"; "we should LOOK
  at the arrow jars and see how helpful they actually are"; then "I don't think it is a MUST to do our own private
  jetty jar but I would love to have as slim dependencies as possible".
- **2026-12-11, on the first draft of the design:** "Why is there an arrow fallback to jdbc?"; "Why are things like
  connection pooling and streamed json out of scope?"; "Why do we need reflection? That is a deal breaker"; "Didnt we
  already implement duckdb arrow through c lib in warehouse?". The design was rewritten for all four: one way into
  DuckDB, no reflection anywhere, pools and every format in scope, the warehouse's binding reused.
- **2026-12-12:** "Can you write up a full holistic plan here of what we want to get done and how?" (this file).

None of these is a sign-off of the design. Never write a ruling or words the user did not give.

## 4. Where things stand (2026-12-12)

- **PR #165** (contributor `rafaelbey`): merged 2026-12-11 as `93005e7c81` (head `35c4b83a8b`). The owner's side
  promised on it (the audit record, `7631557549`) a follow-up "straight after the merge" with two must-fixes: (1) the
  scorecard's speed row reported without a gate until the nightly has about two weeks of history; (2) a signed-off
  design page and two corrected sentences in the records. Step A does (1); step B does (2), with this design as the
  signed-off page instead of the separate P0 page the comment named (tell the user; say so on #165 only on their word).
- **The branch `claude/sweet-mendel-0cnjcc`:** `e4ba3509` (step A's change, **untested**: its Bazel run was cancelled),
  then the design and this folder. Take files from it; do not build on its history (section 9).
- **Issue #171** (open): its order of work is replaced by this plan. **PR #217** (draft, docs only, head `21fe1fa119`,
  not reviewed by the owner's side): `docs/designs/2026-12-11-connection-pools.md` with probes in
  `docs/records/connection-pools-2026-12-11/`; it asks five rulings (step 3).
- Nothing else is in flight for this path.

## 5. How an answer travels today (main at `93005e7c81`)

**The server.** `core/src/main/java/com/legend/server/LegendHttpServer.java` (954 lines) is the only class anywhere in
core, the test runner or compatibility that names `com.sun.net.httpserver`. `HttpServer.create` at :152; handlers on
`Executors.newFixedThreadPool(max(8, 2 x cores))` of platform threads at :65 ("never virtual: a native driver's blocking
call would pin a virtual thread's carrier"); `/health` at :232; the streamed body holds the first 64 KiB (`HELD`, about
:460) so an early failure is still a proper HTTP error and a small answer goes whole, then sends chunked; HTTP/1.0
clients get the whole answer. `WriteStall.java` (230 lines) times each socket write and cuts a client that accepts no
bytes for `--write-stall` seconds (default 20, must be > 0 and < 30); its run then lets its database go, about 22 s
after the client stops. `stop()` waits 10 s for handlers. The edge's routes mount through `MountProvider`
(`LegendHttpServer.Mount`).

**The routes that return data.** Lite's `POST /api/lite/v1/query/run`, body `{model, query, runtime, format, params?}`,
`format` required, `json` or `arrow` (`LiteV1Planning.java:87`): `json` answers `{shape, columns, rows}` built whole;
`arrow` answers `application/vnd.apache.arrow.stream`, streamed since P0. `query/plan` answers the plan without running
it. legend-engine's `/api/pure/v1/execution/execute` (`edge/PureV1Routes.java:100`): TDS JSON built whole, or with
`?serializationFormat=ARROW_IPC` a zstd frame (no content size) around an Arrow IPC stream, streamed, sent as
`Content-Type: application/json` with `x-legend-response-format: FormatNotSet` (upstream's headers, matched on purpose).
No route offers CSV, though `result.CsvWriter` exists.

**The run and the read.** `com.legend.Execution.run(...)` drives `exec.PlanRunner`. JDBC is the read:
`exec/JdbcStatements.java:451` loops `rs.next()` with `JdbcDecode.Reader.row` (`JdbcDecode.java:96`), a new
`ArrayList` a row and `getObject`/`getString` and a decode a cell. `result/Batcher` fills `result/Batch` (columns of
`long[]`, `double[]`, `boolean[]` or boxed `Object[]`, each with a null mask; `DEFAULT_CAPACITY` 1024 rows) a row at a
time; writers read it back a cell at a time through `Batch.get(row, column)`. `result/ResultSink` (`columns`, `batch`,
`end`, one thread, in order) is the one streaming protocol (R8). The writers: `ArrowWriter.batch` (:82), framed by
`//arrow_ipc` (lite's own FlatBuffers framer on `java.base`, shared with the warehouse); `JsonRowsWriter.batch` (:51);
`CsvWriter.batch` (:48); legend-engine's in `com.legend.edge` (`EngineAnswers.Planned`, `PureV1Writer`,
`PureRelationTextWriter`). Per-cell Java work happens three times: the read, the batch fill, the writer.

**Connections** (`exec/Sessions.java`, `exec/PlanSessions.java`, `cache/HandleStore.java`). `Sessions.Opening` (:563) is
`Url` (a new `DriverManager` connection for every use: every file or server database, so no reuse at all), `Named` (an
in-memory database the connector keeps by name: H2) or `Held` (an in-memory database living as long as its one
connection: DuckDB, SQLite; `DuckDbConnector.java:33-38`). Kept databases (the platform's, `Held`, auto-named `Named`,
projects' at `PlanSessions.java:367`) sit in a `HandleStore` keyed by content hash with "No eviction" (`HandleStore:26`)
and are lent one request at a time through `Sessions.locked` (:317), a plain lock (the 30 s wait was dropped). The
system catalog (`exec/SystemDatabase`) is one per process per engine, behind its own turn lock. A connector may bring
its own sessions instead of JDBC (`DatabaseConnector.ownSessions()`, `open(def)`; MongoDB's does, in
`core/src/main/mongodb/`), giving its own `exec/Statements` (`query`, `rows`, `update`, `columns`, `describe`,
`inTransaction`, ...; rows handed on one at a time).

**The walls.** `tools/deps/CoreClosureTest`: `//core:core` reaches no jar; `DRIVER_JARS` lists every driver jar exactly;
code that must compile against a driver sits in a side module found by `ServiceLoader` (`:duckdb_cells`,
`:postgres_cells`, `:mongodb_connector`). `tools/deps/ArrowClosureTest`: no `arrow` repository in the five planner
closures (`plan_side_closure`, `wasm_closure`, `wasm_engine_closure`, `native_closure`, `native_image_closure`).
`ArchitectureTest.REFLECTION_BANNED` (:2110) bans `java.lang.reflect..` and `java.lang.invoke..` and reflective `Class`
methods in every judged jar outside `com.legend.edge..` and `com.legend.compat..` ("no pardons"); the judged jars are
the list `legend.product.jars` (`ArchitectureTest:44`, pinned complete by `theImportIsEveryProductLibrary`). Product
jars are pinned leaf jars in `tools/deps/jars_table.bzl` (coordinate, sha256, users), named in `MODULE.bazel`'s
`use_repo(product_jars, ...)`. The server is a plain JVM binary, `//core:server` (`server_deploy.jar`), not a native
image. JDK: bytecode 21, run on JDK 25.

**Who uses this path.** The Query app (browser, `query/run`, Arrow by default), Studio against a server, remote
DataCube and every legend-engine client (the edge's execute), and every cloud database. Not on it: DataCube and Studio
in the tab (the WebAssembly planner, then DuckDB-WASM), the Python library (the native library plans, duckdb-python
runs, pyarrow tables), the warehouse's own SQL API.

**The warehouse already reads DuckDB the fast way.** `warehouse/.../server/duck/` (2,223 lines; `Duck.java` 410,
`ArrowStreams.java` 200, `Conn`, `Database`, `Result`, `DuckValues`, `TypeTree`, `DuckLibrary`, ...) calls DuckDB's C
API (`duckdb.h` v1.5.5) through `java.lang.foreign`: "no JDBC, no reflection, no library beyond DuckDB's own". It opens,
prepares, binds (varchar, int64, double, boolean, null), runs, fetches each 2,048-row chunk as Arrow buffers in one call
(`duckdb_data_chunk_to_arrow`), interrupts, and frames with `//arrow_ipc` (its type decisions: UHUGEINT as decimal text,
ENUM as text, TIMESTAMP WITH TIME ZONE tagged UTC). The native library is given by `--duckdb-library` (`DuckLibrary`),
never unpacked from a jar; `//warehouse:duckdb_library` takes `libduckdb_java.so_<platform>` out of DuckDB's JDBC jar
(`warehouse/BUILD.bazel:22-26`: Linux x86-64 and arm64, macOS universal, Windows x86-64). It pins DuckDB JDBC 1.5.5.1;
core pins 1.5.6.0. A call costs about 8 ns on the JVM, 2.3 us in a native image. `WarehouseClosureTest`: the warehouse
reaches nothing of core.

## 6. The research and its numbers

**The homework** (`HOMEWORK.md`, every run; programs in `probes/`):

| Finding | Number |
|---|---|
| JDBC read, a getter per cell, 10M x 5 from DuckDB | 3.7 s |
| DuckDB's Arrow export into Arrow's Java library, written as IPC | 0.34 to 0.37 s, 10 jars |
| DuckDB's Arrow stream read with the JDK alone (`Hand.java`, 117 lines) | 0.28 s, no jar |
| Arrow Java 20.0.0's minimum for that | 10 jars, 4.5 MB, 3 of them Jackson (its schema class builds an `ObjectMapper`), needs `--add-opens=java.base/java.nio=ALL-UNNAMED`, JNI for 4 platforms (none for macOS x86-64), JDK 25 warns its `sun.misc.Unsafe` call "will be removed" |
| Jetty 12.1.16's core | 4 jars + `slf4j-api` (5 jars, 2.3 MB), nothing else; no single-jar artifact exists |
| Jetty, a reader that stops reading, idle timeout 5 s | server's write failed at 5,009 ms; `/health` 3 ms at worst meanwhile |
| Jetty, a 524 MB download | 408 ms, first byte 97 ms (cold JVM) |
| In Jetty's 4 jars | TLS, `QoSHandler` (limit, bounded wait, reject status), connection limits, graceful stop, request log, `setIdleTimeout`, `setMinResponseDataRate`, `setOutputBufferSize`, `VirtualThreadPool` |
| Tomcat's `tomcat-embed-core` 11.0.30 (not run) | one jar, 3.6 MB, servlet API inside |

Releases on Maven Central on 2026-12-11: Jetty 12.1.16, Arrow Java 20.0.0, ADBC 0.25.0, HikariCP 7.1.0, Tomcat
11.0.30. Maven Central answers bursts with 429: fetch with a retry and a pause.

**The pinned cloud drivers** (read from the jars, not run): Snowflake 4.4.0 carries a shaded Arrow; Databricks 3.4.3
reads Arrow chunks inside; BigQuery 1.6.0 has `BigQueryArrowResultSet`; ClickHouse 0.10.0 offers
`ClickHouseFormat.ArrowStream` and the raw response stream. Each receives Arrow and unpacks it a cell at a time for
JDBC; none hands batches over through a public interface. Later work, by measurement, not this plan.

**PR #165's live probe** (`probes/ReviewProbeTest.java`, a kept in-memory DuckDB, real sockets), the baseline step 2
must hold: first byte 0.4 s after P0 (4.7 s before); `/health` during a slow download 2 ms (27 s before); a stalled
reader cut and its database let go about 22 s after it stopped; and still open: `/health` took 24 s once slow readers
filled the 8 handler threads (step 4 fixes that).

**The Arrow scorecard on main** (`core/src/test/java/com/legend/server/ArrowScorecardTest.java`; `PINS` at :81):
`alloc_bytes_per_row` 1,398, `alloc_x100_per_answer_byte` 2,573 (both gated on every PR, +10%); `first_byte_x100` 10,
`run_ahead_x100` 25, `speed_x100` 191, `concurrent_x100` 50 (the `TIMED` rows, gated on Linux x86-64 by the nightly's
`//core:arrow_scorecard_timing_test`, manual and exclusive); `same_answer` 1; `limit = pin + max(pin x tol%, SLACK=2)`.
Speed over 32 local runs (12 on `bd3b3bbe97`, 20 on `35c4b83a8b`, same product code): min 160, median about 196, max
230; above its limit of 219 in 3 of 32. The fork's CI measured 191, 169, 189, 172. `tools/guards/shrink_only.py`
watches `PINS`, `TOLERANCE_PERCENT`, `SLACK`, `TIMED`.

## 7. The steps

Each step from 1 on: its own draft PR (or PRs), tier 2 (xhigh audit), `run-heavy` once on its final commit, `Design:
docs/designs/2026-12-11-serving-path.md` in its description and `design=` the same in its audit record line (the gate
accepts a design only once its sign-off line is in). A step that must depart from the design stops and asks the user
(the design's last section).

### Step A. The speed row reported, not gated (owed on PR #165)

- **Change:** commit `e4ba3509` (cherry-pick it onto a branch from main): removes `"arrow.speed_x100"` from `PINS` and
  `TOLERANCE_PERCENT` with a dated note, records that "worst of four" merged as built (the audit's nit), and says so in
  `ArrowScorecardTimingTest`'s javadoc. Its Bazel run was cancelled: **compile and run it first.**
- **Check first:** what the card does with a `TIMED` row that has no pin (`limit`, `report`): it must print the row and
  gate nothing, not fail on a missing key. Fix the code if it does; do not put a pin back.
- **Run:** `//core:arrow_scorecard_test`, `//core:arrow_scorecard_heap_test`, `//core:arrow_scorecard_timing_test`
  (alone), `//tools/guards/...`; the gate's shrink-only job judges the pins (by its header it flags an entry added or
  raised, not one removed; the dated note is `AGENTS.md`'s rule for guard files all the same).
- **Landing:** tier 2 (`core/`), xhigh audit; no new mechanism, so `design=none:test` if the auditor confirms it needs
  no design (the serving path design is not signed yet and cannot be named). No `run-heavy` needed beyond what the
  auditor asks: it changes one test's gate.
- **Then:** after about two weeks of nightly history, a later change pins speed from it. Not this plan's.

### Step B. The design and this plan land (the user's word)

- **Files:** the design, this folder; `docs/ARROW_DATA_PATH_PLAN_2026_12_06.md`'s top note (P1 to P6 and decision 2
  replaced by the serving path design; decision 9's drop agreed by the owner on PR #165 on 2026-12-11, comment
  `7631557549`, replacing "as the contributor reports, not yet in the pull request's thread"; "#171's connection per
  read" replaced by "not planned: the owner, 2026-12-11"), the same two sentences in section 5 row 9 and in
  `docs/gates/log/2026-12-07-the-arrow-data-path-s-p0-the-scorecard-on-every-ci-run.md`. Ask the user whether
  `docs/decisions/standing-documents.md` gets a row for this plan (a rules file).
- **Sign-off:** the user's own words in the design's line, `**Signed off:** the user, <date>: "<their words>"`, before
  the last audit. Comments on #165 and #171 pointing here: only on the user's word, with the footer the environment
  requires.

### Steps 1 and 2. The serving wall, and Jetty as the server (one PR)

- **The wall** (`tools/deps/`): a list `SERVER_JARS` beside `DRIVER_JARS`, exact: `jetty_server`, `jetty_http`,
  `jetty_io`, `jetty_util`, `slf4j_api`; a genquery of the server's closure; a test that the server's external jars are
  exactly `DRIVER_JARS` and `SERVER_JARS`, and that the five planner closures hold none of `SERVER_JARS`. A jar joins
  only on the user's word, with its homework recorded.
- **The jars:** five entries in `jars_table.bzl` (coordinate, sha256 checked against Maven Central's `.sha1`), the names
  in `MODULE.bazel`'s `use_repo`. The four Jetty jars as published: no servlet, HTTP/2, JMX or WebSocket module, nothing
  merged or trimmed (the user: a private jar is not a must).
- **The module:** a side module (say `core/src/main/jetty/`, `:jetty_transport`) is the only code importing Jetty; it
  joins `legend.product.jars` (so every ArchUnit rule judges it) and `:server`'s runtime deps. Core keeps the routes,
  `Mount`/`MountProvider`, `LiteV1Api.Response` and `Streamed`/`Buffered` as transport-neutral types; the module adapts
  them to Jetty's `Handler.Abstract` (`Content.Sink.asOutputStream(response)` for a streamed body).
- **Settings replace code:** `--write-stall` becomes the connector's idle timeout (same flag, same bounds, same meaning:
  a client making no progress is cut); Jetty's `QueuedThreadPool` of platform threads at P0's size replaces the fixed
  pool (keep platform threads: JNI calls still pin a virtual thread's carrier); graceful stop at 10 s.
- **The 64 KiB hold must be shown, not assumed:** `ArrowWriter` flushes after every batch, and a flush commits a Jetty
  response. Either the hold stays as a small piece of core's response (ignoring flushes until 64 KiB or the end) or a
  Jetty setting does it; P0's tests decide (`LiteV1PlanningTest` and the edge's).
- **Deleted in the same PR:** `WriteStall.java` and its test (its assertions move to a test of the idle timeout), the
  fixed pool, every `com.sun.net.httpserver` import; a guard (ArchUnit) that no judged class depends on
  `com.sun.net.httpserver..`. `JavaEvalLedgerTest` names `WriteStall.java` in a list of server files (:1383): remove the
  entry with a dated note; if the new module's files need entries there, each is added with a dated note naming this
  design.
- **Ask the user (D8):** Jetty logs through slf4j; with no backend it prints three warnings and logs nothing.
  Recommend a provider of our own in the module (a few classes, routing to `System.Logger`, zero jars) over
  `slf4j-jdk14` (one more jar).
- **Proof:** the wall's tests; `//core:core_tests_server` and the edge's server tests pass, changed only where one names
  a deleted class; the scorecard's gated rows hold; `ReviewProbeTest` re-run (first byte, slow reader, stalled reader
  cut and database let go, `/health` during a slow download) against section 6's numbers.

### Step 3. A pool per database

- **Today:** no reuse for file or server databases; kept in-memory databases live for the process.
- **The design:** a bounded pool per database, idle connections closed; a kept in-memory database a pool of one
  (today's lock, by the user's assumption), closed when idle and built again from its load.
- **PR #217** designs this step and asks five rulings: the direction (pools for all, in-memory a pool of one,
  connections per read later), closing an idle kept project database against "No eviction", the defaults (10 minutes,
  64 databases) and refusing rather than waiting, a smaller `threads`/`memory_limit` for kept DuckDB, and building the
  pool in exec rather than taking a library. Review it against this design and bring the user one recommendation per
  ask; it is the contributor's PR (who builds the step is the user's call).
- **Our view to check:** the pool must hold any `Sessions.Session`, JDBC or a connector's own (MongoDB's, and step 5's
  DuckDB), so a JDBC-only library (HikariCP) cannot be the one mechanism: build it in exec. **Open question (D3):** a
  kept database that has been written to cannot be rebuilt from its load. Find whether any write reaches a kept
  database (`docs/WRITES_DESIGN_2026_10_18.md`; `WritePlansH2Test` asserts a write plan never changes the database the
  runner shares) and never close one that has. H2's named in-memory database needs `SHUTDOWN` before its close (#217's
  probe).
- **The pool's size is step 4's limit:** design them together.
- **Proof:** a remote database's connection reused across requests; an idle in-memory database closed and built again
  with the same answers; the scorecard holds; no new known red.

### Step 4. Every format streamed, "busy", and an end to every answer

- **Streaming:** lite's JSON, legend-engine's TDS JSON and (if a route is wanted) CSV written to the response as batches
  arrive, the same writers, byte for byte the whole answer (a test compares the two for each format and door). The
  scorecard gains a JSON row (allocation per row, the capped heap). Until this lands, P0's held answers run as many at
  once as the handler threads.
- **"Busy" (D4):** a request that gets no connection from its database's pool within a short wait is answered at once;
  recommend 503 with `Retry-After` on lite's door. Control routes (health, LSP, compile, plan) sit outside every limit
  (Jetty's `QoSHandler` around the data routes only, or the pools' own wait). legend-engine's door answers as upstream
  does when busy: read upstream's behaviour from the pinned sources, never guess.
- **The end of an answer (D5), lite's door only:** a status saying whole or failed, the row count, the run id and the
  error record. Issue #171's proposal: JSON, a closing field; Arrow, a short trailer after Arrow's own end-of-stream
  marker (ordinary readers stop at the marker); HTTP trailers are out (browsers cannot read them). legend-engine's door
  keeps the cut (P0's decision 4), as upstream.
- **Proof:** byte-identical streamed answers; "busy" within the wait with `/health` unaffected; the end status on a run
  that fails after its first batch.

### Step 5. DuckDB through its C library, one way

- **5a, homework first (read-only; may start any time):** what core's DuckDB use needs against what the warehouse's
  binding gives: binding every slot type (`exec/PlanParameters`), every type lite answers (PCT and the corpus run on
  DuckDB), the session's setup statements and extensions, loads (`ExecutionPlan.LoadStep`), `columns`/`describe` (the
  `LIMIT 0` probes; the binding has `duckdb_prepared_statement_column_*`), transactions, cancel, `duckdb_cells`' JSON
  cells; and every test or test-runner class that opens DuckDB by JDBC (`testbackend.TestBackends.platformFile` and
  more). Bring the user the inventory and the size of the step before 5b.
- **The trap to settle in 5a:** DuckDB's JDBC driver loads its JNI library from a copy it unpacks to a temporary path;
  the C binding loads `--duckdb-library`'s path. Two paths are two copies of DuckDB in one process: one database file
  opened by both is two engines on one file, and an in-memory database exists in one copy only. Test fixtures written
  by JDBC and read by the product's binding must therefore never share a database, or the tests move to the binding
  too (the old plan's spike S5 asked this).
- **5b, the binding moves out:** `warehouse/.../server/duck/` becomes a module of its own (as `//arrow_ipc` moved out on
  2026-10-29), reaching neither core nor the warehouse; the warehouse depends on it; one DuckDB version for both (core
  is on 1.5.6.0, the warehouse on 1.5.5.1).
- **5c, the batch seam:** `Statements` gains a way to hand on a whole batch; `Batch` gains an implementation backed by
  the chunk's Arrow buffers behind today's accessor; `ArrowWriter` frames such buffers as they are (the one writer that
  changes, which the design records against the 2026-10-26 ruling); the other writers read through the accessor. A
  column DuckDB exports narrower than the answer's type (a 32-bit integer for Pure's Integer) is widened in bulk, as a
  writing step, never a change of value. DuckDB's Arrow options pinned per session (the old plan's P3:
  `arrow_output_version`, `arrow_lossless_conversion`, `produce_arrow_string_view=false`; the binding already calls
  `duckdb_connection_get_arrow_options`). Timestamps keep the slot's unit (the old plan's decision 5).
- **5d, the connector:** `DuckDbConnector.ownSessions()` gives sessions on the binding (the seam MongoDB's connector
  uses); kept in-memory databases go through step 3's pool, not `Opening.Held`.
- **5e, JDBC leaves DuckDB's product path:** no class of core's product opens `jdbc:duckdb` (a guard); `duckdb_jdbc`
  leaves the product's driver list (it stays in tests only where 5a shows no shared database).
- **5f, the native library ships with the server (D7):** the server's one jar no longer runs alone; ship
  `libduckdb_java.so` beside it and pass `--duckdb-library`, as `//warehouse:serve` and `//datacube:app` do.
- **Ask the user (D6):** the binding calls C through `java.lang.invoke` handles, which `REFLECTION_BANNED` bans in every
  judged jar; it looks nothing up by name and opens no private member. Recommend: its module outside the judged jars,
  as the warehouse is, with a narrow ArchUnit rule of its own (only `java.lang.foreign` and `MethodHandle.invokeExact`;
  no `Class.forName`, no `getDeclared*`, no `setAccessible`); never a pardon in `REFLECTION_BANNED`. Reflection itself
  stays a deal breaker (the user, 2026-12-11).
- **Proof:** PCT, the corpus and core's tests on DuckDB unchanged; `arrow.same_answer` 1; `alloc_bytes_per_row` falls
  and its pin moves down (a dated note); the capped-heap test; 10M x 5 through the server near DuckDB's export (the old
  plan's target was 1.5 s or less).

### Later, not in this plan

Each cloud database's Arrow (Snowflake, Databricks, BigQuery, ClickHouse), each by its own measurement; ADBC for any of
them reuses step 5's batch; a Python client executing a plan remotely; HTTP/2; Arrow Flight SQL as a door.

## 8. What the user must rule, each with the recommendation

| | When | The question | Recommendation |
|---|---|---|---|
| D1 | now | Sign off the design | Yes: nothing below starts without it |
| D2 | step 3 | PR #217: adopt the contributor's pool design after review, or write ours | Review first; adopt where it matches section 7's step 3 |
| D3 | step 3 | Closing an idle kept in-memory database (against "No eviction"); one written to | Close and rebuild from its load; never close one written to |
| D4 | step 4 | The "busy" answer on lite's door | 503 with `Retry-After` |
| D5 | step 4 | The end-of-answer status on lite's door | #171's: a JSON closing field, an Arrow trailer after the end marker |
| D6 | step 5 | Where the C binding lives under `REFLECTION_BANNED` | Outside the judged jars, with its own narrow rule |
| D7 | step 5 | Shipping DuckDB's native library beside the server's jar | Yes, by flag, as the warehouse |
| D8 | step 2 | Jetty's logging | A provider of our own, zero jars |

Ask once, at the step's natural checkpoint, every open decision of that step together, each with its reason
(`AGENTS.md`, "Asking the user"). Escalate unmerged: any test whose answer moves, any new difference from upstream, a
pin of `OneEqualityLedgerTest` or `OneSeamLedgerTest` rising, a known red.

## 9. How to work

- **Your branch:** start from `origin/main`; take this plan's files with
  `git checkout origin/claude/sweet-mendel-0cnjcc -- docs/designs/2026-12-11-serving-path.md docs/records/serving-path-2026-12-11`
  (step B) and step A's change with `git cherry-pick e4ba3509`. Steps A and B are separate PRs: A is code (tier 2,
  `core/`), B is the design (tier 2, `docs/designs/`), and B waits on the user's word.
- **The loop** (`AGENTS.md`, "The dev loop"): focused targets here, everything else in a draft PR's CI (about 10
  minutes); never push while its CI runs; labels one run at a time, `run-heavy` once on the final commit; an
  independent audit per PR from `tools/ci/AUDIT_BRIEF.md` at xhigh, started when the code is final, its record line
  (`independent-audit sha=<40 hex> tier=2 effort=xhigh verdict=<pass|fail> design=docs/designs/2026-12-11-serving-path.md`)
  the first line of a PR comment; merge only when the merge flow's conditions hold, or leave it to the user if your
  account cannot.
- **Focused targets:** `//core:core_tests_server`; `//core:arrow_scorecard_test`, `//core:arrow_scorecard_heap_test`,
  `//core:arrow_scorecard_timing_test` (manual, run alone); `//tools/deps/...`; `//core:guardrails`, `//core:census`,
  `//gates:perf`, `//tools/guards/...`, `//tools/ci/...`; one corpus test `bazel run //spec:corpus_one -- duckdb <fqn>`.
  The review's reference run, 24 of 24 green on PR #165's head: `bazel test --keep_going --jobs=3 --local_test_jobs=2
  //tools/ci/... //tools/guards/... //core:guardrails //core:census //gates:perf //core:core_tests_server
  //core:core_tests_exec`.
- **Tools:** `javap` is `$(bazel info output_base)/external/rules_java++toolchains+remotejdk25_linux/bin/javap`; the
  pinned driver jars are under `$(bazel info output_base)/external/+product_jars+<name>/jar/`. One Bazel at a time;
  long runs in the background; a heavy test `Killed`: rerun alone with `--jobs=3 --local_test_jobs=2`. Fetching a new
  jar needs Maven Central (`repo1.maven.org`) allowed by your environment's network.

## 10. Progress

| Step | PR | State | Date |
|---|---|---|---|
| Design and plan written | (branch `claude/sweet-mendel-0cnjcc`) | not yet signed off | 2026-12-12 |

## 11. Traps already found

- Arrow's Java library loads Jackson with its first schema; without `--add-opens` its import fails; DuckDB JDBC's
  `arrowExportStream` accepts only Arrow's own allocator (it looks the Arrow classes up by name). None of this is used.
- The Arrow C stream read by hand needs every buffer length worked out from the format and checked; the warehouse's
  binding does the layout from DuckDB's own chunk conversion, so step 5 reuses it rather than `Hand.java`.
- The edge's `ARROW_IPC` answer is `Content-Type: application/json` with `x-legend-response-format: FormatNotSet` on
  purpose (upstream's headers). Do not "fix" it.
- The scorecard's timing rows gate on Linux x86-64 only; speed is noisy (section 6); first byte has the least room on
  Linux (measured 9 to 11 against a gate of 12).
- `fetch` cannot read HTTP trailers; an HTTP/1.0 client gets a whole answer; the 64 KiB hold keeps early failures proper
  HTTP errors.
- An in-memory DuckDB, SQLite or H2 database has one connection today; the user does not want several readers on one
  (section 3). Do not bring back the 30 s wait or a connection per read.
- DuckDB's JNI copy and the C binding's copy are two engines in one process (step 5a).
- `JavaEvalLedgerTest` names server files one by one; the closure tests name jars one by one: every add or remove there
  is a dated note, and a list that grows is the user's word.

## 12. Starting a session on this plan

What to tell a fresh session, from any account (the user pastes it):

```text
You're picking up "the serving path" in neems2/legend-lite: making lite's server carry query answers fast and safely.
In short: Jetty's core as the HTTP server behind a dependency wall, a connection pool per database, every format
streamed with a "busy" answer and an end-of-answer status, and DuckDB read through its C library (the warehouse's
binding) with no JDBC and no reflection.

Everything you need is on the branch claude/sweet-mendel-0cnjcc. Read AGENTS.md first, as always, then:
1. docs/records/serving-path-2026-12-11/PLAN.md: start here, and read it whole before doing anything.
2. docs/designs/2026-12-11-serving-path.md: the design, one page. It is NOT yet signed off.
3. docs/records/serving-path-2026-12-11/HOMEWORK.md and probes/: the measurements behind it.

Then, in this order:
1. Step A: the scorecard's speed row reported without a gate. Cherry-pick e4ba3509 onto a branch from main. It has
   never been compiled or run, so test it first. Draft PR, CI and the independent audit as AGENTS.md says.
2. Step B: a draft PR with the design, the plan's folder and the old plan's status note, and ask me to sign off the
   design. Nothing after it starts before I do.
3. Once signed off: steps 1 and 2 (the serving wall and Jetty), one PR.
Bring me each step's open decisions (the plan's section 8) together, each with your recommendation, at that step's
checkpoint. Don't post on issues or on other people's PRs, and don't push to main, without my word. Keep the plan's
progress table up to date as PRs land.
```

