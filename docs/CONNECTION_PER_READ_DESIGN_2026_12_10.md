# A connection per read on lite's kept in-memory databases (2026-12-10)

**Status: a design for the owner (neema2) to rule on. Nothing here is ruled.** Every choice below is proposed by the
contributor, awaiting the owner's ruling. It is step 1 of neema2/legend-lite#171 ("connections per read for in-memory
DuckDB and H2, then delete the 30 s lock wait"), written separately from #165, which it does not change. A spike on the
branch `claude/connection-per-read` shows the DuckDB half working (§6), and a draft pull request carries both.

## 0. The short version

Today every request on a model's in-memory project database takes one lock for its whole run. With #165's streaming,
that means for its whole download, so a slow reader holds the database for every other request on the model. The lock
exists because requests used to write shared tables. The proposal is to stop that and give each request its own
connection onto the one shared database.

| Question | Recommendation (proposed by the contributor, awaiting the owner's ruling) |
|---|---|
| 1. Where per-acquisition setup goes | **Once, when the database is made.** It is already part of the database's key. Only H2 needs it (§3). |
| 2. DuckDB's second connection | **The kept connection plus `DuckDBConnection.duplicate()` per request**, through a small plug-in beside the driver. Built in the spike. |
| 3. Can the catalog's turn go? | **Not in this step.** Registration only inserts, but the catalog's tables have primary keys and H2 blocks on them. DuckDB looks safe and gets its own probe before the turn goes there (§4). |
| 4. SQLite | **Keeps its one connection and the lock**, as #171 says. |
| 5. `--write-stall`, the pool, HTTP 503 | **Keep the write deadline. Pair the lock's removal with #171's admission control**: a per-database limit and a "busy, retry later" answer. The lock was also the only limit on how many runs share a database (§5). |

## 1. What holds the lock today

References are to `origin/main` at `3b115ba9c2`.

- `Sessions.Session.requests` (`core/src/main/java/com/legend/exec/Sessions.java:54`) is the lock. `Sessions.locked`
  (`:317`) makes a view that takes it when made (`:332`) and lets it go when closed.
- The server's project databases take it in `PlanSessions.projectDatabase`:
  - the platform's engine (`PlanSessions.java:403`);
  - an unnamed H2 in-memory database (`:427`);
  - a held in-memory DuckDB or SQLite database (`:430`).
- The lanes' shared databases take it in `PlanSessions.openShared` (`:306`, `:315`). They are out of scope here.
- The system catalog has its own lock, a run's turn: `SystemDatabase.Held.turn` (`SystemDatabase.java:57`), taken at
  `:145` and held until the run's leases close.
- A product read holds the view from `ProductRun.runCalledBack`'s `try (Session session = sessions.open(target))` to
  its end, which is the whole streamed answer.

**Why the lock exists.** It is `docs/DATA_DELIVERY_DESIGN_2026_11_10.md` §3 rule 4 and "A4 as built":
- S8: two requests dropped and made one payload's session table at once.
- C2: H2's project database gave each request its own unlocked connection, and two requests' drops, makes and inserts
  of the declared test data interleaved (the comment at `PlanSessions.java:416-420`).

## 2. What a read still writes

The root cause the lock covers is that reads write shared tables. Read from the code on `origin/main`, a product read
on a project database writes this much:

| What | Cadence | Written by a product read today? |
|---|---|---|
| A connection's declared test data (`testDataSetupCsv`, `testDataSetupSqls`) | `PER_ACQUISITION` | **Yes, on H2 alone**, on every query (`ProductRun.java:124`, `PlanSessions.acquiredOnMade`). Only `LocalH2` carries declared test data (`ConnectionSpecification.testData`: "only {@link LocalH2} does"). |
| A project's Data rows | `ONCE` | No: run once when the database is made (`PlanSessions.made`). |
| A program's seeds | `BEFORE_STEP` | No: the test runner's alone (`testplan.TestKinds`); the product door plans none. |
| A model's catalog registration | `PER_TRANSACTION` | On the catalog only, inside the run's turn, rolled back at its end (§4). |
| A `data:` payload | none | No: since the JSON pass (2026-11-11) a statement reads its payload inline, with no session table (`planner.DataSources`). S8's cause is gone. |
| A plan that writes | any | No: it runs on a private database of its own (`PlanSessions.openOwn`). |
| A staged statement's temporary table | none | Per connection: private once each read has its own connection. |

So on DuckDB and SQLite a product read writes nothing shared today. On H2 it re-runs the declared test data on every
query, and that is C2. Removing the lock is safe wherever reads write nothing, which holds for DuckDB now and for H2
once question 1 moves its setup.

## 3. Question 1: where per-acquisition setup goes

**Recommendation: run it once, when the platform makes the database.** Proposed by the contributor, awaiting the
owner's ruling.

- **The key already names it.** `PlanMaker.target` folds the declared steps' identity into the project's key
  (`PlanMaker.java:1336-1343`: "so two editions whose test data differ are two databases"). A database made with its
  setup is found only by targets with that same setup. Exec should also add the identities to `PlanSessions.projectKey`
  itself, rather than rely on the planner having folded them.
- **Reads can't change the data.** Every plan that writes runs on a private database (§2). Re-running the setup per
  query resets a database no read has touched.
- **The other option doesn't hold up.** Running the setup into each connection's temporary schema would mean:
  - rewriting the user's SQL (`testDataSetupSqls` is the user's text, and exec sends a plan's text as written);
  - changing which table a name resolves to, and failing for schema-qualified tables;
  - H2's `CREATE LOCAL TEMPORARY TABLE` committing the open transaction;
  - paying the setup on every request, which is legend-engine's cost model (below).
- **legend-engine does the same work per request.** legend-engine 4.145.0 gives every connection a private in-memory
  database from a pool of up to 100, with a 30 s wait when the pool is full. It re-runs the setup on every checkout
  (`LocalH2DataSourceSpecification.getConnection`, `DuckDBDataSourceSpecification.getConnection`), so each query reads
  exactly the declared data. Running the setup once on a database no read changes gives the same answer for every
  read. Lite's javadoc describes the per-query run "as legend-engine establishes a connection on every acquisition", so
  this change is posted to the owner as a candidate register row, not stated as a fact.

**What a user could observe.**
- A setup whose statements are not repeatable (an `INSERT` with no `DROP` first) duplicates rows on every query today.
  Once at make, it doesn't. This is a fix.
- A setup that makes per-connection state (a temporary table, a session `SET`) would hold only on the connection that
  made the database. Under a connection per read, other requests would miss it. Before H2's lock goes, the step
  measures the corpus's declared setups for such statements, and the planner refuses one by name.

**In the spike.** No DuckDB target carries a per-acquisition load, because only `LocalH2` declares test data. The spike
therefore doesn't move the setup. It refuses by name a target whose per-acquisition loads would reach a DuckDB database
served a connection per read (`PlanSessions.served`). It never skips them silently and never runs them from many
connections at once.

## 4. Questions 2 and 3: DuckDB's second connection, and the catalog

### Question 2: DuckDB, a kept connection plus `duplicate()`

**Recommendation, built in the spike.** Proposed by the contributor, awaiting the owner's ruling.

- The database the platform makes is kept as today (`PROJECTS`, made once, single-flight per key:
  `HandleStore.getOrOpenSlowly`). The request no longer gets a locked view of it. It gets its own connection,
  `DuckDBConnection.duplicate()` of the kept one, owned by the request and closed with it.
- Core compiles against no driver, so the call lives beside the driver, as DuckDB's cell types already do:
  - `SharedMemory`, an interface found by `ServiceLoader`;
  - `DuckDbMemory` in `core/src/main/duckdb`;
  - `DatabaseConnector.takesAnotherConnection()` and `another(...)`, which DuckDB's connector answers.
- A process without the plug-in refuses by name. It doesn't fall back to the lock (invariant 4).
- **Rejected: a named in-memory URL** (`jdbc:duckdb::memory:NAME`). It shares too and needs no driver type, but joining
  a name whose last connection has closed silently makes a new, empty database (measured, §7). H2's join refuses by
  name (`IFEXISTS=TRUE`).
- **The session statement is re-sent per request.** Each request's session is new, so DuckDB's one product session
  statement, `SET TimeZone='UTC'`, is sent on each. DuckDB's `SET` reaches every connection to the database (measured,
  §7). Every product plan sends the same value, so this is harmless today. It is recorded as a constraint: a shared
  database's session statements must be the same for every plan its key admits.

**H2 next, in the same shape.** H2's unnamed project database is already a named in-memory database
(`jdbc:h2:mem:c_<key>;DB_CLOSE_DELAY=-1`). Each request can open its own connection by name, as `openShared` already
does with `openKept`/`joinKept`. Its reads ran in parallel (§7). It waits on question 1. H2 reads at READ COMMITTED,
which doesn't matter once nothing writes the database after it is made.

### Question 3: the catalog's turn

**Recommendation: keep the turn in this step.** Proposed by the contributor, awaiting the owner's ruling.

- **What a run writes.** A run's registration only inserts (`Ddl.metamodelRowSteps`: "inserts only"), in a transaction
  rolled back when the run ends.
- **Why it can still collide.** The catalog's tables declare primary keys (`SystemMetamodel`: `classes.fqn`,
  `mappings.fqn` and others). Two runs of one model register the same keys. Two models that both declare a class of
  one name do too.
- **H2.** A second connection inserting a key another open transaction holds **blocks** until that transaction ends
  (measured). Under #165's streaming, a run holds its turn for its whole download, so H2's catalog would block or time
  out. The timeout itself was not observed (the probe rolled back at 800 ms). H2 keeps its turn.
- **DuckDB.** It took both inserts of one key at once, each run seeing the committed rows plus its own, and both
  rollbacks left the table as it was (measured, on a one-row stand-in). Before DuckDB's turn goes:
  - re-run the probe with the real registration of one model in two concurrent runs;
  - check that a failed statement's aborted transaction is still handled per connection
    (`docs/DATA_DELIVERY_DESIGN_2026_11_10.md` §3 rule 3).

  If both hold, the catalog serves each run its own `duplicate()` as the project databases do. The catalog is made once
  (its ONCE loads) under the lock that guards making.
- **Why it matters.** On a server the catalog's engine is the platform's, DuckDB (`Databases.PLATFORM`), and every
  product query that reads the metamodel takes this turn.

### Question 4: SQLite

**Keeps its one connection and the lock**, as #171 says. A plain in-memory SQLite database belongs to its one
connection, and sharing it needs shared-cache mode, which SQLite's own documentation discourages. The spike keeps it
locked (`ProjectDatabaseReadsTest`). Its requests queue untimed as on main, until admission control gives it the "busy"
answer.

## 5. Question 5: `--write-stall`, the pool, and HTTP 503

**None of these is on `main`.** `--write-stall`, the server's thread pool (2 per core, at least 8) and decision 9's
timed wait are #165's. The 30 s wait was dropped from #165 on 2026-12-10, proposed by the contributor and agreed by the
owner, so queued requests wait untimed as on main. This section is conditional on #165 landing.

- **The write deadline stays.** Every design needs one (#171 §3). Under a connection per read it frees a thread and that
  request's own connection, never a database other requests need.
- **The lock was also the only limit on concurrent runs per database.** Without it, every thread of the server's pool
  can run on one DuckDB database at once. DuckDB already runs each query on all its threads (16 here), so more
  concurrent runs add contention, not throughput. The two reads in §7 overlapped and took 75 ms together against 43 ms
  alone. So, proposed by the contributor, awaiting the owner's ruling:
  - land the DuckDB half with #171 §3's per-database limit on concurrent runs, the size of its connection pool. #171
    suggests 16 to 32 for an embedded database, and a duplicate costs about 53 µs to open, `SET` and close (§7);
  - add the short bounded queue and the "busy, retry later" answer (HTTP 503 with `Retry-After`). That answer is an
    addition to lite's API spec, which is the owner's to rule (#171's "For the owner to rule").
- **Without admission control** the spike is no worse than main: main's queue is unbounded and untimed too.
- **On SQLite and H2** until their steps land, requests still queue behind the lock. The "busy" answer is what makes
  that queue bounded.

## 6. The spike (branch `claude/connection-per-read`, from `origin/main` at `3b115ba9c2`)

**What changes.** Behaviour changes on one database only: an in-memory DuckDB project database, the platform's engine
or a held one, served on the server's route.
- **New: `core/src/main/java/com/legend/exec/SharedMemory.java`.** A driver's way to open another connection onto the
  in-memory database a connection holds, found by `ServiceLoader`. Refused by name when no driver answers.
- **New: `core/src/main/duckdb/com/legend/exec/DuckDbMemory.java`**, plus its
  `META-INF/services/com.legend.exec.SharedMemory` entry. DuckDB's `duplicate()`, beside its driver.
- **`DatabaseConnector.takesAnotherConnection()` / `another(Connection)`.** Default no. DuckDB answers yes.
- **`Sessions.another(...)`.** A session of the request's own: owned, with a fresh state.
- **`PlanSessions.served(...)`.** `projectDatabase`'s platform and held cases serve a connection per request where the
  connector takes another, else the locked view as today. A target with per-acquisition loads is refused by name
  there (§3).

**Unchanged:**
- H2's project database, which stays locked until question 1 is ruled;
- SQLite;
- `openShared` (the lanes);
- the catalog's turn;
- every plan, plan format and golden.

**Behaviour changes, each proposed by the contributor, awaiting the owner's ruling:**
1. Requests on one in-memory DuckDB project database run at the same time. A reader that stops reading holds only its
   own connection.
2. A request's session on that database is a connection of its own. Closing it closes that connection, and the
   database stays with the kept one.
3. That session's statement (`SET TimeZone='UTC'`) is sent once per request instead of once per process.
4. A target that would establish per-acquisition loads on such a database is refused by name. No such target exists
   today, because only `LocalH2` declares test data.

**Tests:**
- **New: `server.ConnectionPerReadTest`.**
  - A stalled reader. Reader A's writer blocks inside the run on its first batch, and reader B must finish while A is
    blocked. Run on unchanged `main`, it fails as it should: "reader B waited 20 s behind reader A, which had stopped
    reading: the project database is held by one request at a time (Sessions.locked)".
  - 32 concurrent readers, each with the whole answer.
- **New: `exec.ProjectDatabaseReadsTest`.**
  - DuckDB: two requests get two connections onto the one made database, and closing one leaves the other reading.
  - The per-acquisition refusal.
  - SQLite: still one connection.
- **Changed: `server.ConnectionLeaseTest.leaseReleasesOwnedKeepsBorrowed`**, its in-memory half. It asserted that the
  store's one connection stays open after a lease closes. It now asserts what that protected: the lease's own
  connection closes, and a table made through one lease is there for the next. The dated justification is in the test.

**Guards touched.** Each entry carries the date and this note:
- **`JdbcSurfaceCensusTest.REGISTER`**, the one list of files that touch JDBC or a driver, which
  `ArchitectureTest.javaSqlIsFunnelledToTheCharteredSeam` shares:
  - new rows for `SharedMemory` (names `java.sql.Connection`) and `DuckDbMemory` (OPENS);
  - the reasons of `DatabaseConnector` and `DuckDbConnector` amended.
- **`ServiceLoaderSitesTest`** (compatibility's system guards), two exact pins grown by one entry each:
  - `SITES`: the new loader site, `SharedMemory#<clinit>()`;
  - `PROVIDERS`: its one provider, `DuckDbMemory`, in `libduckdb_cells.jar` beside `DuckDbCells`.

  Folding `another` into `DriverCells` would need neither pin, but it would put a connection into a seam for cells, so
  the spike keeps the two apart; the owner may prefer the fold (§8, item 3).
- **`DatabaseOwners.EVERY`**, the dialect-leak ratchet's allowlist: `exec.ProjectDatabaseReadsTest`, which compares
  DuckDB with SQLite by design, as `CatalogTurnFailureTest` compares two databases.

No ceiling moved. Neither of the two stricter ledgers (`OneEqualityLedgerTest`, `OneSeamLedgerTest`) is touched.

**Checked locally**, on macOS arm64 with Bazel 9.2.0. `main` pins 9.3.3, and 9.2.0 was the binary on hand; CI runs
9.3.3.
- Green: `//core:core_tests_exec`, `//core:core_tests_server`, `//core:guardrails` and `//core:guardrails_edge` (which
  runs `ArchitectureTest`).
- Green: `//compatibility/test-runner:guardrails`, the system guards (`ServiceLoaderSitesTest` and the dialect-leak
  ratchet over every module among them).
- Green: `//core:core_edge_tests` for `ConnectionLeaseTest`.
- The C2/S8 witness, `DataDeliveryMatrixTest` in `//compatibility/test-runner:tests`:
  - "CONCURRENT/DuckDB ok 0 of 80 wrong", now with no lock;
  - "CONCURRENT/H2 ok 0 of 80 wrong", still locked.

Not run locally: the local gate, PCT's lanes, the corpora and the database lanes. That is the draft PR's CI.

## 7. Measurements

Each measurement uses two connections on one in-memory database, with lite's product drivers: DuckDB JDBC 1.5.6.0 (the
product's pin on `main`; the warehouse pins 1.5.5.1) and H2 2.5.252, on macOS arm64 with JDK 27, 2026-12-10. The
probes' sources, their outputs and how to read them are in `docs/records/connection-per-read-2026-12-10/`.

**Measured earlier on 2026-12-10**, before this note, with DuckDB 1.5.5.1 and H2 2.5.252:
- DuckDB `duplicate()` and H2 `jdbc:h2:mem:NAME;DB_CLOSE_DELAY=-1` share tables.
- A temporary table is private to its connection, and the same name can exist on each.
- DuckDB gives a reading transaction a stable snapshot. H2 reads at READ COMMITTED.
- Concurrent inserts into one table both commit.
- Concurrent updates of one row:
  - DuckDB fails the second at once ("Conflict on update!");
  - H2 blocks it, then times out.
- Dropping a shared table under a reader breaks the reader on both. This is why per-query setup on shared tables must
  go.

**Measured for this note:**

| Probe | DuckDB 1.5.6 | H2 2.5.252 |
|---|---|---|
| Same primary key inserted by two open transactions (catalog stand-in) | both inserted at once | the second **blocked** until the first rolled back (> 800 ms), then inserted |
| Different keys, then both rolled back | each sees committed + own; table as before | same |
| Two CPU-bound reads at once (after warm-up) | 43 ms alone, 75 ms for both, overlapping 73 ms | 724 ms alone, 945 ms for both, overlapping 943 ms (result reuse off) |
| A load (new table, an insert into the table read) while another connection streams a result | went through at once; the reader unbroken | same |
| A connection queries while another's result is open | — | at once |
| A duplicate after its keeper closed | still reads | — |
| `jdbc:duckdb::memory:NAME` joined while its keeper is open / after it closed | 1 table / **0 tables: a new empty database**, with no error on connect | (H2's join refuses: `IFEXISTS=TRUE`) |
| A temporary table of one name on two duplicates | each its own; the keeper sees neither | — |
| `SET TimeZone` on one duplicate | visible on the other | — |
| 1,000 × (`duplicate()` + `SET` + close) | 53 ms in all | — |

An H2 reading in an earlier probe showed no overlap. That was H2's result reuse answering the second query from the
first, and the run above turns it off.

## 8. For the owner to rule

1. The direction: a connection per read on kept in-memory databases, DuckDB first (the spike), H2 after question 1,
   SQLite never.
2. Question 1: setup once at make, with its candidate register row (a kept database is no longer reset per query).
3. Question 2: `duplicate()` through a plug-in beside the driver, and the guard entries that come with it (the census
   rows and the loader-site pins), or folded into `DriverCells` with no new seam.
4. Question 3: the catalog keeps its turn in this step; DuckDB's turn goes only after the real-registration probe.
5. Question 5: whether the DuckDB half lands only together with admission control, and the "busy, retry later" status
   in lite's API spec.
6. The amendment to `docs/DATA_DELIVERY_DESIGN_2026_11_10.md` §3 rule 4: "a shared kept session serves one request at a
   time" would become "a kept database serves each read on a connection of its own where its database takes one, and
   one request at a time where it takes one connection (in-memory SQLite)". This note proposes it and doesn't edit the
   ruled design.

## 9. Order of work after the ruling

1. DuckDB's project databases (the spike), with admission control's per-database limit.
2. H2:
   - setup at make (question 1), with exec keying the database by its per-acquisition identities;
   - the measurement of declared setups for per-connection state;
   - then a connection per read, by name.
3. The catalog on DuckDB, after its real-registration probe.
4. `openShared` (the lanes), if a lane needs it. Nothing in #171 does.
5. Delete what's left of the lock: `Sessions.locked` stays for SQLite alone.
