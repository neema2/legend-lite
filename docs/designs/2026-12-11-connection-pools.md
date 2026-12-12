# The server's project databases through a pool it injects; the core keeps today's code (2026-12-11)

Not yet signed off.

**Status:** proposed by the contributor, awaiting the owner's (neema2's) ruling. Nothing here is ruled. It replaces this
PR's first draft, a connection per read (the spike at `4d5b002b52`): the contributor would keep the lock on the core's
path and put pools first; on the server, a pool of one per database takes the lock's place. This revision answers the
independent audits' rounds 1 to 8 (PR #217) and the contributor's direction of 2026-12-11 and 2026-12-12: no pool
library in the core; the core's own code does what it does today, for the library, local runs and tests; the server
injects a pool built on Apache Commons Pool; a request holds the connection it borrows for its whole run; the wait for a
busy database is the pool's own, never a lock in front of it; the pool clears no database to make room for another
(`maxTotal` -1); a kept connection is keyed by what it reaches, never the model; and the page covers every database the
server's project path opens, the in-memory ones (step 1) and the ones opened per request today (step 2: a server's
database, an H2 database the user named), but for a file's database, plans that write, `SHARED` and `NAMED`, the system
catalog, MongoDB and connections that carry a credential. It asks sign-off for both steps.

## The problem

**The server's in-memory project databases are never released.**
- `PlanSessions.projectDatabase` keeps each in `PROJECTS`, a static `HandleStore` with no eviction ("No eviction"),
  "kept for the process". Its key is the database's declaration, the model's stores (and Data rows) and the ONCE loads
  (`PlanSessions.projectKey`, `PlanMaker.project`), so every edit of a store or a Data row makes a new database and the
  old one stays. `PROJECTS`' H2 databases are opened with `DB_CLOSE_DELAY=-1` (`openNamed`), so they outlive even their
  connection.
- What each costs, measured with lite's drivers (`docs/records/connection-pools-2026-12-11/`; 16 cores, 64 GB):

| Kept databases (10,000 rows each) | 1 | 50 | 100 | 200 |
|---|---:|---:|---:|---:|
| DuckDB: the process's threads | 48 | 787 | 1,537 | 3,037 |
| DuckDB: the process's resident memory | 142 MB | 291 MB | 444 MB | 750 MB |
| H2: the process's heap after a full collection | 7 MB | 133 MB | 261 MB | 517 MB |

- Each in-memory DuckDB database is an engine of its own: 15 more threads, held idle, and a `memory_limit` of 80% of the
  machine's memory, outside the JVM's heap. A 16-core server in a container limited to 4,096 threads holds about 270
  (arithmetic from the measured 15 a database; the limit was not reached). So a long-lived server that many models
  reach fails in time. #171's limits bound runs, on one database and overall, not the number of databases kept.

**What reaches `PROJECTS`.** A read on the server of a platform database, or of a declared in-memory one the user did
not name (DuckDB, SQLite, H2). A URL's database, a user-named one and a connector's own go through `projectDatabase`
but are opened as they are and kept in no store; a read of the metamodel alone runs on the system catalog's leases.

**The server's other databases open a connection per request.** A read of a URL's database (a server's or a file's),
or of an in-memory H2 database the user named, opens a new connection when its run starts and closes it when the run
ends (`PlanSessions.projectDatabase`: `Sessions.open` for a URL, `Sessions.openNamed` for a name). They do not pile up
as the in-memory ones do, but every request pays a connect (not measured here), and nothing bounds the connections to
one database but the server's handler threads. Only a connection that carries no credential opens today
(`Sessions.openingFor` refuses one that does, by name). MongoDB's connector opens its own sessions.

**Two other stores, `openShared`'s, are kept the same way and are not this design's.** `SHARED` keeps the platform's
private database and a held in-memory one (DuckDB, SQLite), behind the lock. `NAMED` keeps an H2 keeper made with
`openKept` (no `DB_CLOSE_DELAY`), and each request reads on a join of its own (`joinKept`), with no lock. They serve the
test runner's lanes and other readers through `PlanSessions.shared()`. On the server, a plan that writes runs on
`shared()`: when it carries a change (an `Update`, or an `Effect` without a script; `ProgramRunner.shapeOf`), on
`openToChange` (`PlanSessions.openOwn`): a private database of its own, or the user's own (a URL's, or one the user
named), kept by neither store; with none, on `openShared`. No product planner was found to write a plan that writes with
no change, so the server's plans are not shown to reach them, and they are left to their own page.

## The rulings it rests on

- **The core stands alone** (`tools/deps/CoreClosureTest`: `//core:core` reaches no external jar; "a runtime jar
  belongs on //core:drivers or the target that runs core"). The pool library is the server binary's.
- **The execution tenet** (`docs/decisions/execution-tenet.md`; `docs/TENET_CHARTER.md` A3): the pool sends no statement
  (step 2's liveness check is exec's, item 9). A database's make is exec's (the ONCE loads, run as a plan's run, as
  today) and its close is a connection's close.
- **Exec makes every session** (the execution tenet; D70, `ArchitectureTest.onlyTheSeamMakesSessions`): the module holds
  and lends sessions exec made, and the view a request gets is exec's.
- **A run takes data from its caller** (the owner's ruling of 2026-11-09, on their question "why do we have any
  callbacks, esp dangerous ones that can break our tenet?"; `docs/PLAN_AS_DATA_2026_11_07.md`; `ProductRun`'s class
  comment; the guard `SystemArchitectureTest.aRunTakesDataSealedSourcesAndNamedReceiversAlone`). Among its named
  exceptions is the host's connection, "a resource". The contributor reads the pool as part of the host's connection: it
  keeps and closes databases, and decides no value. The guard reads the run entries' parameters, so a provider found by
  `ServiceLoader` passes it unseen; `DatabaseConnector` (MongoDB's) is found the same way. Both are the owner's to rule.
- **No fallbacks** (invariant 4): the contributor reads the core's own behaviour, chosen by carrying no implementation,
  as declared, not a fallback (below). The owner's to rule.
- **A shared kept session serves one request at a time, "under an explicit lock"**
  (`docs/DATA_DELIVERY_DESIGN_2026_11_10.md` §3 rule 4). On the core's path that lock is today's (`Sessions.locked`); on
  the server, the pool's borrow of a database's one slot is it (below).
- **A request waits for a kept database** (decision 9 of `docs/ARROW_DATA_PATH_PLAN_2026_12_06.md` section 5, on
  `main` since #165, as revisited 2026-12-10 and recorded there as agreed by the owner "as the contributor reports
  (not yet in the pull request's thread)": the 30 s wait dropped, so "requests wait for an in-memory database as they
  did before P0"), and **a client that accepts no bytes for 20 s is cut** (decision 10, `--write-stall`), which
  bounds how long a stalled client holds a database. The pool waits with no limit and refuses nothing (below).
- **A failed open is its caller's** (`HandleStore.getOrOpenSlowly`: "the failure is this caller's"; invariant 4): a
  database's make runs on the thread of the request that needs it, and its failure is that request's answer (below). No
  ruling states it in general: the contributor carries today's code's behaviour over.
- **It would change**, on the owner's word:
  - on the server only, `HandleStore`'s "No eviction" and `projectDatabase`'s "kept for the process", for `PROJECTS`;
  - on the server only, the lock on a project database: the pool's borrow of its one slot takes the place of
    `Sessions.locked`. A database still serves one request at a time and a request waits only for its own, but the
    borrow is not reentrant (a second borrow by the holding thread is refused by name), and its wait ends when the
    server's stop interrupts it, where a wait for today's lock runs on (`LegendHttpServer.stop` on `main`). Step 1
    rewrites `main`'s comments that say a request on a kept database holds its lock (`LegendHttpServer`, `WriteStall`);
  - one line of the core's own path: `PROJECTS`' H2 keeper made with `openKept`, as `NAMED`'s is, not `openNamed`.
    Closing it then frees the database with no statement, and the same name is made again empty (measured,
    `KeptClose`). On the default the keeper is kept for the process, so the database is too; a keeper found dead is
    made again on an empty name, where today the old database's tables survive the make (it drops and creates only the
    tables it makes, `CsvSeed`);
  - a new product jar, Apache Commons Pool 2 (pinned in `tools/deps/jars_table.bzl`, as the drivers are), reached by
    the server's binary alone, never by `//core:core`;
  - a new `ServiceLoader` site (`ServiceLoaderSitesTest`'s `SITES` and `PROVIDERS`, one entry each);
  - step 2, on the server only: a connection onto a database opened per request today, kept and reused across requests;
    and exec's liveness check of a kept connection, the driver's `Connection.isValid`, which may send a query of the
    driver's own: not one of the three things the charter's A3 lets exec do beyond a plan's statements ("Nothing else is
    allowed"), nor among the "exactly three things" of AGENTS.md invariant 3 or the forms
    `docs/TOTAL_WALL_START_HERE_2026_11_11.md` §5.5 allows ("and no others"), nor G4's "exec runs only the plan's
    statements". Step 2's PR amends them as a ruling, on the owner's word (item 9); without it, step 2 runs with no
    check;
  - #171's order: its step 3 (connections per read) follows the pools.

## The approach (step 1): in-memory databases

**In exec, an interface that keeps the project databases**, found by `ServiceLoader`, as exec finds `DriverCells` and
`DatabaseConnector`. Two methods: lend a session for a target's key, given exec's maker and whether the database takes
one connection at a time (an in-memory one, step 1) or many (a server's, step 2); take it back, told whether its run
ended cleanly (step 2 closes a connection whose run failed). Today the close runs in `ProductRun.runCalledBack`'s
try-with-resources, which cannot see a failure: step 2 makes a run that throws mark its session failed, through exec,
before the close. Exec wraps a lent session in a view whose close takes it back, so the module makes no session. The
core's own keeper is today's code (`HandleStore`, `Sessions.locked`, kept for the process): the library, local runs and
every run that does not start the server's binary choose it by carrying no implementation. Two implementations found are
refused by name, and a guard on `//core:server`'s closure pins the server's in, so the server never runs on the core's
keeper by accident.

**A request holds its connection for its whole run**, as it holds the lock today. A plan runs several statements that
share one session's state (its target's loads, session tables, settings), so the pool lends once per request and takes
the connection back only when the run ends:
- `ProductRun` opens the project's database once (`sessions.open(target)`) and closes it after the answer is written;
  every statement of the run, every step and every target, runs on a view of that one session
  (`PlanSessions.Acquired.open`). The borrow is that open; the return, its close.
- Today's lock is reentrant and a pool's borrow is not. No caller found borrows twice in one run; a second borrow by
  the thread that holds the database is refused by name, never a wait that cannot end.

**The server's binary carries a module outside the core's libraries** (a target beside `:drivers` and `:edge_server`
in `//core:server`'s runtime deps), which implements the interface with Commons Pool 2's `GenericKeyedObjectPool`:
- **What the pool lends is a slot, one per key** (`maxTotalPerKey` 1; `maxIdlePerKey` 1, so a slot given back is kept,
  not closed). Making a slot cannot fail: it is empty. The request that borrows a slot that is empty, or whose session
  is closed (`Sessions.closed`), makes the database in it on its own thread with exec's maker. A make that fails leaves
  the slot empty and is that request's own answer, as a failed open is today's caller's (`HandleStore.getOrOpenSlowly`).
  So the pool never makes a database on another request's thread, never swallows a make's failure, and a dead database
  is made again on the next borrow, as `HandleStore` replaces a dead handle today.
- **A request waits while another holds its database, inside the pool** (`blockWhenExhausted` true, no wait limit:
  decision 9), as on the lock today. Nothing is refused until #171's API ruling makes a "busy" answer; then
  `blockWhenExhausted` false is that refusal.
- **Closed when idle** (Commons Pool's evictor, on its one shared thread; proposed: idle 10 minutes, checked every
  minute, every idle slot each run, `numTestsPerEvictionRun` -1, where the default checks 3): destroying a slot closes
  its session, and the database goes with it (DuckDB and SQLite; H2 under `openKept`). Only a slot that is not lent is
  evicted. A close that fails is no request's answer: the module's destroy catches and reports it, since a destroy that
  throws would end that eviction run (Commons Pool's `evict` passes it to `Evictor.run`, which swallows it); the
  database it failed to close is no longer the pool's.
- **No bound on how many databases are held** (`maxTotal` -1). At `maxTotal`, Commons Pool clears 15% of the idle slots
  of all keys, plus one, oldest first, on any borrow that finds no idle slot for its key (a request waiting for a busy
  database included), and on a return while any request waits (`create` calls `clearOldest` before it checks the per-key
  cap; `returnObject` calls `reuseCapacity`, which calls `create`; the fourth audit). With -1 that never runs: no
  request closes another project's database, none waits for another's, and a return closes nothing (at most it makes an
  empty slot for a waiting key, which cannot fail). On `main` since #165 the server answers on `max(8, 2 × cores)`
  handler threads (`LegendHttpServer`), so as many databases can be lent at once; how many are held is how many were
  used within the idle window. The idle close ends the growth this page is about; a burst of distinct models inside one
  window is not capped. A cap is for the owner (item 6): Commons Pool's route is an `EvictionPolicy` of the module's,
  which also evicts idle slots while the pool holds more than N, at each evictor run; DuckDB's threads (item 8) and the
  idle time are the other levers. legend-engine has the same shape at the pinned tag (`legend-engine-4.145.0`): a
  HikariCP pool per connection key with a minimum of 0 idle (`DataSourceSpecification`), pools unused for 10 minutes
  closed (`ConnectionStateManager`), and no bound on how many.
- The Commons Pool behaviours this relies on were read from its source (2.12.1; the fourth audit found 2.13.1 the same
  here), never run: which thread makes a waiting key's slot, `swallowException` and the evictor's pace by the second
  audit; `clearOldest`'s count by the third audit and the contributor; the order in `create` and `reuseCapacity` by the
  fourth; the idle cap on a return, `blockWhenExhausted` and the evictor's shared thread by the contributor. The slot
  keeps every make on its own request's thread whatever they are. Step 1 pins the newest release, reads these again at
  that version, and its tests show them.

**What a request sees:** the same answers as today, except after a database is made again; a request waiting when the
server stops ends there (above).
- The database is made again after an idle close: 50 ms for 10,000 rows on DuckDB, 470 ms for 100,000; on H2, 8 ms and
  53 ms.
- Nothing a request writes on a project database is read by a later request, except what the declared setup leaves. A
  read stages nothing on these databases (only ClickHouse's dialect stages shared relations,
  `SqlDialect.stagesSharedRelations`, and drops them, `PlanMaker`); its declared setup (`PER_ACQUISITION`) runs on every
  request (`acquiredOnMade`); a plan the planner marks as writing runs elsewhere (`ProductRun`, `openToChange`). Step 1
  tests that invariant. The tests that write a project database by raw SQL (`server.Seed`) run on the core's keeper,
  which never closes it.
- So what a database made again can change is what a declared setup leaves from one request to the next. Two answers
  can move: a setup that is not repeatable (an `INSERT` with no `DROP` first) adds its rows again on every query today,
  and a database made again starts that count afresh; a setup that fails when run again (a `CREATE` with no `DROP`)
  fails from the second request today, and succeeds once after a make. Whether legend-engine's database also starts
  afresh is not shown. At the pinned tag (`legend-engine-4.145.0`) it runs the setup on every connection it takes
  (`LocalH2DataSourceSpecification.getConnection`), on `jdbc:h2:tcp://…/mem:<name>` with no `DB_CLOSE_DELAY`
  (`H2Manager`), through a pool whose minimum is 0; whether its database ends when that pool holds none was not run.
  Step 1 runs it on the engine runner, never guesses it.

## The approach (step 2): the databases opened per request

**It covers what `projectDatabase` opens per request on a server:** a database reached over the network (Postgres,
MariaDB, MySQL, Trino, an H2 server) and an in-memory H2 database the user named, a connection onto a database that
lives by its name. A file's database (a connection whose specification is `LocalFile`: DuckDB, SQLite or H2 by a file)
stays as today, a connection opened for its run: a kept connection would hold the file open after the run, and a
database that locks its file would keep other processes out. Which is which is read from the connection's specification:
`LocalFile` against `StaticDatasource` and `Trino`, all three opened by a URL (`Opening.Url`), and `EmbeddedH2`, the H2
database the user named, opened by its name (`Opening.Named`). The core's keeper for them is today's code (a connection
opened for the run, closed with it). The server's module keeps them in a second `GenericKeyedObjectPool`, since Commons
Pool's per-key settings are a pool's, not a key's, and lends slots as step 1 does:
- **The key is what the connection reaches, never the model:** the URL the connector opens for the connection (the
  database's name, for an H2 database the user named), and the target's session statements, settings, error read-back
  and transaction. Not the model's stores or Data rows, which the target's project key carries (`Project.key`,
  `PlanMaker.target`), nor the connection element's name, which reaches `PlanSessions.projectKey` through
  `Database.Declared.connection` (`PlanJson.writeHeldDatabase`): so an edit of the model reuses the connections its last
  edition used. These targets carry no setup (below), so none is in the key. No connection that carries a credential
  opens today.
- **As many slots for a key as its requests use at once** (`maxTotalPerKey` -1, `maxTotal` -1), as today, where the
  server's handler threads bound them: no request waits, and none is cleared.
- **Kept for reuse, at most 8 a key** (`maxIdlePerKey`: more given back at once are closed), **closed when idle** (10
  minutes, as step 1), and **held by a request for its whole run**, through the same open as step 1. A database server's
  connection limit is the server's, across all its databases and clients (Postgres's `max_connections`, 100 by default;
  MariaDB's and MySQL's `max_connections` too), while each URL on it is its own key (another database name, or one host
  spelled two ways, is another URL). So the idle connections kept onto one server are at most 8 for each URL and list of
  session statements used on it in the last 10 minutes, beside those in use: 13 databases on one Postgres read in the
  last 10 minutes could keep 104, past its default limit, and connects would then fail for every client of that server.
  The owner sets the 8 against that (item 9).
- **The borrower opens and checks, on its own thread.** A slot lent empty is filled by the borrower with exec's maker;
  a failed open empties it and is that request's answer, as today. A slot that holds a connection given back before is
  checked first by exec (the liveness check, under "It would change"); one that fails is closed and the borrower opens
  a new one in its place.
- **Given back clean, or closed.** A connection whose run failed is closed when given back and its slot destroyed: a
  failure can leave it inside a transaction, holding a raise its reset could not clear (`SessionState`), or partway
  through a result, and the next request must not inherit that. One given back inside a transaction or holding a raise
  is closed too.
- **No setup runs on these connections, and a target that carries one is refused.** A declared setup is a connection's
  test data, and only a `LocalH2` specification declares it (`ConnectionSpecification.testData`,
  `CsvSeed.declaredSteps`); the connections a query's runtime binds are one connection, in type, specification and
  authentication (`PlanMaker.oneDefinition`), the planner refusing two different ones ("the runtime binds [...],
  different connections: a query runs on one session") and databases of two kinds (`Compiler.executesOn`: "runtime ...
  mixes databases"), over every connection the runtime binds; so a target whose specification is `StaticDatasource`,
  `Trino` or `EmbeddedH2` carries no load. Probed on the core's jars built 2026-12-10
  (`docs/records/connection-pools-2026-12-11/`, `SetupLoads` and the three `SetupMixed` sources; `PlanMaker`,
  `LoadPlanner`, `CsvSeed` and `ConnectionSpecification` unchanged on `main` since, and `Compiler` changed on 2026-12-11
  outside `executesOn`): a Postgres `Static` target and an H2 server's carry none, a `LocalH2` target carries its setup,
  and a runtime binding a `Static` connection beside a `LocalH2` one with test data is refused, of one kind or two.
  Nothing a setup leaves is on a kept connection, then, and nothing needs cleaning before it goes back. Exec refuses by
  name to lend a kept connection for a target that carries a load: a change that lets a setup reach these databases
  fails its request, never leaves a setup's tables for the next.

**What a request sees:** the same answers as today, with no connect when a kept connection is lent, but for what a kept
connection holds from its connect and from its driver. Today each request connects anew and meets the database as it is
then. A kept connection keeps what it was given when it connected, and what its driver caches on it, until it closes:
and it closes only when idle 10 minutes, a failed run or a failed check, so one lent at least every 10 minutes is never
closed. Each case below was shown by round 8's audit on Postgres 17.12 with PgJDBC 42.7.13, lite's pin (the cached plan
through `ProductRun`, on one held connection standing in for a kept one; the others by raw JDBC), unless it says
otherwise; each is for the owner to rule (item 9):
- **A default changed on the database or role.** Lite's SQL names a table without its schema (`FROM t AS "t0"`), and the
  Postgres target's session statements pin only `SET TimeZone='UTC'`. After the database's owner changes its default
  `search_path` (`ALTER DATABASE ... SET search_path`), a new connection reads the new schema's table and a kept one
  goes on reading the old one's.
- **A login taken away.** After `ALTER ROLE ... NOLOGIN` on lite's role, a new connection is refused and a kept one goes
  on answering; the driver's `Connection.isValid` still passes on it, so the liveness check (item 9) does not close it.
- **The driver's cached plans.** PgJDBC keeps a statement it has run 5 times prepared on the server, for its connection
  (`prepareThreshold`, 5 by default; lite's URL sets none, `PostgresConnector.opening`), and exec prepares every query
  (`JdbcStatements`: rows, query, reported rows and update reach `prepareStatement`, bound or not; only `execute`,
  `columns` and the session's own statements go as text). After another client changes the type of a column such a
  statement returns as it is, the next run fails inside a transaction ("cached plan must not change result type"); in
  autocommit the driver prepares it again and answers. Lite reads in a transaction where a read is keyed (a dynamic
  pivot at REPEATABLE READ, `Postgres.keysSnapshot`, `JdbcStatements.inSnapshot`), and it casts a pivot's keys and
  values but not its other columns: so a type change of a pivot's grouping column fails the next keyed read once on each
  kept connection that ran it 5 times, and that connection is closed (above), up to 8 a key in a row, more at once; a
  type change of a pivot's value column, which lite casts, did not fail. Today each request's new connection answers.
- **An H2 server's in-memory database lives on.** On a server that lets a client make a database (`-ifNotExists`; a
  server started without it refuses a remote `mem:` name, error 90149), a `mem:` database with no `DB_CLOSE_DELAY` lives
  while a connection holds it: a kept connection keeps it, and what another client wrote in it, between requests, where
  today it can end with each request's connection. Round 8 showed it on H2 2.5.252.

Two more come with a kept connection and are in their own places: past a server's connection limit, connects fail for
every client of that server (the bound, above), and a kept connection whose database restarted fails one request if
there is no liveness check (item 9). An option for the owner that bounds the four cases above in time: a maximum age,
after which a kept connection is closed when next lent and a new one opened; Commons Pool has no such setting (its
settings at 2.12.1, `BaseObjectPoolConfig`), so it would be the module's.

The invariant: nothing a request leaves on a kept connection is read by a later request, but for the driver's prepared
statements (above); step 2 tests it.

## Later, each on its own page (not signed off with this one)

- Plans that write on a remote database, and the test runner's lanes: they open through `PlanSessions.shared()`.
- A connection that carries a credential (none opens today).
- A file's database kept open between runs.
- More than one connection onto a project's in-memory database (#171's connection per read; its witness test is in
  `docs/records/connection-per-read-2026-12-10/`).
- `openShared`'s `SHARED` and `NAMED`.
- A cap on how many project databases the server holds (item 6).

## What it will not do

- No change in what the core's own path answers: the library, local runs and tests keep today's behaviour, but for the
  one H2 line above.
- No change to plans, the plan format or the goldens, in either step.
- Not `SHARED` or `NAMED`; not a plan that writes; not a file's database; not the system catalog; not MongoDB, whose
  connector opens its own sessions.

## The proof

- The core's keeper: every test that does not start the server's binary passes unchanged, among them
  `ConnectionLeaseTest`, `ConnectionLeaseH2Test` (an in-memory H2 project database outlives its lease) and
  `DataDeliveryMatrixTest`'s concurrent rows. `ConnectionLeaseH2Test` was run with `PROJECTS`' H2 keeper under
  `openKept` (the one line changed locally, not committed): it passes, because the keeper is kept. Its comment says
  `DB_CLOSE_DELAY=-1` keeps the database; step 1 rewrites it to say the keeper does.
- The server's module, end to end: the tests that start `//core:server` run on it and pass unchanged
  (`//query-store:lite_test`, `//engine-client:lite_api_server_test`, `//datacube:saved_pages_server_test`,
  `//query:verify_test`, and `//fixtures/saved-queries:gen`'s run of `server_deploy.jar`).
- The server's module, its own tests, on DuckDB, H2 and SQLite: a run of several statements holds one connection from
  its first to its last (a session table made by one step is read by the next); two requests on one database run one at
  a time; a second borrow by the holding thread is refused by name; a database idle past its time is closed (DuckDB's
  threads return; H2's name is made again empty) and the next request answers the same; a lent database is never closed;
  a closed session in a slot is made again on the next borrow; a make that fails reaches its own request; with many
  databases held, a borrow for a new one closes none of the others; while one request holds a database, a second waits
  inside the pool, closes no other database, and is served when the first gives it back, and that return closes
  nothing; a borrow waiting when the server stops ends by name; a close that fails is reported and answers no
  request.
- The invariant: nothing a request writes on a project database is read by a later one, except what its declared setup
  leaves.
- A probe: a stream of distinct models' reads against the server's binary, with a short idle time, gives back its
  threads and memory once the databases go idle.
- Step 2, the server's module, on Postgres (`tools/postgres`), MariaDB, MySQL, Trino (`tools/trino`), an H2 server and
  an H2 database the user named: the next request reuses a connection given back; requests at once open as many
  connections, and none waits; reads of many models, and of many editions of one, on one database of a Postgres keep at
  most 8 idle connections; a target with other session statements is never lent another's connection; a kept connection
  the database dropped is replaced when lent and the request answers; a connection whose run failed, or given back in a
  transaction, is closed; on MariaDB and MySQL, one holding a raise its reset could not clear is closed; a failed open
  reaches its own request; a connection idle past its time is closed; a target that carries a load is refused by name;
  on Postgres, a kept connection after the database's default `search_path` changes, after lite's login is taken away,
  and in a keyed read after another client changes a grouping column's type, and an H2 server's `mem:` database between
  requests, each as item 9 rules; the invariant; a file's database still opened per run.

## Tier and landing

xhigh (`core/`, the build). Step 1 is one PR: exec's interface and keeper, the server's module, the Commons Pool pin,
`run-heavy` on its final commit. The guards that move, each with its dated reason in the same change:
`ServiceLoaderSitesTest`'s `SITES` and `PROVIDERS`; the new closure pin on `//core:server`; `tools/deps`' layer and jar
lists where they name the new target and jar (`CoreClosureTest` itself should not move: `//core:core` reaches no new
jar). Step 2 is a second PR, after step 1: the second pool, exec's liveness check and its refusal of a target that
carries a load, `ProductRun`'s failed run marked before the close, and their tests, with any row of the JDBC census the
check moves. It amends A3, invariant 3, §5.5 and G4 as a ruling, so it lands only on the owner's word. This PR lands
only this page and its records, on the owner's word.

## For the owner to rule

1. The direction: the core keeps today's code, its lock included; the server injects a pool; a project's in-memory
   database is a pool of one, held by a request for its whole run, which on the server takes the lock's place; a
   server database's connections are kept and reused (step 2).
2. Closing an idle project database on the server, against `HandleStore`'s "No eviction".
3. Apache Commons Pool 2 as a dependency of the server's binary, outside the core's libraries.
4. The pool found by `ServiceLoader`, read against the ruling "a run takes data from its caller" (the pool as part of
   the host's connection), invariant 4 (the core's keeper, chosen by carrying no implementation, as declared, not a
   fallback), tenet 6 of the six (no modes in the core) and the one-seam goal: the pool changes how long a project's
   database lives, not what any query means.
5. `PROJECTS`' H2 keeper under `openKept`, on the core's own path too.
6. The settings: idle 10 minutes, checked every minute; no bound on how many databases are held in step 1
   (`maxTotal` -1, so no request closes another's database), a cap left for later by the module's `EvictionPolicy`;
   a failed close reported, not raised; waiting with no limit for a busy database (decision 9); and a wait ended by
   the server's stop.
7. The two answers a database made again can move (a non-repeatable setup's rows start afresh; a setup that fails when
   run again succeeds once), and whether either is a difference from legend-engine needing a register row.
8. Whether a kept DuckDB database also gets a smaller `threads` or `memory_limit`.
9. Step 2: a connection onto a database opened per request today, kept and reused across requests on the server (a
   file's database left as today); keyed by what it reaches, never the model; at most 8 kept a key, set against each
   server's connection limit, across its databases; a connection whose run failed, or given back in a transaction or
   holding a raise, closed; a target that carries a declared setup refused by name, none doing so today; what a kept
   connection holds from its connect and its driver while it is in use (a database's or role's old default, a login
   taken away, Postgres's cached plans failing a keyed read once on each kept connection after a grouping column's type
   changes, an H2 server's `mem:` database kept alive), and whether a maximum age bounds it; for the cached plans,
   `prepareThreshold=0` on lite's Postgres URL (so the driver prepares nothing on the server, not measured) is an
   option, a change to the core's own path that "It would change" would then list; and exec's liveness check, the
   driver's `Connection.isValid`, as an amendment of the charter's A3, AGENTS.md invariant 3, the total wall's §5.5 and
   G4, or no check and a failed first request on each kept connection after its database restarts.
