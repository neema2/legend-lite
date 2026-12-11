# The server's project databases through a pool it injects; the core keeps today's code (2026-12-11)

Not yet signed off.

**Status:** proposed by the contributor, awaiting the owner's (neema2's) ruling. Nothing here is ruled. It replaces this
PR's first draft, a connection per read (the spike at `4d5b002b52`): the contributor would keep the lock on the core's
path and put pools first; on the server, a pool of one per database takes the lock's place. This revision answers the
independent audits' rounds 1 to 3 (PR #217) and the contributor's direction of 2026-12-11: no pool library in the core;
the core's own code does what it does today, for the library, local runs and tests; the server injects a pool built on
Apache Commons Pool; a request holds the connection it borrows for its whole run. It asks sign-off for step 1 alone.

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
- **The execution tenet** (`docs/decisions/execution-tenet.md`; `docs/TENET_CHARTER.md` A3): the pool sends no
  statement. A database's make is exec's (the ONCE loads, run as a plan's run, as today) and its close is a
  connection's close.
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
- **A failed open is its caller's** (`HandleStore.getOrOpenSlowly`: "the failure is this caller's"; invariant 4): a
  database's make runs on the thread of the request that needs it, and its failure is that request's answer (below). No
  ruling states it in general: the contributor carries today's code's behaviour over.
- **It would change**, on the owner's word:
  - on the server only, `HandleStore`'s "No eviction" and `projectDatabase`'s "kept for the process", for `PROJECTS`;
  - on the server only, the lock on a project database: the pool's borrow of its one slot takes the place of
    `Sessions.locked`. A database still serves one request at a time, but the borrow is not reentrant (a second borrow
    by the holding thread is refused by name), and at the bound a request can wait on another database (below);
  - one line of the core's own path: `PROJECTS`' H2 keeper made with `openKept`, as `NAMED`'s is, not `openNamed`.
    Closing it then frees the database with no statement, and the same name is made again empty (measured,
    `KeptClose`). On the default the keeper is kept for the process, so the database is too; a keeper found dead is
    made again on an empty name, where today the old database's tables survive the make (it drops and creates only the
    tables it makes, `CsvSeed`);
  - a new product jar, Apache Commons Pool 2 (pinned in `tools/deps/jars_table.bzl`, as the drivers are), reached by
    the server's binary alone, never by `//core:core`;
  - a new `ServiceLoader` site (`ServiceLoaderSitesTest`'s `SITES` and `PROVIDERS`, one entry each);
  - #171's order: its step 3 (connections per read) follows the pools.

## The approach (step 1)

**In exec, an interface that keeps the project databases**, found by `ServiceLoader`, as exec finds `DriverCells` and
`DatabaseConnector`. Two methods: lend the session kept for a project's key, given exec's maker; take it back. Exec
wraps a lent session in a view whose close takes it back, so the module makes no session. The core's own keeper is
today's code (`HandleStore`, `Sessions.locked`, kept for the process): the library, local runs and every run that does
not start the server's binary choose it by carrying no implementation. Two implementations found are refused by name,
and a guard on `//core:server`'s closure pins the server's in, so the server never runs on the core's keeper by
accident.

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
- **What the pool lends is a slot, one per key** (`maxTotalPerKey` 1, no wait limit). Making a slot cannot fail: it is
  empty. The request that borrows a slot that is empty, or whose session is closed (`Sessions.closed`), makes the
  database in it on its own thread with exec's maker. A make that fails leaves the slot empty and is that request's own
  answer, as a failed open is today's caller's (`HandleStore.getOrOpenSlowly`). So the pool never makes a database on
  another request's thread, never swallows a make's failure, and a dead database is made again on the next borrow, as
  `HandleStore` replaces a dead handle today.
- **A request waits while another holds the database**, as on the lock today.
- **Closed when idle** (Commons Pool's evictor; proposed 10 minutes): destroying a slot closes its session, and the
  database goes with it (DuckDB and SQLite; H2 under `openKept`). Only a slot that is not lent is evicted.
- **A bound on all keys** (`maxTotal`; proposed 64): at the bound, a borrow that needs a new slot first closes 15% of
  the idle slots, all keys counted, plus one, oldest first, on its own thread (Commons Pool 2.12.1: `create` calls
  `clearOldest`, which removes `(int) (idle * 0.15) + 1`). With 64 idle that is 10 databases at once (arithmetic), each
  made again on its next request (the make times below). A close that fails is no request's answer: the pool swallows a
  destroy's failure (`swallowException`), and step 1 reports it through the pool's listener for swallowed exceptions.
  With every slot lent, a request for another database waits until one is given back. That wait is new: the lock never
  makes a request wait on another database. It cannot happen on today's server, which answers one request at a time
  (`LegendHttpServer.start`, `setExecutor(null)`), so at most one database is lent; it can once requests run
  concurrently (#165). Nothing is refused until #171's API ruling makes a "busy" answer.
- The Commons Pool behaviours this relies on were read from its source, never run: which thread makes a waiting key's
  slot, `swallowException` and the evictor's pace by the second audit; the per-key cap and how many idle slots it clears
  at the bound by the third audit and the contributor (2.12.1's `create` and `clearOldest`). The slot keeps every make
  on its own request's thread whatever they are. Step 1 pins a version and its tests show them.

**What a request sees:** the same answers as today, except after a database is made again, and the new wait above.
- The database is made again after an idle close: 50 ms for 10,000 rows on DuckDB, 470 ms for 100,000; on H2, 8 ms and
  53 ms.
- Nothing a request writes on a project database is read by a later request, except what the declared setup leaves.
  A read stages its shared relations on the database and drops them (`PlanMaker`: dropped before each is made, and
  after the answer where the dialect needs it); its declared setup (`PER_ACQUISITION`) runs on every request
  (`acquiredOnMade`); a plan the planner marks as writing runs elsewhere (`ProductRun`, `openToChange`). Step 1 tests
  that invariant. The tests that write a project database by raw SQL (`server.Seed`) run on the core's keeper, which
  never closes it.
- So what a database made again can change is what a declared setup leaves from one request to the next. Two answers
  can move: a setup that is not repeatable (an `INSERT` with no `DROP` first) adds its rows again on every query today,
  and a database made again starts that count afresh; a setup that fails when run again (a `CREATE` with no `DROP`)
  fails from the second request today, and succeeds once after a make. Whether legend-engine's database also starts
  afresh is not shown. At the pinned tag (`legend-engine-4.145.0`) it runs the setup on every connection it takes
  (`LocalH2DataSourceSpecification.getConnection`), on `jdbc:h2:tcp://…/mem:<name>` with no `DB_CLOSE_DELAY`
  (`H2Manager`), through a pool whose minimum is 0; whether its database ends when that pool holds none was not run.
  Step 1 runs it on the engine runner, never guesses it.

## Later, each on its own page (not signed off with this one)

- Remote databases on the server.
- More than one connection onto a project's in-memory database (#171's connection per read; its witness test is in
  `docs/records/connection-per-read-2026-12-10/`).
- `openShared`'s `SHARED` and `NAMED`.

## What it will not do

- No change in what the core's own path answers: the library, local runs and tests keep today's behaviour, but for the
  one H2 line above.
- No change to plans, the plan format or the goldens.
- Not a database the user names (H2's `databaseName`) or a URL's; not `SHARED` or `NAMED`; not the system catalog; not
  MongoDB.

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
  a closed session in a slot is made again on the next borrow; a make that fails, at the bound or not, reaches its own
  request; at the bound a new database closes 15% of the idle ones plus one, oldest first (10 of 64), each made again on
  its next request; a close that fails is reported and answers no request; with every slot lent, a request waits and is
  served when one is given back.
- The invariant: nothing a request writes on a project database is read by a later one, except what its declared setup
  leaves.
- A probe: a stream of distinct models' reads against the server's binary holds its threads and memory under the
  bound's line.

## Tier and landing

xhigh (`core/`, the build). Step 1 is one PR: exec's interface and keeper, the server's module, the Commons Pool pin,
`run-heavy` on its final commit. The guards that move, each with its dated reason in the same change:
`ServiceLoaderSitesTest`'s `SITES` and `PROVIDERS`; the new closure pin on `//core:server`; `tools/deps`' layer and jar
lists where they name the new target and jar (`CoreClosureTest` itself should not move: `//core:core` reaches no new
jar). This PR lands only this page and its records, on the owner's word.

## For the owner to rule

1. The direction: the core keeps today's code, its lock included; the server injects a pool; a project's in-memory
   database is a pool of one, held by a request for its whole run, which on the server takes the lock's place.
2. Closing an idle project database on the server, against `HandleStore`'s "No eviction".
3. Apache Commons Pool 2 as a dependency of the server's binary, outside the core's libraries.
4. The pool found by `ServiceLoader`, read against the ruling "a run takes data from its caller" (the pool as part of
   the host's connection), invariant 4 (the core's keeper, chosen by carrying no implementation, as declared, not a
   fallback), tenet 6 of the six (no modes in the core) and the one-seam goal: the pool changes how long a project's
   database lives, not what any query means.
5. `PROJECTS`' H2 keeper under `openKept`, on the core's own path too.
6. The defaults (10 minutes, 64 databases), at a bound where each new database closes 10 idle ones of 64, each made
   again on its next request (50 to 470 ms on DuckDB); a failed close reported, not raised; and waiting rather than
   refusing when every database is lent, a wait on another database included.
7. The two answers a database made again can move (a non-repeatable setup's rows start afresh; a setup that fails when
   run again succeeds once), and whether either is a difference from legend-engine needing a register row.
8. Whether a kept DuckDB database also gets a smaller `threads` or `memory_limit`.
