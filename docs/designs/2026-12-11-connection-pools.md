# The server's project databases through a pool it injects; the core keeps today's code (2026-12-11)

Not yet signed off.

**Status:** proposed by the contributor, awaiting the owner's (neema2's) ruling. Nothing here is ruled. It replaces this
PR's first draft, a connection per read (the spike at `4d5b002b52`): the contributor would keep the lock and put pools
first. This revision answers the first audit (PR #217, round 1) and the contributor's direction of 2026-12-11: no pool
library in the core; the core's own code does what it does today, for the library, local runs and tests; the server
injects a pool built on Apache Commons Pool. It asks sign-off for step 1 alone.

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
  reach fails in time. #171 bounds the requests on one database, not the number of databases.

**Two other stores, `openShared`'s, are kept the same way and are not this design's.** `SHARED` keeps a held in-memory
database (DuckDB, SQLite) behind the lock. `NAMED` keeps an H2 keeper made with `openKept` (no `DB_CLOSE_DELAY`), and
each request reads on a join of its own (`joinKept`), with no lock. They serve the test runner's lanes and
`PlanSessions.shared()`, which the server's route also passes (`ProductRun`).

## The rulings it rests on

- **The core stands alone** (`tools/deps/CoreClosureTest`: `//core:core` reaches no external jar; "a runtime jar
  belongs on //core:drivers or the target that runs core"). The pool library is the server binary's, and the core's
  default is today's code, unchanged.
- **The execution tenet** (`docs/decisions/execution-tenet.md`; `docs/TENET_CHARTER.md` A3): the pool sends no
  statement. Its make is exec's (the ONCE loads, run as a plan's run, as today) and its close is a connection's close.
- **No fallbacks** (invariant 4), and **a kept session serves one request at a time**
  (`docs/DATA_DELIVERY_DESIGN_2026_11_10.md` §3 rule 4): a pool of one per database is that rule.
- **It would change**, on the owner's word:
  - on the server only, `HandleStore`'s "No eviction" and `projectDatabase`'s "kept for the process", for `PROJECTS`;
  - `PROJECTS`' H2 keeper made with `openKept`, as `NAMED`'s is, not `openNamed`: closing it then frees the database
    with no statement, and the same name is made again empty (measured, `KeptClose`). In the core's default nothing
    closes the keeper, so nothing changes there;
  - a new product jar, Apache Commons Pool 2 (pinned in `tools/deps/jars_table.bzl`, as the drivers are), reached by
    the server's binary alone, never by `//core:core`;
  - a new `ServiceLoader` seam (`ServiceLoaderSitesTest`'s `SITES` and `PROVIDERS`, one entry each). Whether the
    one-seam goal counts a host's pool as a seam is the owner's to say;
  - #171's order: its step 3 (connections per read) follows the pools.

## The approach (step 1)

**In exec, an interface for the project databases' sessions**, one method: the session for a project's key, given
exec's maker. Exec finds an implementation by `ServiceLoader`, as it finds `DriverCells`; with none joined, it uses its
own default, today's code (`HandleStore`, `Sessions.locked`, kept for the process). The library, local runs and every
test run on the default.

**The server's binary carries a module outside the core's libraries** (a target beside `:drivers` and `:edge_server`
in `//core:server`'s runtime deps), which implements the interface with Commons Pool 2's `GenericKeyedObjectPool`:
- **A pool of one per key** (`maxTotalPerKey` 1, no wait limit): a request waits while another holds the database, as
  on the lock today. The default's lock is reentrant and a pool's borrow is not; a request borrows once and its later
  opens are views of that session (`PlanSessions.acquiredOnMade`).
- **Closed when idle** (Commons Pool's evictor; proposed 10 minutes): destroying the pooled object closes the keeper,
  and the database goes with it (DuckDB and SQLite; H2 under `openKept`). Only an object that is not lent is evicted.
- **A bound on all keys** (`maxTotal`; proposed 64): making a database at the bound frees the oldest idle one of another
  key. With none idle, the request waits, as on the lock, until one is returned. Nothing is refused until #171's API
  ruling makes a "busy" answer.
- The Commons Pool behaviours this relies on (the per-key cap, freeing another key's oldest idle object at the bound,
  the evictor) are from its documentation, not yet run here: step 1's tests show them.

**What a request sees:** the same answers as today, waits included, except after an idle close.
- The database is made again: 50 ms for 10,000 rows on DuckDB, 470 ms for 100,000; on H2, 8 ms and 53 ms.
- Nothing written is lost. `PROJECTS` is reached only by plans that do not write (`ProductRun`: a writing plan runs on
  `PlanSessions.shared()`'s `openToChange`, a database of its own), and its per-request setup runs on every request
  (`acquiredOnMade`). Step 1 pins that with a test, since it rests on today's callers: `ProgramRunner` opens to change
  only when a program's shape changes, and an `AT_STEP` load or a script effect does not count. The tests that write
  a project database by raw SQL (`server.Seed`) run on the default, which never closes it.
- One answer can move: a declared H2 test-data setup that is not repeatable (an `INSERT` with no `DROP` first) adds its
  rows again on every query today; a database made again starts that count afresh.

## Later, each on its own page (not signed off with this one)

- **Remote databases on the server:** pooled the same way, several a key, reused across requests. A returned
  connection is rolled back, and its session state (settings held, session statements run) reset; one a run left
  failed or unknown is destroyed, never lent again.
- **More than one connection onto a project's in-memory database:** DuckDB's `duplicate()`, H2's join by name (which
  `NAMED` already does). #171's connection per read; its witness test is in
  `docs/records/connection-per-read-2026-12-10/`.
- **`openShared`'s `SHARED` and `NAMED`**, unbounded in a long-lived process that reaches them.

## What it will not do

- No change in the core's own code paths: the library, local runs and tests keep today's behaviour.
- No change to the lock's behaviour on the server (a pool of one waits as the lock does), to plans, the plan format or
  the goldens.
- Not a database the user names (H2's `databaseName`) or a URL's; not the system catalog; not MongoDB.

## The proof

- The default: every existing test passes unchanged, among them `ConnectionLeaseTest`, `ConnectionLeaseH2Test` (an
  in-memory H2 project database outlives its lease: under `openKept`, its keeper keeps it) and
  `DataDeliveryMatrixTest`'s concurrent rows.
- The server's module, on DuckDB, H2 and SQLite: two requests on one database run one at a time; a database idle past
  its time is closed (DuckDB's threads return; H2's name is made again empty) and the next request answers the same; a
  lent database is never closed; at the bound the oldest idle one is closed; with every one lent, a request waits.
- The mechanism: no program run on a project database writes it (an `AT_STEP` load or a script effect included).
- A probe: a stream of distinct models against the server's binary holds its threads and memory under the bound's line.

## Tier and landing

xhigh (`core/`, the build). Step 1 is one PR: exec's interface and default, the server's module, the Commons Pool pin,
the loader-site entries, `run-heavy` on its final commit. This PR lands only this page and its records, on the owner's
word.

## For the owner to rule

1. The direction: the core keeps today's code; the server injects a pool; a project's in-memory database is a pool of
   one.
2. Closing an idle project database on the server, against `HandleStore`'s "No eviction".
3. Apache Commons Pool 2 as a dependency of the server's binary, outside the core's libraries.
4. The new `ServiceLoader` seam, and whether the one-seam goal counts it.
5. `PROJECTS`' H2 keeper under `openKept`.
6. The defaults (10 minutes, 64 databases), and waiting rather than refusing when every database is lent.
7. A database made again starting a non-repeatable setup's rows afresh.
8. Whether a kept DuckDB database also gets a smaller `threads` or `memory_limit`.
