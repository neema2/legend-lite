# Connection pools for every database; an in-memory one is a pool of one, closed when unused (2026-12-11)

Not yet signed off.

**Status:** proposed by the contributor, awaiting the owner's (neema2's) ruling. Nothing here is ruled. It replaces this
PR's first draft, a connection per read (each request on an in-memory DuckDB database reading on a `duplicate()` of it,
the spike at `4d5b002b52`): the contributor would keep the lock for now and put pools first.

## The problem

**Kept in-memory databases are never released.**
- The server keeps each project's in-memory database in `PlanSessions.PROJECTS`, a static `HandleStore`. `openShared`
  keeps others the same way, in `SHARED` and `NAMED`: the test runner's lanes, and `PlanSessions.shared()`, which the
  server's route passes too.
- Its key is the database's declaration, the model's stores (and Data rows) and the ONCE loads
  (`PlanSessions.projectKey`, `PlanMaker.project`). Every edit of a store or a Data row makes a new database, and the
  old one stays.
- Nothing removes an entry: `HandleStore` refuses eviction ("No eviction") and `projectDatabase` keeps each "for the
  process". H2's are opened with `DB_CLOSE_DELAY=-1`, so even closing the connection frees nothing.

**What each one costs**, measured with lite's drivers (`docs/records/connection-pools-2026-12-11/`; 16 cores, 64 GB):

| Kept databases (10,000 rows each) | 1 | 50 | 100 | 200 |
|---|---:|---:|---:|---:|
| DuckDB: the process's threads | 48 | 787 | 1,537 | 3,037 |
| DuckDB: resident memory | 142 MB | 291 MB | 444 MB | 750 MB |
| H2: heap after a full collection | 7 MB | 133 MB | 261 MB | 517 MB |

- Each in-memory DuckDB database is an engine of its own: a thread pool sized to the cores (15 more threads, held idle)
  and a `memory_limit` of 80% of the machine's memory, shared with none of the others. Its memory is outside the JVM's
  heap, so `-Xmx` bounds none of it.
- Threads run out first. A 16-core server in a container limited to 4,096 threads holds about 270 kept DuckDB databases
  (arithmetic from the measured 15 a database; the limit itself was not reached). H2 adds no thread and grows the heap
  instead.
- So a long-lived server that many people's models reach, or one person sending models with differing stores, fails in
  time. #171 bounds the requests on one database, not the number of databases.

**Remote databases open a connection for every request** (`Sessions.open`, `Opening.Url`): no reuse, and no bound on how
many are open at once. #171 §3 notes that the setup (network, TLS, login) can outlast a small query.

## The rulings it rests on

- **Exec makes every session** (AGENTS.md, the execution tenet; G4): pools live in exec, beside `PlanSessions`.
- **No fallbacks** (invariant 4): a pool that cannot lend refuses by name.
- **A kept session serves one request at a time** (`docs/DATA_DELIVERY_DESIGN_2026_11_10.md` §3 rule 4): kept. A pool of
  one is that rule. Request behaviour, the lock and its untimed wait are as on `main`, and as #165 leaves them.
- **It would change**, on the owner's word: `HandleStore`'s "No eviction" and `projectDatabase`'s "kept for the
  process", for kept project databases only; and #171's order (its step 3, connections per read, follows the pools, and
  #171's guarantee 2, "a slow client holds only its own connection", stays unmet for in-memory databases until then).

## The approach

**One mechanism: a pool per database**, in exec, replacing the three stores (`PROJECTS`, `SHARED`, `NAMED`). A pool has
a size (connections lent at once), an idle time (after which what nobody borrowed is closed), a maker and a closer, both
its connector's.

**An in-memory database is a pool of one (step 1, fixes the leak).**
- Its one connection is today's keeper, and lending it is today's `Sessions.locked` view. Nothing a request sees
  changes.
- **Closed when idle.** A pool nobody has borrowed for the idle time is closed whole by its connector: DuckDB and SQLite
  close the connection (the threads come back at once); H2 sends `SHUTDOWN` first (measured: without it, the database
  stays and making it again under the same name fails, "Table "T" already exists"). Only a pool that is not lent is
  closed; the closer takes the pool's lock as a borrower does, so it never closes under a run.
- **Made again on demand.** The next request makes it with its ONCE loads, as the first did. Nothing is lost: what a
  kept database holds is fixed by its key. Every plan that writes runs on a database of its own (`openToChange`,
  `openOwn`), never on one these stores keep, and the per-request setup runs on every request anyway. One answer can
  move: a declared test-data setup that is not repeatable (an `INSERT` with no `DROP` first, H2's `LocalH2`) adds its
  rows again on every query today, and a database made again starts that count afresh. The cost is the make (measured:
  50 ms for 10,000 rows on DuckDB, 470 ms for 100,000; on H2, 8 ms and 53 ms).
- **A bound on how many are open.** Making a database past the bound closes the least recently used pool that is not
  lent; if every pool is lent, the request is refused by name (the "busy, retry later" answer once #171's API ruling
  makes one). Memory is bounded by the bound's high-water mark: DuckDB reuses what a closed database held (measured over
  three rounds of 200 made and closed: resident memory levels off at about 720 MB).
- **Settings**, like #165's `--write-stall`: the idle time and the bound. Proposed: 10 minutes and 64 databases.

**A remote database is a pool of several (step 2).**
- Connections are reused across requests and closed when idle. The size is per database: generous for a file, bounded by
  the server's own limit for a server database (#171 §3).
- A connection comes back rolled back. One a run left failed or in an unknown state is closed, never lent again.

**More than one connection onto an in-memory database (step 3, only on the owner's word).** A pool of one can grow:
DuckDB lends `duplicate()`s of the kept connection and H2 joins it by name. That is #171's connection per read, and this
PR's first draft measured it (`docs/records/connection-per-read-2026-12-10/`; its witness test is kept there,
`ConnectionPerReadTest.java.txt`, failing while a pool lends one connection). In-memory SQLite stays a pool of one.

## What it will not do

- No connection per read yet, and no change to the lock, its wait, or what any request or query answers.
- No change to plans, the plan format or the goldens.
- Not a database the user names (H2's `databaseName`, which H2 keeps and plans write) or a URL's: their pools close
  connections, never the database. Not the system catalog (one per process) or MongoDB (its driver manages its own
  connections).
- No new dependency: a generic pool (HikariCP) has no notion of making a database with its loads or of H2's `SHUTDOWN`,
  and #171 §7 keeps to no new dependency.

## The proof

- Step 1's tests: a database idle past its time is closed, and the next request makes it again and answers the same (on
  DuckDB, H2 and SQLite, H2's make under the same name included); a pool that is lent is never closed; past the bound,
  the least recently used idle pool is closed, and with every pool lent the request is refused by name.
- Step 1's probe: a stream of distinct models against the server holds the process's threads and memory under the
  bound's line (the records' `Pile` run against the server).
- Unchanged: `ConnectionLeaseTest`, and `DataDeliveryMatrixTest`'s concurrent rows (a pool of one is the lock). Tests
  that seed a kept database directly (`server.Seed`) run with an idle time and a bound past their run.
- A test that a plan carrying the user's own SQL (`executeInDb`, the SQL playground's `Authored`) never runs on a kept
  database: closing one is safe only while no plan writes it.
- Step 2's tests: a connection is reused across requests; one returned failed is closed, not lent.

## Tier and landing

xhigh (`core/` exec). One PR a step, each from its own signed-off section of this design, `run-heavy` on its final
commit. This PR lands only this page and its records, on the owner's word.

## For the owner to rule

1. The direction: pools for every database, an in-memory database a pool of one, connections per read later.
2. Closing an idle kept project database, against `HandleStore`'s "No eviction" (its content is fixed by its key).
3. The settings' defaults, and refusing rather than waiting when every pool is lent.
4. Whether a kept DuckDB database also gets a smaller `threads` or `memory_limit` (fewer idle threads, slower queries).
5. Building the pool in exec rather than taking a library.
6. A database made again starting a non-repeatable setup's rows afresh: an answer that moves with idle time, where today
   it grows with every query.
