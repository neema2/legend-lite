# The serving path: Jetty behind a wall, and a database's own Arrow read with the JDK alone (2026-12-11)

Not yet signed off.

## The problem
Between a database and a client lite's server computes nothing: it carries the answer. Both ends of that are built by
hand today, and the plan after P0 would build more. Every measurement here, each run, and the programs that made them:
`docs/records/serving-path-homework-2026-12-11/`.

- **The server** runs on the JDK's `com.sun.net.httpserver`, and each protection is our own code: P0 (PR #165) added a
  fixed thread pool, a held 64 KiB and a write deadline (`WriteStall.java`, 230 lines). Jetty's core, four jars, cut a
  reader that stopped reading at 5.0 s for a 5 s idle timeout, one setting, with `/health` at 3 ms meanwhile.
- **The read** is JDBC, a getter per cell, then a batch, then a writer. For 10,000,000 rows by 5 columns from DuckDB
  the JDBC read alone took 3.7 s; DuckDB's own Arrow export of the same rows took 0.28 to 0.35 s, whether Arrow's
  library read it or 117 lines on the JDK alone.
- **The plan after P0** (`docs/ARROW_DATA_PATH_PLAN_2026_12_06.md`, P2, a draft) would bind DuckDB's ADBC entry by hand
  in a new `//adbc` module. The driver jar the product already pins hands over the same Arrow stream.

## The rulings it rests on
- **R9 stands** (`docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md`; the user, 2026-10-26: "I don't want to compromise on
  that"): no jar of this design reaches the compiler, the WebAssembly planner or the native image, and no Arrow library
  joins the product. The homework found Arrow's library ten jars, three of them Jackson, with a JVM flag, a native
  library and JDK internals the JDK says it will remove, and not needed. `//core:core` still compiles against no jar.
- **The same program's section 2, ruled 2026-10-26,** foresaw step 3: "If a measured gap ever shows on a route that
  could hand over Arrow buffers as they are (DuckDB through the foreign-function API in core, a cloud driver's Arrow
  results), an Arrow-backed batch implements the same accessor and no writer changes." The gap is measured.
- **The user, 2026-12-11:** "We can let very select and slimmed down dependencies into the serving part - that should be
  a super walled off space that can never leak"; "I think we are going to have to allow for jetty if we want a
  enterprise grade server but it should be the most most slimmed down possible version of the jar"; "I don't think it
  is a MUST to do our own private jetty jar but I would love to have as slim dependencies as possible".
- **G6, invariant 4, the one-edition goal:** the Arrow is the database's own export, Java moves its buffers and makes
  none; Jetty replaces the JDK server in one step, and no second server is kept.
- **It would change** the plan's decision 2 (accepted 2026-12-09: "the JDK server now; Jetty only if spike S4 measures a
  gap"): Jetty comes for what it protects, not for the copies S4 was to measure. It replaces the plan's P2 as written
  (the `//adbc` module, spikes S1, S3, S5) and, with it, P1 to P6's order of work.
- **It needs the user's word before step 3,** each asked then with a recommendation: where `java.lang.foreign` calls may
  live, given `REFLECTION_BANNED` (the plan's decision 3); how the stream leaves DuckDB's driver, whose public method
  accepts only Arrow's own classes (the homework reached its internal method by reflection); and the plan's decision
  1: `ArrowWriter` framing a batch's buffers as they are, which is one writer changing, and whether such a route may
  be a database's default (ruled 2026-10-26: "never the default").

## The approach
1. **The serving wall: the drivers' wall, with one more list.** Today `CoreClosureTest.DRIVER_JARS` names every driver
   jar, and code that must compile against a driver sits in a side module behind an interface core owns, found by
   `ServiceLoader` (`duckdb_cells`, `postgres_cells`, `mongodb_connector`). The server's libraries get the same: a list
   `SERVER_JARS` in that test, exact; one side module a library, the only code that imports it; and the planner's five
   closures proven to hold none of them, as `ArrowClosureTest` proves for Arrow. A jar joins the list only on the
   user's word, with its homework in a record: what of ours it replaces, every jar it needs as run, their size. The
   existing wall cannot say "these jars, in the server only"; one list makes it say so.
2. **Jetty 12's core is the HTTP server.** Four jars as published (`jetty-server`, `jetty-http`, `jetty-io`,
   `jetty-util`) and `slf4j-api`, pinned in `tools/deps/jars_table.bzl`: no servlet, HTTP/2, JMX or WebSocket module,
   nothing merged or trimmed. A side module holds the transport; the routes and `LiteV1Api.Response` stay in core.
   Settings replace code: the idle timeout for `WriteStall` (measured in the homework) and, to be shown by P0's own
   tests, the output buffer for the held 64 KiB and Jetty's bounded pool of platform threads for P0's (the user's
   2026-12-09 acceptance of the pool stands). `com.sun.net.httpserver` leaves core in the same PR, and every behaviour
   P0's tests assert over HTTP stays asserted by those tests.
3. **DuckDB's Arrow stream, read with the JDK alone.** A side module beside DuckDB's driver reads the Arrow C stream
   (three C structs, a published stable interface) through `java.lang.foreign` and hands each batch on as a `Batch`
   backed by the stream's buffers; `ArrowWriter` frames those buffers through `//arrow_ipc`, and the other writers read
   them through the accessor they use today. It reads the result of the plan's own statement: exec still runs only the
   plan's statements. The types are a closed table: the route is taken only for an answer whose every column DuckDB
   exports as the Arrow type lite's writer gives it today, chosen before the first row is read and never changed
   mid-answer; any other answer is read by JDBC as today. Every length the reader works out is checked against the
   stream before a byte leaves. `JdbcDecode` cannot do this (it reads a cell at a time), and the warehouse's reader
   holds its database through DuckDB's C API, which core's sessions do not. An ADBC driver hands over the same C
   stream, so a later database needs no second reader.

## What it will not do
No Arrow library, no ADBC module. No connection pools and no change to the lock on a kept in-memory database (PR
#217's subject). No change to lite's API: no "busy" status, no limit on running requests, no end-of-answer status, no
streamed JSON (issue #171's steps, each with its own ruling). No HTTP/2, no servlet API, no repackaged Jetty; the
warehouse's and the SDLC server's HTTP servers are untouched. No change to the plan, its SQL, or any answer's schema
or values. No cloud database's Arrow: each later, by its own measurement.

## The proof
- **The wall:** `SERVER_JARS` exact; the planner's closures hold no server jar; `core_closure` still empty.
- **Jetty:** the server's tests (`//core:core_tests_server`) pass, changed only where one names a deleted class; the
  Arrow scorecard's gated rows hold their pins; the live probes of PR #165's review repeated (the first byte, a stalled
  reader cut and its database let go, `/health` during a slow download); a guard that no class of core names
  `com.sun.net.httpserver`; `WriteStall.java` gone.
- **The Arrow read:** the scorecard's `arrow.same_answer` at 1, the same schema and values on both routes for every
  type in the table; `arrow.alloc_bytes_per_row` falls and its pin moves down; the capped-heap test passes; tests that
  plant a wrong length, an unknown format and a stream that ends early, each refused before a byte of that batch is
  sent; a test that fails when the pinned driver stops handing over its stream.

## Tier and landing
Tier 2; each step its own PR, with `run-heavy` once on its final commit.
1. This page and its record, landing on the user's word; with it the plan's status note (P1 to P6 and decision 2
   replaced by this page) and issue #171's order of work. It also stands as the signed-off design PR #165's audit
   record asked for (2026-12-11).
2. The wall and Jetty.
3. The Arrow read, after the three rulings above.
