# The serving path: Jetty behind a wall, pooled connections, every format streamed, DuckDB by its C library (2026-12-11)

Not yet signed off.

## The problem
Between a database and a client lite's server computes nothing: it carries the answer. Each part of that is built by
hand or missing. The measurements, each run, and the programs: `docs/records/serving-path-2026-12-11/`.

- **The server** runs on the JDK's `com.sun.net.httpserver`, each protection our own code: P0 (PR #165) added a fixed
  thread pool, a held 64 KiB and a write deadline (`WriteStall.java`, 230 lines). Jetty's core, four jars, cut a reader
  that stopped reading at 5.0 s for a 5 s idle timeout, one setting, with `/health` at 3 ms meanwhile.
- **Connections.** A server or file database gets a new connection for every request (`Sessions.open`); a kept
  in-memory database is never released (`HandleStore`: "No eviction").
- **Formats.** Only Arrow streams. Every JSON answer is built whole, and since P0 as many at once as the pool has
  threads.
- **The read.** Core reads DuckDB through JDBC, a getter per cell: 3.7 s for 10,000,000 rows by 5 columns. DuckDB's own
  Arrow export of those rows took 0.28 to 0.35 s. The warehouse server, in this repository, already reads DuckDB that
  way: through DuckDB's C library, "no JDBC, no reflection, no library beyond DuckDB's own"
  (`warehouse/.../server/duck/`, 2,223 lines: open, prepare, bind, run, fetch a chunk as Arrow buffers, interrupt).
  The plan after P0 (`docs/ARROW_DATA_PATH_PLAN_2026_12_06.md`, P2, a draft) would write a second binding, to ADBC.

## The rulings it rests on
- **R9 stands** (`docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md`; the user, 2026-10-26: "I don't want to compromise on
  that"): no jar of this design reaches the compiler, the WebAssembly planner or the native image, and no Arrow library
  joins the product (the homework: ten jars, three of them Jackson, a JVM flag, JDK internals the JDK says it will
  remove, and not needed). `//core:core` still compiles against no jar. That program's section 2 foresaw the read: "If
  a measured gap ever shows on a route that could hand over Arrow buffers as they are (DuckDB through the
  foreign-function API in core, a cloud driver's Arrow results), an Arrow-backed batch implements the same accessor
  and no writer changes."
- **The user, 2026-12-11:** "We can let very select and slimmed down dependencies into the serving part - that should be
  a super walled off space that can never leak"; "I don't think it is a MUST to do our own private jetty jar but I
  would love to have as slim dependencies as possible"; of reflection, "That is a deal breaker"; of kept in-memory
  databases, "we shouldn't optimize probably for multiple connections to same in process database".
- **The user, 2026-12-09:** "One streaming mode"; and "A bounded queue that answers 'busy, retry later', per-database
  limits and a separate pool for control routes are wanted, together, in the follow-up (#171)".
- **G1, invariant 4, the one-edition goal:** a database is held one way, and no answer has a second route; the JDK
  server and DuckDB's JDBC read each go in the step that replaces them.
- **It would change** the plan's decision 2 (accepted 2026-12-09: "the JDK server now; Jetty only if spike S4 measures a
  gap"): Jetty comes for what it protects. It replaces the plan's P1 to P6. Against the 2026-10-26 ruling (the plan's
  decision 1) one writer changes, `ArrowWriter`, to frame an Arrow-backed batch's buffers as they are; and "never the
  default" is lifted for DuckDB, which has one route here.
- **It needs the user's word,** each asked with a recommendation before its step: the "busy" status and the
  end-of-answer status on lite's API (step 4, issue #171's asks); and for step 5, that the C binding lives in a module
  outside core as the warehouse's does (it calls C through `java.lang.invoke` handles, a package `REFLECTION_BANNED`
  bans whole; it looks nothing up by name and opens no private member), and how the server ships DuckDB's native
  library, which the warehouse takes from a flag and never unpacks from a jar: the server's one jar would no longer run
  alone.

## The approach
1. **The serving wall: the drivers' wall, with one more list.** Today `CoreClosureTest.DRIVER_JARS` names every driver
   jar, and code that must compile against one sits in a side module behind an interface core owns, found by
   `ServiceLoader` (`duckdb_cells`, `mongodb_connector`). The server's libraries get the same: a list `SERVER_JARS` in
   that test, exact; one side module a library; and the planner's five closures proven to hold none, as
   `ArrowClosureTest` proves for Arrow. A jar joins only on the user's word, with its homework in a record: what of
   ours it replaces, every jar it needs as run, their size.
2. **Jetty 12's core is the HTTP server.** Four jars as published (`jetty-server`, `jetty-http`, `jetty-io`,
   `jetty-util`) and `slf4j-api`: no servlet, HTTP/2, JMX or WebSocket module, nothing merged or trimmed. A side module
   holds the transport; the routes stay in core. Settings replace code: the idle timeout for `WriteStall` (measured)
   and, to be shown by P0's own tests, the output buffer for the held 64 KiB and Jetty's bounded pool of platform
   threads for P0's. `com.sun.net.httpserver` leaves core in the same PR.
3. **A pool per database.** A server or file database lends connections from a bounded pool and closes idle ones. A
   kept in-memory database is a pool of one (today's lock, by the user's assumption), closed when idle and built again
   from its load. PR #217's draft designs this step; it is reviewed against this page before it is signed.
4. **Every format through its writer, as the run produces it.** JSON, CSV and legend-engine's formats stream as Arrow
   does, from the same batches; the Arrow scorecard gains a JSON row. The pool is the limit: a request that gets no
   connection within a short wait is answered "busy", and control routes sit outside the limit. Every answer ends by
   saying whether it is whole.
5. **DuckDB through its C library, one way.** The warehouse's binding moves to a module of its own, as `//arrow_ipc`
   moved out on 2026-10-29, and DuckDB's connector gives its own sessions on it, the seam MongoDB's connector uses
   (`DatabaseConnector.ownSessions`). Every DuckDB statement and answer of core then goes through it: no JDBC for
   DuckDB, no second route, no reflection, no new reader. `Statements` gains a way to hand on a whole batch; a batch is
   backed by the chunk's Arrow buffers, `ArrowWriter` frames them as they are, and the other writers read them through
   today's accessor. Where DuckDB's width differs from the answer's (a 32-bit column for Pure's Integer) the column is
   widened in bulk: how a value is written, never what it is (tenet 2 of the six). An ADBC driver hands over the same
   kind of buffers, so a later database reuses the batch, not a new design.

## What it will not do
No Arrow library, no ADBC binding, no reflection, no type-by-type fallback to JDBC. No second connection to a kept
in-memory database. No HTTP/2, no servlet API, no repackaged Jetty. No change to the plan, its SQL, or any answer's
schema or values. The warehouse's and the SDLC server's HTTP servers stay as they are. No cloud database's Arrow yet:
each later, by its own measurement.

## The proof
- **The wall and Jetty:** `SERVER_JARS` exact, the planner's closures hold no server jar; the server's tests pass,
  changed only where one names a deleted class; PR #165's live probes repeated (the first byte, a stalled reader cut,
  `/health` during a slow download); a guard that no class of core names `com.sun.net.httpserver`.
- **Pools and limits:** a remote database's connections reused across requests; "busy" within the wait when the pool
  is lent out, with `/health` unaffected; an idle in-memory database closed and built again with the same answers.
- **Formats:** each format's streamed answer is its whole answer byte for byte; the capped-heap test passes for JSON.
- **DuckDB:** PCT, the corpus and core's tests on DuckDB pass unchanged through the new sessions, which is every type
  lite answers; `arrow.same_answer` at 1; `arrow.alloc_bytes_per_row` falls and its pin moves down; no class of core's
  server path opens DuckDB by JDBC (a guard).

## Tier and landing
Tier 2; each step its own PR or PRs, in the order above, with `run-heavy` once on each final commit. The plan of work,
each step's brief and the decisions it asks: `docs/records/serving-path-2026-12-11/PLAN.md`. This page and its record
land first, on the user's word, with the old plan's status note (its P1 to P6 and decision 2 replaced by this page),
which also replaces issue #171's order of work; the page also stands as the signed-off design PR #165's audit record
asked for (2026-12-11). Step 5 is the largest: it brings its own homework (the batch seam, every type's decoding, the
library's shipping) to the user before it starts.
