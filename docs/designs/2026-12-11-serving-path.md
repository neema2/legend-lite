# The serving path: Jetty behind a wall, every run bounded, every format streamed, DuckDB by its C library (2026-12-11)

**Signed off:** the user, 2026-12-12: "2 okay", their answer to the second of eight questions put to them that day,
"Sign off the design in PR #255?". With it they ruled four of the plan's decisions as recommended (D2, D3, D22 and
D23: the plan's section 9 has each with their words). Every other decision is theirs still, asked at its step or
before it; the plan's section 9 says where each stands.

Revised 2026-12-12 after a clean-sheet review the user asked for; what it changed, and why, is section 7 of the plan
(`docs/records/serving-path-2026-12-11/PLAN.md`).

## The problem
Between a database and a client lite's server computes nothing: it carries the answer. Each part of that is built by
hand, missing or unbounded. Every number below was run; the runs and their programs are in
`docs/records/serving-path-2026-12-11/`.

- **The server** is the JDK's `com.sun.net.httpserver`, each protection our own code: P0 (PR #165) added a fixed thread
  pool, a held 64 KiB and a write deadline (`WriteStall.java`, 230 lines). Every route speaks the JDK's `HttpExchange`
  itself, and a request's body is read whole with no limit. Jetty's core, four jars, cut a reader that stopped reading
  at 5.0 s for a 5 s idle timeout, one setting, with `/health` at 3 ms meanwhile.
- **A run has no bound.** Exec sets no timeout and never cancels a statement: a query runs to its end whoever waits,
  holding its in-memory database, which serves one request at a time. Jetty does not tell a handler that its client
  left while the query runs; a watch of the connection did, and DuckDB stopped 2 ms after the cancel.
- **Memory is bounded in the JVM's heap alone.** DuckDB's JDBC driver builds the whole answer in native memory before
  the first row: 10,000,000 rows by 5 columns peaked at 718 MB resident under a 256 MB heap, and at 294 MB with the
  driver's streamed results, one connection property (the server's and exec's tests pass with it on). Exec sets no
  fetch size, so the PostgreSQL and MariaDB drivers hold a whole answer in the heap.
- **Kept databases only grow.** A kept in-memory database is never released (`HandleStore`: "No eviction"), every edit
  of a store or a Data row makes another, and each kept DuckDB is an engine with its own threads and an 80% memory
  limit (PR #217 measured 3,037 threads for 200). A file or server database gets a new connection for every request.
- **Formats.** Only Arrow streams. Every JSON answer is built whole, as many at once as the pool has threads.
- **The read.** Core reads DuckDB through JDBC, a getter per cell: 3.7 s for those 10,000,000 rows. DuckDB's own Arrow
  export took 0.28 to 0.35 s, and the warehouse server, in this repository, already reads DuckDB that way: through its
  C library, "no JDBC, no reflection, no library beyond DuckDB's own" (`warehouse/.../server/duck/`, 2,223 lines; its
  own words, true of its calls into C: one class, the warehouse's `authenticated_user()`, also finds three of its own
  methods by name, for callbacks).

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
- **The user, 2026-12-12:** "Can also have java http server stay as test server if helpful, if not we go full on
  jetty". It does not help (step 0 gives a route's tests a way in with no socket), so Jetty is the one transport.
- **G1, invariant 4, the one-edition goal:** one transport, one way to hold a database, one route for an answer; the
  JDK server and DuckDB's JDBC read each go in the step that replaces them.
- **It would change** the old plan's decision 2 (accepted 2026-12-09: "the JDK server now; Jetty only if spike S4
  measures a gap"): Jetty comes for what it protects. It replaces the old plan's P1 to P6
  (`docs/ARROW_DATA_PATH_PLAN_2026_12_06.md`) and issue #171's order of work. Against the 2026-10-26 ruling one writer
  changes, `ArrowWriter`, to frame an Arrow-backed batch's buffers as they are; and "never the default" is lifted for
  DuckDB, which has one route here. `HandleStore`'s "No eviction" ends for kept in-memory databases (step 6). And four
  things said before:
  - the words of 2026-12-09 above: control routes are kept answering by a limit on data routes in one pool, not a
    second pool (step 2), and "busy" and the per-database limit come at step 6, not together with it;
  - "One thread of control ... no queue, no second thread" (Q4, `docs/PLAN_AND_RESULT_MODEL_2026_10_18.md`, ratified),
    and the run wall's rule that every statement is a run's, on its own thread (`RunScope`): step 3's cancel comes
    from a second thread, which carries no row and sends no statement;
  - PR #165's record (comment `7631557549`): requests to one in-memory database "take turns, as on main". Step 6
    bounds the turn: past a short wait a request is answered "busy" (not P0's 30 s refusal, which was dropped);
  - a kept database made again starts afresh what a declared setup that is not repeatable left behind: two answers
    PR #217 found can move (step 6).
- **It needs the user's word,** each asked with a recommendation at its step's checkpoint (the plan's section 9): the
  limits' numbers and a request log (step 2); the run's deadline, what a cancelled run answers, the cancel's second
  thread, and the run entry taking its control, beside the ruling that a run takes data from its caller (step 3); a
  transaction around a PostgreSQL read, which its driver's cursor needs (step 4); closing an idle kept database, the
  two answers that can move, the wait and the "busy" status, and PR #217's asks (step 6); the end-of-answer status on
  lite's API (step 7); and for step 8, the go or no-go, how the server ships DuckDB's native library, a timestamp's
  unit with the reading of a bulk widening under tenet 2, and where the C binding lives. The binding calls C through
  `java.lang.foreign`, whose handles are `java.lang.invoke`'s, a package `REFLECTION_BANNED` bans whole; and one
  class of it, the warehouse's callbacks, finds three of its own private methods by name
  (`MethodHandles.lookup().findStatic`). Core hands DuckDB no callback today, so that class stays in the warehouse
  and what core uses looks no Java member up by name; whether the lookup is reflection in the user's sense is theirs
  to say.

## The approach
Six measures, in the plan's section 1: speed, memory (the process's, not the heap's alone), isolation, control, ending,
sight. Nine steps, the small and certain first, the largest last behind a go or no-go.

0. **The server's routes on a contract of core's own.** No jar and no change of behaviour: every route reads a request
   and writes a response through types core owns, the held 64 KiB and the HTTP/1.0 whole answer are core's, and a
   route's test needs no socket. The JDK server becomes one adapter, for this step alone.
1. **The serving wall: the drivers' wall, with one more list.** `SERVER_JARS` beside `CoreClosureTest.DRIVER_JARS`,
   exact; one side module a library; the planner's five closures proven to hold none. A jar joins only on the user's
   word, with its homework recorded: what of ours it replaces, every jar it needs as run, their size.
2. **Jetty 12's core is the one transport.** Four jars as published (`jetty-server`, `jetty-http`, `jetty-io`,
   `jetty-util`) and `slf4j-api`: no servlet, HTTP/2, JMX or WebSocket module, nothing merged or trimmed. The module
   adapts step 0's contract and holds the server's `main`; core names no transport. Limits are settings, one table:
   threads, the idle timeout for `WriteStall`, a request's size, the wait at stop, control routes outside the data
   routes' limit.
   `com.sun.net.httpserver` and `WriteStall` leave in the same PR (steps 1 and 2 are one PR), kept nowhere.
3. **Every run has a deadline and can be cancelled.** `Statements` gains a cancel, called from another thread; a run
   ends at its deadline, at the server's stop, or when its client is gone (before the first byte the transport
   watches the connection; after it, a write fails), and the database stops working for it.
4. **Every answer is read as a cursor.** DuckDB's streamed results, a fetch size where a driver needs one; the
   scorecard gains a row for the process's memory, so the bound is proven where the answer lives.
5. **Every format through its writer, as the run produces it.** JSON, legend-engine's TDS JSON and CSV stream as Arrow
   does, from the same batches, byte for byte the whole answer.
6. **Kept databases bounded, and "busy".** One keeper in exec, no library: a kept in-memory database is lent to one
   request at a time (today's lock, by the user's assumption), closed when idle and built again from its load, their
   number capped, each engine given a budget of threads and memory. A request that cannot get its database within a
   short wait is answered "busy". A server database's connections are reused last, once a measured connect cost says
   so. PR #217's draft designs part of this step; it is reviewed against this page before either is built.
7. **Every answer ends by saying whether it is whole,** in the body, on lite's door; a failed answer is still cut, so
   a client that reads no status cannot take it for whole. legend-engine's door keeps the cut alone, as upstream.
8. **The read: a batch seam, then DuckDB through its C library, one way.** `Statements` hands on whole batches, and
   JDBC fills them a column at a time, for every database. Then the warehouse's binding moves to a module of its own
   (as `//arrow_ipc` moved out on 2026-10-29) and DuckDB's connector gives its own sessions on it, the seam MongoDB's
   uses (`DatabaseConnector.ownSessions`): no JDBC for DuckDB, no second route, no new reader, and no reflection (the
   warehouse's callbacks, its one lookup by name, do not move). A batch is backed by the chunk's Arrow buffers,
   `ArrowWriter` frames them as they are, and a column narrower than the answer's type is widened in bulk, which this
   page reads as how a value is written, never what it is (tenet 2 of the six). A timestamp is the open case: a
   `TIMESTAMP` column comes in microseconds (a `TIMESTAMP_NS` column in nanoseconds) and the answer is
   `timestamp[ns, UTC]`, so the writer converts in bulk, as it does a cell at a time today, or the answer's unit
   follows the column; that is the old plan's decision 5, never ruled. The old plan read every such conversion, a
   widening included, against tenet 2: the user rules the unit and that reading together, before 8d. The tests hold
   the platform's DuckDB as a JDBC connection at several hundred call sites, so this step starts with its own
   homework and a spike branch, and the user rules go or no-go on what they show.

## What it will not do
No Arrow library, no ADBC binding, no pool library, no reflection, no type-by-type fallback to JDBC. No second
connection to a kept in-memory database, and no spooling of an answer. No HTTP/2, no servlet API, no repackaged Jetty,
no JDK server kept for tests. No TLS, authentication or compression yet (Jetty's jars hold TLS; each is its own
decision). No change to the plan, its SQL, or any answer's schema or values, but where the user rules one: step 6's
two setup answers and step 8's timestamp unit are asked, never assumed. The warehouse's and the SDLC server's HTTP
servers stay as they are. No cloud database's Arrow yet: the product opens no connection that carries a
credential today, so each comes later, by its own measurement.

## The proof
- **Step 0:** every server test passes unchanged; a route answers the same bytes with and without a socket.
- **The wall and Jetty:** `SERVER_JARS` exact, the planner's closures hold no server jar; the server's tests pass,
  changed only where one names a deleted class; PR #165's live probes repeated (the first byte, a stalled reader cut,
  `/health` during a slow download and with every data thread taken); a query that computes longer than the idle
  timeout, before its first batch or between two, still answers whole; a guard that no judged class names
  `com.sun.net.httpserver`.
- **Control and cursors:** a run past its deadline, and one whose client left, ends with its database free within a
  second; the process's memory row on the scorecard; a capped heap holds a large PostgreSQL answer.
- **Formats and endings:** each format's streamed answer is its whole answer byte for byte; the capped-heap test passes
  for JSON; a run that fails after its first batch ends with its status and the cut.
- **Kept databases:** an idle one closed and built again with the same answers (the two setup cases aside, as
  ruled); their number and the process's threads stay under the cap as models change; "busy" within the wait, with
  `/health` unaffected.
- **DuckDB:** PCT, the corpus and core's tests on DuckDB pass unchanged through the new sessions, which is every type
  lite answers; `arrow.same_answer` at 1; `arrow.alloc_bytes_per_row` falls and its pin moves down; no class of the
  product opens DuckDB by JDBC (a guard).

## Tier and landing
Tier 2; each step its own PR or PRs, each named by this page, in the order above (steps 1 and 2 one PR) with two
exceptions: step 5 needs step 0 alone and may land before steps 3 and 4, and step 8's homework changes no product code
and may start at any time. The plan of work, each step's brief and the decisions it asks:
`docs/records/serving-path-2026-12-11/PLAN.md`. This page and its record land first, on the user's word, with the old
plan's status note (its P1 to P6 and decision 2 replaced by this page). PR #165's audit record (2026-12-11) asked for
a signed-off page of P0's own (`docs/designs/2026-12-07-arrow-data-path-p0.md`); this page stands in its place (the
user, 2026-12-12: "7 okay"): P0 as built stays recorded in the old plan. A step that must depart from this page stops
and asks the user.
