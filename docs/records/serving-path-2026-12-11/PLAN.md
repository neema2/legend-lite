# The serving path: the plan of work, start here (2026-12-12)

**For a session from any account.** Everything needed to do this work is here or linked from here: the goal, the
user's words, how an answer travels today (with file and line), the research and its numbers, the clean-sheet review
and what it changed, each step's brief with its spikes, what the user must rule, how to land, and the traps already
found. The design is `docs/designs/2026-12-11-serving-path.md` (one page; read it second). The measurements and the
programs that made them are `HOMEWORK.md` and `probes/` beside this file.

**Status, 2026-12-12.** The design is **signed off** (the user, 2026-12-12: section 3's checkpoint entry). Step A,
PR #252, is merged (`c4513ae8df`); step B, this folder's own PR, #255, is merged (`c102f31eda`). **The baseline is
measured** (the user asked for it before any step started: section 3; `HOMEWORK.md` 13), and **its targets are
the user's** (2026-12-12: "Agree with table", section 3's entry "the baseline's table"; section 6's last table; D24,
and D19 with it).
The baseline's PR, #261, is merged (`100ee17cca`), and so is #267, which takes the gate off the concurrency row
(`5bfcc71919`; D19); **step 0 is merged** (#266, `98570429ad`), its one question ruled (D25: the user, 2026-12-12,
"1 - option a", section 3's entry "the one-seam question (D25), ruled"). **The server choice was
revalidated at the user's asking before steps 1 and 2** (section 3's entry "the server choice, before steps 1 and
2"; `HOMEWORK.md` 14; #269, merged as
`4a6f8c6039`): Jetty stands by that record and by the user's word ("Jetty yes"). **Steps 1 and 2 are built, in a draft
PR, #270,** stacked on step 0. Of what they waited on, the one-seam question (D25), the wire changes
(`STEP2_WIRE_CHANGES.md`) and the logging provider's route (D5: "For logs your pick", the service file) are ruled.
The limits (D4) are measured (`HOMEWORK.md` 15) and built as the user's question of 2026-12-12 put it, each a flag
whose default is read from the machine; they wait for the user's yes to that reading, and the defect the measurement
found (D27) for their answer. Nothing else of this plan is built. Step B's branch
was cut from main at `9db5e751` (PR #165, the Arrow data path's P0, merged 2026-12-11 as `93005e7c81`), and
section 5's files and lines are that commit's; main has moved since (its rules of 2026-12-12 among it).
Progress goes in section 11, one line a PR.

**This is the second draft.** The first (2026-12-12, on the branch `claude/sweet-mendel-0cnjcc`, the first commit of
step B's PR) had five steps. The user asked for a clean-sheet look at it (section 3); section 7 is that review, and the
steps below are its outcome. The steps' numbers changed after 2; section 7 maps old to new.

## 1. The goal

Between a database and a client, lite's server computes nothing: it carries the answer. So the serving path should cost
what the database and the network cost, and stay healthy whatever clients, queries and models do. The user, 2026-12-12:
"Want the end product to be an expert system", read here as: built as a specialist in serving systems would build it,
every limit named and proven, nothing left unbounded. Six measures:

- **Speed:** lite adds little over the database's own best export. DuckDB, 10,000,000 rows by 5 columns: today the JDBC
  read alone is 3.7 s; DuckDB's own Arrow export is 0.28 to 0.35 s (`HOMEWORK.md`, section 1).
- **Memory:** bounded by one batch per request, in every format, in the whole process: the JVM's heap and the memory a
  database's engine or driver holds for the answer. Today the same DuckDB answer peaks at 718 MB resident under a 256
  MB heap (`HOMEWORK.md`, section 6).
- **Isolation:** a slow or stalled client costs only itself; an overloaded server says "busy" at once; health and
  control routes always answer; one model's database cannot take the machine's threads or memory.
- **Control:** every run has a deadline, and can be stopped: at its deadline, at the server's stop, or when its client
  is gone. Stopped means the database stops working for it. Today nothing stops a run.
- **Ending:** every answer ends saying whether it is whole, and if not, why.
- **Sight:** every request leaves a line (the route, the status, the bytes, the time, how it ended), and every refusal
  and cancel is counted. What cannot be seen cannot be run.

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
6. For step 8: `warehouse/src/main/java/com/legend/warehouse/server/duck/` and
   `docs/WAREHOUSE_FFM_HOMEWORK_2026_09_26.md`.
7. The rulings this rests on: `docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md`, R8 and R9 (section 1) and section 2; for
   step 3, the ruling that a run takes data from its caller (`docs/PLAN_AS_DATA_2026_11_07.md`, `ProductRun`'s class
   comment, the guard `SystemArchitectureTest.aRunTakesDataSealedSourcesAndNamedReceiversAlone`); for steps 3 and 4,
   `docs/TENET_CHARTER.md` A3 (what exec does beyond sending a plan's text).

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
- **2026-12-12:** "Can you write up a full holistic plan here of what we want to get done and how?" (the first draft
  of this file).
- **2026-12-12, handing the work to the session that wrote this draft:** "Bring me each step's open decisions (the
  plan's section 8) together, each with your recommendation, at that step's checkpoint. Don't post on issues or on
  other people's PRs, and don't push to main, without my word. Keep the plan's progress table up to date as PRs land.";
  "Also check issue (might be 171) that has some of its own ideas, don't over index on that but just another input if
  helpful"; "Can also have java http server stay as test server if helpful, if not we go full on jetty"; "Take a clean
  sheet look at the design and plan, tell me if it's the right plan and if you like it or what you would change";
  "Then come up with final design and plan we can look at together and execute on"; "Feel free to do spikes or write
  spikes into the plan as needed"; "Want the end product to be an expert system". (The decisions are section 9 now.)
- **2026-12-12, questions on the second draft**, each answered from a run where one could be made (`HOMEWORK.md` 4,
  11 and 12): "What are jetty 4 jars?  What does each do/have?"; "Do we want to repackage our own single slim jetty
  with only what we need?  Or bad idea" (answered: a bad idea, and the design keeps the four jars as published); "Am
  I reading correctly that we still need to roll our own slow client code?  What do expert systems do?  Http servers
  don't have this built in?" (answered: Jetty cuts a reader that stops and limits the data routes by settings; the
  run's deadline bounds a reader that is slow but never stops; the one piece of our own is step 3's watch of the
  connection); "Does http2 help?  Does everything support that" (answered: with a client that leaves, yes, and not
  every client speaks it; kept under "later").
- **2026-12-12, the checkpoint: the sign-off.** Asked "What are the questions so we can implement", the user was put
  eight, numbered, each with a recommendation: (1) merge PR #252; (2) "Sign off the design in PR #255?"; (3) allow a
  third audit round on PR #255; (4) step 0 as its own PR (D2); (5) one row for this plan in
  `docs/decisions/standing-documents.md` (D3); (6) the scorecard's concurrency row (D19); (7) this design in place of
  a separate P0 design page (D22); (8) one thread pool with a limit on data routes, and "busy" at step 6 (D23). Their
  answer, whole: "1 okay", "2 okay", "3 okay", "4 yes", "5 okay", "6 what is the concurrency row do", "7 okay",
  "8 okay". So D19 was still open then (it was explained to them, with the choice, the same day; ruled later that
  day, this section's last entry).
- **2026-12-12, the baseline, before any step.** After the checkpoint: "What does the number in the concurrency row
  mean" (answered from the card's code: four requests at once, their time over four singles', times 100); then
  "Should we actually measure that as part of this work at understand the number and what we want it to be in our new
  version?  Same with speed and the others too?  Before we start". So every measure of this path was taken beside its
  floor before step 0 (`HOMEWORK.md` 13), and what each should be in the new version is put to them as section 6's
  last table (D24, with D19).
- **2026-12-12, the baseline's table.** The baseline was reported to them with a table, "Proposed targets" (section
  6's last table here, row for row; its row for the scorecard's concurrency ratio read "none; stop gating it", step
  "now"), and one question: "Do you approve taking the gate off the concurrency row, adopting the targets in the
  table, and merging PR #261 once its audit passes and its CI is green?" Their answer, whole: "Agree with table".
  How it is read here, the reading the agent's and the words theirs: the table's targets are adopted, every row's
  (D24); the concurrency row is one of its rows, so its gate comes off and it is reported (D19, the way (b)); and
  PR #261, which records the table, lands on that word (AGENTS.md, "Landing a change": the user's go-ahead on a
  change, as described to them, is the word for the plan text that records it).
- **2026-12-12, the server choice, before steps 1 and 2.** With step 0 in its PR and the Jetty work begun: "Hi!  Can
  we revalidate our server choice?  Should we compare some of most minimal but battle tested product java servers?  I
  wonder if there are better choices?", and, told that Helidon looked the weakest on paper and was being run: "Why
  not helidon". Jetty was the only server this work had run; steps 1 and 2 were stopped, and four servers were put
  through the same checks (`HOMEWORK.md` 14). The record's answer is that Jetty stands. Told so, with the table:
  **"Jetty yes"**. Steps 1 and 2 go on. In the same message, on D25 (step 0's audit: whether the transport's call into
  the server counts on the one-seam scoreboard), a question and not yet a ruling: "Why doesn't that transport class
  thing count when we're using built in". Answered: before step 0 the JDK's own server made that call, and the
  scoreboard reads our classes alone, so it was never seen and never judged (its limits say a lambda's later calls
  "are not seen ... (its caller is the JDK's)"); since step 0 a class of ours makes it. **D25 stays open.**
- **2026-12-12, the one-seam question (D25), ruled.** With steps 1 and 2 built in their draft PR, the question had
  become two calls of one kind: the transport handing the server each request (step 0's), and the transport's
  module starting the server (step 2's, which the scoreboard sees and refused). Put to them as three options: "(a)
  Recommended: treat both as the door's entry. I write both so the guard sees them and list them in the guard by
  name as the two entries; every other call still counts. Totals stay 164 (ruled seams) and 318 (raw). Neither call
  decides anything by who is asking, and if counted they could never reach the goal's zero. (b) Count them: the pins
  rise by 4, to 168 and 322. (c) Move `main` back into the core, which then finds the transport with
  `ServiceLoader`. That adds a lookup the signed-off design said it would not have, and the per-request call still
  needs (a) or (b)." Asked the same day to say the decisions "clearly in detail in plain English with any
  downsides", the session put (a) again as: "Name the two calls as the server's front door and exempt them (my
  pick). The count stays at 164. Downside: this is the first exception in a guard built to have none, and exceptions
  are how such guards erode. The list would be fixed at exactly two entries, so a third fails the build. It needs a
  small change to the guard." Their answer: **"1 - option a"**. Step 0 carries its half: the server hands its
  transport a class, the guard reads the transport's call, and `OneSeamScoreboardTest.DOOR_ENTRIES` names it, a
  pinned, exact list that grows only on their word; steps 1 and 2 add the module's `main`, a row for each hook type
  its call reaches (three). The ruling is recorded where the rule lives with steps 1 and 2
  (`docs/decisions/one-seam-goal.md`, "Amended (2026-12-12)"; step 0's audit, round 2, asked for it).
- **2026-12-12, the same message, on steps 1 and 2's other three decisions.** They had been put with the one-seam
  question: 2, the limits' numbers as built (D4); 3, the logging provider's route (D5), the service file recommended;
  4, what a client sees change and the deleted `WriteStallTest` (`STEP2_WIRE_CHANGES.md`). Their answers: **"4 -
  okay"**: the wire changes stand. **"2 - what is the expert way to do this"**: a question, not a ruling. Answered:
  the expert's way is to measure where what the server finishes a second stops rising and to set the limit there,
  each limit a setting; the measurement is `HOMEWORK.md` 15, and D4's row carries what it recommends. **"3- which
  guard trips and why"**: a question, not a ruling. Answered: `ServiceLoaderSitesTest`, whose `PROVIDERS` pins every
  `META-INF/services` file of every product jar, so a new file fails until a row with a dated reason is added.
  **D4 and D5 stay open**; the measurement found a defect of today's server, which is D27.
- **2026-12-12, on the limits and the logging.** Put to them with the measurement (`HOMEWORK.md` 15): the limits as
  recommended (D4: the processors by default, the limit and the body's bound each a flag, every route but `/health`
  under a limit), the service file for the logging (D5), and the kept-open file database brought forward (D27).
  Their answer, whole: **"For 2 should it all be configurable based on server size and connection pool config"** and
  **"For logs your pick"**. The second rules D5 by leaving the choice to the session, whose pick is the one it
  recommended: the service file, with its row of `ServiceLoaderSitesTest.PROVIDERS`. The first is a question, not a
  ruling. Answered yes, and built so in #270: every limit is a flag of the server's (`--max-queries`,
  `--max-control`, `--max-body`, `--stop-wait`, beside `--write-stall`), every default is read from the machine (its
  processors as the JVM counts them, a container's share where one is set) or stated once, and the server says what
  is in force when it starts. "Connection pool config" has nothing to read until step 6 makes the pools: there a
  database's own bound is its pool's size and an engine's threads and memory are shares of the server's budget (step
  6's brief says so now, as the session's proposal). **D4 waits for their yes to that reading; D27 was not
  answered.**

The checkpoint's entry is the design's sign-off; none of the others is. Never write a ruling or words the user did not
give. The entries of
2026-12-11 and the first of 2026-12-12 were recorded by the session that wrote the first draft, from its own
conversation; they are not on GitHub, and the session that wrote this draft could not check them (the owner's reason
for the 30 s wait is on #165 in other words, comment `7631557549`).

## 4. Where things stand (2026-12-12)

- **PR #165** (contributor `rafaelbey`): merged 2026-12-11 as `93005e7c81` (head `35c4b83a8b`). The owner's side
  promised on it (the audit record, `7631557549`) a follow-up "straight after the merge" with two must-fixes: (1) the
  scorecard's speed row reported without a gate until the nightly has about two weeks of history; (2) a signed-off
  design page and two corrected sentences in the records. Step A does (1); step B does (2), with one difference the
  user accepted (D22, 2026-12-12): the record named a page of P0's own,
  `docs/designs/2026-12-07-arrow-data-path-p0.md` ("P0 as built, the rulings of 2026-12-09, and decision 9's wait
  dropped, with the owner's reason"), and this design stands in its place (say so on #165 only on their word).
- **Step A is PR #252** (branch `claude/serving-path-step-a-2f1ffk`), merged 2026-12-12 as `c4513ae8df` on the
  user's word: tested, CI green, both rounds of its audit passed with no must-fix and their findings fixed. The audit
  found that on GitHub's runner the row nearest its limit is concurrency (50 to 56 against 57), which was put to
  the user and ruled (section 9, D19).
- **Issue #171** (open): its order of work is replaced by this plan. **PR #217** (draft, docs only, head `d8f9c7c5`
  on 2026-12-12 at 13:47Z, not reviewed by the owner's side): `docs/designs/2026-12-11-connection-pools.md` with
  probes in `docs/records/connection-pools-2026-12-11/`; it asks nine rulings (step 6).
- **Step B is PR #255**, merged 2026-12-12 as `c102f31eda` on the user's sign-off. **The baseline** (the user's
  question of 2026-12-12, section 3) is this folder's next PR: `HOMEWORK.md` 13, the probe and its runs, section 6's
  last table, and the three findings of #255's third audit round that no audit carried across.
- **PR #259** (the contributor's, draft, opened 2026-12-12, head `1639871682` that day; not reviewed by the owner's
  side): "#171's step 1: every JSON answer streamed on both doors, as Arrow is since P0". It is this plan's step 5 in
  substance, built on #171's order of work and on today's server (two lines of `LegendHttpServer.java`), not on step
  0's contract. It names two changes of behaviour for the owner (a JSON answer that fails after its first 64 KiB is
  cut, as Arrow's is; a JSON answer from a kept database holds that database while its client reads) and asks which
  design its audit may name. The baseline has its "before": a JSON request's first byte at 98 to 99% of the request
  (section 6). Read its head again before step 0 or step 5 touches the same files; it is the contributor's PR, and
  what becomes of it is the user's call.
- Nothing else is in flight for this path.

## 5. How an answer travels today (main at `9db5e751`)

**The server.** `core/src/main/java/com/legend/server/LegendHttpServer.java` (954 lines) is the only class anywhere in
core, the test runner or compatibility that names `com.sun.net.httpserver` (the warehouse's and the SDLC server's own
servers name it too, and stay). It is in `:server_lib`, one of `//core:core`'s targets, which reach no jar: so a
library's transport cannot live there. `HttpServer.create` at :152; handlers on `Executors.newFixedThreadPool(max(8, 2
x cores))` of platform threads at :65 ("never virtual: a native driver's blocking call would pin a virtual thread's
carrier"), its queue unbounded; `/health` at :232; a request's body read whole with no limit (`readAllBytes`, :390 and
:605); the streamed body holds the first 64 KiB (`HELD`, :462) so an early failure is still a proper HTTP error and a
small answer goes whole, then sends chunked; HTTP/1.0 clients get the whole answer. Each handler (`LspHandler`,
`LiteHandler`, `ModuleHandler`, `DiagramHandler`, health) speaks `HttpExchange` itself. `WriteStall.java` (230 lines)
times each socket write and cuts a client that accepts no bytes for `--write-stall` seconds (default 20, must be > 0
and < 30); its run then lets its database go, about 22 s after the client stops. `stop()` waits 10 s for handlers. The
edge's routes mount through `MountProvider` (`LegendHttpServer.Mount`), found by `ServiceLoader`
(`ServiceLoaderSitesTest` pins every site and provider). `new LegendHttpServer(` is written at 15 places outside docs:
13 in tests and two in the product, `LegendHttpServer.serve` (:927; the class's `main`, `//core:server`'s
`main_class`, calls it, and so does the edge's `EdgeServer.main`, which no shipped binary names: two test-only plants
do, `//core:planted_edge_rooted_artifact` and `//core:planted_opt_in_carrier`, the fixtures of
`ShippedArtifactRootsTest.theRootCheckBites`) and `EdgeServer.loopback`
(`edge/EdgeServer.java:88`: the development server, started by three tests). There is no packaging beyond
`server_deploy.jar`.

**The routes that return data.** Lite's `POST /api/lite/v1/query/run`, body `{model, query, runtime, format, params?}`,
`format` required, `json` or `arrow` (`LiteV1Planning.java`): `json` answers `{shape, columns, rows}` built whole;
`arrow` answers `application/vnd.apache.arrow.stream`, streamed since P0. `query/plan` answers the plan without running
it. legend-engine's `/api/pure/v1/execution/execute` (`edge/PureV1Routes.java`): TDS JSON built whole, or with
`?serializationFormat=ARROW_IPC` a zstd frame (no content size) around an Arrow IPC stream, streamed, sent as
`Content-Type: application/json` with `x-legend-response-format: FormatNotSet` (upstream's headers, matched on purpose).
No route offers CSV, though `result.CsvWriter` exists. `LiteV1Api.Response`, `Buffered` and `Answer` are in `:lite_v1`,
on the plan side (the WebAssembly and native hosts use them too).

**The run and the read.** `com.legend.Execution.run(...)` drives `exec.PlanRunner`; `ProductRun` holds the run's
session open until the answer is written to the socket. JDBC is the read: `exec/JdbcStatements.java:452` loops
`rs.next()` with `JdbcDecode.Reader.row`, a new `ArrayList` a row and `getObject`/`getString` and a decode a cell.
`result/Batcher` fills `result/Batch` (columns of `long[]`, `double[]`, `boolean[]` or boxed `Object[]`, each with a
null mask; 1,024 rows) a row at a time; writers read it back a cell at a time through `Batch.get(row, column)`.
`result/ResultSink` (`columns`, `batch`, `end`, one thread, in order) is the one streaming protocol (R8). The writers:
`ArrowWriter`, framed by `//arrow_ipc` (lite's own FlatBuffers framer on `java.base`, shared with the warehouse);
`JsonRowsWriter`; `CsvWriter`; legend-engine's in `com.legend.edge` (`EngineAnswers.Planned`, `PureV1Writer`,
`PureRelationTextWriter`). Per-cell Java work happens three times: the read, the batch fill, the writer. **Exec sets no
fetch size and no timeout and never calls `Statement.cancel()`** (none in `core/src/main/java`).

**Connections** (`exec/Sessions.java`, `exec/PlanSessions.java`, `cache/HandleStore.java`). `Sessions.Opening` (:563) is
`Url` (a new `DriverManager` connection for every use: every file or server database, so no reuse at all), `Named` (an
in-memory database the connector keeps by name: H2) or `Held` (an in-memory database living as long as its one
connection: DuckDB, SQLite). Kept databases (the platform's, `Held`, auto-named `Named`, projects' in
`PlanSessions.PROJECTS`) sit in a `HandleStore` keyed by content hash with "No eviction" (`HandleStore:26`) and are
lent one request at a time through `Sessions.locked` (:317), a plain lock (the 30 s wait was dropped). A project's key
is its database's declaration, the model's stores and Data rows and its ONCE loads, so every edit of one makes a new
database and the old one stays. The system catalog (`exec/SystemDatabase`) is one per process per engine, behind its
own turn lock. A connector may bring its own sessions instead of JDBC (`DatabaseConnector.ownSessions()`, `open(def)`;
MongoDB's does, in `core/src/main/mongodb/`), giving its own `exec/Statements` (`query`, `rows`, `update`, `columns`,
`describe`, `inTransaction`, ...; rows handed on one at a time). **The product opens no connection that carries a
credential** (`Sessions.openingFor` refuses one by name) and the Snowflake, Databricks, BigQuery and ClickHouse
connectors answer `notOpened`: no cloud database is on this path today.

**The walls.** `tools/deps/CoreClosureTest`: `//core:core` reaches no jar; `DRIVER_JARS` lists every driver jar exactly;
code that must compile against a driver sits in a side module found by `ServiceLoader` (`:duckdb_cells`,
`:postgres_cells`, `:mongodb_connector`). `tools/deps/ArrowClosureTest`: no `arrow` repository in the five planner
closures (`plan_side_closure`, `wasm_closure`, `wasm_engine_closure`, `native_closure`, `native_image_closure`).
`ArchitectureTest.REFLECTION_BANNED` (:2110) bans `java.lang.reflect..` and `java.lang.invoke..` and reflective `Class`
methods in every judged jar outside `com.legend.edge..` and `com.legend.compat..` ("no pardons"); the judged jars are
the list `legend.product.jars` (pinned complete by `theImportIsEveryProductLibrary`). Product jars are pinned leaf jars
in `tools/deps/jars_table.bzl` (coordinate, sha256, users), named in `MODULE.bazel`'s `use_repo(product_jars, ...)`.
The server is a plain JVM binary, `//core:server`, not a native image. JDK: bytecode 21, run on JDK 25.

**Who uses this path.** The Query app (browser, `query/run`, Arrow by default), Studio against a server, remote
DataCube and every legend-engine client (the edge's execute). Not on it: DataCube and Studio in the tab (the
WebAssembly planner, then DuckDB-WASM), the Python library (the native library plans, duckdb-python runs, pyarrow
tables), the warehouse's own SQL API, and, today, every cloud database.

**The warehouse already reads DuckDB the fast way.** `warehouse/.../server/duck/` (2,223 lines; `Duck.java` 410,
`ArrowStreams.java` 200, `Conn`, `Database`, `Result`, `DuckValues`, `TypeTree`, `DuckLibrary`, ...) calls DuckDB's C
API (`duckdb.h` v1.5.5) through `java.lang.foreign`: "no JDBC, no reflection, no library beyond DuckDB's own"
(`Duck.java`'s words; one class of the folder does more than call C: `AuthenticatedUser` finds three of its own
private methods by name, to give DuckDB the callbacks behind the warehouse's `authenticated_user()`, and `Database`
and `Conn` call it: `HOMEWORK.md` 10, D17). It opens,
prepares, binds (varchar, int64, double, boolean, null), runs (`duckdb_execute_prepared`, which builds the whole
result), fetches each 2,048-row chunk as Arrow buffers in one call (`duckdb_data_chunk_to_arrow`), interrupts, and
frames with `//arrow_ipc` (its type decisions: UHUGEINT as decimal text, ENUM as text, TIMESTAMP WITH TIME ZONE tagged
UTC). The native library is given by `--duckdb-library` (`DuckLibrary`), never unpacked from a jar;
`//warehouse:duckdb_library` takes `libduckdb_java.so_<platform>` out of DuckDB's JDBC jar (Linux x86-64 and arm64,
macOS universal, Windows x86-64). It pins DuckDB JDBC 1.5.5.1; core pins 1.5.6.0. A call costs about 8 ns on the JVM,
2.3 us in a native image. `WarehouseClosureTest`: the warehouse reaches nothing of core.

## 6. The research and its numbers

**The homework** (`HOMEWORK.md`, every run; programs in `probes/`):

| Finding | Number |
|---|---|
| JDBC read, a getter per cell, 10M x 5 from DuckDB | 3.7 s |
| DuckDB's Arrow export into Arrow's Java library, written as IPC | 0.34 to 0.37 s, 10 jars |
| DuckDB's Arrow stream read with the JDK alone (`Hand.java`, 117 lines of code as run then; reshaped since for the baseline, `HOMEWORK.md` 3) | 0.28 s, no jar |
| Arrow Java 20.0.0's minimum for that | 10 jars, 4.5 MB, 3 of them Jackson (its schema class builds an `ObjectMapper`), needs `--add-opens=java.base/java.nio=ALL-UNNAMED`, JNI for 4 platforms (none for macOS x86-64), JDK 25 warns its `sun.misc.Unsafe` call "will be removed" |
| Jetty 12.1.16's core | 4 jars + `slf4j-api` (5 jars, 2.3 MB), nothing else; no single-jar artifact exists |
| Jetty, a reader that stops reading, idle timeout 5 s | server's write failed at 5,009 ms; `/health` 3 ms at worst meanwhile |
| Jetty, a 524 MB download | 408 ms, first byte 97 ms (cold JVM) |
| In Jetty's 4 jars | TLS, `QoSHandler` (a limit on running requests for chosen paths, a bounded wait, a refusal status), connection limits, graceful stop, request log, `SizeLimitHandler`, `setIdleTimeout`, `setMinResponseDataRate`, `setOutputBufferSize`, `VirtualThreadPool` |
| Tomcat's `tomcat-embed-core` 11.0.30 (not run) | one jar, 3.6 MB, servlet API inside |

**The review's spikes, 2026-12-12** (`HOMEWORK.md`, sections 6 to 12):

| Finding | Number |
|---|---|
| The same 10M x 5 through JDBC under a 256 MB heap: the process's peak resident memory | 718 MB (the answer built whole in DuckDB's memory before the first row, at 130 ms) |
| The same with the driver's streamed results (`jdbc_stream_results=true`) | 294 MB; first row at 12 ms; the read's time unchanged |
| The same, sorted | 1,204 MB by default, 800 MB streamed: a sort is the engine's memory either way |
| Lite's own tests with streamed results on | the scorecard's two PR targets, `core_tests_server` and `core_tests_exec` pass; the timing card passes |
| A client that closes while its query runs, on Jetty | Jetty's failure listener never fires; the query runs on (still running 20 s later) |
| The same with a watch of the connection's channel calling `Statement.cancel()` | the watch fired the millisecond the client closed; DuckDB stopped 2 ms later |
| Jetty's idle timeout (3 s) against a handler that computes 8 s | fires at 3 s as a failure to a listener; the answer still went whole at 8 s |
| The tests' hold on DuckDB through JDBC | 332 call sites of `TestBackends.platform`/`platformFile` (the platform's engine, DuckDB), 112 of `TestSessions.over(Connection)` |
| DuckDB's C API in the driver's own native library | 541 symbols, the streaming calls among them; the warehouse's binding binds the non-streaming ones |
| Jetty's `QoSHandler` on the data paths alone, limit 2: 20 requests of 1 s in a pool of 8 threads | never more than 2 ran; 18 waited, holding no thread; `/health` 80 ms at worst; none refused |
| Jetty's minimum response rate, 256 KiB/s, both forms | the setting (deprecated for removal in 12.1) cut nothing, a 40 KiB/s reader included; `MinimumDataRateHandler` cut that reader after 36 s, and also a fast reader whose handler paused 1 s between batches |
| The threads Jetty leases from the handlers' pool | 2 at a pool of 8 (2 and 4 cores), 3 at 32 (16 cores), 9 at 128 (64 cores) |
| A logging provider of our own, named by `slf4j.provider` | Jetty's lines arrive and slf4j's three warnings go; no service file |
| The client that leaves, over HTTP/2 (three more Jetty jars, 309 KB) | Jetty's failure listener is called within 50 ms of a close, a reset or the JDK client's cancel; over HTTP/1.1, never. A reader that stops is cut by the idle timeout on both |

**The server choice revalidated, 2026-12-12** (the user's question, section 3; `HOMEWORK.md` 14; `probes/Bake.java`
and one adapter a server; every printed line in `servers/runs.txt`, every jar in `servers/closures.txt`). One
container, 4 processors, JDK 25, loopback; the same routes on each server; 8 handler threads, 2 data requests at
once, a 3 s limit on a reader that stops, a 1 MiB body, a 10 s stop, each set with classes the server ships (what an
adapter wrote itself: Jetty's one-line idle listener, a subclass of Tomcat's valve to choose the paths, a limit held
around Helidon's data routes):

| Check | Jetty 12.1.16 | Undertow 2.4.4 | Tomcat 11.0.30 | Helidon 4.5.7 |
|---|---|---|---|---|
| Jars, bytes, Java | 5, 2.4 MB, 17 | 11 (seven project names), 3.7 MB, 17 | 2, 3.7 MB (servlet API inside), 17 | 34, 2.9 MB, 21 (the current line, 27.0.2: 33 jars, Java 27) |
| A reader that stops, 3 s limit | cut at 3,011 ms | cut at 3,076 ms by the socket's write timeout; never by its idle timeout alone | cut at 3,010 ms | never cut (8 s watched); it has no such setting |
| A route computing 8 s under the same limit | whole | whole | whole | whole |
| 20 asked of a data route that admits 2, 8 threads: `/health` meanwhile | 6 ms; the waiters hold no thread | 7 ms; the same | no answer in 3 s: each waiter holds a thread (2 ms with 200 threads) | 2 ms (a virtual thread a request) |
| A body of 2 MiB, limit 1 MiB: its length stated, then chunked | 413, 413 | 413, then the connection closed with no answer | read whole, 200, both: its limit covers form posts alone | 413, 413 |
| Stopped with a request in flight | finished whole, new ones refused | the same | the same | the same |
| 8 requests each 5 s inside native code, 16 threads: `/health` | 3 ms | 6 ms | 3 ms | no answer in 3 s, and the 8 took 10.0 s, four at a time: a native call holds the virtual thread's carrier (with the carriers raised to 32 by a JVM flag: 3 ms, 5.0 s) |
| The client leaves while its route computes: is the route told | no | no | no (no API) | no (no API) |
| 524 MB streamed, three times | 274, 248, 142 ms | 302, 260, 272 ms | 525, 516, 456 ms | 571, 424, 411 ms |

**Jetty's core is the only one of the four that passes every check but the client that leaves, which none passes; its
limits are classes it ships, with one line of ours (the idle listener), on 5 jars.** Undertow is the nearest (the
limit that holds no thread is there too) on twice the jars, under seven project names, with a chunked body over the
limit dropped unanswered and a JDK-internal call the JDK warns will go. Tomcat is the fewest jars, and the two limits
this plan leans on (a wait that holds no thread, a bound on a body) would be ours to write. Helidon does not fit this
server: every query is a native call, which is what holds its threads. Looked at and not run, with the reason each:
Netty and Apache HttpCore (toolkits: every limit above would be ours to write), Grizzly (3 jars, Java 21; left out by
judgement as the least used of the whole servers, which nothing here measures), Vert.x (23 jars, 10 MB), and the JDK's
own, which is what P0 runs on. What the record does not say: it is one container on loopback with made-up routes, not
a load test, and it measures no project's health. **No server tells a route its client has left over HTTP/1.1:** step
3's watch of the connection is needed on any of them.

Releases on Maven Central on 2026-12-11: Jetty 12.1.16, Arrow Java 20.0.0, ADBC 0.25.0, HikariCP 7.1.0, Tomcat
11.0.30. Maven Central answers bursts with 429: fetch with a retry and a pause.

**The pinned cloud drivers** (read from the jars, not run): Snowflake 4.4.0 carries a shaded Arrow; Databricks 3.4.3
reads Arrow chunks inside; BigQuery 1.6.0 has `BigQueryArrowResultSet`; ClickHouse 0.10.0 offers
`ClickHouseFormat.ArrowStream` and the raw response stream. Each receives Arrow and unpacks it a cell at a time for
JDBC; none hands batches over through a public interface. Later work, by measurement, not this plan.

**PR #165's live probe** (`probes/ReviewProbeTest.java`, a kept in-memory DuckDB, real sockets), the baseline step 2
must hold: first byte 0.4 s after P0 (4.7 s before); `/health` during a slow download 2 ms (27 s before); a stalled
reader cut and its database let go about 22 s after it stopped; and still open: `/health` took 24 s once slow readers
filled the 8 handler threads (step 2 fixes that).

**PR #217's measurements** (the contributor's, 16 cores, 64 GB): each kept in-memory DuckDB is an engine of its own,
15 more threads and a `memory_limit` of 80% of the machine's memory; 200 kept databases of 10,000 rows are 3,037
threads and 750 MB resident; 200 kept H2 databases are 517 MB of heap.

**The Arrow scorecard on main** (`core/src/test/java/com/legend/server/ArrowScorecardTest.java`; `PINS` at :81):
`alloc_bytes_per_row` 1,398, `alloc_x100_per_answer_byte` 2,573 (both gated on every PR, +10%); `first_byte_x100` 10,
`run_ahead_x100` 25, `speed_x100` 191 (unpinned by step A), `concurrent_x100` 50 (the `TIMED` rows, gated on Linux
x86-64 by the nightly's `//core:arrow_scorecard_timing_test`, manual and exclusive); `same_answer` 1; `limit = pin +
max(pin x tol%, SLACK=2)`. On GitHub's runner (step A's log entry): speed 165 to 193 in nine runs, this repository's
five and the fork's four; concurrency 50 to 56 in this repository's five, against its limit of 57, and 44 to 50 in
the fork's four. `tools/guards/shrink_only.py` watches `PINS`, `TOLERANCE_PERCENT`, `SLACK`, `TIMED`.

**The baseline, 2026-12-12** (`HOMEWORK.md` 13; `probes/ServingBaselineProbeTest.java`; three runs in a 4-core
container, two on GitHub's runner, which has 4 processors on 2 cores). The scorecard's bench: 1,000,000 rows by 5
columns, sorted, about 55 MB as Arrow. "Today" is the container's runs, then GitHub's. **The targets are the user's,
2026-12-12: "Agree with table" (D24; section 3's entry "the baseline's table").** Each step's PR runs the probe on its own branch and shows its rows before and after.

| Measure | Today | Its floor | Proposed for the new version | Step | How it is held |
|---|---|---|---|---|---|
| One Arrow request | 0.86 to 0.93 s; 0.76 and 1.01 s | DuckDB's Arrow export of the same rows, copied out: 76 to 79 ms; 64 and 87 ms. The request is 11 to 12 times its floor | within 2 times its floor in the same run (about 0.16 s here): 5 times faster or more | 8 | reported by the timing card as a ratio to the floor measured beside it; it takes the place of `arrow.speed_x100`, whose reference, the JDBC read, the product stops using |
| Rows a second with four requests at once | 3.3 to 3.4 million; 1.9 and 2.5 million | the export's with four at once: 20.5 to 21.6 million; 16.5 and 20.5 million. The product moves a sixth to an eighth of it | half its floor's or more, in the same run | 8 | reported the same way; it takes the place of `arrow.concurrent_x100` |
| The card's concurrency ratio, `arrow.concurrent_x100` | 32 to 33; 50 and 53 (50 to 56 in the card's own five runs there, its limit 57) | the JDBC read alone, no server: 29 to 32; 52 and 58. The export: 58 to 63; 69 and 75 | none: today it reads the machine's cores, and it should rise toward the export's own as the read gets cheaper | now (D19) | reported, not gated; what it guarded, a server gone back to one request at a time, is asked without a clock by a test on every PR (a second request finishes while the first is held: step 2's proof) |
| The server's own share: HTTP over the route called in process, times 100 | 98 to 110; 103 and 109 | 100 | not moved by the transport: 110 or less | 2 | reported; step 2's PR shows it before and after |
| The first byte's share of an Arrow request | 6 to 7%; 7 and 8% | | 10% or less, as pinned | | gated in the nightly, as today |
| The first byte's share of a JSON request | 99%; 98% | Arrow's 7% | 10% or less | 5 | a JSON row beside Arrow's |
| The run-ahead | 9 to 10%; 7% | | 25% or less, as pinned | | gated in the nightly, as today |
| Heap allocated: a row; for every 100 bytes of the answer | 1,397 bytes; 2,570 | no Java object a cell | one copy of the answer or less: 100 for every 100 bytes, about 55 bytes a row | 8 (5 adds JSON's rows) | gated on every PR, as today; a pin only goes down |
| Memory outside the heap, an answer in flight | about twice the answer: 115 MB for 55 MB, 0.7 GB for eight at once, on both machines (718 MB for 10,000,000 rows unsorted: `HOMEWORK.md` 6) | streamed results: the scan's buffers, not the answer (294 MB for those 10,000,000 rows) | does not grow with the answer for a read that does not sort; a sort stays within its engine's budget (step 6) | 4, then 6 | a new row on the PR's card, gated once step 4 pins it (it repeated within 2 MB) |
| `/health` while data requests fill the server | 2.5 to 4.1 s at worst; 7.1 and 8.5 s | alone: 1 to 2 ms at worst | 100 ms or less at worst (the Jetty spike read 80 ms: `HOMEWORK.md` 11) | 2 | a test without a clock on every PR (the data routes held full, `/health` still answers); the time reported |
| A request the server has no room for | waits with no bound and no answer: of 16 sent to the pool of 8, the second eight waited for the first | | answered "busy" within the wait the user sets (D13) | 6 | a test without a clock |
| A client that leaves while its query runs | the query runs to its end (`HOMEWORK.md` 8: still running 20 s later) | DuckDB stops 2 ms after a cancel | its database free within a second | 3 | a test, bounded at a second |
| A run that does not end | nothing ends it | | ended at its deadline (D6) | 3 | a test |
| An answer cut short | the connection is cut with no last chunk; nothing says why, or how many rows went | | every answer ends by saying whether it is whole (D15) | 7 | a test for each format |
| A JSON request's time | 1.66 s; 1.51 and 1.90 s (187 to 197 against the Arrow request's 100) | | none proposed | 5, 8 | reported |

What the baseline changes in this plan: nothing in the steps or their order. It says where each number comes from
(nine tenths of a request is Java work a cell at a time, the driver's getters and lite's batch and writer, which is
step 8's; the server and its socket cost nothing measurable, so step 2 is for safety and moves no time), and it
finds that the card's two timing rows about speed measure the wrong thing for what comes next: speed is a ratio to a
read the product is leaving, and concurrency reads the runner's cores (D19).

## 7. The clean-sheet review (2026-12-12)

**The verdict.** The direction is right and stays: Jetty's core behind a wall, one streaming mode, no Arrow library,
DuckDB through its C library with one way in, no reflection. The first draft was a plan to make answers fast and the
server's HTTP layer strong. It missed that nothing stops a run, that memory was bounded only where the test looked,
and that its biggest step was sized from the product's one class that opens DuckDB by JDBC and not from the tests'
several hundred call sites. It also put its largest and least certain step in the same line as its small and certain
ones.

**What changed, and why:**

| | First draft | This draft | Why |
|---|---|---|---|
| 1 | Routes rewritten onto Jetty in the Jetty PR | **Step 0**: the routes move to a contract of core's own first, no jar, no behaviour change | Four handler classes and health speak `HttpExchange` directly. Moving them and changing the transport at once is two changes nobody can review apart; with the contract, the Jetty PR is an adapter and deletions |
| 2 | "P0's tests decide" whether the 64 KiB hold is core's or a Jetty setting | Core's, decided now | The hold decides whether an early failure is an HTTP error: that is what an answer means, not a transport's setting. `ArrowWriter` flushes each batch and a flush commits a Jetty response |
| 3 | The JDK server kept or not, open | Not kept, even for tests | The user: "if helpful, if not we go full on jetty". Step 0 gives a route's tests a way in with no socket; a test server that is not the product's proves the wrong thing (chunking, timeouts, HTTP/1.0 differ) |
| 4 | The idle timeout "replaces" `WriteStall` | It replaces it for writes; the adapter must say a computing run is not idle; a deadline bounds the computing | Spike (`HOMEWORK.md` 9): the idle timeout fires while a handler computes. `WriteStall` never timed the query |
| 5 | Nothing | **Step 3**: every run has a deadline and a cancel | Nothing stops a run today. A kept in-memory database serves one request at a time, so one abandoned heavy query blocks its model until it ends. Spike: Jetty does not report the client gone; a watch does; DuckDB stops in 2 ms |
| 6 | Memory "bounded by one batch", proven by a capped heap | **Step 4**: every answer read as a cursor, proven by the process's memory | Spike: 718 MB of native memory for an answer the heap test passes. PostgreSQL's and MariaDB's drivers hold whole answers in the heap with no fetch size |
| 7 | One step: every format streamed, "busy", the end status | Three steps (5, 6, 7) | They share nothing: streaming is pure core and needs no ruling; "busy" needs the keeper; the end status needs an API ruling. Bundled, the first waits on the last |
| 8 | A pool per database, remote and in-memory alike, before the limits | **Step 6**: the keeper of in-memory databases first (idle close, a cap, a budget per engine, "busy"); remote reuse last, by a measured connect cost | The measured harm is kept databases piling up (#217). Remote reuse has no number yet, and the product opens no credentialed connection today (a pool's key must carry the identity when it does) |
| 9 | The end status in place of the cut | The status and the cut | A client that reads no status must still not take a failed answer for whole: a cut HTTP/1.1 body is the one signal every client has |
| 10 | DuckDB by C, five sub-steps in line | **Step 8**, last, behind homework, a spike branch and the user's go or no-go; the batch seam first, for every database | 444 test call sites take the platform's DuckDB, or wrap a JDBC `Connection`, from the test backends (`HOMEWORK.md` 10); two copies of the engine in one process; the binding lacks the streaming calls and most bind types. The gain is real (3.7 s to about 0.3 s) but only large answers feel it; every earlier step serves every request |
| 11 | "Every cloud database uses this path" | No cloud database is opened by the product today | `Sessions.openingFor`, the connectors' `notOpened` |
| 12 | Limits named in prose | One table of limits, each a setting with a number and a test (step 2) | "Expert system": a limit that is not written down is not a limit |
| 13 | Nothing | Sight: a line a request, counters for refusals and cancels (steps 2 and 6) | An operator must be able to see why an answer was slow, cut or refused |

**Old steps to new:** 1 and 2 are 1 and 2 (one PR, as the user said). Old 3 (pools) is 6. Old 4 is 5 (formats), part
of 6 ("busy") and 7 (the ending). Old 5 (DuckDB) is 8. New: 0, 3, 4.

**What the review did not change:** the wall and its exact list; Jetty's four jars as published; platform threads; no
Arrow library, no ADBC; one way into DuckDB and no fallback; a kept in-memory database has one connection (the user's
assumption); no spooling (issue #171 proposed freeing the database before the client reads; the owner's word of
2026-12-11 on #165 is that a connection per read "isn't planned for now", so a slow reader holds its database until
the transport cuts it: bounded, not zero).

**From issue #171, kept:** its five guarantees (memory, isolation and the ending are measures here; "the answer is
unchanged" is every step's proof), "busy" as 503 with `Retry-After`, control routes outside the data routes' limit,
the closing JSON field and the Arrow trailer after the end marker, "gate on what repeats". Not kept: a connection per
read; its order of work.

**What the PR's audit corrected (2026-12-12, round 1, on #255):** the warehouse's binding does look methods up by
name in one class (D17); a TIMESTAMP's unit in step 8 is an open decision, not a settled one (D20); the cancel comes
from a second thread, against a ratified rule (D21); this design stands in for a P0 page #165's record named (D22);
one pool with a limit is not the "separate pool" the user's words asked for (D23); step 6's bounded wait changes
"take turns, as on main" (D13); a database made again can move two answers (PR #217's ask 7: D12); the idle timeout
also fires between two writes (step 2); the product itself constructs the server in two places (step 2).

## 8. The steps

Each step from 0 on: its own draft PR (or PRs), tier 2 (an audit at an effort proportional to the change, xhigh at
most), `Design: docs/designs/2026-12-11-serving-path.md` in its description and `design=` the same in its audit record
line (the gate accepts a design only once its sign-off line is in). No change needs `run-heavy` (`AGENTS.md`, since
2026-12-12); a step that moves a timing row runs the timing card by hand and says so. A step that must depart from the
design stops and asks the user (the design's last section). A spike named below is run before its
step's code is written, its program and numbers added to `HOMEWORK.md`. **Each step shows its rows of the baseline
(section 6's last table) before and after,** from the probe run on its own branch (the probe's header says how); a
row that moves the wrong way is brought to the user, never explained away.

### Step A. The speed row reported, not gated (owed on PR #165) — PR #252

- **Change:** `"arrow.speed_x100"` leaves `PINS` and `TOLERANCE_PERCENT` with a dated note; the row stays in `TIMED`
  and prints as "reported". The records say so (the old plan's scorecard table, a gates log entry).
- **State:** merged 2026-12-12 as `c4513ae8df`, on the user's word (tested here: the card prints the unpinned row
  and gates nothing; CI green; the audit passed).
- **Then:** after about two weeks of nightly history, a later change pins speed from it. Not this plan's.

### Step B. The design and this plan land (the user's word)

- **Files:** the design, this folder; `docs/ARROW_DATA_PATH_PLAN_2026_12_06.md`'s top note (P1 to P6 and decision 2
  replaced by the serving path design; decision 9's drop agreed by the owner on PR #165 on 2026-12-11, comment
  `7631557549`, replacing "as the contributor reports, not yet in the pull request's thread"; "#171's connection per
  read" replaced by "not planned for now: the owner, 2026-12-11"), the same two sentences wherever that file says them
  (section 4's item 2 and its SHOULD-FIX 5 bullet, section 5's opening and row 9; row 2 marked replaced) and in
  `docs/gates/log/2026-12-07-the-arrow-data-path-s-p0-the-scorecard-on-every-ci-run.md`. On the user's word of
  2026-12-12, `docs/decisions/standing-documents.md` has a row for this plan (an "Amended" section, D3) and this
  design stands for the P0 page #165's record named (D22).
- **With PR #252:** both PRs edited the old plan's section 5, rows 9 and 10, on adjacent lines. #252 landed first;
  `main` was then merged into this branch, row 9 kept from this branch and row 10 from #252, and the last audit reads
  that merge.
- **Sign-off:** in, 2026-12-12, in the user's own words (the design's `**Signed off:**` line; section 3's last
  entry), before the last audit. Comments on #165, #171 and #217 pointing here: only on the user's word, with the
  footer the environment requires.

### Step 0. The server's routes on a contract of core's own (no jar, no behaviour change)

- **Why first:** section 7, rows 1 to 3.
- **The contract** (in core, JDK only): what a route reads (the method, the path and query, headers, the protocol's
  version, the body as a stream, and later "the client is gone"; no limit on the body, which is step 2's, a
  setting of the transport) and what it writes (a status and
  headers, then a body that holds its first 64 KiB and streams the rest, an end, or a cut). `LiteV1Api.Response`,
  `Streamed` and `Buffered` are its body; no new streaming protocol. The HTTP/1.0 whole answer is the contract's rule.
- **The routes** (`LspHandler`, `LiteHandler`, `ModuleHandler`, `DiagramHandler`, health, the edge's mounts through
  `MountProvider`) speak the contract. `com.sun.net.httpserver` is named by one adapter class and nothing else.
- **Tests:** a route can be called with no socket (a request record in, the response's bytes out). Tests that are
  about a route's answer move to that; tests about the transport (chunking, the cut, a stalled reader) stay on a
  socket. Count each kind first: it sizes step 2's test changes.
- **Proof:** every server test and the edge's pass unchanged in what they assert; the scorecard's rows hold (the
  allocation rows are the sensitive ones: the contract must add no copy); for each data route, the same bytes with
  and without a socket.
- **Landing:** its own PR, before steps 1 and 2 (D2). A refactor of about 1,000 lines with no new behaviour is
  reviewable alone; inside the Jetty PR it is not.

### Steps 1 and 2. The serving wall, and Jetty as the one transport (one PR)

- **The wall** (`tools/deps/`): a list `SERVER_JARS` beside `DRIVER_JARS`, exact: `jetty_server`, `jetty_http`,
  `jetty_io`, `jetty_util`, `slf4j_api`; a genquery of the server's closure; a test that the server's external jars are
  exactly `DRIVER_JARS` and `SERVER_JARS`, and that the five planner closures hold none of `SERVER_JARS`. A jar joins
  only on the user's word, with its homework recorded.
- **The jars:** five entries in `jars_table.bzl` (coordinate, sha256 checked against Maven Central's), the names in
  `MODULE.bazel`'s `use_repo`. The four Jetty jars as published: no servlet, HTTP/2, JMX or WebSocket module, nothing
  merged or trimmed (the user: a private jar is not a must).
- **The module:** a side module (say `core/src/main/jetty/`, `:jetty_transport`, a package of its own) is the only code
  importing Jetty; it joins `legend.product.jars` (so every ArchUnit rule judges it) and `:server`'s runtime deps. It
  adapts step 0's contract to Jetty's `Handler.Abstract` and holds the server's `main`, handing core its transport:
  core names no transport and looks none up at run time (no new `ServiceLoader` site). What follows it:
  `//core:server`'s `main_class`; `LegendHttpServer.serve` (the product's construction at :927), which moves to the
  module with `main` (`--engine` still read through `LegendHttpServer.configured`, today's site); the edge's two
  entries, which may name no transport either: `EdgeServer.main` goes (no shipped binary names it: the shipped root
  mounts the edge by `--engine legend-engine`) and `EdgeServer.loopback` hands back its routes and settings for the
  module to start, its three tests with it (to check against `CoreContractLedgerTest`'s edge roots when the step is
  written); the tests' 13 constructions. Two test-only plants name `com.legend.edge.EdgeServer` as their main class
  (`//core:planted_edge_rooted_artifact`, `//core:planted_opt_in_carrier`: the root check's proof that it bites,
  read by attribute alone): they keep proving it with `main` gone, and their comments are corrected in the same PR.
- **The limits, one table, each a setting with a test** (numbers are D4's to rule; the recommendation is P0's where
  P0 had one):

  | Limit | Today | Step 2 |
  |---|---|---|
  | Threads | a fixed pool, `max(8, 2 x cores)` platform threads, an unbounded queue | Jetty's `QueuedThreadPool` of platform threads: P0's number for handlers plus Jetty's own acceptor and selectors, which it leases from the same pool (2 to 9 threads measured, `HOMEWORK.md` 11; Jetty refuses a pool too small for them) |
  | Data routes at once | the pool's size; `/health` waits behind them (24 s measured) | `QoSHandler` on the data routes alone at P0's handler count; control routes (health, LSP, compile, plan) outside it, so they always have a thread: one pool with a limit, not the "separate pool for control routes" of 2026-12-09 (D23). Until step 6 a request over the limit waits, as today; nothing is refused yet. Run: a waiting request holds no thread, and `/health` answered in 80 ms at worst with every slot taken (`HOMEWORK.md` 11) |
  | A client that takes no bytes | `WriteStall`, 20 s (`--write-stall`, > 0 and < 30) | the connector's idle timeout, the same flag, bounds and meaning; the adapter answers "not idle" whenever no write is pending: while the run computes before its first write and between two batches (`HOMEWORK.md` 9) |
  | A reader that is slow but never stops | unbounded | No Jetty setting: `setMinResponseDataRate` (deprecated for removal) cut nothing in the spike, and its replacement, `MinimumDataRateHandler`, also cut a query that paused between batches (`HOMEWORK.md` 11). Open in step 2, written down; bounded from step 3 by the run's deadline, which runs to the answer's last byte |
  | A request's body | unbounded (`readAllBytes`) | `SizeLimitHandler` on every route, control routes too: 64 MiB recommended (a model travels in the body), a new refusal, 413 |
  | A request's headers | the JDK's default | Jetty's default, 8 KiB, every route |
  | Stop | 10 s for handlers | Jetty's graceful stop, 10 s; step 3 adds the cancel of what is still running |

- **The limits as built since the measurement** (D4: `HOMEWORK.md` 15, and the user's question of 2026-12-12,
  section 3; the table above is the plan as first written). Each is a flag of the server's command line, read where
  `--write-stall` is and carried to the transport in core's contract (`Transport.Limits`, in `Transport.Listen`);
  each default is read from the machine or stated once; a value out of its range refuses the start by name; and the
  server prints what is in force when it starts.

  | Flag | What it bounds | Default | Range |
  |---|---|---|---|
  | `--max-queries N` | the requests that run a query, inside at once; one over it waits, holding no thread | the processors, as the JVM counts them (4 on the measured machine, where P0's rule gave 8) | 1 to 10000 |
  | `--max-control N` | the requests of every other route but `/health`, inside at once (a second `QoSHandler`, outside the first; new) | the processors, 4 at least | 1 to 10000 |
  | `--max-body MIB` | a request's body; one over it is refused, a 413 | 64 MiB | 1 to 2047 |
  | `--stop-wait SECONDS` | how long a stop waits for the requests inside | 10 s | 0 to 3600 |
  | `--write-stall SECONDS` | a client that takes no bytes (as before) | 20 s | above 0, under 30 |

  `/health`, a preflight and the transport's own refusals are under no limit, and the pool keeps two threads no limit
  can take: `/health` answers with both limits full and ten requests waiting (`TransportLimitsTest`). A request's
  headers stay Jetty's 8 KiB, not a flag: nothing has asked for another. The default is right for a database that
  computes in this process; a server in front of a warehouse raises `--max-queries` until step 6 gives each database
  a bound of its own (its pool's size).
- **Sight:** one line a request through Jetty's `CustomRequestLog` (the route, the status, the bytes, the time), on the
  same logger as Jetty's own; `QoSHandler`'s counts are read where step 6 needs them.
- **Logging (D5):** Jetty logs through slf4j; with no backend it prints three warnings and logs nothing. Recommend a
  provider of our own in the module (a few classes, routing to `System.Logger`, zero jars) over `slf4j-jdk14` (one
  more jar). slf4j 2 finds a provider by a `META-INF/services` file, which would be a new row of
  `ServiceLoaderSitesTest.PROVIDERS`, or by the system property `slf4j.provider` (`LoggerFactory.PROVIDER_PROPERTY_KEY`
  in `slf4j-api` 2.0.20), which the module's `main` sets before the first logger is asked for: no service file and no
  row. Either way our class is loaded by its name by code that is not ours (the JDK's `ServiceLoader`, or slf4j's
  `loadClass`); our own code looks nothing up. Spike (d) ran the property (`HOMEWORK.md` 11): Jetty's lines arrive
  and slf4j's three warnings go, for one line of slf4j's own on stderr. Recommend the service file all the same: it
  is the declared route, it shows in the guard's list, it needs no ordering in `main`, and a merged deploy jar keeps
  it; the row is the user's word (D5), and the property is the other answer if they would rather not add one.
  **Ruled 2026-12-12 ("For logs your pick", section 3): the service file.** Built: the file in the module, its row
  in `ServiceLoaderSitesTest.PROVIDERS` with a dated note, the property and its two installs gone; run on the shipped
  binary, slf4j prints nothing of its own (`HOMEWORK.md` 16; `TransportLogTest`).
- **Deleted in the same PR:** `WriteStall.java` and its test (its assertions move to a test of the idle timeout), the
  fixed pool, the JDK adapter of step 0, every `com.sun.net.httpserver` import in core; a guard (ArchUnit) that no
  judged class depends on `com.sun.net.httpserver..`. `JavaEvalLedgerTest` names `WriteStall.java` in a list of server
  files (:1383): remove the entry with a dated note; if the new module's files need entries there, each is added with a
  dated note naming this design.
- **Spikes, run 2026-12-12** (`HOMEWORK.md` 11, `probes/LimitsSpike.java`): (a) `QoSHandler` on some paths with no
  bound on the wait: a waiting request holds no thread, and `/health` answers with every data slot taken; (b) a
  minimum response rate against a trickle, a steady reader and a query that pauses between batches: neither of
  Jetty's two forms is usable; (c) the threads Jetty leases at 2, 4, 16 and 64 cores: 2 to 9; (d) a provider of our
  own named by `slf4j.provider`: Jetty's lines arrive and no warning is printed. Still to run with the step's code:
  the request line through the provider, and the provider by a service file if D5 chooses it.
- **Proof:** the wall's tests; `//core:core_tests_server` and the edge's server tests pass, changed only where one names
  a deleted class; the scorecard's gated rows hold; `ReviewProbeTest` re-run (first byte, slow reader, stalled reader
  cut and database let go, `/health` during a slow download and with every data thread taken) against section 6's
  numbers; a query that computes longer than the idle timeout, before its first batch and again between two batches,
  answers whole and is not taken for a client gone; a body over the limit is refused by name.

### Step 3. Every run has a deadline and can be cancelled

- **Today:** nothing. A query runs to its end whoever waits; `stop()` waits 10 s and leaves the rest running.
- **The seam:** `exec.Statements` gains a cancel, callable from another thread: JDBC's `Statement.cancel()`; a
  connector's own sessions bring their own (MongoDB's; step 8's DuckDB: `duckdb_interrupt`). **Homework first:** each
  pinned driver's `cancel` run once (DuckDB: 2 ms, `HOMEWORK.md` 8; H2, SQLite, PostgreSQL, MariaDB, Trino, MongoDB not
  run). A driver that cannot cancel is brought to the user, never papered over.
- **A second thread (D21):** the cancel is called by a thread that is not the run's (the transport's watch, the
  deadline's timer, the server's stop). Two things on record speak to that, and the user answers them, nobody works
  around them: Q4 of the plan-and-result model (`docs/PLAN_AND_RESULT_MODEL_2026_10_18.md`, ratified: "One thread of
  control. The runner pulls from the session and pushes to the sink; no queue, no second thread, no buffer of rows"),
  and the run wall's rule 3 (`base/src/main/java/com/legend/base/RunScope.java`: "Every statement is a run's", a
  scope each thread has for itself, so a statement's door reached from the cancelling thread is refused). The
  proposal: the cancelling thread carries no row and sends no statement; it calls one named method that is not a
  statement's door and only signals the driver; the run's own thread still does every read and write. The deadline
  alone could stay on the run's thread (`Statement.setQueryTimeout`, where a driver honours it: homework); a client
  gone and the server's stop cannot.
- **The run's control:** a run is given its deadline and can be told to stop, with the reason (its deadline, the
  server's stop, its client gone). This is one more thing a run's entry takes, beside the ruling that a run takes data
  from its caller, and the guard on it moves only on the user's word (D7). The control is data the caller sets and
  exec reads; it decides no value.
- **The deadline runs to the answer's last byte,** so it also bounds a reader that is slow but never stops, which
  no Jetty setting does (step 2's table). A run stopped while its thread waits in a write is the transport's to end:
  it fails the response, which fails the write (to show in this step's proof with a trickle reader). **It also ends
  a download that is still being read at the deadline,** and P0 took no response timeout for that reason (the old
  plan's decision 9, accepted by the owner: "no response timeout (the JDK's caps the whole response, which would cut
  a long download)"). So what the deadline covers is asked with its number (D6), never assumed.
- **Who cancels:** the deadline (a flag, `--run-deadline`, D6); the server's stop, after its graceful wait; the
  transport, when the client is gone: before the answer's first byte by a watch of the connection (the spike's way; in
  the transport module, plain HTTP/1.1; D8 for the half-closed client), after it by the write that fails (an idle
  timeout reported while no write is pending is not a client gone: `HOMEWORK.md` 9). The module tells a run "the
  client is gone" by one call whatever saw it, so HTTP/2 later is a second source of the same call (Jetty's failure
  listener: `HOMEWORK.md` 12) and changes nothing in core.
- **What a stopped run answers (D9):** before its first byte, an error by name; after it, the ending of step 7 (until
  then, the cut). legend-engine's door: as upstream does, read from the pinned sources, never guessed.
- **Proof:** a run past its deadline ends, its database free within a second; a client that leaves frees its
  database within a second (today: when the query ends); `stop()` leaves no run behind; a run that ends in time is
  untouched (the scorecard holds).

### Step 4. Every answer is read as a cursor

- **Today:** DuckDB's driver builds the answer whole in native memory (718 MB for 10M x 5); exec sets no fetch size, so
  PostgreSQL's and MariaDB's drivers build it whole in the heap.
- **DuckDB:** the driver's streamed results on every connection core opens (`probes/stream-results.diff`: the server's
  and exec's tests and the scorecard pass). To show: no statement is sent on a connection while its streamed result is
  open (PCT, the corpus and the test runner in the PR's CI).
- **The others, by homework:** PostgreSQL's driver reads by cursor only with a fetch size and autocommit off, so a
  read runs in a transaction (D10, against `docs/TENET_CHARTER.md` A3); MariaDB's with a fetch size; Trino, H2 and
  SQLite to be read and run. One row of a table a driver: how it is made a cursor, run, with the heap or resident
  memory it then needs.
- **The scorecard:** a row for the process's peak resident memory over the answer's bytes on DuckDB (gated where it
  repeats: measure its spread first), beside the capped heap; a capped-heap run of a large PostgreSQL answer through
  `tools/postgres/as_unprivileged.sh`, in the heavy lane.
- **Proof:** those rows; every answer unchanged (`arrow.same_answer`, PCT, the corpus).

### Step 5. Every format through its writer, as the run produces it

- **Today:** lite's JSON and legend-engine's TDS JSON are built whole (`LiteV1Planning`'s `Answered` tree), as many at
  once as there are handler threads.
- **Change:** each written to the response as batches arrive, by the writers that exist (`JsonRowsWriter`, the edge's
  writers), through step 0's body (the 64 KiB hold, then the stream). CSV on a route only if the user wants the route
  (D11). An in-process host that needs a whole answer is the same writer into a buffer ("One streaming mode").
- **The scorecard** gains JSON rows: allocation per row, the capped heap.
- **Proof:** for each format and door, the streamed answer is the whole answer byte for byte (a test compares the two);
  a failure before 64 KiB is still a proper HTTP error; the capped-heap test passes for JSON.
- **Needs** step 0 only; it can land before steps 3 and 4.

### Step 6. Kept databases bounded, and "busy"

- **Today:** a kept in-memory database lives for the process; every edit of a store or Data row adds one; each DuckDB
  among them is an engine with 15 threads (16 cores) and an 80% `memory_limit`; a request that finds its database
  lent waits with no bound; a file or server database is opened anew for every request.
- **One keeper, in exec, no library:** it holds any `Sessions.Session`, JDBC or a connector's own, so a JDBC-only
  library cannot be the mechanism, and a second keeper beside today's would be a mode. For a kept in-memory database:
  lent to one request at a time (today's lock); closed when idle and built again from its load on the next request
  (D12: against "No eviction"; never one that was written to, if any write reaches a kept database: find out first,
  `docs/WRITES_DESIGN_2026_10_18.md`, `WritePlansH2Test`); their number capped, the idle one longest unused closed
  first and a lent one never; H2's keeper made with `openKept`, as `NAMED`'s is, not `openNamed`, so that closing it
  frees the database with no statement and the same name is made again empty (#217's ask 5, measured there).
- **What a database made again can change (D12, PR #217's ask 7):** what a declared setup leaves from one request to
  the next. PR #217 found two answers that move: a setup that is not repeatable (an `INSERT` with no `DROP` first)
  adds its rows again on every query today, and starts that count afresh after a rebuild; a setup that fails when run
  again (a `CREATE` with no `DROP`) fails from the second request today, and succeeds once after a rebuild. Each is a
  test whose answer moves and may be a difference from legend-engine: run legend-engine's on the engine runner, never
  guess it, and bring both to the user, with a register row if one differs, before the step lands.
- **A budget per engine:** a kept DuckDB opened with `threads` and `memory_limit` from the server's budget, not the
  machine's whole (and a `temp_directory`, so a sort past its memory spills and does not fail). **Spike first:** a
  heavy query's time at `threads` 2, 4 and all; what a query over its `memory_limit` answers.
- **The limits read from the pools** (the session's proposal from the user's question of 2026-12-12, section 3:
  "should it all be configurable based on server size and connection pool config"; theirs to rule at this step's
  checkpoint). A database's bound on queries at once is the size of its pool, a setting of that database's with a
  default by where it computes: in this process (DuckDB, H2), the processors, since `HOMEWORK.md` 15 measured that
  more finish no sooner; on another machine (PostgreSQL, a warehouse), a number of its own, since a query's wait
  there uses no processor here. The budget per engine above is the other half of "server size": a kept DuckDB's
  `threads` and `memory_limit` are shares of the machine's, so memory is bounded where it is used and not by a
  count (the measurement's 16 exports ended the process because each request's engine took the machine's whole).
  Step 2's `--max-queries` stays as the server's whole, over every database; how its default follows the pools'
  sizes is decided here.
- **"Busy" (D13):** a request that does not get its database within a short wait, or finds every data slot taken and
  the waiting line full, is answered at once: recommend 503 with `Retry-After` on lite's door. The wait for a
  database bounds the turn #165's record left as it was ("requests to one in-memory database take turns, as on main",
  comment `7631557549`), so it is the user's to rule; it is not P0's 30 s wait come back (that refused as `internal`
  and was dropped; this is a named answer a client can retry, after a wait the user sets). legend-engine's door
  answers as upstream does when busy: read upstream's behaviour from the pinned sources, never guess. Step 2's
  `QoSHandler` takes its bounded wait and its refusal here. Each refusal is counted, by reason.
- **A server database's connections, last:** reused across requests only if a measured connect cost says so (**spike:**
  PostgreSQL's and Trino's connect against a small query, through the product's path). The key is the connection's
  declaration and, once the product opens credentialed connections, the identity; a liveness check is a fourth thing
  exec does beyond a plan's text (A3), the user's to rule then.
- **PR #217** (D14) designs part of this and asks nine rulings: (1) its direction (core keeps today's code and its
  lock; the server injects a pool; a kept in-memory database is a pool of one, the borrow in the lock's place);
  (2) closing an idle kept project database, against "No eviction"; (3) Apache Commons Pool 2 as a jar of the
  server's binary; (4) the pool found by a new `ServiceLoader` site, read against "a run takes data from its caller",
  invariant 4, tenet 6 of the six and the one-seam goal; (5) H2's keeper made with `openKept`; (6) the settings (idle
  10 minutes, no cap, no limit on the wait for a busy database); (7) the two answers a database made again can move,
  and whether either needs a register row; (8) a smaller `threads` or `memory_limit` for a kept DuckDB; (9) its
  step 2, a server database's connections kept and reused (a file's database left as today), keyed by what a
  connection reaches, at most 8 a key; and, at its head of 2026-12-12 (`d8f9c7c5`), a declared setup's leftovers
  cleaned in the plan before a connection goes back, which brings back the plan's release the owner deleted on
  2026-11-11, and exec's liveness check as an amendment of A3, invariant 3 and G4. Its measurements are section 6's
  and are used here. Where this plan differs: one keeper for every host, not core's and the server's (1, 4); no jar
  (3); a cap and a bounded wait (6); a budget per engine as part of the step (8); and nothing of 9's changes to the
  plan or to what exec does, which this plan neither needs nor takes (a server database's reuse comes last, by a
  measured connect cost). Where it agrees: 2, 5, 7 (D12) and 9's place, last. The PR is still changing: read its
  head again at step 6. Bring the user one recommendation per ask; it is the contributor's PR (who builds the step is
  the user's call).
- **Proof:** an idle in-memory database closed and built again with the same answers (the two setup cases above
  aside, each as the user ruled it); the process's threads and
  resident memory flat as 200 models come and go (#217's table as a test); "busy" within the wait with `/health`
  unaffected; the scorecard holds; no new known red.

### Step 7. Every answer ends by saying whether it is whole (lite's door)

- **The status (D15):** whole or failed, the row count, the run's id and, failed, the error record (typed output that
  compatibility may word: `AGENTS.md`, "Folds and error records"). Issue #171's proposal stands for where it goes:
  JSON, a closing field; Arrow, a short trailer after Arrow's own end-of-stream marker (ordinary readers stop at the
  marker); HTTP trailers are out (a browser's `fetch` cannot read them).
- **A failed answer is still cut** after its status (no terminal chunk): a client that reads no status still cannot
  take it for whole. legend-engine's door keeps the cut alone (P0's decision 4), as upstream.
- **Spike first:** what Arrow's readers in use (the Query app's, pyarrow, DuckDB-WASM's) do with bytes after the end
  marker, and with a stream that ends without one.
- **Proof:** a run that fails after its first batch ends with its status and the cut, in each format; a whole answer
  ends with its count; a client of each kind reads both.

### Step 8. The read: a batch seam, then DuckDB through its C library, one way

The largest step and the least certain. It starts only after the user's go on 8a's findings.

- **8a, homework and a spike branch (read-only for the product; may start any time):**
  - what core's DuckDB use needs against what the warehouse's binding gives: binding every slot type
    (`exec/PlanParameters`; the binding has varchar, int64, double, boolean, null), every type lite answers (PCT and the
    corpus run on DuckDB), the session's setup statements and extensions, loads (`ExecutionPlan.LoadStep`),
    `columns`/`describe`, transactions, cancel, `duckdb_cells`' JSON cells, and the streaming calls the binding lacks
    (`duckdb_execute_prepared_streaming`: without them step 4's memory bound is lost again); that core's sessions
    need no callback from DuckDB, so the folder's one lookup by name (`AuthenticatedUser`, D17) can stay behind; what
    DuckDB's export gives for a `TIMESTAMP` and a `TIMESTAMP_NS` column on the pinned library, and what each way
    of answering them costs (D20);
  - the tests: 332 call sites of `TestBackends.platform`/`platformFile` (the platform's engine, DuckDB, held through
    JDBC) and 112 of `TestSessions.over(Connection)` (a session over a JDBC connection, DuckDB's or another's). Sort
    them: those that only run SQL to set up or inspect (which a session's own
    statements can do), those that hand the connection to the product (which must share the product's engine), those
    that need JDBC itself;
  - **the trap:** the JDBC driver loads its native library from a copy it unpacks to a temporary file; the C binding
    loads a path it is given. Two paths are two copies of DuckDB in one process: an in-memory database exists in one
    only, and one file opened by both is two engines on one file. So a test's fixtures and the product's read must be
    on the same side;
  - **the spike branch:** the binding's sessions under `//core:core_tests_server`, `//core:core_tests_exec` and the
    scorecard, never merged: every class that fails, listed, and the scorecard's rows.
  - Bring the user the inventory, the spike's list and numbers, and a size for 8b to 8f: **go or no-go (D16).**
- **8b, the batch seam, for every database:** `Statements` hands on a whole batch; JDBC fills primitive columns a
  column at a time (no `ArrayList` a row). Measured on the scorecard's allocation rows, whose pins move down.
- **8c, the binding moves out:** `warehouse/.../server/duck/` becomes a module of its own (as `//arrow_ipc` moved out
  on 2026-10-29), reaching neither core nor the warehouse; the warehouse depends on it; one DuckDB version for both
  (core is on 1.5.6.0, the warehouse on 1.5.5.1); the streaming calls and the missing binds added. `AuthenticatedUser`
  stays in the warehouse (D17): `Database` (its constructor, `connect` and `close`) and `Conn` call it today, so the
  module gives the warehouse a place to register its function, bind and forget its principals and add its session
  macros, and names none of them.
- **8d, the Arrow-backed batch:** `Batch` gains an implementation backed by the chunk's Arrow buffers behind today's
  accessor; `ArrowWriter` frames such buffers as they are (the one writer that changes, which the design records
  against the 2026-10-26 ruling); the other writers read through the accessor. A column DuckDB exports narrower than
  the answer's type (a 32-bit integer for Pure's Integer) is widened in bulk, as a writing step, never a change of
  value. DuckDB's Arrow options pinned per session (`arrow_output_version`, `arrow_lossless_conversion`,
  `produce_arrow_string_view=false`). **A timestamp is an open decision (D20):** lite's DuckDB dialect writes two
  types. A `TIMESTAMP` column's chunk holds microseconds (`tsu:`, `HOMEWORK.md` 3); a `TIMESTAMP_NS` column's
  (`sql/dialect/DuckDb.java`: a literal with a digit past the microsecond, the finest precision) holds nanoseconds
  and needs no conversion (read from the dialect; its export to be run on the pinned library in 8a). The answer today
  is `timestamp[ns, UTC]` for both (`result/ArrowWriter.java`, `TimestampNanos`; register S125, "pending the user's
  ruling"). Framed as they are, the buffers give a unit per column, which changes a `TIMESTAMP` answer's schema;
  converted in bulk, a `TIMESTAMP` is a multiplication in Java (which the writer does a cell at a time today,
  refusing an instant outside the 64-bit nanosecond range); a cast changes the SQL. The old plan's decision 5 (the
  slot's unit) was never ruled, and its section 2 (row 6) read every such conversion, the widening above included,
  against tenet 2 of the six and `WriterCarriageGuardTest`: the user rules that reading with D20.
- **8e, the connector:** `DuckDbConnector.ownSessions()` gives sessions on the binding (the seam MongoDB's connector
  uses); kept in-memory databases go through step 6's keeper. No class of the product opens `jdbc:duckdb` (a guard);
  `duckdb_jdbc` leaves the product's driver list (it stays in tests only where 8a shows no shared database).
- **8f, the native library ships with the server (D18):** the server's one jar no longer runs alone. Recommend: the
  library beside the jar by default, `--duckdb-library` to override, never unpacked from a jar; `Enable-Native-Access`
  in the manifest; the launchers that start the server today (`query-store/test/lite-server.ts`,
  `query/demo/verify.mjs`, `fixtures/saved-queries/make.mjs`) follow.
- **D17:** the binding calls C through `java.lang.foreign` downcalls, whose handles are `java.lang.invoke`'s, a
  package `REFLECTION_BANNED` bans whole in every judged jar. One class of the folder also looks methods up by name:
  `AuthenticatedUser` finds three of its own `private static` methods with `MethodHandles.lookup().findStatic`, to
  hand DuckDB as callbacks (`HOMEWORK.md` 10; its own comment calls that "no reflection"). Whether that is reflection
  in the user's sense is theirs to say. Recommend: (i) the moved module outside the judged jars, as the warehouse is,
  with a narrow ArchUnit rule of its own (only `java.lang.foreign` and `MethodHandle.invokeExact`; no
  `MethodHandles.Lookup`, no `Class.forName`, no `getDeclared*`, no `setAccessible`), never a pardon in
  `REFLECTION_BANNED`; (ii) `AuthenticatedUser` and its registration stay in the warehouse, outside that module, so
  nothing core uses looks a Java member up by name (a downcall still finds its C symbol by name, `Duck.fn`); if 8a
  finds core needs a callback after all, that comes back to the
  user. Reflection itself stays a deal breaker (the user, 2026-12-11).
- **Proof:** PCT, the corpus and core's tests on DuckDB unchanged; `arrow.same_answer` 1; `alloc_bytes_per_row` falls
  and its pin moves down (a dated note); the capped-heap test and step 4's memory row hold; 10M x 5 through the server
  near DuckDB's export (the old plan's target was 1.5 s or less).

### Later, not in this plan

Each cloud database's Arrow (Snowflake, Databricks, BigQuery, ClickHouse), each by its own measurement, once the
product opens credentialed connections; ADBC for any of them reuses step 8's batch; TLS, authentication and
compression at the server (Jetty's jars hold TLS); a Python client executing a plan remotely; HTTP/2, with TLS, as a
second protocol beside HTTP/1.1 (three more Jetty jars, two more for TLS; as run, Jetty then reports a client's close
or cancel itself, `HOMEWORK.md` 12; HTTP/1.1 and step 3's watch stay for the clients that speak nothing else, browsers
without TLS and Python's `requests` among them); Arrow Flight SQL as a door.

## 9. What the user must rule, each with the recommendation

| | When | The question | Recommendation |
|---|---|---|---|
| D1 | now | Sign off the design | Yes: nothing from step 0 on starts without it. **Signed off 2026-12-12:** "2 okay" |
| D2 | now | Step 0 as its own PR before steps 1 and 2 (the user said steps 1 and 2 are one PR; step 0 is new) | Yes: no jar and no behaviour change, so it is reviewable and green alone; steps 1 and 2 stay one PR. **Ruled 2026-12-12:** "4 yes" |
| D3 | now | `docs/decisions/standing-documents.md`: a row for this plan | Yes, one row (a rules file, so their word). **Ruled 2026-12-12:** "5 okay"; the row is that file's "Amended 2026-12-12" section |
| D4 | step 2 | The limits' numbers (section 8's table), the 64 MiB body limit and its 413 among them | P0's numbers where P0 had one, with Jetty's own threads added to the pool; 64 MiB; no minimum data rate (its spike was not clean: `HOMEWORK.md` 11), the run's deadline bounding a slow reader from step 3. **As first built in #270:** `max(8, 2 x cores)` requests that run a query inside at once (P0's handler count); `max(4, cores)` more threads for every other route (new: with the pool at P0's number alone and the limit equal to it, the control routes would have had no thread); Jetty's acceptor and selectors on top; 64 MiB a body (413); Jetty's 8 KiB of headers; 10 s to stop; the write stall as before (20 s; above 0, under 30). The transport's own refusals (413, 400, 431) are Jetty's plain text with no CORS headers: a page over the limit sees a failed request, not a 413 (to rule with the numbers: leave it, or have the routes' CORS answer them). **Measured 2026-12-12 (`HOMEWORK.md` 15), at their question "what is the expert way to do this":** on 4 processors nothing is finished faster with more than 4 queries inside (the export 140 to 170 MB a second with 4 inside, 134 with 8; the group-by 39 to 40 a second with 4 inside and 16 clients waiting, 38 with 16 inside); 8 inside takes twice the memory and twice the time for the same bytes; 16 exports at once ended the process (12.7 GB). **Recommended now, for their ruling:** (a) the default the processors, not `max(8, 2 x cores)`; (b) with it, the limit and the body's bound each a flag, because the processors are the right number only for a database that computes in this process: in front of a warehouse a query's wait uses none of them, and the default would run fewer at once than today (2 processors: 2, where P0 ran 8) until step 6 gives each database its own bound; (c) every route but `/health` under a limit, so `/health` always finds a thread; (d) the rest kept: 64 MiB (the stress suite's largest model is 10.8 MB), 8 KiB, 10 s, 20 s; the transport's refusals' CORS headers with step 6's "busy". **Their question, 2026-12-12: "For 2 should it all be configurable based on server size and connection pool config"** (section 3): yes. **As built in #270 since, for their yes:** (a) to (d) with every limit a flag and every default read from the machine or stated once (`--max-queries`: the processors; `--max-control`: the processors, 4 at least; `--max-body`: 64 MiB; `--stop-wait`: 10 s; `--write-stall` as before), the limits in force printed at the start, `/health` under no limit with two threads no limit can take (section 8's second table). The first build's `max(8, 2 x cores)` is gone. What reads the pools' config is step 6's (its brief). Not ruled until they say |
| D5 | step 2 | Jetty's logging, and a line a request. A provider of our own (zero jars) is found one of two ways, and either way code that is not ours loads our class by its name: a `META-INF/services` file (the JDK's `ServiceLoader`; one new row of `ServiceLoaderSitesTest.PROVIDERS`), or the system property `slf4j.provider` (slf4j's own `loadClass`; no row, set first thing in `main`) | The provider, by the service file: the declared route, on their word for the row; the request line on. **As built in #270, for their ruling:** the provider is found by the property (set by the module's `Main`, and by the transport's class before Jetty's first), so no row was needed to build; the request's line is on (the method, the path with no query, the status, the bytes in and out, the milliseconds). The recommendation stands: the service file, if they give the row; the property stays if they would rather not. **Their question, 2026-12-12: "3- which guard trips and why"**: `ServiceLoaderSitesTest.PROVIDERS` (section 3). **Ruled 2026-12-12: "For logs your pick"** (section 3): the session's pick is the one recommended, the service file. Built in #270: `core/src/main/jetty/META-INF/services/org.slf4j.spi.SLF4JServiceProvider`, the row in `PROVIDERS` with its dated note, the property and its installs gone, `TransportLogTest` |
| D6 | step 3 | The run's deadline, and what it covers. As proposed it runs to the answer's last byte, so a large answer still being read at the deadline is cut: against the reason P0 took no response timeout (the old plan's decision 9, accepted: "no response timeout (the JDK's caps the whole response, which would cut a long download)"). The other readings: the deadline ends at the answer's first byte (the query's computing alone), which leaves a reader that is slow but never stops holding its database for as long as it likes, as today; or two bounds, a short one to the first byte and a long one to the last | A flag, `--run-deadline`, default 10 minutes, refused at 0, covering the whole answer: a kept database serves one request at a time, so a bound a slow reader cannot outlast is what keeps the others' wait bounded, and a client that needs a longer download is given a longer deadline, not none. Their word on what it covers and on the number, together |
| D7 | step 3 | A run's entry takes its control (a deadline and a stop), beside "a run takes data from its caller" | Yes: it is data the caller sets, exec reads it, it decides no value; the guard's note names this design |
| D8 | step 3 | A client that half-closes its connection while waiting counts as gone | Yes on plain HTTP/1.1 (no client of ours half-closes); revisit with TLS and HTTP/2 |
| D9 | step 3 | What a stopped run answers on lite's door before its first byte | A named error kind for each reason; the statuses proposed at the step, with upstream's read for the other door |
| D10 | step 4 | A read on PostgreSQL inside a transaction, which its driver's cursor needs | Yes, as a named case of A3, if the homework finds no other way |
| D11 | step 5 | A CSV route | Not now: no client asks for it; the writer stays |
| D12 | step 6 | Closing an idle kept in-memory database (against "No eviction"); one written to; the cap; the two answers a database made again can move (PR #217's ask 7: a setup that is not repeatable, a setup that fails when run again) | Close and rebuild from its load; never one written to; idle 10 minutes, a cap of 64 (numbers theirs); the two setup cases run on legend-engine first, then brought as tests whose answers move, with a register row where one differs |
| D13 | step 6 | The "busy" answer on lite's door, and a bound on the wait for a kept database that is lent (#165's record: such requests "take turns, as on main") | 503 with `Retry-After`, after a short wait whose number is theirs; a named answer a client can retry, not P0's 30 s refusal as `internal` |
| D14 | step 6 | PR #217: adopt the contributor's design, or build this plan's keeper | This plan's keeper (one for every host, no jar), with #217's measurements and idle close; one recommendation per ask at the step |
| D15 | step 7 | The end-of-answer status on lite's door | #171's: a JSON closing field, an Arrow trailer after the end marker; a failed answer also cut |
| D16 | step 8 | Go or no-go on DuckDB through its C library, on 8a's findings | To be recommended from the findings |
| D17 | step 8 | Where the C binding lives under `REFLECTION_BANNED`, and its one class that finds its own methods by name (`AuthenticatedUser`, the warehouse's callbacks): is that reflection in their sense | Outside the judged jars, with its own narrow rule (downcalls alone, no Java member looked up by name); that class stays in the warehouse |
| D18 | step 8 | Shipping DuckDB's native library with the server | Beside the jar by default, a flag to override |
| D19 | now, from step A's audit and the baseline | The scorecard's concurrency row (`arrow.concurrent_x100`: four requests at once, their time over the same four one after another, times 100; 100 is a server that answers one at a time) reads 50 to 56 on GitHub's runner against its limit of 57 (pinned at 50, with 15% of room). **The baseline (`HOMEWORK.md` 13) says why:** that runner has 4 processors on 2 cores, a request is one thread's work, and the raw JDBC read with no server reads 52 and 58 there, the second above the product's own limit, so the gate sits on the machine's floor; and the ratio should rise as the read gets cheaper (DuckDB's Arrow export reads 58 to 63 in the container and 69 and 75 on the runner while moving six to eight times the rows), so step 8 would be likely to fail it by succeeding | **Ruled 2026-12-12: (b), reported and not gated.** The user, shown section 6's last table, whose row for this ratio says "none; stop gating it": "Agree with table" (section 3's last entry). Asked first the same day: "6 what is the concurrency row do", then "What does the number in the concurrency row mean" and the question that became the baseline. The three ways put to them: (a) keep it gated, pinned at the old plan's target, 60 (its limit 69); (b) report it without a gate, as speed is; (c) leave it, and accept a nightly that can go red on noise. **Recommended since the baseline: (b)**, with what the row guarded asked without a clock by step 2's test (a second request finishes while the first is held), and rows a second at four at once reported beside its floor (D24). Until the baseline the recommendation was (a): against a floor of 52 to 58 a limit of 69 has room today, and none once step 8 lands. The gate comes off in a PR of its own, as step A's did for speed |
| D20 | step 8 | A timestamp column when DuckDB's buffers are framed as they are: a `TIMESTAMP` column gives microseconds and a `TIMESTAMP_NS` column nanoseconds, and the answer today is `timestamp[ns, UTC]` for both (the old plan's decision 5, never ruled; register S125 pending); and the old plan's reading that any such conversion, a widening included, is against tenet 2 of the six and `WriterCarriageGuardTest` | Step 8 moves no answer: the writer converts in bulk what it converts a cell at a time today, with today's refusal outside the nanosecond range; the unit itself stays its own question, ruled with S125, with 8a's cost of the conversion beside it |
| D21 | step 3 | The cancel is called from a second thread: against Q4 ("no queue, no second thread", ratified 2026-10-18) and outside the run wall's rule 3 (a thread's scope) | Yes, named in both: the second thread carries no row, sends no statement and only signals the driver; the run's thread still does every read and write |
| D22 | now | This design stands as the signed-off page #165's record asked for, in place of a page of P0's own (`docs/designs/2026-12-07-arrow-data-path-p0.md`) | Yes: P0 as built stays recorded in the old plan's sections 3 to 5, and this page carries the reason for decision 9's drop and what replaces P1 to P6. If they want the P0 page too, it is a small follow-up. **Ruled 2026-12-12:** "7 okay" |
| D23 | now, with the sign-off | Against the words of 2026-12-09 ("A bounded queue that answers 'busy, retry later', per-database limits and a separate pool for control routes are wanted, together"): control routes are kept answering by a limit on data routes in one pool, not a second pool (step 2); "busy" comes at step 6, not together with it; the per-database limit is one request at a time for a kept in-memory database, and none of its own for a file or server database until its connections are kept | Yes: one pool with a limit reaches the same end by a setting, with no second pool to size; "busy" waits for the keeper that makes it true. **Ruled 2026-12-12:** "8 okay" |

| D24 | now, from the baseline | What each measure should be in the new version: section 6's last table, proposed from the floors measured beside each. Its three choices: a request within 2 times DuckDB's own Arrow export in the same run, and half its rows a second at four at once (both reported as ratios to a floor measured beside them, in place of the speed and concurrency rows, at step 8); a new gated row for memory outside the heap once step 4 pins it; `/health` within 100 ms while the data routes are full, held by a test without a clock | **Ruled 2026-12-12: as the table has them.** The user: "Agree with table" (section 3's last entry). A number here is a target a step reports against, not a pin: a pin is set from that step's own runs and moves only down |
| D25 | step 0, from its audit | Does the transport's call into the server count on the one-seam scoreboard? Step 0 hands the server's routing to its transport as a method reference (`transport.bind(this::handle)`), which `OneSeamScoreboardTest` does not follow, so no pin moved. Written as a class, the same call is counted as one more call into the `Routes` hook from outside its place: `Routes` 3 to 4, the door's input 5 ways in to 6, the totals 164 to 165 (ruled seams), 318 to 319 (raw) and 315 to 316 (method level). The audit holds the PR on this: the pins move up only on the user's word, and a call the guard cannot see is not theirs to wave through | Not counted, and said so in the scoreboard's own comment: the call is the request arriving at the door, the one the JDK's server made into `LegendHttpServer` before step 0 (uncounted then, being the JDK's); nothing about who is asking is decided by it. The other answer: count it, the handler written as a class and the four pins raised by one on their word; step 2's adapter then inherits either answer. **Widened by step 2 (#270):** the module's `Main#main` calls the core's entry, `LegendHttpServer.launch`, the call the JVM made into `LegendHttpServer.main` until now (uncounted, being the JVM's). This one the scoreboard sees, and refuses: it counts once for each hook `launch` reaches (`Mount` 1 to 2, `Routes` 3 to 4, `MountProvider` 3 to 4; the totals 164 to 167 and 318 to 321; a new chain end, `LegendHttpServer#launch`; `MountProvider`'s ways in 0 to 1). No pin was moved; two of the scoreboard's tests are red on #270 until the user rules. The two calls are one question: the server started, and handed each request, by the module that carries it. The answers: **(a)** the door's entry, not counted: both calls written so the guard sees them (the handler as a class), and listed in the guard by name as the door's two entries, every other call still counted (recommended: neither chooses anything by who is asking, both were the JDK's and the JVM's before, and counted they could never reach the goal's zero); **(b)** counted: the pins up by 4 in all (164 to 168, 318 to 322) on their word; **(c)** `main` back in the core, which then finds the module's transport by `ServiceLoader`: one new site and one provider row, against the design's "looks none up", and the request's call still needs (a) or (b). **Ruled 2026-12-12** (section 3's last entries): "1 - option a". Both calls are written so the guard reads them (the server's handler a class, `LegendHttpServer$Entry`) and named in `OneSeamScoreboardTest.DOOR_ENTRIES`, a pinned, exact list (a hook type, the call as written, the method of the door it enters): a call on a row is in none of the counts, a row no call matches fails, a call on no row is counted. No pin of the calls moved (164, 318, 315). The ways into the door's input: 5 at step 0; 4 at step 2, where the edge's own `main` is deleted and the module's `main`, which starts a server now, is a named entry and no counted way in (a drop the entry's label decides, pinned with their word beside it; `Mount`'s and `Routes`' own ways in 2 to 1 by the same) |
| D26 | now, before steps 1 and 2 | The server choice, revalidated at their asking (section 3; section 6's table; `HOMEWORK.md` 14): does Jetty's core stand | Yes. What would change it: one jar wanted above everything else (Tomcat, with the wait and the body's bound written by us and the servlet API aboard), or HTTP/2 wanted without three more jars (Undertow, on eleven). **Ruled 2026-12-12:** "Jetty yes" |
| D27 | now (found by D4's measurement) | A short query on a DuckDB file can fail when requests overlap (`HOMEWORK.md` 15 (c)): about 1 to 5 in 100 at 4 at once, each a 500 ("Unique file handle conflict"), on the JDK's server as on Jetty; none with one connection to the file held open, and the same queries then finish 15 to 35% more a second. Step 6 as planned keeps in-memory databases and leaves a file's database opened anew for every request. When is it fixed, and how | Keep a file's database open across requests, in step 6, under the one keeper and its idle close; never a retry (invariant 4). The part that is theirs: a kept file is one no other process can open to write until it is let go (DuckDB's lock), where today it is free between requests; and whether to bring that part of step 6 forward, as its own step after steps 1 and 2, since the failure is on main today |

Ask once, at the step's natural checkpoint, every open decision of that step together, each with its reason
(`AGENTS.md`, "Asking the user"). Escalate unmerged: any test whose answer moves, any new difference from upstream, a
pin of `OneEqualityLedgerTest` or `OneSeamLedgerTest` rising, a known red.

## 10. How to work

- **Your branch:** start from `origin/main`. Steps A and B are separate PRs: A is code (tier 2, `core/`), B is the
  design (tier 2, `docs/designs/`), which landed on the user's word (their sign-off, 2026-12-12).
- **The loop** (`AGENTS.md`, "The dev loop"): focused targets here, everything else in a draft PR's CI (about 10
  minutes); never push while its CI runs; labels one run at a time; an independent audit per PR from
  `tools/ci/AUDIT_BRIEF.md`, at an effort proportional to the change and at most the tier's (xhigh), started when the
  code is final, its record line
  (`independent-audit sha=<40 hex> tier=2 effort=<effort> verdict=<pass|fail> design=docs/designs/2026-12-11-serving-path.md`)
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
  jar needs Maven Central (`repo1.maven.org`) allowed by your environment's network. A scratch program run with plain
  `java`: unset `JAVA_TOOL_OPTIONS` first, and pass `--enable-native-access=ALL-UNNAMED` with DuckDB's driver.
- **A spike** is a scratch program or a local diff, run, recorded in `HOMEWORK.md` with its program in `probes/`, and
  never committed to the product. Run it before its step's code, not after.

## 11. Progress

| Step | PR | State | Date |
|---|---|---|---|
| Design and plan, first draft | (branch `claude/sweet-mendel-0cnjcc`) | superseded by the second draft | 2026-12-12 |
| A. The speed row reported, not gated | #252 | **merged** as `c4513ae8df`, on the user's word (CI green; the audit passed, two rounds, no must-fix) | 2026-12-12 |
| B. Design and plan, second draft | #255 | **merged** as `c102f31eda`, on the user's sign-off (2026-12-12); its audit's first round failed on the text (two must-fix, fixed), its second passed (four should-fix, fixed), and its third, which the user allowed, passed on the signed-off head (three should-fix: one fixed there, two left for the baseline's PR, each in a file whose change no audit carries across) | 2026-12-12 |
| The baseline: every measure beside its floor, and the targets proposed (the user's question, section 3) | #261 | **merged** as `100ee17cca`, on the user's word ("Agree with table", 2026-12-12: D24, D19; CI green; its audit passed, medium, three should-fix and five nits, fixed): `HOMEWORK.md` 13, the probe and its five runs, section 6's last table; with it #255's third round's leftovers (the ruling's amendment in the sign-off line's form, the design's sentence on the open decisions, the HTTP/2 probe renamed `Http2Spike`) | 2026-12-12 |
| The concurrency row reported, not gated (D19) | #267 | **merged** as `5bfcc71919` (a PR of its own, as step A's; CI green; its audit passed, two rounds, no must-fix): the pin and its tolerance out with a dated note, the row still measured and printed; `ServerOverlapTest` asks that requests overlap without a clock, on every PR (the server's dispatch; a query path run one at a time shows only in the reported number until step 8's rows). | 2026-12-12 |
| 0. The routes on core's contract | #266 | **merged** as `98570429ad` (D2: its own PR; CI green; its audit's second round passed, xhigh, no must-fix, its one should-fix and its nits taken into #270). Its audit's first round (xhigh) found the refactor sound in every run and failed it on one question that is the user's: whether the transport's call into the server counts on the one-seam scoreboard (the pins are unmoved because the server hands itself over as a method reference, which the scoreboard does not follow; written as a class the call counts as one more into the `Routes` hook from outside its place). Put to them and ruled ("1 - option a", section 3; D25): the server hands its transport a class, the scoreboard reads the transport's call and names it as the door's entry (`DOOR_ENTRIES`), and no pin moved. The audit's other findings are fixed. It moves no row of the baseline: the card's timing rows before and after are in the PR | 2026-12-12 |
| The server choice revalidated (the user's question, section 3) | #269 | four servers under the same checks, each limit set with classes the server ships (`HOMEWORK.md` 14, `probes/Bake.java`, `servers/`): Jetty passes every check but the client that leaves, which none of the four passes, on 5 jars; Undertow is the nearest, on 11; Tomcat (2 jars) has no wait that holds no thread and no bound on a body; Helidon never cuts a stalled reader and its virtual threads are held by native calls. Reported to the user, who answered "Jetty yes" (D26). **Merged** as `4a6f8c6039` (CI green; its audit passed, two rounds, no must-fix) | 2026-12-12 |
| 1 and 2. The wall, and Jetty | #270 | draft, stacked on step 0 (#266): built (stopped for the revalidation, gone on at the user's "Jetty yes"). The module `//core:jetty_transport` is the only code naming Jetty or slf4j; the core names no transport (`JdkHttpTransport`, `WriteStall` and every `com.sun.net.httpserver` import gone); the limits each a setting with a test (`TransportLimitsTest`); the jars wall in `tools/deps`. The server's and the edge's tests, the scorecard and every guard run pass. The one-seam question is ruled (D25: "1 - option a"): the module's `main` and the transport's call of the routes are the door's named entries (`DOOR_ENTRIES`); no pin of the calls moved, and the ways into the door's input fall 5 to 4 (the edge's own `main` is deleted; what starts a server now is a named entry). PR #165's probe on Jetty: `/health` 2 to 5 ms in every scenario (24 s before, with the handlers full); first byte 323 ms; a stalled reader cut and its database let go 20.1 s after it stopped. What a client sees change is accepted ("4 - okay"; `STEP2_WIRE_CHANGES.md`: no status and no body; framing alone). The limits' numbers measured (`HOMEWORK.md` 15: on 4 processors nothing is finished faster with more than 4 inside, and 16 exports at once ended the process) and rebuilt on the user's question ("should it all be configurable based on server size and connection pool config"): each a flag, each default read from the machine, `/health` under no limit. The logging provider is found by its service file (D5: "For logs your pick"). Open with the user: their yes to D4 as built, and D27, a defect of today's server the measurement found | 2026-12-12 |
| 3. A deadline and a cancel | | | |
| 4. Cursors | | | |
| 5. Every format streamed | | needs step 0 only. PR #259 (the contributor's, draft, 2026-12-12) builds JSON's streaming on both doors from #171's order of work: section 4 | |
| 6. Kept databases, "busy" | | | |
| 7. The end of an answer | | | |
| 8. The batch seam, DuckDB by C | | 8a may start any time; the rest waits on D16 | |

## 12. Traps already found

- A DuckDB file is opened and closed once a request, and where short queries on it overlap about 1 to 5 in 100 are
  refused with a 500 ("Unique file handle conflict: Cannot attach ... is already attached"): seen at 4 at once, never
  at 1, 2, 8 or 16, on the JDK's server and on Jetty; none with a connection to the file held open (`HOMEWORK.md` 15
  (c); D27). A load test of short queries on today's server will meet it.
- Arrow's Java library loads Jackson with its first schema; without `--add-opens` its import fails; DuckDB JDBC's
  `arrowExportStream` accepts only Arrow's own allocator (it looks the Arrow classes up by name). None of this is used.
- The Arrow C stream read by hand needs every buffer length worked out from the format and checked; the warehouse's
  binding does the layout from DuckDB's own chunk conversion, so step 8 reuses it rather than `Hand.java`.
- The edge's `ARROW_IPC` answer is `Content-Type: application/json` with `x-legend-response-format: FormatNotSet` on
  purpose (upstream's headers). Do not "fix" it.
- The scorecard's timing rows gate on Linux x86-64 only; they follow the machine's cores (step A's log entry); first
  byte has the least room on a small machine, concurrency on GitHub's runner.
- `fetch` cannot read HTTP trailers; an HTTP/1.0 client gets a whole answer; the 64 KiB hold keeps early failures proper
  HTTP errors, and `ArrowWriter`'s flush after each batch would commit a Jetty response without it.
- Jetty's idle timeout counts a computing handler as idle, before its first write and between two, and reports it to
  a failure listener (`HOMEWORK.md` 9): never read that as a client gone. Jetty does not report a client that left
  until something is written (`HOMEWORK.md` 8); Jetty's own threads come out of the same pool as the handlers'.
- Jetty's minimum response rate cannot tell a slow reader from a query that is slow to produce (`HOMEWORK.md` 11): do
  not turn it on, in either form.
- A capped heap does not see a driver's native memory (`HOMEWORK.md` 6). Measure the process.
- A DuckDB streamed result lives on its connection: a statement sent on that connection meanwhile ends it.
- An in-memory DuckDB, SQLite or H2 database has one connection today; the user does not want several readers on one
  (section 3). Do not bring back the 30 s wait or a connection per read, and do not spool an answer (step 6's
  bounded wait answers "busy" by the user's ruling, D13: a different thing).
- The warehouse's binding is not downcalls alone: `AuthenticatedUser` finds its callbacks by name (`HOMEWORK.md` 10).
  It does not move with the binding (D17).
- A statement's door refuses a thread that is not inside a run (`RunScope`, rule 3): the cancel is not a statement and
  must not go through one (D21).
- DuckDB's JNI copy and the C binding's copy are two engines in one process (step 8a).
- `JavaEvalLedgerTest` names server files one by one; the closure tests name jars one by one; `ServiceLoaderSitesTest`
  pins every site: every add or remove there is a dated note, and a list that grows is the user's word.
- The product opens no credentialed connection: nothing here may assume a cloud database on the path, and a pool's key
  must carry the identity the day one is.

## 13. Starting a session on this plan

What to tell a fresh session, from any account (the user pastes it), once the design is signed off:

```text
You're picking up "the serving path" in neems2/legend-lite: making lite's server carry query answers fast and safely.
In short: the server's routes on a contract of core's own, Jetty's core as the one HTTP transport behind a dependency
wall, every run with a deadline and a cancel, every answer read as a cursor and streamed in every format, kept
databases bounded with a "busy" answer, an end-of-answer status, and DuckDB read through its C library (the
warehouse's binding) with no JDBC and no reflection.

Read AGENTS.md first, as always, then:
1. docs/records/serving-path-2026-12-11/PLAN.md: start here, and read it whole before doing anything.
2. docs/designs/2026-12-11-serving-path.md: the design, one page.
3. docs/records/serving-path-2026-12-11/HOMEWORK.md and probes/: the measurements behind it.

Then take the next step in the plan's progress table (section 11), as its brief in section 8 says: its spikes first,
a draft PR, CI and the independent audit as AGENTS.md says. Bring me that step's open decisions (section 9) together,
each with your recommendation, at its checkpoint. Don't post on issues or on other people's PRs, and don't push to
main, without my word. Keep the progress table up to date as PRs land.
```
