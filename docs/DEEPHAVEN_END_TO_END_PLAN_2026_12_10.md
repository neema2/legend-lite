# Deephaven and DataCube, end to end: the plan (2026-12-10)

**Status: PROPOSED for the user's ruling, 2026-12-10. Nothing new is built until the user rules.** It replaces
docs/DATACUBE_ENGINE_AND_DEEPHAVEN_PLAN_2026_11_17.md (proposed, never ruled), whose decisions P1 to P7 are answered
here in the light of `main` as of 8348b1f9. It keeps every ruling the user has already made: the run side
(docs/DEEPHAVEN_RUN_SIDE_2026_11_16.md §13), the deployment (docs/DEPLOYMENT_DESIGN_2026_11_14.md §13) and the order
of phases (the same document, §15.7). Where a ruling stands, this plan says so and asks nothing. Where `main` has changed
the ground under a ruling, it asks only about the mechanics.

What prompted it (the user, 2026-12-10): `main` has moved a lot; Deephaven has released its protocol definitions
under Apache 2.0; there is now a credible path to `main`; and CI has 500 concurrent jobs, so smaller PRs can land in
parallel.

## 1. Where things stand (each fact read, not recalled)

**On `main` (8348b1f9):**
- **Lite API v1** landed with #118 (2026-11-19). Its operations are `model/check`, `model/elements`, `query/parse`,
  `query/print`, `query/type`, `query/plan` and `query/run`. `query/plan` answers the whole execution plan
  (`{"plan": PlanJson}`). It has one error shape, three bindings (the tab, Python, the Java server) and one conformance
  suite.
- **DataCube reads that whole plan but runs one statement of it.** `gridPlan` (datacube/src/lite-planner.ts) keeps the
  answer's statement, its columns and its parameters. It refuses by name a plan with steps before its answer (a
  `sequence`, `keyed` or `constant`). Full plans run only for outputs, snaps and Query/Studio (`runPlan`,
  `runPlanRows` in plan-runner.ts).
- **DataCube's engine contract never landed.** The branch `claude/datacube-engine` (idle since 2026-11-14) holds
  engine-contract.ts and tab-engine.ts; `main` has neither. Lite API v1 covers part of what the contract had (type,
  query, parse, print, elements). It does not cover `addSource`, `describe`, `drop`, `write`, `bindSecret`,
  `capabilities`, handles or `cancel`. Lite API v1 §7a puts a page's own data (files, remote mounts, snaps) out of its
  scope.
- **No live data on `main`.** "Live" there means DataCube's live/snap toggle.
- **The plan format is at version 62.** No node kind was added after 51: sequence, tdsResult, keyed, update, check,
  effect, load, constant.
- **`SqlSource.VarSetPlaceholder` is gone** from the product's SQL tree (E-P5). Plan version 48 removed every release
  from plans ("no session table is made or dropped").
- **TENET_CHARTER A3 on `main` lists three cases** (keyed regions, planned branches, declared read-backs) and says
  "Nothing else is allowed". The user's ruling of 2026-11-16 ("every request a runtime sends is one the plan
  declares; the runtime chooses only when") is on this branch's copy of A3, not yet on `main`'s.
- **Deephaven on `main` is grammar only**: the connection's section, its composer and its JSON. There is no dialect,
  no runtime and no lanes.
- **The ingest, deployment, data product, Kafka, drop-location, simulated-source and EMA work is not on `main`.**
- **CI:** open a draft PR at the first commit worth checking; never push while its run is going; labels are one-shot
  (`run-heavy` for a change to core, the planner, a dialect, exec or the build); Bazel's exit code judges; a PR never
  adds a known red.

**On `claude/deephaven-3-browser` (main merged in, b93f4bd93b; tests being re-run):**

| Area | What is built | Size over `main` (lines added) |
|---|---|---|
| Deephaven dialect and wire (core) | the batch of table operations, formulas, DDL for input tables, the declared-type check, the wire messages, the run side's steps as bytes | about 7,600 |
| Ingest (core) | the Lakehouse ingest grammar, `IngestPlanner`, topics | about 2,100 |
| Deployment (core) | the `Deployment` element, `DeploymentPlanner`, the fixed loader | about 1,000 |
| Data product, connections, EMA (core) | their grammar and composers | about 1,100 |
| The stress corpus's milestoning | the generator's filters; 94-fanout-services.pure regenerated | about 33,000 (generated) |
| engine-client | the TypeScript Deephaven session, held tables, live reading, the tab's live DuckDB | about 3,500 |
| DataCube source | Deephaven grids, the server base, live grids, live in the tab | about 4,200 |
| DataCube tests and demos | the trading desk, the market world, the server lanes, benchmarks | about 14,900 |

Twelve register rows travel with this work, as slug files under docs/register/: ema-moving-average,
lakehouse-ingest-grammar, ingest-read-modes, ingest-function-dataset, batch-milestoned-columns, ingest-column-types,
batch-milestoned-digest, deployment-element, data-product-shape, drop-location-connection, simulated-source-connection
and check-on-connect. There is also one change to S48.

**Deephaven's licences (read from deephaven-core, cloned 2026-12-10):**
- **Apache 2.0, each with its own LICENSE:** `proto/proto-backplane-grpc` (since 2af7f712, 2026-11-02; first released
  in v42.9 on 2026-11-11, also in v43.0 and v43.1), the Python client (`py/client`, `py/client-ticking`), the Go, C++ and
  R clients, `grpc-java` (the server's gRPC transports), `Container` and `style`.
- **Still under the Deephaven Community License (DCLA):** the server, its scripting API, the Java client
  (`java-client/*`) and the web client (`web/client-api`).
- **Our pin is 42.7**, a release from before the protocol definitions became Apache.

**What of Deephaven's we take today:** nothing is in the repository and nothing we ship carries it.
- The tests fetch the pinned server's tarball from Deephaven's GitHub release (`tools/deephaven/deephaven.bzl`,
  testonly).
- They also fetch 42.7's proto jar and read it as a zip, to check our wire table against (`@deephaven_proto_jar`).
- Our wire (`com.legend.deephaven`, engine-client's deephaven*.ts) is our own code, written from the definitions.
- The browser loads Deephaven's JS client from the user's own server at run time and never bundles it.
- Our loader (`legend-loader.groovy`) and the desk's scripts run inside the server and call its API.

## 2. The target, end to end

A model in Pure declares everything: the sources (Kafka topics, files, a simulated feed), the ingests that make tables
from them, the deployment that places tables on a target (the tab's DuckDB, a Deephaven server, later the lake), the
data products that publish them, and the queries.

- **Lite plans every query once.** The plan is data: SQL, or for Deephaven a batch of table operations as bytes, with
  the steps around them.
- **A runtime runs the plan as written** and chooses only when (A3 as the user ruled it). There are three runtimes:
  the tab's TypeScript, Java's exec, and Python.
- **DataCube talks to lite API v1 only.** It sends Pure and gets back typed rows, a window of them, or a live
  subscription. It never sees which database answered.
- **On Deephaven, a grid's base is the query's `let`**, made once as a kept table named by the hash of its
  definition. Every grid over it reads that one table, and the server keeps it current.

The phases keep the user's order of 2026-11-16:
1. v0, the Deephaven run side and the desk;
2. the Java runtime, for PCT on Deephaven;
3. materialized views;
4. data products served;
5. production readiness;
6. the lake and history, last.

Python comes later.

## 3. Decisions for the user

Each decision gives the options, what each costs, its downsides, and what I recommend and why. **R** marks a decision
already ruled, where only the mechanics are asked.

### D1. How the work lands: small PRs cut from the merged branch

**RULED 2026-12-10** (the user: "D1 okay"): (a), about twelve small PRs in §4's order.

The branch now holds about 20,000 lines of hand-written work over `main`, across eight areas, plus about 33,000
generated.

- **(a) Recommended: about twelve small PRs** (§4), each a branch off `main` holding one slice, opened as a draft at its
  first commit, with independent ones in parallel.
  - *Pros:* each review is small enough to be real; a red run blames one slice; 500 jobs make parallel runs cheap; the
    grammar and planner slices (no Deephaven server) can land within days.
  - *Cons:* cutting slices is work. Each slice must build and pass on its own, so a test or guard pin shared between
    slices moves in the slice that first needs it.
  - *Downside:* the dependency order (§4) must hold, or a slice lands on a missing base.
- **(b) One PR of the whole branch.**
  - *Pros:* no cutting.
  - *Cons:* about 53,000 lines in one review; one red test holds back everything. Against the new CI guidance and
    against this repo's landing rule that "a landing of more than one change ... always goes through a PR".
- **(c) The old P1: two big PRs** (DataCube's contract, then Deephaven).
  - *Cons:* the contract branch is a month behind and partly replaced by lite API v1 (D2). It has (b)'s problems at
    half the size.

The merged branch stays as the source the slices are cut from and as the integration witness: the desk runs on it end
to end until its last slice lands.

### D2. DataCube's road to every database

- **(a) Recommended: grow lite API v1. A grid runs the whole plan.** `gridPlan`'s refusals go; a plan with steps (a
  pivot's keys, a kept base, a load) runs through the one runner (plan-runner.ts) on the grid's database session, and
  the grid reads its answer's rows. This is the old amendment A (P2), now on `main`'s API instead of the unlanded
  contract.
  - *Pros:* one road for every database (G1); Deephaven needs no road of its own; dynamic pivots on any database stop
    needing special handling.
  - *Cons:* it touches DataCube's planning and running core, so DataCube's lanes and the bundle budgets must be
    re-measured.
  - *Downside:* lite API v1 is `main`'s shared API, so its owner must agree to the change.
- **(b) Revive `claude/datacube-engine`'s contract** and merge a month of `main` into it.
  - *Cons:* two APIs doing one job (the contract and lite API v1), against G1; about 27 known conflicts before `main`
    moved again.
- **(c) Keep Deephaven on its own grid code** (deephaven-grids.ts, server-base.ts, live-in-tab.ts, as on the branch
  today).
  - *Pros:* already built.
  - *Cons:* a second road, exactly what the user questioned on 2026-11-16 ("did we do the plan correctly if we need a
    special runner for only this plan?"). It never lands as is.

### D3. Which of the old contract's missing operations to build

Lite API v1 does not have: `capabilities`, `cancel`, `describe`, `drop`, `write`, `addSource`, `bindSecret`, handles.

- **(a) Recommended: build only what a grid needs now**, as lite API v1 operations with conformance cases:
  - `capabilities`: whether the engine follows live results and reads windows (D4);
  - `cancel`, if the live desk's measurements show a query that outlives its grid.

  Everything else waits for a consumer that needs it (lite API v1 §7a keeps a page's own data host-specific).
  - *Pros:* no surface without a user.
  - *Cons:* DataCube's direct paths for files and snaps stay host-specific a while longer.
- **(b) Port the whole contract surface now.**
  - *Cons:* the most work, and some of it has no consumer.

### D4. Live results and windows

This is the old amendment B (P3), on lite API v1.
- **(a) Recommended: three additions to lite API v1, refused by name by an engine that cannot do them.**
  - `query/run` takes a window and answers the window's rows, where they start, and the total.
  - `follow` keeps a run's result current.
  - `onChange` says when a followed result changed, ended, or could not be followed.

  The tab's DuckDB (re-running) and Deephaven (pushing) implement them first. Java and Python refuse until their
  runtimes come.
  - *Pros:* the live grids already built on this branch (`LiveReader`, `executeWindow`, `GridRows.live`) move behind the
    API with their behaviour unchanged; the conformance suite says which engine does what.
  - *Cons:* "live" means different things underneath: DuckDB re-runs whole queries on a change, Deephaven updates
    incrementally. The API hides the difference in mechanism but not in cost.
  - *Downside:* lite API v1 grows three operations, and its owner rules them.
- **(b) The tab only, outside lite API v1.**
  - *Cons:* a second API for live grids.
- **(c) Re-run a query on a timer.**
  - *Cons:* polls and fetches what the server already pushes; the big grids would not fit.

### D5. (R) A grid's base on Deephaven: a kept table named by its definition's hash

**Ruled 2026-11-16:** "every kept table is a planned step"; "a grid's base written as a `let`, the planner's, kept as
a step on Deephaven"; "declared verbs: create if it does not exist and drop, a session table named by its definition's
hash". The packed steps inside one statement (built on the branch, never landed) are deleted as ruled.

**What `main` changed under it, and the mechanics I propose:**
1. **How a later statement reads the kept table.** `VarSetPlaceholder`, which P4 relied on, is gone.
   - *Proposed:* a new `SqlSource` variant, a table an earlier step of the plan made, named by its identity. Every
     dialect writes it or refuses it by name. Only Deephaven writes it at first: a reference to the step's export.
   - *Alternative:* the base as an ordinary named table. *Cons:* ruled out on 2026-11-16 ("why not a named table, real
     or pretend", RUN_SIDE §5.4).
2. **The new step kind.** Make-unless-held is a new node (plan version 63), not `Load`, whose skip-if-held cadence
   belongs to the test door. Every plan reader runs it or refuses it by name: the tab's runner runs it; Java's and
   Python's refuse until their runtimes.
3. **The drop.** Plans carry no release since version 48. The ruled "drop" verb is declared in the plan as the step's
   own drop request, and the runtime chooses when to send it (A3 as ruled: when a table's lifetime ends).
4. **A3 on `main`.** The user's sentence replaces the three-case list when the Deephaven slice lands. This is the
   one rule change, and it is the user's own ruling.

*Downside:* the identity guard (the cube's query shapes all planning one identical base step) must pass before anything
is built on it, as RUN_SIDE §10.3 already requires.

### D6. The wire: our own encoder, or code generated from the Apache definitions

**RULED 2026-12-11** (the user: "D6 yes"): (a), our encoder, checked against the Apache definitions. Done on the branch:
`@deephaven_proto_jar` is 43.1's (its POM: The Apache License, Version 2.0; deephaven-core's
`proto/proto-backplane-grpc/LICENSE`), and `//core:deephaven_messages_test` passes against it unchanged.

- **(a) Recommended: keep our encoder.** The planner writes the bytes (ruled 2026-11-16: "the planner writes the exact
  bytes and no runtime encodes"), in the planner and in WebAssembly, where generated protobuf code is heavy. Re-pin
  `@deephaven_proto_jar` to an Apache release and keep checking our wire table against it.
  - *Pros:* no new dependency in core or the wasm planner; it closes licence question 1 (DEEPHAVEN_START_HERE) for the
    definitions.
  - *Cons:* about 370 lines of message table kept by hand, checked by a test.
- **(b) Generate Java and TypeScript from the vendored definitions.**
  - *Pros:* the real schema, no hand table.
  - *Cons:* protobuf-java in the planner (core avoids dependencies; TeaVM support uncertain); generated TypeScript grows
    the bundles past their budgets.
- **Either way, the Java runtime (D9) uses generated gRPC stubs**, on the exec side only, where a dependency is fine.

### D7. The server's pin: 42.7 to 43.1

**RULED 2026-12-11** (the user: "D7 yes but do we need own PR or we just need to do it as part of this work? Nothing on
main yet"): on the branch, before any slice is cut, so every slice lands on 43.1 and slice 7 goes (nothing on `main`
was ever on 42.7).

**Tried 2026-12-11 and undone: the server stays on 42.7.** With `tools/deephaven/deephaven.bzl` at server-jetty 43.1
(sha256 855299f35e07921933723d4b147bd7c18b1f2dbca7237717b9da16655dbb8628), every page that reads rows failed: 43.1
writes some schemas with Arrow's RunEndEncoded type (type 22), which no apache-arrow JavaScript release reads (17.0.0,
the pin, through 21.2.0: none handles it in `ipc/metadata/message.mjs`). The protocol definitions are 43.1's (D6, done);
the server is 42.7 again, and the move is slice 7 once more, after one of: lite's own reader of that type in the
browser, a server setting that writes plain columns (not yet found), or an Arrow release that reads it.

- **(a) Recommended: move to 43.1 in its own small PR**, the server lanes run by hand.
  - *Pros:* the server and the Apache definitions are one release; it is current.
  - *Cons:* everything measured on 42.7 is measured again: the formula validator's allowed methods (DH33; this merge's
    Float text uses `BigDecimal.setScale(int, int)`, allowed by `java.math.BigDecimal *(..)` but not yet run), column
    types (DH16), the ticking behaviour, the desk's budgets.
  - *Downside:* a behaviour change in Deephaven surfaces as a lane failure to diagnose.
- **(b) Stay on 42.7.**
  - *Cons:* the wire table stays checked against a DCLA jar.

### D8. The licence's §4: who may define an input table's schema

The DCLA's §4 forbids letting a third party "add, define, redefine, or modify the schema for any input tables
(including source tables, or other input objects)". Internal use is unlimited. The Apache definitions do not change
this: it binds the server, not our code. Lite's ingests and deployments define the schemas of the tables they make on
Deephaven, so the question is who writes the model.

- **(a) Recommended: a deployment declares its use.** A deployment to Deephaven written by the deploying firm itself is
  internal use. One that would let another party's model define tables on the firm's server is refused by name unless
  the deployment declares a commercial Deephaven licence. It lands with the deployment slice, before any write reaches
  Deephaven (DEEPHAVEN_START_HERE open item 2 already asks for this).
  - *Pros:* the product cannot drift into the prohibited use unnoticed.
  - *Cons:* one more deployment setting.
- **(b) Documentation only.**
  - *Cons:* nothing enforces it.
- **In both cases, ask Deephaven in writing** (license@deephaven.io) the open question that remains (START_HERE open
  item 1): that a program calling the server's API or its JS client, copying none of its code, is not a Derivative
  Work. This covers our loader and the desk's scripts. It is counsel's question, not mine to answer.

### D9. Java's Deephaven runtime (PCT on Deephaven), the PR after v0 (ruled 2026-11-16)

- **(a) Recommended: a Deephaven session in `exec`** built only on Apache code:
  - io.grpc;
  - stubs generated from the Apache definitions;
  - Apache Arrow's own Flight client for the rows.

  It sends the plan's bytes as written, as the tab does. Deephaven's Java client is DCLA, so it is not used.
  - *Pros:* PCT and the corpus run on Deephaven from Java; the same plans as the tab.
  - *Cons:* about one to two thousand lines (session, exports and tickets, Arrow reading). Most PCT functions answer
    "no shape yet" at first, so the first result is a census, not a pass rate.
  - *Downside:* `exec` gains its first non-JDBC sender. JDBC's census (`JdbcSurfaceCensusTest`, "`JdbcStatements` is
    core's one sender") was written for SQL; a second kind of sender needs the user's word on where it sits.
- **(b) Java calls the tab's TypeScript** (a headless browser).
  - *Cons:* slow, and not a runtime.

### D10. Python's runtime (later, as ruled)

Read from deephaven-core: the Apache Python client ships the generated stubs (`table_pb2`, `BatchTableRequest`), and
the plan's Deephaven steps carry their `BatchTableRequest` bytes (DeephavenSteps).
- **(a) Recommended when the time comes: send the plan's bytes through the Apache Python client's own gRPC channel and
  stubs.**
  - *Pros:* no protobuf work of ours.
  - *Cons:* it depends on the client's internals (its channel and stub attributes), which are not its public API.
- **(b) grpcio with stubs we generate from the definitions.**
  - *Pros:* public interfaces only.
  - *Cons:* more code of ours.

### D11. Where the server lanes run

Today, the two DataCube server tests (`deephaven_test`, `deephaven_cube_test`) sit in `heavy_dispatch`, run by hand.
- **(a) Recommended: the `nightly_servers` heavy group** (twice a day, and on `run-heavy`), its shard map repacked.
  - *Pros:* Deephaven regressions are seen within a day; 500 jobs make it cheap.
  - *Cons:* a browser plus a server per test is slow, and a flaky lane would be reported nightly.
- **(b) By hand only.**
  - *Cons:* breakage is found late.

### D12. Answers that moved at this merge (to confirm)

**RULED 2026-12-10** (the user, item by item): 1 yes; 2 the token, "the token in the log is fine I wouldn't add even
more code to then write the translation to another log people can look it up in the java code if they need" (so (a)
without its second log: the server's log holds `LG#<n>`, nothing writes the site's words beside it, and the two
`deephaven_test` log checks look for the token); 3 yes; 4 yes; the bundle budgets yes. The `embedded.deephaven.*`
settings: five become the fixture's arguments (`--app`, `--cycle-ms`, `--heap`, `--identity`, `--server-flags`) and
leave `SystemOneEditionFinishLineTest`; `embedded.deephaven.root` stays a `-D`, pinned as every embedded server's root
is ("Yes 5 args"). And `desk_model_test` green before the slicing starts ("I think to green now so we start green"): a
shared subtree may hold a raise's site again (`SharedSubtrees`), so the Black-Scholes formulas are short.

1. **A Float's text on Deephaven** follows `main`'s six-decimal rule (S311), which `main` applied to every database.
   This is only for a Float made text inside a query: `toString()`, `format`'s `%f`, and a relation's text. A value in
   a row, a comparison or a grid is untouched, because the grid shows the number the result writer writes.
   - Checked so far: in plain Java on the rule's cases, and against DuckDB's own rounding on ties (0.0078125 is
     0.007812).
   - The `deephaven_test` lane's `toString()` case holds hard-coded texts. Its column of thirds moves (33.333333333333336
     becomes 33.333333); every other text it holds is unchanged. The new texts were computed by the rule and
     cross-checked against DuckDB's own six-decimal answer.
   - Not yet checked on a server: that lane will measure Deephaven against them.
2. **A raise on Deephaven** writes `main`'s site token (`LG#<n>`), or a `fail`'s own message, inside its own error
   marker, as every database now does. `main` words a site after the run, from the plan's record of it (its kind and
   operands; a value the database computed prints as `<computed>`). This costs Deephaven something no other database
   loses:
   - Deephaven hands a client only a reference to the failure it logged, never the failure's text. So the client cannot
     read the token and word it, as DuckDB's and H2's readers do.
   - An operator who looks the reference up in the server's log now finds `LG#1`, not "Cannot divide 3 by zero". The
     value (the 3) is gone, as it is on every database since `main`'s ruling.
   - The `deephaven_test` lane's two log checks (the divide by zero and the square root) expect the message, so they
     fail on their next by-hand run until this is ruled. No gating lane runs them.
   - *Options:* (a) take `main`'s token on Deephaven too: the two checks look for the token, and the desk writes the
     plan's site words beside the server's reference in its own log, a presenter's job; (b) Deephaven alone writes the
     site's words into the formula: a departure from `main`'s rule that a statement carries no words, so a register row
     and your word; (c) the client guesses the site when the failed table's statement declares one: a guess, refused.
   - *Recommendation:* (a).
3. **`substring` on Deephaven** now gives Pure's answer: a zero-based start, and an end past the string raises.
   Before the merge, the Deephaven formula read the start as one-based, so `'USD'->substring(1, 3)` was `'USD'`
   where Pure says `'SD'`. `main`'s lowering fixed this for every database. The `deephaven_test` lane's substring case
   holds hard-coded rows, now Pure's (checked by running the same `String` methods in Java; no server run yet).
4. **`isNumeric` on Deephaven** follows `main`'s one rule (your ruling of 2026-11-17, register S370): a full match of
   a number's text, written with Java's `String.matches`. Before the merge it was legend-engine's loose test (the
   lower case equals the upper case, so `"!!"` was numeric). `acos` and `asin` answer as before, and now raise outside
   -1 to 1, as on every database. The merge first refused all three on Deephaven; the independent audit found it.

To confirm, beside the answers above:
- **Bundle budgets** rose by about 11 KB each (the line's own code above `main`'s page). Your sign-off of 2026-10-25
  covered that day's screens, not this total.
- **A guard's list grew without your word:** `SystemOneEditionFinishLineTest` now pins the six `embedded.deephaven.*`
  settings of the Deephaven test server. That guard's list grows only on your word. They are a test fixture's
  settings, like the ClickHouse and Postgres servers' beside them, not a switch on who is asking.

### D13. Materialized views, data products served, the lake: kept in the ruled order

The ruled order stands. With parallel PRs, I propose one change: write each phase's design document while the earlier
phase is building, but build nothing ahead of its turn.

Things to read when each phase starts:
- `main` already parses something of materialized views (IqParser).
- The lake's milestoning columns: batch-milestoned-columns, LAKE_IN_ID and LAKE_OUT_ID, refused today.

### D14. Deephaven's nulls are values: whole numbers held as long, floats as double (found 2026-12-11)

**RULED 2026-12-11** (the user: "I like your suggestion to simplify to long and double"): (a). **Built, with one
part deferred:** the tables lite makes hold whole numbers as `long` and floats as `double`, and a formula reads the
IR's INTEGER as a long (`DeephavenBatch.javaTypeOf`, `Deephaven.typedNull`, `scalarTypeName`, the parse and the
arg-min sentinel). Reading a user's own table whose column is narrower (an `int` where a long is read) is refused by
name, not read: the plan's types are Pure's, so the dialect cannot see a store's narrower width, and widening every
such column as it is read costs a compiled formula per column on every query (the desk reads the corpus's INTEGER
columns). That is its own step, measured, before a deployment reads a table it did not make.

**What the lanes found.** Deephaven writes a primitive column's null as a value: a byte's -128, a short's -32768, an
int's -2147483648, a long's -9223372036854775808, a float's and a double's most negative value. A value equal to its
column's null is a null on the server. The stress corpus seeds such values on purpose (OCTET -128, QUANTITY
-2147483648), and on Deephaven they read back as null: 18 of the value suites' cases (abs, sign, mod, rem, plus,
divide, toFloat, toString, between), and the comparisons and averages over the same rows (TL_, TQ_, VG_, VGN_). The other direction was the dialect's own:
a ternary's double branch beside a long's null made the null a number (fixed, with the payment queries' mixed
double and BigDecimal branches, by giving every branch the CASE's kind: `Deephaven.asKind`, 2026-12-11).

**Where it bites.** On a table the user's Deephaven holds, the value *is* a null there: nothing lite writes can read
it back. On a table lite makes (a deployment's, an input table, a load, the corpus's seed), lite chooses the column's
width (DH16's one mapping, `DeephavenBatch.javaTypeOf`: the store's INTEGER an `int`, TINYINT a `byte`, REAL a
`float`), and so chooses the problem. That one mapping is also what a server's table is checked against
(`deephaven-steps.ts` `mismatchOf`: held type equal to declared), and what a formula's typed null is (`NULL_INT`).

- **(a) Recommended: lite makes whole numbers `long` and floats `double`; it reads either width.** The tables lite makes
  hold Pure's own widths (Integer is 64 bits, Float a double), so a 32-bit value, -2147483648 included, reads back as
  itself. The check accepts a held column of the declared width or its widening; a formula reads the IR's INTEGER as
  a long, an `int` column widened with its null kept (`asKind`, which the CASE branches already use).
  - *Cons:* three places move together (the mapping, the check, the formulas' INTEGER), with the DH16 lanes measured
    again; a formula per narrow column read where the server holds it narrow.
- **(b) Keep the declared widths.** Nothing moves. *Cons:* a deployment's own table cannot hold its store's
  minimum values; those corpus differences stay.
- **Either way, a register row** (the user's to rule): on Deephaven a value equal to its column's null is a null
  (on the user's own tables always; on lite's, (a) leaves only the 64-bit minimum and the most negative double).

### D15. An open record's end on Deephaven: 9999-12-31 past its instants (found 2026-12-11)

**RULED 2026-12-11** (the user: "Yes agree with your recommendation put it in as latest date DeepHaven supports"):
Deephaven's instants are nanoseconds in a long, which end at 2262-04-11T23:47:15.999999999Z, so a milestoned table's
open end (9999-12-31) could not be held at all: the corpus's three date-milestoned tables were refused by the server,
51 tests with them. Lite holds a later instant as Deephaven's latest (`Deephaven.isoInstant` for a query's literal,
the corpus seed for its rows) and reads that latest back as 9999-12-31 (engine-client `deephaven-rows.ts`), so an
as-of query is unchanged. A deployment's milestoned tables use batch ids, not dates, so the loader meets none.
Register row `deephaven-instant-range`; D14's is `deephaven-null-is-a-value`.

### D16. `ema`'s last digit on Deephaven (found 2026-12-11)

**RULED 2026-12-11** (the user: "Register row is good if small deviation"): (a), recorded in the `ema-moving-average`
row. Small, measured: on 42.7 the corpus's one difference is one unit in the last place; a simulation of the server's
step against the fold, over 100,000 values at alphas 0.001 to 0.9, differs by at most 2.6e-15 relative (the fifteenth
significant digit; none at 0.5 and 0.9).

Deephaven's EMA operator takes a decay in ticks and steps `a * so far + (1 - a) * value` with `a = exp(-1 / ticks)`;
lite gives it the ticks of alpha (`-1 / ln(1 - alpha)`, `DeephavenBatch`). Neither `a` nor the server's own `1 - a` is
exactly lite's `1 - alpha` and `alpha` in doubles (`1 - (1 - 0.2)` is 0.19999999999999996), so a value can differ from
DuckDB's fold in its last digit: the corpus's `TF_TapeEma` reads 120.00000000000001 where DuckDB answers 120.0, and
the desk's EMA line likewise (22 of its 23 screens equal DuckDB's). No ticks make the server's step DuckDB's; matching
it means not using the server's EMA (a fold of the window's values per row: quadratic).

- **(a) Recommended: record it.** Widen the `ema-moving-average` row: on Deephaven, its EMA operator's answer, which can
  differ from the fold in the last digit or two. *Cons:* `TF_TapeEma` stays a known difference on Deephaven.
- **(b) Fold on Deephaven too.** Exact, and slow on a live desk's partitions. *Cons:* a second EMA shape to maintain.

## 4. The PRs, in order

Each slice is a branch off `main`, opened as a draft, with its register rows and its guard pins moving with dated
notes. Slices on the same line can run in parallel.

| # | Slice | Needs | What proves it | Label |
|---|---|---|---|---|
| 1 | EMA: the function, DuckDB's window, its row | -- | EmaTest, the native catalog's guards | run-heavy |
| 2 | Connections: Kafka, drop location, simulated source, check on connect | -- | the parser tests, parser equivalence | -- |
| 3 | Data product shape | -- | DataProductTest | -- |
| 4 | Ingest: grammar, `IngestPlanner`, topics, milestoned columns (with the corpus regeneration) | 2 | LakehouseIngestTest, the stress suites, the differential | run-heavy |
| 5 | Deployment: the element, `DeploymentPlanner`, the loader, D8's setting | 2, 4 | DeploymentPlannerTest | run-heavy |
| 6 | The Deephaven dialect and wire (no kept base yet), the planner's door, A3's sentence, invariant 3's amendment | 1 | DeephavenDialectTest, DeephavenWireTest, the message test | run-heavy |
| 7 | The server to 43.1 (D7): tried on the branch 2026-12-11 and undone, its rows' RunEndEncoded unread by the browser's Arrow; once that is read | -- | the server lanes on 43.1 | run-heavy |
| 8 | Lite API v1: a grid runs the whole plan (D2) | -- | DataCube's lanes, the conformance suite, budgets | run-heavy |
| 9 | The kept base (D5): its node (v63), its `SqlSource`, the identity guard first | 6, 8 | the identity guard, plan round trips, the runners' refusals | run-heavy |
| 10 | Lite API v1: live and windows (D4); the tab's live DuckDB behind it | 8 | the conformance suite's live cases | -- |
| 11 | The TypeScript Deephaven runtime and DataCube on it; deephaven-grids.ts, server-base.ts, live-in-tab.ts deleted | 7, 9, 10 | deephaven-session.test.ts (what is sent is the plan's), the server lanes | run-heavy |
| 12 | The desk: the market world, the lanes, D11's group | 5, 11 | the desk's lanes and budgets | run-heavy |

Then come the Java runtime (D9), materialized views, data products served, production readiness, the lake, and Python.

Slices 1, 2, 3, 6 and 8 can start the day the plan is ruled. Each brings its moving answers and register rows to the
user at its end, as the dev loop asks.

### Follow-ups, after the slices (the user's list; nothing here is built before its turn)

- **EMA on more databases** (the user, 2026-12-10: "Let's put it on the list later as follow up"). `ema` runs on
  DuckDB (a `list_reduce` fold of the window's values) and Deephaven (its tick-decayed EMA); every other dialect refuses
  it by name (`unspelled`). Two routes, each database's spelling checked against its pinned version before it is
  written:
  - **The fold, where a database has one** (first): Databricks and Snowflake, whose array folds (`aggregate`/`reduce`,
    `REDUCE`) spell DuckDB's fold as it is; ClickHouse's `arrayFold` likewise (its `exponentialMovingAverage` is
    time-based with a half-life, another definition, so not it). The definition written down, `EmaTest`'s cases carried.
  - **Windows, where none has one** (Postgres, H2, SQLite, MySQL, MariaDB, BigQuery), in the CHUNKED form, never the
    naive one. The naive closed form, `(1-α)^n × SUM(x_k × (1-α)^-k) OVER (ROWS UNBOUNDED PRECEDING)`, overflows a
    double once `(1-α)^-k` passes about 1.8e308: about 6,700 rows at α 0.1, 1,000 at 0.5, 300 at 0.9, so a live
    desk's partition (100,000 prints) would answer Infinity. The chunked form restarts the exponent every `m` rows
    (DuckDB's horizon, `ceil(64 ln 2 / -ln(1-α))`, 421 at α 0.1), so no factor passes about 2^64, and adds the previous
    chunk's last value by `LAG`, decayed; what it drops weighs under 2^-64, DuckDB's own tolerance today. Linear time;
    three nested selects; the row index counts non-null values only; the first value is the start, not an `α` term;
    its own numerical tests against the fold before it is trusted. Written once, shared by those dialects.
  - **Then DuckDB's choice:** its fold reads back up to `m` rows a row (0.3 s for 100,000 prints at α 0.1) and the whole
    history where a value may be null; the chunked windows are linear. Measured both ways before it switches.

  (The user's question of 2026-12-10, a fold or rows in a window: both, by what the database has.)

## 5. Where the work stops and comes back to the user

- A slice cannot build without another's code.
- A guard pin would move without a reason that can be dated.
- The identity guard fails.
- A DataCube budget is missed over five runs.
- A Deephaven measurement on 43.1 contradicts one of 42.7's.
- Lite API v1's owner objects to D2 or D4.
- Deephaven's answer on the licence questions comes back.
