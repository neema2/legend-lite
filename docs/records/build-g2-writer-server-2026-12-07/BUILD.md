# Build G2: the result writer and the server's place (2026-12-07)

Branch `claude/build-g2-writer-server-f4703r`, from `main` at 2a35b994, landing train 1 (98e3acaf, carrying the
deletes build be0e615e) merged forward. Goal 2, invariant 2.5: calls from outside a hook's place, and flags, to 0/0.

## The rulings it builds

The user, 2026-12-07 ~10:20Z, "Okay on the 6", to the six questions of the one-seam map
(`docs/records/one-seam-map-2026-12-07/MAP.md` on `claude/map-one-seam-f4703r`):

- **Ruling 1, the result writer.** Its plumbing (`ResultSink`: columns, batch, end; `Output.writerFor`; `Batcher`;
  the program and plan runners' streaming) is the product's own, the same for every asker: a LAYER. Each door's
  CHOICE of writer is ONE presenter decision per door.
- **Ruling 6, which doors a server serves**, is an allowed place, SERVER. Its calls become one at startup: the
  provider asked once, each module mounted under its prefix as data.

## The numbers (the one-seam scoreboard, ruled seams, method level)

Measured on the merged tree; train 1's base reads 117 (main 164).

| | before (train 1) | after | deleted | reclassified |
|---|---|---|---|---|
| calls from outside a hook's place (ruled) | 117 | **80** | 3 | 34 |
| raw | 284 | 281 | 3 | -- |
| method level | 261 | 258 | 3 | -- |
| flags | 3 | 3 | 0 (rawPath's was train 1's item 3) | -- |
| hook types | 20 | 20 | -- | -- |

From main (164 / 4 / 22) to this head: 80 / 3 / 20, of which this build: **deleted 3, reclassified 34**; the rest is
train 1's.

### Deleted (3), ruling 6

- `LegendHttpServer#<init> -> Routes.prefix`: a module's prefix is the key its `Mount` names it by (data).
- `LegendHttpServer#configured -> MountProvider.engine` and `-> MountProvider.mount` (with a second `engine` call,
  3 sites in all, now 1): the provider is asked once, `engines()`, a map of its mounts by engine name.

### Reclassified (34)

Ruling 6, at the place SERVER (`com.legend.server.LegendHttpServer`, the calls already inside it):
1. `LegendHttpServer#configured -> MountProvider.engines`
2. `LegendHttpServer#<init> -> LegendHttpServer$Mount.routes`
3. `LegendHttpServer$ModuleHandler#handle -> LegendHttpServer$Routes.answer`

Ruling 1, `ResultSink` a product LAYER (31 sites: its 42 method-level sites less the 11 still counted; the map's
group resultsink-layer-ruling read 32 at its commit, before the PlanStyle build deleted the styled overloads):
4. `result.Output#told:69 -> ResultSink.answers`
5. `result.Batcher#end:65 -> ResultSink.batch`
6. `result.Batcher#end:67 -> ResultSink.end`
7. `result.Batcher#start:43 -> ResultSink.columns`
8. `result.Batcher#row:53 -> ResultSink.batch`
9. `exec.ProgramRunner$Through#columns:191 -> ResultSink.columns`
10. `exec.ProgramRunner$Through#batch:196 -> ResultSink.batch`
11. `exec.ProgramRunner$Through#end:201 -> ResultSink.end`
12. `exec.ProgramRunner$Through#answers:186 -> ResultSink.answers`
13. `testexec.TestRunner$Moved#end:399 -> ResultSink.end`
14. `testexec.TestRunner$Moved#batch:392 -> ResultSink.batch`
15. `exec.PlanRunner$Streamed#row:297 -> Batcher.row` (through an instance wrapper)
16. `result.HostRows#stream:59 -> Batcher.row` (through an instance wrapper)
17. `exec.PlanRunner$Streamed#row:295 -> Batcher.start` (through an instance wrapper)
18. `exec.PlanRunner$Streamed#end:303 -> Batcher.start` (through an instance wrapper)
19. `result.HostRows#stream:44 -> Batcher.start` (through an instance wrapper)
20. `exec.PlanRunner$Streamed#end:305 -> Batcher.end` (through an instance wrapper)
21. `result.HostRows#stream:61 -> Batcher.end` (through an instance wrapper)
22. `exec.ProductRun#run:56 -> Output.writerFor` (through a forwarder, an instance wrapper)
23. `Execution#runOnProjectDatabases:78 -> ProductRun.onProjectDatabases` (through a static wrapper)
24. `Execution#runOnProjectDatabases:97 -> ProductRun.onProjectDatabases` (through a static wrapper)
25. `Execution#run:46 -> ProductRun.run` (through a static wrapper)
26. `Execution#run:117 -> ProductRun.run` (through a static wrapper)
27. `Execution#run:55 -> ProductRun.run` (through a static wrapper)
28. `Execution#run:67 -> ProductRun.run` (through a static wrapper)
29. `Execution#run:106 -> ProductRun.run` (through a static wrapper)
30. `Execution#runOnProjectDatabases:88 -> ProductRun.onProjectDatabases` (through a static wrapper)
31. `testexec.TestRunner#run:104 -> Output.writerFor` (through a forwarder, an instance wrapper)
32. `testdoor.TestExecution#runFixture:107 -> TestRunner.run` (through a static wrapper)
33. `testdoor.TestExecution#runBody:100 -> TestRunner.run` (through a static wrapper)
34. `testdoor.TestExecution#runProgram:49 -> TestRunner.runOpening` (through a static wrapper)

(The guard's measured list, `one-seam-scoreboard.txt`, at this head; lines are the merged tree's.)

**Still counted (11), named in the guard (`RULED_LAYERS`), until their builds:** the walk's cardinality holder
`testexec.SideShapes$Cardinality` (answers, columns, batch, end), the body run's sink that wraps it
`testexec.TestRunner$Moved#columns` (two), B3; a body's verdict answered as host rows `testexec.SideShapes#host`
(four) and `testexec.TestRunner#run -> SideShapes.host`, B4.

## Ruling 1's code half: NOT done (the landing audit's B1, 2026-12-07)

Ruling 1 asked that each door's CHOICE of writer become ONE presenter decision per door. This build does not do it. A
first attempt added a helper, `edge.EngineAnswers#run`, that every legend-engine route called with the receiver it had
already chosen; the helper chose nothing (it wrapped the receiver in `Output.Rows`), and a call site counts "directly or
through a wrapper" (AGENTS.md), so it was still four choices. The landing audit caught it and the helper is reverted:
each route makes its `Output` as on train 1.

Where the doors choose today:

| door | choices |
|---|---|
| legend-engine's | 4 routes: `edge.PureV1Routes` (a lifted print's rows, the execute answer, the Arrow answer) and `edge.TestDataRoutes` (a generator's one text); plus the host halves, `edge.HostAnswers`, which choose a receiver with no `Output` |
| lite's | 1: `server.LiteV1Planning` |
| the harness (service tests) | 1: `compat.ServiceTestRunner` |

The real change -- the routes stop choosing, and the door presents once after the run -- redesigns the door's request
path and is the next build's.

What this build adds is a measure that pins the truth: `OneSeamScoreboardTest.theDoorsChoicesOfWriterAreThePinnedOnes`
counts the places in each class of ours that make an `Output` (PureV1Routes 3, TestDataRoutes 1, LiteV1Planning 1,
ServiceTestRunner 1). A new class or a further place is refused; its bite (`theWriterChoicesBite`, the planted
`compat.PlantedWriterChoices`) shows a second place in a class pinned at one fails it. It does not see a choice made
without an `Output` (the host halves) and is a floor, not the one decision.

## Ruling 6 in code

- `MountProvider`: one question, `engines()`, the mounts by engine name (was `engine()` and `mount()`).
- `LegendHttpServer.Mount`: answers `Map<prefix, Routes>`; `Routes` is one method, `answer(method, URI, body)`
  (the URI signature is train 1's item 3, merged; the prefix leaving `Routes` is this build's).
- The routes (lite's store and user, the edge's pure/v1, store and current user) are lambdas.

Main code: +82 / -131 (this build's own, against train 1's tip b5f4db7f8a, after the writer helper's revert).

## The guard's changes

- `Place.SERVER` (a POINT); the three server hooks placed there and RULED at `LegendHttpServer`.
- `RULED_LAYERS`: `ResultSink`, with its 11 still-counted sites; `theRuledLayersStillCountedSitesAreFound` fails on a
  stale row.
- Pins moved down with dated notes; labels moved with the user's word quoted; M3: DOOR_INPUT 5 -> 3 (the server's
  hooks left it), SERVER 2 (new, the label's: `edge.EdgeServer#loopback` and `#main`, no new code).
- `OneSeamLedgerTest`: Routes 2 -> 1, MountProvider 3 -> 1.

## Not done here

- Ruling 1's code half (above): the doors' choices of writer, one per door, the next build's.

AGENTS.md's one-seam table has its server row since c4831cd3, corrected after the landing audit's B2: three hook types
(`MountProvider`, `Mount`, `Routes`), each with its one call site inside `LegendHttpServer`, the shipped entry
`LegendHttpServer#main`; the table's "four places" now say five.

## The round

On 2a0f5c28: `bazel test //gates:local //core:core_tests //compatibility/test-runner:guardrails //spec:corpus_duckdb
//spec:corpus_h2 //pct:pct_duckdb //pct:pct_h2 //pct:pct_channel_b //pct:pct_channel_b_h2 //spec:door_parity_corpus_duckdb
//spec:door_parity_corpus_h2 --keep_going --jobs=3 --local_test_jobs=2 --test_timeout=3600`: 603 tests, 587 passed, 1
skipped (`//tools/guards:classpath_test`, as on main), 15 failed. All 15 failed only because the container runs as root, and all
15 passed when rerun through `tools/postgres/as_unprivileged.sh ubuntu`: the 13 Postgres-backed targets
(`//compatibility/test-runner:data_delivery_matrix_postgres_test`, `//core:{cypher_parity,instance_extreme,iq_parity,
postgres_arm,pure_meaning,relation_to_one,sql_island,sql_parity,store_writes,ts_documents,ts_island,
window_read_through_a_list}_postgres_test`), `//core:is_numeric_probe_test` and `//datacube:verify_app_test`.

Target by target:
- every `//core:core_tests` shard green;
- `//compatibility/test-runner:guardrails` green;
- the corpus verdicts (`//spec:corpus_duckdb_verdict`, `//spec:corpus_h2_verdict`) green, and every roster
  `update_rcorpus_*_test` green, so no roster line moved;
- PCT on DuckDB and H2, all five suites each, green;
- channel B, on lite's and H2's routes, green;
- door parity, on the corpus (DuckDB and H2) and on PCT, green;
- lean SQL on both corpora green;
- `//spec:spec_tests` green.

No answer, message, golden or roster line moved.
