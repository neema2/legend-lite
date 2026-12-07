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

Ruling 1, `ResultSink` a product LAYER (31 sites; the map's group resultsink-layer-ruling, less the 2 the PlanStyle
build already deleted):
4. `result.Output#told -> ResultSink.answers`
5. `result.Batcher#start -> ResultSink.columns`
6. `result.Batcher#row -> ResultSink.batch`
7. `result.Batcher#end -> ResultSink.batch`
8. `result.Batcher#end -> ResultSink.end`
9. `exec.ProgramRunner$Through#answers -> ResultSink.answers`
10. `exec.ProgramRunner$Through#columns -> ResultSink.columns`
11. `exec.ProgramRunner$Through#batch -> ResultSink.batch`
12. `exec.ProgramRunner$Through#end -> ResultSink.end`
13. `testexec.TestRunner$Moved#batch -> ResultSink.batch`
14. `testexec.TestRunner$Moved#end -> ResultSink.end`
15. `exec.PlanRunner$Streamed#row -> Batcher.start`
16. `exec.PlanRunner$Streamed#end -> Batcher.start`
17. `exec.PlanRunner$Streamed#row -> Batcher.row`
18. `exec.PlanRunner$Streamed#end -> Batcher.end`
19. `result.HostRows#stream -> Batcher.start`
20. `result.HostRows#stream -> Batcher.row`
21. `result.HostRows#stream -> Batcher.end`
22. `testexec.TestRunner#run -> Output.writerFor`
23. `exec.ProductRun#run -> Output.writerFor`
24. `testdoor.TestExecution#runBody -> TestRunner.run`
25. `testdoor.TestExecution#runFixture -> TestRunner.run`
26. `testdoor.TestExecution#runProgram -> TestRunner.runOpening`
27-31. `Execution#run -> ProductRun.run` (4 overloads) and `Execution#runOnProjectDatabases ->
    ProductRun.onProjectDatabases` (the guard measures 9 sites of the front door across the overloads; the
    measured list is the scoreboard report's, `one-seam-scoreboard.txt`)

(The guard measures the 31 as the method-level list less the 11 below; the numbering above follows the map's rows.)

**Still counted (11), named in the guard (`RULED_LAYERS`), until their builds:** the walk's cardinality holder
`testexec.SideShapes$Cardinality` (answers, columns, batch, end), the body run's sink that wraps it
`testexec.TestRunner$Moved#columns` (two), B3; a body's verdict answered as host rows `testexec.SideShapes#host`
(four) and `testexec.TestRunner#run -> SideShapes.host`, B4.

## Ruling 1 in code: each door chooses its writer once

The guard does not count where an `Output` is made, so this half is in the code and a new pinned measure:

| door | before | after |
|---|---|---|
| legend-engine's | 4: `edge.PureV1Routes` (a lifted print's run, the execute answer, the Arrow answer) and `edge.TestDataRoutes#run` (the generator's one text) | 1: `edge.EngineAnswers#run` -- every run of the door hands its receiver there |
| lite's | 1: `server.LiteV1Planning#queryRun` | 1, unchanged |
| the harness (service tests) | 1: `compat.ServiceTestRunner` | 1, unchanged |

Each route still makes its own receiver (it holds the route's stream and facts); what is one is where the door hands
it to the run. New guard: `OneSeamScoreboardTest.theDoorsChooseTheirWriterOnceEach` pins every class that makes an
`Output` and how many places in it do (EngineAnswers 1, LiteV1Planning 1, ServiceTestRunner 1); a second place is
refused.

## Ruling 6 in code

- `MountProvider`: one question, `engines()`, the mounts by engine name (was `engine()` and `mount()`).
- `LegendHttpServer.Mount`: answers `Map<prefix, Routes>`; `Routes` is one method, `answer(method, URI, body)`
  (the URI signature is train 1's item 3, merged; the prefix leaving `Routes` is this build's).
- The routes (lite's store and user, the edge's pure/v1, store and current user) are lambdas.

Main code: +97 / -137 (this build's own, against train 1's tip).

## The guard's changes

- `Place.SERVER` (a POINT); the three server hooks placed there and RULED at `LegendHttpServer`.
- `RULED_LAYERS`: `ResultSink`, with its 11 still-counted sites; `theRuledLayersStillCountedSitesAreFound` fails on a
  stale row.
- Pins moved down with dated notes; labels moved with the user's word quoted; M3: DOOR_INPUT 5 -> 3 (the server's
  hooks left it), SERVER 2 (new, the label's: `edge.EdgeServer#loopback` and `#main`, no new code).
- `OneSeamLedgerTest`: Routes 2 -> 1, MountProvider 3 -> 1.

## Not done here

- AGENTS.md's one-seam table has no SERVER row; adding it is left to the orchestrator.

## The round

(filled in below when it is in)
