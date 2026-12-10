# The pipeline and its entry points

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 618-695 at `ca100650`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

## Pipeline — 11 steps, one driver

`com.legend.Compiler` (the planner, `//core:planner`) owns step ordering through J;
`com.legend.Execution` (the execution front door) runs a planned query on a
session (K). The planner's library has no execution dependency — planning never
touches a database (C2a, docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md);
a plan-only consumer depends on `//core:plan_side`. Every step is the same method
its own unit tests exercise; there is no orchestrator-only code path.

```
text                                                             [FRONTEND]
  A  lexer/            Lexer.tokenize                 text → TokenStream
  B  parser/           ElementParser.parse            tokens → ParsedModel   [corrected 2026-12-10: PmcdParser, then door.ModelFromText; core/README.md, step B]
  C  parser/           SpecParser.parse               tokens → ValueSpecification
  D  compiler/         NameResolver.resolve           simple name → FQN
  E  normalizer/       ModelNormalizer.normalize      ParsedModel → NormalizedModel
  F  compiler/element/ PureModelContext.from          → TypedElement + ModelContext
  G  compiler/spec/    SpecCompiler                   spec + model → TypedSpec
  G½ compiler/spec/    UserCallInliner.inlineBody     TypedSpec → β-inlined TypedSpec
                                                                 [MIDEND]
  H  resolver/         StoreResolver.resolve          logical → physical TypedSpec
  I  lowering/         Lowerer.lower                  TypedSpec → sql.SqlQuery
                                                                 [BACKEND]
  J  sql/dialect/      SqlDialect.render              SqlQuery → SQL string
                                                                 [RUNTIME]
  K  exec/             PlanRunner.stream              a plan + a session → typed rows to a sink
                       result/                        (the writers spell each cell at the boundary)
```

**G½ runs on every execution path** — do not omit it when reasoning about the
pipeline.

**A second, user-facing phase vocabulary exists** and does not use letters:
`error/LegendCompileException.Phase` = `PARSE, RESOLVE, NORMALIZE, MODEL,
TYPE, MAPPING, LOWER, EXECUTE`. Note there is **no `RENDER`** [corrected 2026-12-10: `RENDER` is there, a
plan-construction phase no error carries today; nine in all]. Every
user-visible error carries one of these eight.

### Entry points

| Method | Does | On error |
|---|---|---|
| `Compiler.compileModel(String)` | A→F | **STRICT** — first error aborts |
| `Compiler.buildModule(ParsedModel)` | A→F | **TOLERANT** — poison-don't-drop, returns a wall map |
| `Compiler.compileAllBodies(ctx)` | eager G over all bodies | **never throws**, returns walls |
| `Compiler.compileFailures(model, edition)` | A→F, then eager G over all bodies: a whole model, in the code's edition (legend-engine's routes read its text in legend-engine's grammar, `compileFailures(model, GrammarLevel.LEGEND_ENGINE, edition)`, as `compileModel(model, grammar)`: a lite extension refused in its words; the one-edition program's F02, 2026-12-03) | its errors as a list of typed failures: the first element error alone, else every body's; each `compilation/compile` route words them (lite's as its refusal record, legend-engine's in its own sentence, `edge.PureMessages`; the one-edition program's L7, 2026-12-03: until then the core took each door's words, `compileErrors`, which keeps lite's messages) |
| `Compiler.query(ctx, query)` | names + G, typed once → `TypedQuery` | STRICT |
| `TypedQuery.plan(runtime)` | G½ → J (also `.resultType`, `.expression`, `.target`; the lowering's own steps are the planner's, package-private in `planner/` since 2026-11-13 and 2026-11-14 (each named in the javadoc of `SystemArchitectureTest.thePlannersAreReachedByTheirListedEntriesAlone`); from outside the planner, the test planner and the lowering, a class (the root `Compiler` too, since 2026-11-14) reaches those packages by a listed entry point alone, by its full signature from its listed callers, default-deny, `ArchitectureTest.PLANNER_ENTRIES_ONLY`; `Compiler.lowerResolved` refuses an executeInDb's read inside itself) | STRICT — **the production seam** |
| `Execution.run(...)` | A→K: the query planned by its one planning entry (`TypedQuery.executionPlan`), the plan run by exec's product run (`ProductRun`), its rows written in the caller's `Output` (a format and a stream, data: the result library makes the writer from the plan; 2026-11-09); `Execution.runOnProjectDatabases` is the server's (pure/v1's execute) | STRICT — **the production seam** |
| `testdoor.TestExecution.facts(TypedQuery)` | a TEST BODY's facts, data (its effects, inline CSV seeds, verdicts and shape), stated by the test planner over the body as given, before any rewrite: the record its test plan carries, for a caller that chooses the body's session before it is planned (the PCT runner; C5-J, 2026-11-15). Plans, never runs: one planning call, refused inside a run | STRICT |
| `testdoor.TestExecution.runProgram(...)` | a TEST BODY planned whole by the test planner (`testplan/TestPlanner`; `testplan/BodyClass` names its class) into a test plan, which is data, and run by the test runner (`testexec/TestRunner`), its asserts judged at their verdict steps; a body the program road does not plan is refused by name (the walk was deleted 2026-11-06); the verdicts to a listener, the last statement's answer written in the caller's `Output` (data, the writer the result library's). Its halves `planBody`/`runBody` let a caller run a package's setups (`runFixture`) before a body; no fixture is provided between a body's halves (2026-11-10, census M9) | STRICT |

The old door (`Execution.execute*`, `executeResolved`, the query service's materialized `execute`, a materialized
`ExecutionResult` as a product answer) was deleted 2026-10-29 (the result boundary program's track D): a product
answer is a plan, written at the boundary; `docs/result-boundary-homework/probes/oldpath_census.py.txt` reads zero on every
old-door symbol (two named residues remain by the user's question D51 and by a shared name: `Fold.conformValueEgress`,
and MariaDB's own `floatLayout` literal helper; the Z audit, 2026-10-29).

`compileModel` and `buildModule` differ by **one argument**:
`NameResolver.resolve(parsed)` vs `resolve(parsed, walls)`. If you want every
error rather than the first, you want `buildModule`.

**The driver and judge packages are deleted (slice 5, 2026-11-09, docs/PLAN_AS_DATA_2026_11_07.md section 11).** A
test body is planned by `testplan/` (`TestPlanner`: the body's class, `BodyClass`; each assert planned by its judge's
planner, `HostAsserts`, `DatabaseAsserts`, `AgreementAsserts`; `BodyDriver` is what remains of the body's planning
environment) into a test plan, which is data (`testexecutionplan/`), and the plan is run by `testexec/` (`TestRunner`:
exec's program runner with the judges as its callback), which reaches no planning library. **The walk is deleted
(2026-11-06)**; a body no class admits, or whose judge's planner refuses an assert, is refused by name
(`NotImplementedException: the program road does not plan this body`, with its kinds and the class rule's reason).
The root package holds the public doors alone: `Compiler`, `TypedQuery`, `HeldModels` (the plan side, `//core:planner`),
`Execution` (the product's door, `//core:execution`). The test body's door, `TestExecution` and `ExecuteOptions`, is the
test runner's own package, `com.legend.testdoor` (`//test-runner:test_execution` since step 9's S5, 2026-11-30, and out
of the root package since its S11, the same day: the test runner -- the test planner, the test plan, the
test run, the test door and the Pure test runner -- lives in `test-runner/`, beside the core, and the tests' harness
under the compatibility rules in `compatibility/`); each door mints its run's one execution id (C's final audit, 2026-11-12); beside the doors, only the server's two host routes mint one, `PureV1Api.arrowPlan` and `jsonPlan`, for the run a host performs, which `jsonAnswer` reads back (`SystemArchitectureTest.theServersMintsAreItsHostDoorsAlone`; the final full audit, 2026-11-12). Each door method is one planning call and one run call (`SystemArchitectureTest.theDoorsOnlyCompose`,
`JavaEvalLedgerTest.theDoorsHoldNoLogic`); only the test door sees both halves of a test (`onlyTheDoorSeesBothHalves`),
and a class above the doors reaches each side through its public types alone (`onlyTheDoorsCompose`). The planner depends
on no execution class (`plannerIsExecutionFree`).
