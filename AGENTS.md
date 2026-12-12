# Legend Lite — the briefing for coding agents

> **This file is read by AI coding assistants. Follow these rules strictly.** It is the briefing: the goals, the rules,
> the map and how to work, each in brief. Every rule links to its ruling in `docs/decisions/`, which holds it in full as
> the user made it, with their words and dates: **read a rule's ruling before working in its area.** On what was ruled,
> the ruling governs, and where the two seem to differ this file is fixed; on what the code and CI are now (a ruling's
> file may describe mechanics since changed), this file does. The goals, the guard-files rule and the layer table are in
> full here. Programs' plans and progress live in their own documents, never here. Cite a rule by its name ("the print
> rule", "tenet 3 of the six"), never by its position; the numbered lists (the invariants, the six tenets, the
> conditions of a push, the common mistakes) keep their numbers. A citation of an AGENTS.md section written before
> 2026-12-10 means that section's file in `docs/decisions/`. (Terse since 2026-12-10, the user: "Let's rewrite agents.MD
> to be clean and terse".)

## The goals of record

Ratified by the user, 2026-11-07: `docs/GOALS_OF_RECORD_2026_11_07.md`. Read it before reopening any "where does this
live / may this run here" debate.

- **G1 One road:** one compiler, one planner, one exec. No walk, no second evaluator.
- **G2 Judge parity:** the host and database judges reach the same verdict everywhere.
- **G3 A lean product path:** typed values matched by type and value, lean SQL, fast exec.
- **G4 Provable separation:** plan only plans, exec only execs, judge and driver included. The plan is SQL and data
  only, never Java and never stuffed to dodge the rule; exec runs only the plan's statements; proven at run time
  (`RunScope`) and at compile time (ArchUnit).
- **G5 Compatibility at the edge:** contained, one direction (the edge depends on the product, never the reverse).
- **G6 The database does the work.** Small Java formatting, the appeals and the referee are allowed only at the edge.
- **G7-G11** (accepted 2026-11-07): no fallbacks, ledgered fidelity, a guard for every goal, determinism, the plan as
  portable data.

**North star:** *Total Knowledge, Demand-Driven Work* — eager and total about knowledge (parse, index, manifest), lazy
about work (type-check bodies, lower, SQL, execute). Read `docs/TENETS.md` before any "lazy vs eager?" decision.

**Guard files are load-bearing.** The ArchUnit rules, ratchet constants, allowlists, and ledgers under `core/src/test`
(and `PctDisciplineTest`, and compatibility's system guards under `compatibility/test-runner/src/test`) are this file's
rules in mechanical form. A ceiling, pin, or allowlist entry moves ONLY with a dated justification comment naming the
task/incident — never as an edit-in-passing to make a build green (`docs/FOUNDATIONS_PLAN.md` §0.4). **Two ledgers are
stricter:** `OneEqualityLedgerTest`'s and `OneSeamLedgerTest`'s pins, and the one-seam places' lists of hook types,
move up ONLY on the user's own word, never by a dated note.

## The rules

**The execution tenet: Java orchestrates, the database executes.** An invariant, not an aspiration
([ruling](docs/decisions/execution-tenet.md)). No host interpreter remains; the query compiler executes no values; the
Java residue is named and shrinks (`JavaEvalLedgerTest`). JDBC lives only in the classes
`JdbcSurfaceCensusTest.REGISTER` lists (`JdbcStatements` is core's one sender); `exec` depends on no planning library
(`ArchitectureTest.execReachesNoPlanning`), makes every session, and runs only the plan's statements. "May Java compute
this?" is decided by `docs/TENET_CHARTER.md` and `docs/JAVA_EVICTION_PLAN.md` §1.

**The reference-checkout tenet.** An invariant ([ruling](docs/decisions/reference-checkout-tenet.md)). legend-pure's and
legend-engine's checkouts are spec and test input: they may feed the thing under test, never the thing judging or
running. The platform stdlib (`meta::pure::functions::*`) is lite's own, its signatures verified verbatim against the
pinned sources, never loaded from them.

**The upstream-fidelity tenet: lite follows Pure** ([ruling](docs/decisions/upstream-fidelity-tenet.md)). A program
means what legend-pure says; upstream's formats are matched at the edge. Where legend-engine departs from Pure, lite
answers Pure's way, posted to the user case by case before it lands and recorded as a register row; upstream's answers
are read from the pinned sources or the engine runner, never recalled or guessed. **A divergence that is not a row is a
defect; a row the user did not rule is a defect too.** Where matching Pure needs disproportionate SQL (a CASE tree
per dialect, a subquery per value, a table function; a cast or one native function per value is proportionate) for a
rare or cosmetic difference, the core takes the database's native typed answer and records it (a register row, and a
known-quirks table that grows only by the user's word); never for a verdict that flips on ordinary inputs, lost data,
or a NULL where Pure raises.

**The six tenets** `[CONVENTION until B5's guards]` ([ruling](docs/decisions/six-tenets-and-the-edition.md)). Cite
them as "tenet N of the six", never as "invariant N". Each has a test, a question a reviewer asks:
1. **The database computes** every value a program produces in the product (numbers, `toString()` and `format()`
   text, an error's values, product verdicts); in compatibility, writing a value as upstream does is presentation, in
   Java at the edge. *Test:* could this value differ from one row to the next? Then the database computes it.
2. **Java orchestrates and decides nothing about a value.** *Test:* does this Java change what a value is, or only how
   it is written on the wire?
3. **Compatibility re-spells, never re-computes.** *Test:* would this fix change the answer for some input?
4. **Upstream is the spec of the answer, never the design.** Where a tenet and upstream fidelity conflict, the tenet
   wins and the difference is recorded. *Test:* is the reason "upstream does it that way"? Then stop.
5. **Two judges in the product, one in compatibility:** the database and host judges agree, independently; the host
   judge is the one Java comparison allowed.
6. **No modes in the core:** audiences differ only at the door (input) and the presenters (output), through one closed
   registry of door switches (ceiling 5) read before the planner.

**The edition** `[CONVENTION until the edition's guards land, phase E1]`, the registry's one permanent entry: code is
`lite`, `pure` or `engine`, per project (until projects declare one, the door that admits the code sets it). Only
the type-checker reads it (`compiler.spec.edition`), turning each
edition-dependent construct into ordinary typed calls; nothing after it sees it. Meaning follows the code; format
follows the door.

**The one-edition goal** `[CONVENTION until its guard, L1]` ([ruling](docs/decisions/one-edition-goal.md)). Every
mechanism that makes behaviour differ by who is asking is deleted or moved to its kind's one home. A new mechanism
beside the old ones is never the outcome: a step is done when its old mechanism is gone.

**The one-seam goal: the meaning of "consolidated"** `[ENFORCED in part: OneSeamLedgerTest pins hooks and call sites,
shrink-only (the old measure); the zero-calls number is CONVENTION until the guard measures it]`
([ruling](docs/decisions/one-seam-goal.md)). Behaviour may differ by who is asking only at four seams: the edition, the
door's input, the door's presenter, and the harness's door table; a seam is added, or a place's hook types grow, only
on the user's word. **The finish line is ZERO calls into a hook from outside its place, and zero flags** (a hook and a
flag as the ruling defines them); fewer ifs, an if behind an interface or a do-nothing object is NOT consolidated.
**Every report leads with** "calls from outside a hook's place N -> 0; flags M -> 0; hook types K, each listed" (until
the guard measures it, the old measure: "hooks N -> target 4; call sites M -> target 4").

**Folds and error records** ([ruling](docs/decisions/folds-and-error-records.md)). The compiler folds constants and
facts fixed by the types, never row data, and compares two written values only where the token is the value (a String,
a Boolean, an enumeration's value, a whole number). A raised error's record is typed output that compatibility may word.

**Asserts are a product feature, run by the test runner** `[CONVENTION]`
([ruling](docs/decisions/asserts-are-a-product-feature.md)). The core plans and computes an assert's condition and
message like any query; the test runner decides pass or fail, words the failure and throws, in Java, never in SQL.

**The print rule: how compatibility writes upstream's text** `[ENFORCED in part; the ruling says which parts]`
([ruling](docs/decisions/print-rule.md)). Tenet 1 made concrete. **Do not re-derive it; do not replace it with a
mechanism of your own.** (1) **Strip:** the door takes off a print at the END of what is answered or compared;
(2) **plan as lite plans:** no second program or run, nothing in the planner that knows a door; (3) **typed results
back to Java:** the edge prints upstream's text from the typed rows and compares nothing (one exception, S131: rows a
sort ties are printed in the golden's order); (4) a closed list of string
functions after the print, and the JSON walk at legend-engine's door, are Java at the edge; (5) a print in the MIDDLE
of a computation is lite's own text, a register row; (6) the product's SQL never imitates upstream's text. **Never**
run anything in order to print, make the print a special kind of assert or judgment, or add a printing special case
that 1 to 6 do not cover. Step 8's follow-ups are one list, `docs/records/edition-homework/step8/BURNDOWN.md`.

**The text rule** `[CONVENTION]` ([ruling](docs/decisions/text-rule.md)). A format the function defines (pad, quote and
escape, a prefix, a join) the database writes, on every door, where it costs a cast or one native function a value (one
needing a CASE tree per dialect goes to the edge or is refused); one upstream's Java runtime defines (a Float's digits,
a Decimal's scale) is never imitated in SQL. *Test:* can the format be said without "as Java prints it"? Then SQL.

**The equality rule: strict typing** `[CONVENTION until B3 step 3]` ([ruling](docs/decisions/equality-rule.md)). Two
values are equal only with the same type and the same value. Different types never compare: where the types are known
at compile time it is a compile error naming the fix. Numbers are two families: exact (Integer, Decimal) compare by
value within it (`1 == 1D` is true); exact against approximate (Float) is a compile error, and never equal at run
time. Two tables compare rows IN ORDER. A test's verdict is the product's own answer (`OneEqualityGuardTest`).
**There is not one comparison code yet:** do not say there is, and do not add a third; `OneEqualityLedgerTest` only
shrinks, and every report leads with the ledger.

**The world-map tenet** ([ruling](docs/decisions/world-map-tenet.md); `docs/WORLD_MAP.md`). Pure code is natives (one
Java SQL lowering rule each), platform semantics (Java designed from the engine's Pure as spec) or programs (input to
the compiler, never ported to Java). The unroll never computes a value. The platform ships declarations and views over
its own system tables, no other Pure bodies; residue is named, never ported.

**The comment rule: a comment says what the code is now, never how it got there** `[CONVENTION]`
([ruling](docs/decisions/comment-rule.md)). Code is written without comments by default. A comment is a contract (what
a type or member promises a caller or an implementer in another package), a reason the code cannot show (a constraint,
a database's behaviour, an invariant held elsewhere), or the name of the rule, ruling or register row that makes the
code what it is. **Never in a comment:** a date; a person or a quote; a program, step, pull request, branch or commit;
what the code was, where it moved, or a note where deleted code stood; a measurement; a restatement of the next line.
History goes in the commit message and the records. **Left alone:** the notes the guard-files rule and its check
require (a moved pin, ceiling or allowlist entry; the user's word beside a pin of the two stricter ledgers; a change to
the check's own files), a licence header, and a comment a tool reads. A change rewrites the comments of the members it
edits, no wider (a pull request opened before this rule is not held to it); a wider clean-up is its own comments-only
commit. *Test:* would it still be true, and still be needed, by a reader who knows nothing of how the code got here?

## The map

**The authoritative spec** is `core/README.md`: folder layout, per-package contracts, open decisions. The layers'
rationale: `docs/pipeline-architecture.md` and `docs/frontend-architecture.md` (their reasoning governs, not their type
names: take names from here and `core/README.md`). **One tree, three folders**
([ruling](docs/decisions/three-folders.md)); the legacy `engine/` module is deleted (2026-08-11; never resurrect it):
- `core/`: the product — compiler, planner, exec, dialects, server, the edge's product half (`com.legend.edge`).
- `test-runner/`: the test runner, built on the core (`testplan`, `testexecutionplan`, `testexec`, `test`, `probe`,
  `testdoor`).
- `compatibility/`: runs legend-engine's tests and judges against its text (`com.legend.compat`).

The walls are guarded: no package in two modules; the core reaches no test machinery; no shipped artifact carries the
test runner or the harness; the core's contract with the test runner only shrinks (`CoreContractLedgerTest`); no row of
a core guard registers a test-runner or compatibility class or file (such rows go in compatibility's `System<Guard>`
subclasses). **The core collects no answer for a caller** `[CONVENTION: no guard measures it]`: exec writes every answer
to the writer its caller hands it.

## Pipeline — 11 steps, one driver

`com.legend.Compiler` (the planner, `//core:planner`) owns step ordering through J; `com.legend.Execution` runs a
planned query on a session (K). Planning never touches a database; a plan-only consumer depends on
`//core:plan_side`. Every step is the method its unit tests exercise; there is no orchestrator-only code path.

```
text                                                             [FRONTEND]
  A  lexer/            Lexer.tokenize                 text → TokenStream
  B  parser/, door/    PmcdParser, door.ModelFromText tokens → ParsedModel (core/README.md, step B)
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

**G½ runs on every execution path** — do not omit it when reasoning about the pipeline. The user-facing phases are
`error/LegendCompileException.Phase` (`PARSE, RESOLVE, NORMALIZE, MODEL, TYPE, MAPPING, LOWER, RENDER, EXECUTE`; no
error carries `RENDER` today). **Entry points** ([the full table](docs/decisions/pipeline-and-entry-points.md)):
`Compiler.compileModel(String)` (A→F, strict), `Compiler.buildModule(ParsedModel)` (A→F, every error),
`Compiler.compileAllBodies(ctx)`, `Compiler.compileFailures(model, edition)`, and `Compiler.query(ctx, query)` →
`TypedQuery`; `TypedQuery.plan(runtime)` and `Execution.run(...)` are the production seams; `testdoor.TestExecution`
runs a test body. Outside the planner, the test planner and the lowering, a class reaches the planner only by a listed
entry point (`ArchitectureTest.PLANNER_ENTRIES_ONLY`, default-deny).

## Layer ownership (the contract)

| Layer | Owns | Forbidden |
|---|---|---|
| **Lexer** | text → tokens | anything else; it is JDK-only and stays that way |
| **PmcdParser (ElementParser) / SpecParser** | tokens → `Protocol` records (the door makes them `model.PackageableElement`s), `protocol.spec.ValueSpecification` | type info, semantic decisions |
| **NameResolver** | simple name → FQN over the parsed model | consulting the compiled model; type checking |
| **ModelNormalizer** | legacy mapping DSL → synthesized `FunctionDefinition`s | mutating the model; running after the typer |
| **PureModelContext** (phase F) | definitions → `TypedElement` in a `ModelContext` | type-checking bodies (that is G, on demand) |
| **SpecCompiler / Typer** | `ValueSpecification` + model → `TypedSpec`; resolves overloads; computes types and multiplicities | mutating `ModelContext`; emitting MIR |
| **StoreResolver** | logical `TypedSpec` → physical | re-running type checks |
| **Lowerer** | `TypedSpec` → `SqlQuery` | naming SQL functions; SQL syntax; importing a dialect; any `String` field encoding a SQL operation |
| **SqlDialect** | `SqlQuery` → SQL string | inferring types; rewriting HIR; consulting the model |
| **PlanRunner / the writers** | a plan + a session → typed rows; a cell's text at the boundary (`result/`) | everything above; a writer decides nothing (`WriterCarriageGuardTest`) |
| **The judges** (the test runner's `testplan/` and `testexec/`) | a test body's verdict over typed rows | sending a statement; reaching a connection; a product query's path (`hostVerdictIsReachableOnlyFromTheVerdictSeam`) |

## Invariants

These numbers are load-bearing: javadoc cites them ("AGENTS.md invariant 4"). **Do not renumber;** append new rules at
the end. `[ENFORCED]` means a test fails if you break it; `[CONVENTION]` means nothing checks it, so it is on you.
`core/README.md` has its own, separate 12-invariant list. In full: [the ruling](docs/decisions/the-invariants.md).

- **1. The frontend does ALL AST walking and typing** `[CONVENTION]`. Phases F and G are the single source of truth for
  types: every expression gets a type, every overload a concrete signature. A type missing downstream is a frontend
  bug — fix the frontend.
- **2. The Lowerer does no type inference** `[CONVENTION]`. It reads annotated HIR and emits typed MIR. It MUST NOT
  infer or resolve types (no model lookups), dispatch on HIR types (`instanceof CInteger` to pick a MIR shape), parse
  function names to guess types, hold SQL syntax or SQL function names, or import a dialect. It MAY read HIR structure
  (function names, lambdas, ColSpecs) and type annotations, and dispatch structurally.
- **3. The dialect owns ALL SQL rendering** `[CONVENTION]`. Type names, keywords, function names and quirks live in
  the dialect (`SqlDialect`, base `AnsiSqlRenderer`, built by `com.legend.database.Databases`), written into ONE
  `SqlWriter` with each bound parameter at its `?`; a render method returns the writer, never a string a caller
  pastes. Never edit rendered SQL; exec does exactly three things beyond
  sending a plan's text (`docs/TENET_CHARTER.md` A3). `[ENFORCED]`: a session's statements take a `PlannedSql`, never
  a `String`. Render methods are switch expressions with **no `default ->` arm**; a variant a
  dialect cannot express gets an arm that throws.
- **3a. The MIR is closed and pure data** `[CONVENTION — dependency half ENFORCED]`. Sealed roots in `com.legend.sql`;
  no MIR method returns SQL, no `String` field encodes a SQL operation, no `FunctionCall(String name, args)`: a new
  native is a new MIR variant and a new render arm. **Stop signs:** a `toSql()` on a MIR record; a
  `FunctionCall("someFunc", args)` or a `mapXxxName(String)` in a lowering; a `sealed interface` with no `permits`.
- **4. NO FALLBACKS. NO DEFAULTING.** `[CONVENTION]`. If a type is unknown, fail. If a binding is missing for a
  resolved overload, throw. Every defaulting branch is a bug hiding behind a safety net.
- **5. Lazy loading of user packageable elements** `[CONVENTION in core]`. User types are referenced by FQN and found
  through `ModelContext.findClass` / `findEnum` / `findFunction`; never walk a dependency graph by field access.
- **6. F must not trigger G** `[CONVENTION]`. Function bodies stay `ValueSpecification` inside `TypedFunction`,
  type-checked on demand.
- **7. Store-only nodes must not escape their phase** `[ENFORCED — runtime]`. `TypedGetAll` and `TypedUserCall` must
  not survive phase H (`StoreResolver.assertNoStoreOnlyEscapees`).
- **8. The wall** `[ENFORCED — ArchitectureTest, rule "THE WALL"]`. No `com.legend..` → `com.gs.legend..` dependency,
  ever; no `util/` package anywhere.

## Where things are written down

- **The register** of every deliberate difference from upstream: `docs/SEMANTICS_REGISTER.md` (its rules) and
  `docs/register/` (one file a row, named by a slug).
- **The gates**: `docs/GATES.md` (read it before claiming anything is green) and `docs/gates/log/` (one file an entry).
- **The rulings**: `docs/decisions/` (one file each, named by a slug; an amendment is a dated "Amended" section).
- **Data in the plan**: `docs/DATA_IN_THE_PLAN_2026_11_09.md` — data enters a database through a load and only a load.
- **For people bringing a legend-engine project**: `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`.
- **CI**: `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md` (the clean sheet's plan is `PLAN.md` beside it);
  how CI judges, Bazel's exit code: `docs/records/ci-bazel-judges-2026-12-10/PLAN.md`.
  **Bazel in a cloud session**: `docs/CLOUD_SESSIONS.md`.
- **Programs**: their own plans and start pages under `docs/` and `docs/records/`; who works on what is the open pull
  requests and the `claude/...` branches. Which documents stand, which are directions, which are parked or history:
  [the table](docs/decisions/standing-documents.md). Of note: the one-edition plan of record is
  `docs/records/edition-homework/one-edition-BUILD-PLAN-2026-12-04.md`; read
  `docs/records/engine-plan-generator-NOTE-2026-12-04.md` before growing plan export or adding plan import.

## The dev loop: focused tests here, everything else in CI

The local loop proves the change; CI (about 10 minutes, 150 runners, a shared cache) proves everything else. In full,
with the user's words: [the ruling](docs/decisions/dev-loop-and-landing-2026-12-09.md).

| Tier | What | Where |
|---|---|---|
| 1. Focused | compile, then only what exercises the change: one test class (`--test_filter`), one corpus test (`bazel run //spec:corpus_one -- <duckdb\|h2> <test fqn>`), one PCT suite | the session, minutes |
| 2. The draft PR | every per-push lane on Linux, the heavy correctness tests among them, cached; widened by labels | CI, about 10 minutes |
| 3. Landing | green through the merge queue, the PR's audit passed; merged by the agent ([the merge flow](docs/decisions/merge-flow-2026-12-10.md)) | CI |

- **Open a DRAFT pull request** at the first commit worth checking, without asking, and push to it for each round.
  Marking it ready and merging are the agent's once the merge flow's conditions hold (below). Scratch branches
  (`claude/...`) are free.
- **Never push to a PR while its CI is running**, unless the push fixes a failure of that run: a push cancels the run.
  New work waits on a local commit until the run ends, then goes up in one push.
- **Labels are one-shot:** on for one run, on the final commit, put on or taken off only when no run is in progress,
  off when it ends. `run-heavy` (`//gates:nightly_extra`: the measurements and the scale tests; the heavy correctness
  tests run on every PR since 2026-12-10) for a change to core, the planner, a dialect, exec or the build; `run-cloud`
  where a cloud database could answer differently; `run-platforms` (macOS, Windows, Linux arm64) rarely. A major change
  takes `run-heavy` once, on its final commit, without asking. The by-hand tests no label runs
  (`//gates:heavy_dispatch`) are run by hand when the change can touch them.
- **What a PR runs:** every test is in a lane of `//gates:lanes`, which every PR runs, but the by-hand ones, the
  night's measurements and scale tests, the cloud databases and the known reds, each in its group of `//gates:heavy`
  (the product job's lane guard and `//tools/ci:heavy_groups_test`). Bazel would still skip a lane test incompatible
  with Linux x86-64, as it skipped `//tools/guards:classpath_test` everywhere until it ran again (2026-12-11).
- **Bazel judges:** every job's result is Bazel's exit code; Bazel's event log only describes (the job's summary, the
  night's report). One console read remains, a stated exception: the warehouse's launch check, a `bazel run` that greps
  the server's refusal (the user, 2026-12-10: "Keep the bazel run check"). Main's known reds (`//gates:known_red`,
  `//gates:cloud_bigquery_known_red`: the nightly's quarantine, normally empty once the heavy failures are fixed) are in
  no gating job. **A PR never adds a known red** (the user, 2026-12-10), and nothing PRs run is ever one: it is fixed or
  reverted.
- **The nightly** runs twice a day, everything afresh, and fills the cache; PRs never read it. Linux x86-64 runs every
  lane (`//gates:lanes`); macOS, Windows and Linux arm64 run `//gates:lanes_every_platform` (all but the heavy and
  browser lanes, for now: the user, 2026-12-11). A flaky test gets one retry everywhere, and every flaky test is
  reported.
- **What judges a change** is the tests' answers and the product's SQL size pins, which only go down. SQL text staying
  the same is not a goal.

**How a session works:**
1. **The narrowest runner first.** Reproduce a failure alone (its target, `--test_filter`, `corpus_one`), never by a
   full regeneration. No session runs `//gates:local`, the corpus or the stress suites as a round: the draft PR does,
   except condition 1 of a direct push to `main` (below).
2. **Probe, don't guess.** Print a shape you have not seen (a typed tree, a plan, a SQL text) once, with a temporary
   debug line never committed, then write the fix.
3. **Read the whole round before fixing anything:** group every failure of a CI run, fix them together, push once;
   read every regenerated golden diff against what the step predicted.
4. **Never block on a run:** long runs go in the background; while Bazel builds, do what needs no Bazel.
5. **An independent audit per PR, early and once.** Start it the moment the change's code is final, in parallel with
   CI and any measurement, never after them; from the fixed brief `tools/ci/AUDIT_BRIEF.md` (its seven fields, nothing
   else), at the PR's tier (medium for Markdown, high for other code, xhigh for `core/`, the build, CI, the guards and
   the rules). Fix every finding in one pass. **An audit carries forward** across later commits that touch only
   Markdown outside the rules (tier 0 by `tools/ci/tiers.py`: never `AGENTS.md`, `docs/decisions/`, `docs/designs/`,
   `docs/register/` or a file `AGENTS.md` links) or are clean merges of `main` (the gate checks this); anything else
   after it (code, a workflow, a build file, a merge that resolved a conflict) is re-audited, that diff alone. A third
   round goes to the user. Its record line is posted on the PR. In full: [the merge flow, amended
   2026-12-11](docs/decisions/merge-flow-2026-12-10.md).
6. **Bring to the user,** unmerged, every test whose answer moves (what a program or query is expected to answer
   changes, or a test is deleted or skipped; not a red test turning green, a pin going down or a revert PR) and every
   new difference from legend-engine, with its register row.

**Traps:** a heavy test `Killed` at Bazel's default concurrency: rerun it alone with `--jobs=3 --local_test_jobs=2`.
Postgres-backed tests in a cloud session: run them through `tools/postgres/as_unprivileged.sh`. Cloud credentials come
only from `tools/cloud-lane-credentials.sh` (`docs/CLOUD_SESSIONS.md`); nobody pastes a key anywhere.

## Landing a change

In full: [the merge flow](docs/decisions/merge-flow-2026-12-10.md) (the user, 2026-12-10: "mostly take me out of the
merge flow"), which amends [the dev loop's ruling](docs/decisions/dev-loop-and-landing-2026-12-09.md); the original
text: [pushing to main](docs/decisions/pushing-to-main.md).

- **Design first, where one is needed:** a new mechanism or contract, a change to what the product means, a new
  difference from upstream, CI or landing policy, a change to a ruling, a big refactor. One page in `docs/designs/`,
  signed off by the user (`**Signed off:** the user, <date>: "<their words>"`) before the work starts; a ruling is its
  own design. A PR adding or amending a design or a ruling lands on the user's word. **The user's go-ahead on a
  change, as described to them, is that word** for the plan, design or ruling text that records it; a new question
  arises only where the PR departs from what they approved.
- **An agent merges its own PR when:** `gates green` holds through the merge queue; an independent audit at the PR's
  tier passed for the head commit, or for an earlier one with only Markdown commits outside the rules or clean merges of
  `main` after it (its record line on the PR); its design is signed off, or the auditor confirmed it needs none; and no
  escalation is open. Someone else's PR needs the same and the user's approving review of its head; agents never approve
  a PR. A landing of more than one change always goes through a PR; its CI is Linux, and the nightly checks the other
  platforms.
- **Until the user's switches** (the merge flow's section 6: a checks ruleset nobody bypasses, today's ruleset kept
  for the approval), every merge bypasses the ruleset: the merging agent checks the conditions by hand, reading the
  first as `gates green` on the PR's head (it reports on every PR: in about a minute for one that only adds or edits
  Markdown no test reads), and the second by the `independent audit` status. With no queue yet, PRs each green alone
  can still turn `main` red together.
- **Escalate to the user, unmerged:** a test's answer moving (step 6); a new difference from upstream; a pin of
  `OneEqualityLedgerTest` or `OneSeamLedgerTest` rising; a test joining a known-red suite; drift from the design; a
  must-fix the author disputes; a third audit round; anything irreversible or costly.
- **Red on `main`:** whoever's merge or direct push turned it red rolls forward when the fix is simple (a fix PR
  through the same gates, within the hour); otherwise reverts at once, by a revert PR (the exact `git revert` of that
  commit, needing no audit). Tell the user either way.
- **No session pushes to `main` without the user's explicit word, in that session.** A ratified plan that names a
  landing is not the go. Any other revert, a reset or a force push of `main` is likewise the user's call.
- **A direct push to `main`**, for one small change the user asked to land, needs all of:
  1. **The local gate is green.** Rebase onto the latest `origin/main`, then
     `bazel test --lockfile_mode=error //gates:local`; say so in the commit message ("local gate: //gates:local green").
  2. *(Retired 2026-12-07, kept so the numbering holds.)*
  3. **Red on `main`.** Watch `main`'s CI; if it goes red, roll forward if simple, else revert at once by a revert PR
     (above), and tell the user either way.

  The conditions are necessary, never sufficient: a session that has met them says so and asks.

## Asking the user

In full: [the merge flow, amended 2026-12-11](docs/decisions/merge-flow-2026-12-10.md).

- **Decide and do, without asking,** everything the rules already allow: opening, pushing and marking a PR ready;
  labels; a nightly trial; a timing or probe run; a follow-up PR for a finding; merging when the merge flow's
  conditions hold.
- **Ask only** for the escalation list and for what the rules call the user's word: a new design or ruling, or a
  change to one; a push to `main`; anything irreversible or costly.
- **Ask once:** one message at a natural checkpoint, every open decision with a recommendation and its reason. Never
  ask again what was answered; never ask before the result it depends on is in; never call a PR ready before its audit
  passed for, or carries to, the commit that will merge.
- **Keep the work moving between questions:** what waits on CI or an audit runs in parallel, and a report gives
  results, not progress.

## Common mistakes (don't repeat)

Numbered and cited by number: append, never renumber. In full: [the ruling](docs/decisions/common-mistakes.md).
1. **`(int) longValue`** — a boxed `Long` cannot raw-cast to `int`. Use `.intValue()`.
2. **Hardcoding SQL in lowering** — emit a typed MIR variant; the dialect renders it.
3. **Naming SQL functions in lowering** — no `FunctionCall("name", args)`.
4. **`String mapXxxName(String pureName)` helpers in lowering** — stringly-typed dispatch leaking SQL.
5. **Adding a normalization instead of fixing the root cause.**
6. **Adding fallbacks or defaults** — fail loudly; fix the compiler.
7. **"Fixing" a fallback by changing what it defaults to** — make it throw, find why the layer above produced
   nothing, fix that layer. The fallback existing is the bug.
8. **`default ->` in a render method** — add the missing arm.
9. **Type inference in the Lowerer** — it reads types, never infers them.
10. **A compiler lenient on missing model elements** — it MUST throw; if a test's class is not found, fix the test's
    model setup.
11. *(Retired with Maven, 2026-09-22, kept so the numbering holds.)*
12. **"H2 has no lists"** — H2 2.5 HAS arrays; it lacks `LATERAL` and an `UNNEST` of another table's column. On H2,
    `... reached a dialect without a list encoding` means LITE'S dialect does not write it yet (`sql/dialect/H2.java`).
    Never write "H2 cannot" for a list, and never design around it.
