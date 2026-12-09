# Legend Lite — the briefing for coding agents

> **This file is read by AI coding assistants. Follow these rules strictly.** It is the briefing: the goals, the rules,
> the map, how to work. Each rule is stated here in brief and links to its ruling in `docs/decisions/`, which holds the
> ruling as the user made it, with its words and dates; where the two seem to differ, the ruling governs and this file
> is fixed. Status and plans live in their own documents, never here. (Restructured 2026-12-09, the user: "What's the
> right expert industry practice", then "Yes": the rulings moved word for word to `docs/decisions/`, one file each.)

## The goals of record

Ratified by the user, 2026-11-07: `docs/GOALS_OF_RECORD_2026_11_07.md`. Read it before reopening any "where does this
live / may this run here" debate.
- **G1 One road:** one compiler, one planner, one exec. No walk, no second evaluator.
- **G2 Judge parity:** the host and database judges reach the same verdict everywhere.
- **G3 A lean product path:** typed values matched by type and value, lean SQL, fast exec.
- **G4 Provable separation:** plan only plans, exec only execs, judge and driver included. The plan is SQL and data
  only, never Java; exec runs only the plan's statements; proven at run time (`RunScope`) and at compile time (ArchUnit).
- **G5 Compatibility at the edge:** contained, one direction (the edge depends on the product, never the reverse).
- **G6 The database does the work.** Small Java formatting, the appeals and the referee are allowed only at the edge.
- **G7-G11** (accepted 2026-11-07): no fallbacks, ledgered fidelity, a guard for every goal, determinism, the plan as
  portable data.

**North star:** *Total Knowledge, Demand-Driven Work* — eager and total about knowledge (parse, index, manifest), lazy
about work (type-check bodies, lower, SQL, execute). `docs/TENETS.md` before any "lazy vs eager?" decision.

**Guard files are load-bearing.** The ArchUnit rules, ratchet constants, allowlists and ledgers under `core/src/test`
(and `PctDisciplineTest`) are this file's rules in mechanical form. A ceiling, pin or allowlist entry moves ONLY with a
dated justification comment naming the task or incident — never as an edit in passing to make a build green
(`docs/FOUNDATIONS_PLAN.md` §0.4). CI's shrink-only job holds the watched pins against the merge-base.

## The rules, in brief

Each links to its ruling. Cite them by name ("the print rule", "tenet 3 of the six"), never by a position here.

- **The execution tenet** — *Java orchestrates, the database executes*, an invariant: no host interpreter; the query
  compiler executes no values; the egress boundary is a few irreducible carriage sites plus a named, shrinking residue
  (`JavaEvalLedgerTest`). JDBC lives only in the registered seam classes; `exec` depends on no planning library (the
  wall, `tools/deps/core-layers.txt`, `ArchitectureTest.execReachesNoPlanning`); every statement a session runs is the
  plan runner's. Adjudication: `docs/TENET_CHARTER.md` and `docs/JAVA_EVICTION_PLAN.md` §1 before any "may Java compute
  this?" decision. → [`docs/decisions/execution-tenet.md`](docs/decisions/execution-tenet.md)
- **The reference-checkout tenet** — legend-pure's and legend-engine's checkouts are spec and test input only, never
  runtime components; the platform stdlib is lite's own, signatures verified against the pinned sources, never loaded.
  The line: does the checkout feed the thing under test (fine) or the thing judging or running (violation)?
  → [`docs/decisions/reference-checkout-tenet.md`](docs/decisions/reference-checkout-tenet.md)
- **The upstream-fidelity tenet** — lite follows Pure: a Pure program means what legend-pure's definition says.
  legend-engine's formats are matched at the edge, and its answers where they agree with Pure. A departure is posted to
  the user case by case before it lands and recorded in the register (`docs/SEMANTICS_REGISTER.md`, rows in
  `docs/register/`); both upstream answers are read from the pinned sources or asked of the engine runner, never
  recalled. The core takes Pure's meaning; compatibility lives at the edge; where matching Pure needs disproportionate
  SQL for a rare or cosmetic difference, the core takes the database's native answer and records it — never for a
  verdict that flips on ordinary inputs, lost data, or a NULL where Pure raises.
  → [`docs/decisions/upstream-fidelity-tenet.md`](docs/decisions/upstream-fidelity-tenet.md)
- **The six tenets** `[CONVENTION until B5's guards]` — 1. the database computes every value the product produces
  (compatibility's presentation is Java at the edge where it can be); 2. Java orchestrates and decides nothing about a
  value; 3. compatibility re-spells, never re-computes; 4. upstream is the spec of the answer, never the design; 5. two
  judges in the product, one in compatibility; 6. no modes in the core — differences by audience live only at the door
  and in the presenters, with one exception, **the edition** (`lite`, `pure`, `engine`), a property of the code read by
  the type-checker alone (`compiler.spec.edition`), invisible after it.
  → [`docs/decisions/six-tenets-and-the-edition.md`](docs/decisions/six-tenets-and-the-edition.md)
- **The one-edition goal** — every mechanism that makes behaviour differ by who is asking is deleted or moved to its
  kind's one home; a new mechanism beside the old ones is never the outcome; success is the census's numbers at zero,
  held by a guard. → [`docs/decisions/one-edition-goal.md`](docs/decisions/one-edition-goal.md)
- **The one-seam goal** — behaviour may differ by who is asking only at four seams (the edition rows, read by the
  type-checker; the door's input; the door's presenter; the harness's door table). The finish line is ZERO calls into a
  hook from outside its place and zero flags; fewer ifs, an if behind an interface, or a do-nothing object is not
  consolidation. Proof is a number from a guard reading the compiled classes (`OneSeamLedgerTest`); every report leads
  with the numbers; every step gets an independent audit; uncertain pieces get a spike first.
  → [`docs/decisions/one-seam-goal.md`](docs/decisions/one-seam-goal.md)
- **Folds and error records** — the compiler folds constants and facts fixed by the types, never row data, and
  compares two written values only of a kind whose token is the value (String, Boolean, an enumeration's value, a whole
  number); a raised error's record is typed output, which compatibility may word in Java.
  → [`docs/decisions/folds-and-error-records.md`](docs/decisions/folds-and-error-records.md)
- **Asserts are a product feature** — the core defines what an assert computes, planned like any query; the test runner
  runs tests, decides pass or fail and words the failure, in Java, never in SQL.
  → [`docs/decisions/asserts-are-a-product-feature.md`](docs/decisions/asserts-are-a-product-feature.md)
- **The print rule** — at a compatibility door a print at the END (a `toString()`, `toCSV`, a TDS's `csv`) is stripped;
  what is left is planned exactly as lite plans it; the typed answer comes back to Java, which prints upstream's text at
  the edge with one printer per format; a closed list of string functions and the JSON walk after the print run in Java
  at the edge; a print in the MIDDLE of a computation is lite's own text, a register row. Never run anything in order to
  print. Do not re-derive it. → [`docs/decisions/print-rule.md`](docs/decisions/print-rule.md)
- **The text rule** — who defines the format decides who writes it: a format the function defines (padding, quoting, a
  prefix, a separator) the database writes where it costs a cast or one native function; a value's own spelling as
  upstream's Java runtime prints it (a Float's digits, a Decimal's scale) is never imitated in SQL. Test: can the format
  be said in one line without "as Java prints it"? → [`docs/decisions/text-rule.md`](docs/decisions/text-rule.md)
- **The equality rule — strict typing** — two values are equal only with the same type and the same value. Different
  types known at compile time are a compile error naming the fix; numbers are two families (exact: Integer and Decimal,
  compared by value; approximate: Float), never mixed; a number literal reads as the type it is written against when
  exact there; two tables compare by columns and rows in order (`hasSameElements` for any order); an empty side follows
  Pure; `eq` is legend-pure's; upstream's looseness lives at the doors. **There is not one comparison code yet**: its
  finish line is `OneEqualityLedgerTest`'s numbers. → [`docs/decisions/equality-rule.md`](docs/decisions/equality-rule.md)
- **The world-map tenet** — Pure code is natives (one Java SQL lowering rule each), platform semantics (Java, designed
  from the engine's Pure as spec) or programs (input to the compiler, never ported to Java); the unroll compares
  spelled tokens and never computes a value. `docs/WORLD_MAP.md`. → [`docs/decisions/world-map-tenet.md`](docs/decisions/world-map-tenet.md)

**Authoritative spec:** `core/README.md` — folder layout, per-package contracts, open decisions. Layer rationale:
`docs/pipeline-architecture.md` (backend) and `docs/frontend-architecture.md` (frontend), written against the frozen
`engine/` tree: their reasoning governs, their type names do not.

## The map

**One tree, three folders.** The legacy `engine/` module is deleted (2026-08-11; recover from git history before
`4e3f0552`, never resurrect it). `core/` is the product: the compiler, planner, exec, dialects, the server, the
compatibility edge's product half (`com.legend.edge`) and the product's tests. `test-runner/` is the test runner, built
on the core (`testplan`, `testexecutionplan`, `testexec`, `test`, `probe`, `testdoor`). `compatibility/` runs
legend-engine's tests and judges against its text (`com.legend.compat`: the test runner and the harness). A file is
placed by what it is. The walls between them are guarded (no package in two modules; the core reaches no test machinery;
no shipped artifact carries the test runner): → [`docs/decisions/three-folders.md`](docs/decisions/three-folders.md)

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
  B  parser/           ElementParser.parse            tokens → ParsedModel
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
TYPE, MAPPING, LOWER, EXECUTE`. Note there is **no `RENDER`**. Every
user-visible error carries one of these eight.


### Entry points

`Compiler.compileModel(String)` (A→F, strict), `Compiler.buildModule(ParsedModel)` (A→F, tolerant: every error, a wall
map), `Compiler.compileAllBodies(ctx)`, `Compiler.compileFailures(model, edition)`, `Compiler.query(ctx, query)` →
`TypedQuery`, `TypedQuery.plan(runtime)` and `Execution.run(...)` (the production seams), `testdoor.TestExecution`
(a test body: planned whole by the test planner, run by the test runner; no walk). The full table, what each does and
how it fails, and the rules on who may reach the planner's packages:
→ [`docs/decisions/pipeline-and-entry-points.md`](docs/decisions/pipeline-and-entry-points.md)

## Layer ownership (the contract)

| Layer | Owns | Forbidden |
|---|---|---|
| **Lexer** | text → tokens | anything else; it is JDK-only and stays that way |
| **ElementParser / SpecParser** | tokens → `model.PackageableElement`, `protocol.spec.ValueSpecification` | type info, semantic decisions |
| **NameResolver** | simple name → FQN over the parsed model | consulting the compiled model; type checking |
| **ModelNormalizer** | legacy mapping DSL → synthesized `FunctionDefinition`s | mutating the model; running after the typer |
| **PureModelContext** (phase F) | definitions → `TypedElement` in a `ModelContext` | type-checking bodies (that is G, on demand) |
| **SpecCompiler / Typer** | `ValueSpecification` + model → `TypedSpec`; resolves overloads; computes types and multiplicities | mutating `ModelContext`; emitting MIR |
| **StoreResolver** | logical `TypedSpec` → physical | re-running type checks |
| **Lowerer** | `TypedSpec` → `SqlQuery` | naming SQL functions; SQL syntax; importing a dialect; any `String` field encoding a SQL operation |
| **SqlDialect** | `SqlQuery` → SQL string | inferring types; rewriting HIR; consulting the model |
| **PlanRunner / the writers** | a plan + a session → typed rows; a cell's text at the boundary (`result/`) | everything above; a writer decides nothing (`WriterCarriageGuardTest`) |
| **The judges** (the test runner's `testplan/` and `testexec/`, in `test-runner/` since step 9's S5; `judge/` from D71, 2026-10-30, until slice 5, 2026-11-09) | a test body's verdict over typed rows: the host lattice, the grid compare, the canonical instruments, the verdict batch (the SQL-text replay referee is compatibility's, `compatibility/test-harness`) | sending a statement; reaching a connection; a product query's path (reachable from the verdict seam alone: `hostVerdictIsReachableOnlyFromTheVerdictSeam`) |


## Invariants

> **These numbers are load-bearing:** javadoc sites cite them by number ("AGENTS.md invariant 4"). **Do not renumber;**
> append new rules at the end. `[ENFORCED]` means a test fails if you break it; `[CONVENTION]` means nothing checks it,
> so it is on you. `core/README.md` has its own, separate 12-invariant list; do not merge the two. The full text of each,
> with its history: → [`docs/decisions/the-invariants.md`](docs/decisions/the-invariants.md)

### 1. The frontend does ALL AST walking and typing `[CONVENTION]`
The element compiler (phase F) and the expression compiler (phase G: `SpecCompiler`, `Typer`, `InferenceKernel`) are the
single source of truth for types: every expression and call gets a type, every overload a concrete signature. A type
missing downstream is a frontend bug — fix the frontend.

### 2. The Lowerer does no type inference `[CONVENTION]`
It reads annotated HIR (structure from typed nodes, types from annotations) and emits typed MIR records. It must not
infer or resolve types, validate, dispatch on type, parse function names to guess types, contain SQL syntax or SQL
function names, or import a dialect.

### 3. The dialect owns ALL SQL rendering `[CONVENTION]`
Type names, keywords, function names and quirks live in the dialect (`sql/dialect/`, base `AnsiSqlRenderer`; one
interface, `SqlDialect`: `render(SqlQuery)`, `renderStatement`, `render(SqlDdl)`, `render(SqlDml)`). A dialect writes into
ONE `SqlWriter`, each bound parameter where its `?` is. Never edit rendered SQL after it is written; exec may do exactly
three things beyond sending a plan's text (keyed regions, planned branches, declared read-backs). Render methods are
switch expressions with **no `default ->` arm**; an unsupported variant's arm throws.

### 3a. The MIR is closed and pure data `[CONVENTION — dependency half ENFORCED]`
Sealed roots in `com.legend.sql` (`SqlQuery`, `SqlSource`, `SqlExpr`, `SqlAgg`, `SqlType`). No method on a MIR type
returns SQL; no MIR type references a dialect; no `String` field encodes a SQL operation (one carve-out:
`SqlExpr.Cast(expr, pureTypeName)`); no `FunctionCall(String name, args)` catch-all — a new native is a new MIR variant
and a new render arm; lambdas are `SqlExpr.Lambda`. `ArchitectureTest.sqlLayerIsStandalone` holds the dependency half.

### 4. NO FALLBACKS. NO DEFAULTING. `[CONVENTION]`
If a type is unknown, fail. If a binding is missing for a resolved overload, throw. Every defaulting branch is a bug
hiding behind a safety net.

### 5. Lazy loading of user packageable elements `[CONVENTION in core]`
Platform types are always loaded; user types are FQNs (`Type.ClassType("my::app::Person")` does not imply loaded).
Structural access goes through `ModelContext.findClass` / `findEnum` / `findFunction`; long-lived fields hold FQN strings.
No guard checks this in core.

### 6. F must not trigger G `[CONVENTION]`
Function bodies stay `ValueSpecification` inside `TypedFunction`, type-checked on demand.

### 7. Store-only nodes must not escape their phase `[ENFORCED — runtime]`
`TypedGetAll` and `TypedUserCall` must not survive phase H (`StoreResolver.assertNoStoreOnlyEscapees`).

### 8. The wall `[ENFORCED — ArchitectureTest, rule "THE WALL"]`
No `com.legend..` → `com.gs.legend..` dependency, ever; no `util/` package anywhere.

## Where things are written down

- **The register** of every deliberate difference from legend-pure and legend-engine: `docs/SEMANTICS_REGISTER.md`
  (its rules) and `docs/register/` (one file a row; a new row is a file named by a slug, no number).
- **The gates**: `docs/GATES.md` (the standing rules; read before claiming anything is green) and `docs/gates/log/`
  (one file an entry).
- **The rulings**: `docs/decisions/` (one file each; a new ruling is a new file named by a slug).
- **People bringing a legend-engine project**: `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`.
- **Programs and their state**: each program's own plan and start page under `docs/` and `docs/records/`; who is
  working on what: the open pull requests and `claude/...` branches. The table of program documents as it stood on
  2026-12-09: [`docs/decisions/standing-documents.md`](docs/decisions/standing-documents.md).
- **Bazel in a cloud session**: `docs/CLOUD_SESSIONS.md`.

## The dev loop: focused tests here, everything else in CI (the user, 2026-12-09)

Rewritten 2026-12-09, when CI became about 10 minutes on 150 runners with a shared cache (the CI clean sheet,
`docs/records/ci-clean-sheet-2026-12-07/`): the local loop proves the change, CI proves everything else. The user's
words: "should we rethink our local dev loop strategy holistically?", then, of the tiers, "Yes widen, rarely rarely all
platforms, sometimes all heavy with cloud and sometimes without", and a standing yes to draft PRs for CI's feedback.
The sections it replaces (the fast dev loop of 2026-11-24, the fast setup of 2026-11-25: full local rounds, a session
for the heavy tests, a session per database lane) are in git history.

**The tiers:**

| Tier | What | Where | Time |
|---|---|---|---|
| 1. Focused | compile, then only what exercises the change: one test class (`--test_filter`), one corpus test (`bazel run //spec:corpus_one -- <duckdb\|h2> <test fqn>`), one PCT suite | the working session | minutes |
| 2. The draft PR | every per-push lane on Linux, cached: a test the change does not reach answers from BuildBuddy; widened by labels (below) | CI | about 10 minutes |
| 3. Landing | the PR's last green run, the merge on the user's word | CI | -- |

**The draft PR.** A session opens a DRAFT pull request as soon as it has a first commit worth checking, without asking
(the user, 2026-12-09), and pushes to it for each round of feedback. **Never push to a PR while its CI is running**
unless the push fixes a failure of that same run: a push cancels the run in progress (`gate.yml`'s concurrency), and
a run cancelled with one job left is a round thrown away (2026-12-09, PR #170: 96 jobs done, cancelled by a push of
unrelated work; the user: "This is the opposite of developer friendly fast loops"). New work waits on a local commit
or a scratch branch until the run ends, then goes up in one push. Marking it ready for review, and merging, stay the
user's word. Scratch branches (`claude/...`) stay free as before, for anything not meant for CI.

**The labels** widen a PR's CI; each runs cached and judges as the nightly does (a target on
`tools/ci/nightly_known_red.txt` is main's red and leaves the job green):

| Label | Adds | When |
|---|---|---|
| `run-heavy` | the nightly's heavy groups (`//gates:nightly_extra`: the server databases' PCT and #TS tests, PCT's other databases and channels, the door-parity and reference corpora, the reports, the scale measures) | sometimes: a change to core, the planner, a dialect, exec or the build |
| `run-cloud` | the cloud databases (Snowflake with its #TS tests, Databricks, BigQuery) | sometimes: a change a cloud database could answer differently |
| `run-platforms` | macOS and Windows | rarely: numerics, file paths, processes, the build |

Linux arm64 and a platform whose last nightly was red join a PR by themselves (the plan job of `gate.yml`).

**A major change takes the heavy run once, on its final commit.** This keeps two rulings of 2026-11-27 in the new
form: "Have to run the lanes always when making major changes" -- a change to core, the planner, a dialect, exec or
the build gets `run-heavy`, and `run-cloud` where a cloud database could answer differently, without asking; and "No
check twice" / "Don't start all the work if it's not done" -- the labels go on once the code is final (the session's
own round and the audit's fixes in), not on every draft push. The by-hand tests no label runs (`//gates:heavy_dispatch`:
the #IQ corpus, the Postgres regression, the probes needing a corpus or an account kept out of the repository) are
run by hand when the change can touch them.

**The nightly** (`nightly.yml`, 06:41 UTC, a 09:47 backup) runs everything AFRESH on every platform, the heavy groups
and the cloud: it finds flakes and drift, and is never a step of a landing. A person starts it by hand only to see a
result without the cache.

**What judges a change** is the tests' answers (core, PCT, the relational corpus, the stress corpus) and the product's
SQL size pins, which may only go down. SQL text staying the same is not a goal.

**How a session works:**
1. **The narrowest runner first.** A failure, local or CI's, is reproduced alone (its target, `--test_filter`,
   `corpus_one`); never a full regeneration to see one failure. No session runs `//gates:local`, the corpus or the
   stress suites as a round: the draft PR does. The one exception is condition 1 of "Pushing to main" below, for the
   rare direct push the user asked for.
2. **Probe, don't guess.** Where a fix depends on a shape you have not seen (a typed tree, a plan, a SQL text), print
   it once with a temporary debug line in the Bazel tree (never committed) and the narrow runner, then write the fix.
3. **Read the whole round before fixing anything.** Every failure of a CI run is read and grouped first; the fixes are
   made together, then one push. A golden regenerated at the end of a step can carry a line that is not the step's:
   read every regenerated diff against what the step predicted.
4. **Never block on a run** (the user, 2026-11-25). Every long run in the background, its completion posting back;
   never a foreground wait loop. One Bazel server a container: while it builds, do what needs no Bazel (code in a
   second worktree, `git worktree add`, records, reviews), and research goes to subagents.
5. **An independent audit per step**, by a subagent given the diff and the rules, never the author's conclusion (high
   effort; xhigh before a landing), run beside the next work, its fixes in the next commit.
6. **Every test whose answer moves and every new difference from legend-engine** is gathered and brought to the user at
   the end of the step, with its register row.

**Traps:**
- At Bazel's default concurrency the container's memory limit kills a heavy test now and then (its log ends mid-run,
  the summary says `Killed`): rerun it alone, with `--jobs=3 --local_test_jobs=2`.
- In a cloud session, the Postgres-backed tests (`//core:is_numeric_probe_test`, `//datacube:verify_app_test` and the
  rest) fail only because the container runs as root: run them through `tools/postgres/as_unprivileged.sh`.
- A cloud database run by hand in a session (rarely needed now: `run-cloud`) takes its credentials from
  `tools/cloud-lane-credentials.sh <database>` with the Legend Dev environment's AWS key, and
  `LEGENDLITE_PCT_CLOUD_PROPERTIES=$HOME/.legendlite/cloud-pct.properties`; nobody pastes a key anywhere
  (`docs/CLOUD_SESSIONS.md`).
- A session in another account cannot be reached with `get_session` or `send_message`; its work reaches this one only
  through a pushed branch.

## Pushing to main

Sessions may push to `main` directly (decision D17 of `docs/BAZEL_FIRST_CLASS_WORKPLAN_2026_10_03.md`, the
fast loop), on three conditions. `main`'s ruleset (applied with P0-14) blocks direct pushes from everyone
except the repository owner, and sessions run as the owner, so these conditions are kept by convention, not
by GitHub:

1. **The local gate is green.** Rebase onto the latest `origin/main`, then
   `bazel test --lockfile_mode=error //gates:local` (CI's lock check: a `MODULE.bazel` edit without its lock
   fails here, not in CI); push only if it passes. Say so in the commit message ("local gate: //gates:local
   green"). It is lighter than CI: the heavy lanes and `bazel build //...` run there only.
2. **(Retired 2026-12-07, kept so the numbering holds.)** Windows-sensitive changes went through a PR by
   `.github/CODEOWNERS`, suspended since 2026-10-04; the user deleted CODEOWNERS ("we can completely remove that is not a
   real thing", the CI clean sheet, 2026-12-07). The Windows guard is the nightly and its block on PRs (above). A change
   large enough to need an independent review still goes through a PR (`.github/pull_request_template.md`).
3. **Revert on red.** After a push, watch `main`'s CI. If it goes red, revert your own commit at once, then fix
   it in a PR. Tell the user either way.

**The build rebuild program lands without PRs** (the user, 2026-10-06): an audit, the local gate, one full CI run on
the branch, then that exact commit pushed to `main` (`docs/build-inventory/program/START_HERE.md` §4). Whether other
work keeps a PR path is open (`docs/build-inventory/program/PHASE_8.md` OD-9).

**No session pushes to `main` without the user's explicit word, in that session (the user, 2026-10-26, after the
plan path branch's 170-commit landing went straight to `main` on the strength of the rules above, turned 15 CI lanes
red, and was reverted and reset).** The three conditions are necessary, never sufficient: a session that has met them
says so and asks; a ratified plan that names a landing is not the go. A landing of more than one change (a long-lived
branch, a merge of `main` carried back) goes through a PR whatever the rules above say, so CI runs on every OS before
it lands: the local gate does not cover Windows, arm, macOS, the corpus lanes or the product build, and the branch had
never run CI. Decision D17's fast loop stays for one small change the user asked to land. A revert, a reset or a
force push of `main` is likewise the user's call, never a session's own.

A documentation-only PR gets no gate run (`gate.yml`'s `paths-ignore`), so `gates green` never reports on it:
the owner merges it by bypass.

## Common mistakes (don't repeat)

1. **`(int) longValue`** — boxed `Long` cannot raw-cast to `int`. Use `.intValue()`.
2. **Hardcoding SQL in lowering** — emit a typed MIR variant; the dialect renders it.
3. **Naming SQL functions in lowering** — no `FunctionCall("name", args)`.
4. **`String mapXxxName(String pureName)` helpers in lowering** — the smoking
   gun of stringly-typed dispatch leaking SQL into the wrong layer.
5. **Adding a normalization instead of fixing the root cause.**
6. **Adding fallbacks or defaults** — fail loudly; fix the compiler.
7. **"Fixing" a fallback by changing what it defaults to** — if a default
   branch is being hit: (a) make it throw, (b) find why the upstream layer
   produced nothing, (c) fix that layer. The fallback existing is the bug.
8. **`default ->` in a render method** — add the missing arm.
9. **Type inference in the Lowerer** — it reads types, never infers them.
10. **Making the compiler lenient on missing model elements** — it MUST throw
    if a referenced class, property or type is absent. If a test fails because
    a class is not found, **fix the test's model setup**. Never degrade silently.
11. **(Retired with Maven, 2026-09-22 — kept so the numbering holds.)** Under
    Maven, `mvn -pl <module> test` resolved `legend-lite-core` from `~/.m2`, not
    the reactor, and silently tested a stale jar. Bazel builds every dependency
    from source on every `bazel test`; there is no installed jar to go stale. The
    lesson that remains: a gate result is only about the target that produced it
    — `bazel test //...` for the whole chain (docs/GATES.md).
12. **"H2 has no lists" (the user, 2026-11-28: "h2 can do lists, we have to change wherever it says it can't bc
    every single session keeps getting this wrong").** H2 2.5 HAS arrays: a literal, an element by position, its
    size, membership, concatenation, a slice, `ARRAY_AGG` with an order and a filter, `UNNEST` of a constant array
    (with its ordinal), arrays of rows and of arrays (run: `docs/records/database-recheck-2026-11-26/h2-arrays-run-2026-11-28.md`).
    What H2 lacks is `LATERAL` and an `UNNEST` of ANOTHER table's column; a row's array is still read by position
    over `SYSTEM_RANGE`. The refusal `... reached a dialect without a list encoding` on H2 is LITE'S dialect not
    writing the operation yet (`sql/dialect/H2.java`, `listCall`; the fix is researched as D7 of
    `docs/records/database-recheck-2026-11-26/START_HERE.md`). Never write "H2 cannot" for a list: write "lite's H2
    dialect does not write it yet", and never design around it as if it were H2's limit.
