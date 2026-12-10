# Legend Lite — the briefing for coding agents

> **This file is read by AI coding assistants. Follow these rules strictly.** It is the briefing: the goals, the rules,
> the map, how to work. Each rule under "The rules" and "Invariants" is stated here in brief and links to its ruling in
> `docs/decisions/`, which holds it as the user made it, with their words and dates. On what was ruled, the ruling
> governs, and where the two seem to differ this file is fixed; on what the code and CI are now (a ruling's file may
> describe mechanics since changed), this file does. The goals, the guard-files rule, the layer table, the dev loop and
> the common mistakes are in full here. Programs' plans and progress live in their own documents, never here.
> (Restructured 2026-12-09, the user: "What's the right expert industry practice", then "Yes": the rulings moved word
> for word to `docs/decisions/`, one file each.)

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
stricter:** `OneEqualityLedgerTest`'s and `OneSeamLedgerTest`'s pins, and the one-seam places' lists of hook types, move
up ONLY on the user's own word, never by a dated note.

## The rules

Each rule links to its ruling, which governs. Cite a rule by its name ("the print rule", "tenet 3 of the six"), never by
its position here (the numbered lists keep their numbers: the invariants, the six tenets, the conditions of a push, the
common mistakes). A citation "AGENTS.md, <rule or section>" written before
2026-12-09 means that rule's file in `docs/decisions/`.

### The execution tenet — Java orchestrates, the database executes

An invariant, not an aspiration. → [`docs/decisions/execution-tenet.md`](docs/decisions/execution-tenet.md)
- No host interpreter remains; the query compiler executes no values; the egress boundary is a small set of
  irreducible carriage sites plus a named, shrinking residue (`JavaEvalLedgerTest`).
- JDBC and the drivers live only in the JDBC census's registered classes (`JdbcSurfaceCensusTest.REGISTER`), each pinned
  to the acts it may perform; in core's main code `JdbcStatements` is the one sender. `exec` depends on no planning
  library (the wall: `tools/deps/core-layers.txt`, `ArchitectureTest.execReachesNoPlanning`); every statement a
  session runs is the plan runner's; a session is made by `exec` alone; no `java.sql` or driver type appears in a
  public signature outside `exec`.
- Enforcement is mechanical, with known limits: guards catch drift, not adversaries.
- Before any "may Java compute this?" decision, consult the adjudication authority, `docs/TENET_CHARTER.md` and
  `docs/JAVA_EVICTION_PLAN.md` §1's rule —
  query-time values go to the database; build-time model text to typed constants; engine-exact text to a render
  target of the one compiler.

### The reference-checkout tenet — an invariant

→ [`docs/decisions/reference-checkout-tenet.md`](docs/decisions/reference-checkout-tenet.md)
- legend-pure's and legend-engine's checkouts are spec and test input only, never runtime components.
- The platform stdlib (`meta::pure::functions::*`) is lite's own: signatures verified verbatim against the pinned
  sources, never loaded from them.
- The line: does the checkout feed the thing under test (fine) or the thing judging or running (a violation)?
- Its one guard (`LibraryPlatformNamespaceGuardTest`, over `MinimalCorpus.refusePlatformNamespace`) guards the corpus
  harness's library loading, not a product road.

### The upstream-fidelity tenet — lite follows Pure

→ [`docs/decisions/upstream-fidelity-tenet.md`](docs/decisions/upstream-fidelity-tenet.md)
- A Pure program means what legend-pure's definition says. legend-engine's and legend-pure's formats (result and error
  envelopes, printed values) are matched at the edge; legend-engine's answers are matched where they agree with Pure.
- Where legend-engine departs from Pure, lite answers Pure's way, and the difference is posted to the user case by case
  before it lands and recorded as a row of the register (`docs/SEMANTICS_REGISTER.md`, rows in `docs/register/`).
- Both upstream answers are read from the pinned sources or asked of the engine runner, never recalled or guessed.
- **A divergence that is not a row is a defect; a row the user did not rule is a defect too.**
- The core takes Pure's meaning whenever there is a choice (a reasoned departure where Pure's answer is an artifact of
  its implementation, as a ruled register row); compatibility lives at the edge. Where matching Pure would need
  disproportionate SQL
  (a CASE tree per dialect, a subquery per value, a table function; a cast or one native function per value is
  proportionate) for a rare or cosmetic difference, the core takes the database's native typed answer and records it
  (a register row, and a known-quirks table that grows only by the user's word). Never for a verdict that flips on
  ordinary inputs, lost data, or a NULL where Pure raises.
- Core presentation is one product spelling per type; upstream's spellings and legend-engine's departures from Pure
  belong to the edge.

### The six tenets, and the edition `[CONVENTION until B5's guards]`

Cite them as "tenet N of the six", never as "invariant N". Each has a test, a question a reviewer asks; until B5's
guards, the questions are the enforcement. →
[`docs/decisions/six-tenets-and-the-edition.md`](docs/decisions/six-tenets-and-the-edition.md)
1. **The database computes.** In the product, every value a program produces is computed by the database: numbers,
   `toString()` and `format()` text, an error's values, product verdicts. In compatibility, how a value is written for
   legend-pure or legend-engine is presentation, done in Java at the edge from the typed value wherever it can be; the
   database writes lite's own text only where the program goes on computing with it (a `toString()` in the middle of a
   chain). A mode changes the SQL only where the answer itself differs. *Test:* could this value differ from one row to
   the next? Then the database computes it.
2. **Java orchestrates and decides nothing about a value.** It plans, sends the statements, carries typed results and
   serializes them; product presentation never chooses, rounds, reorders or rewords. *Test:* does this Java change what
   a value is, or only how it is written on the wire?
3. **Compatibility re-spells, never re-computes.** If upstream's value differs, that is a meaning difference: answered
   Pure's way and recorded. *Test:* would this fix change the answer for some input, not just its spelling?
4. **Upstream is the spec of the answer, never the design.** Where a tenet and upstream fidelity conflict, the tenet
   wins and the difference is recorded. *Test:* is the reason for a design "upstream does it that way"? Then stop.
5. **Two judges in the product, one in compatibility.** In the product the database judge and the host judge implement
   the same rules independently and must agree; the host judge is the one Java comparison allowed. Compatibility uses
   the host judge alone.
6. **No modes in the core.** The core never branches on who is asking; differences between audiences live only at the
   door (input) and in the presenters (output). Only door switches, read in one place and turned into a rewrite or a
   refusal before the planner; one closed registry, ceiling 5; guarded. The registry's one setting,
   `LEGEND_LITE_PURE_MEANING`, is deleted: legend-engine's door always answers legend-engine's meaning, with no setting.
   The edition (below) is the registry's one permanent entry.

**The one exception, the edition** `[CONVENTION until the edition's guards land, phase E1]`: every piece of code has an
edition — `lite`, `pure` (legend-pure's meaning) or `engine` (legend-engine's) — a property of the code (per project;
until projects declare one, the door that admits the code sets it). Only the type-checker reads it, in one package
(`compiler.spec.edition`), which turns each edition-dependent construct into ordinary typed calls that mean the same in
every edition; nothing after the type-checker can see it (no edition field in the plan). Meaning follows the
code; format follows the door.

### The one-edition goal — consolidate and delete, proven `[CONVENTION until its guard, L1]`

→ [`docs/decisions/one-edition-goal.md`](docs/decisions/one-edition-goal.md)
- Every mechanism that makes behaviour differ by who is asking is deleted or moved to its kind's one home: the edition
  read by the type-checker alone; the edition rows; the planner's facts about the program; the door's input, presenters
  and connection data; one harness setting naming the door.
- Building a new mechanism beside the old ones is never the outcome; a step is done when its old mechanism is gone.
- Success is the census's numbers at zero, held by a guard.

### The one-seam goal — the meaning of "consolidated"

`[ENFORCED in part: OneSeamLedgerTest pins hooks and call sites, shrink-only (the old measure); the zero-calls number
is CONVENTION until the guard measures it]` →
[`docs/decisions/one-seam-goal.md`](docs/decisions/one-seam-goal.md)
- Behaviour may differ by who is asking only at four seams: **the edition** (the edition rows, read by the
  type-checker's reader, `compiler.spec.edition`); **the door's input** (admit: program to program, or a refusal, before
  the planner); **the door's presenter** (present: typed answer to text, after the run); **the harness** (its door
  table, read at its run entry). A seam is added, and a place's list of hook types grows, only on the user's word.
  Connection data (which database, its settings) is data the dialect reads, not a hook.
- **A hook** is any interface, abstract class, function-typed field or parameter, or enum constant with behaviour, whose
  implementation differs by who is asking; a product "does nothing" object is a hook implementation, not its absence.
  Every hook type belongs to exactly one of the places, named as one class.
  **A flag** is a boolean or enum value that code branches on (a field, a parameter, a method answering "what am I", a
  comparison with a named door, style or product object); flags are allowed nowhere but inside the edition rows' one
  reader. **A call site** is each place in main code that calls a hook, directly or through a wrapper.
- **The finish line is ZERO calls into a hook from outside its place, and zero flags.** NOT consolidated: fewer ifs, an
  if moved behind an interface, a do-nothing object in place of a null, a hook "in one class" called from many places.
- Proof is a number from a guard that reads the compiled classes, never a list a session keeps. **Every report leads
  with** "calls from outside a hook's place N -> 0; flags M -> 0; hook types K, each listed" (until the guard measures
  it, the two old numbers, labelled as the old measure: "hooks N -> target 4; call sites M -> target 4"). "Are we
  consolidating?" is answered by those numbers, never by a description.
- Every step gets an independent audit, given the definition and the diff, never the author's conclusion; each
  uncertain piece gets a spike measured by the real suites first, and only what passed is built and landed.

### Folds and error records

→ [`docs/decisions/folds-and-error-records.md`](docs/decisions/folds-and-error-records.md)
- The compiler may fold constants and facts fixed by the types, never row data.
- It compares two written values only of a kind whose written token is the value: a String, a Boolean, an enumeration's
  value, a whole number. A Float, a Decimal and a date are compared by the database.
- A raised error's record is lite's typed output, so compatibility may word upstream's sentence in Java from it.

### Asserts are a product feature, run by the test runner `[CONVENTION]`

→ [`docs/decisions/asserts-are-a-product-feature.md`](docs/decisions/asserts-are-a-product-feature.md)
- The core defines what an assert computes: a typed condition and message, planned and computed like any query.
- The test runner runs the test: it reads the typed answer, decides pass or fail, words the failure and throws, in
  Java, never in SQL. Compatibility only adapts legend-engine's tests at its door.
- Not decided: shipping the test runner, and whether a product query may call an assert (the query door refuses one
  today).

### The print rule — how compatibility writes upstream's text

`[ENFORCED in part; the ruling says which parts]`. Tenet 1 of the six made concrete. **Do not re-derive it; do not
replace it with a mechanism of your own.** → [`docs/decisions/print-rule.md`](docs/decisions/print-rule.md)
1. **Strip.** At a compatibility door, a print at the END of what is answered or compared (a relation's `toString()`,
   `toCSV(...)`, a TDS's `csv`, a Float's `toString()`) is taken off by the door, however the test wrote it.
2. **Plan as lite plans.** What is left is planned exactly as lite plans it: no second program, no second run, nothing
   in the planner that knows a door. The door leaves only a typed note of the print it took off
   (`compiler.spec.typed.TypedPrinted`), which the planners carry and never read.
3. **Typed results back to Java.** Java at the edge prints upstream's text from the typed rows, one printer per format;
   an assert's side goes to the host judge, which judges it; the edge compares nothing. One named exception (S131): the
   rows a sort ties are printed in the order the test's written golden lists them.
4. **Basic string functions after the print are Java too:** a closed list whose Java meaning is legend-pure's own, with
   literal arguments (`replace`, `length`, `trim`, `startsWith`, `endsWith`, `contains`, `indexOf`, `split`; `+` with
   literals), and a plain `sort()` of a printed list, applied at the edge (`edge/PrintTail`); and a second closed list,
   the JSON walk (`parseJSON`, `get`, `keyValuePairs`, `toOne`, `size`, `cast`), at legend-engine's door only — the
   product never walks JSON.
5. **A print in the MIDDLE of a computation** is lite's own text, a row of the register.
6. **The product's SQL never imitates upstream's text.** What legend-engine sends inside a store query is meaning: a
   function of legend-engine's edition.

Upstream's SQL text is never promised (CP-4). **Never:** run anything in order to print; make the print a special kind
of assert or judgment; add a printing special case that none of 1 to 6 covers. Step 8's follow-ups are one list,
`docs/records/edition-homework/step8/BURNDOWN.md`: a follow-up is added there in the commit that finds it and leaves
only by being done or by the user's word.

### The text rule — which texts the database writes and which the edge writes `[CONVENTION]`

→ [`docs/decisions/text-rule.md`](docs/decisions/text-rule.md)
- **The function defines the format** (pad to a width, quote and escape, a fixed prefix or suffix, join with a
  separator): the database writes it, on every door, where it costs a cast or one native function a value; one that
  would need a CASE tree per dialect goes to the edge or is refused.
- **Upstream's Java runtime defines the format** (a Float's digits, a Decimal's scale, a date-time's precision): never
  imitated in SQL. The product has one spelling a type; upstream's is written in Java at the edge where the print is at
  the end, and in the middle of a computation it is lite's spelling, a register row.
- *Test:* can the format be said in one line without "as Java prints it"? Then SQL; otherwise the edge.

### The equality rule — strict typing `[CONVENTION until B3 step 3]`

→ [`docs/decisions/equality-rule.md`](docs/decisions/equality-rule.md)
- Two values are equal only when they have the same type and the same value; a value is what it denotes, not how it was
  written. Decided as a tenet, never by matching upstream's answers.
- **Different types never compare:** where the types are known when the query is compiled, it is a compile error naming
  the fix. This holds for `==`, `!=`, `in`, `contains`, `indexOf`, the deduplications, joins and ordering.
- **Numbers are two families:** exact (Integer, Decimal), compared by value within the family; approximate (Float).
  Across the two: a compile error, and at run time never equal. Arithmetic keeps its typed promotion (`1 + 1.5` is a
  Float). A number literal reads as the type of the value it is written against when it is exact there.
- **A type only a column gives:** a property declared `Number`, `Any` or the abstract `Date` takes its column's type
  once planned; two that can never be equal are refused where the query is planned, in lite's mode alone
  (`lowering.HeldKinds`). Types known only at run time carry their type beside the value.
- **Classes:** the run-time class is part of the value (the same class, then a keyed class's keys or a keyless one's
  identity). **Two tables:** `==` compares columns by name and rows IN ORDER, and a side whose order the query does not
  define is a compile error naming the fixes (a list likewise); `hasSameElements` compares in any order. **An empty
  side:** `$x.nick == 'a'` with no value is false and two empty sides are equal, as Pure says, on lite's route and at
  legend-pure's door. **`eq`** is the same type and the same value, as legend-pure defines it, and an object's identity
  (apart from S436: two Pairs or Lists built apart compare by value).
- **Inside functions and mapping code too:** a function's, a derived property's, a constraint's and a mapping's Pure
  hold to the rule when compiled (a body typed into each call, at the call). Inside a function whose types the caller
  gives, a parameter declared `Any`, `Number` or the abstract `Date` is compared when the query runs; the caller's own
  columns of different types are that call's compile error, naming the function.
- **A test's verdict is the product's own answer:** the test checker compares nothing of its own
  (`OneEqualityGuardTest`).
- Upstream's looseness lives at the doors.
- **There is not one comparison code yet:** do not describe the product as having one, and do not add a third. Its
  finish line is numbers (`docs/records/edition-homework/step-6b/ONE-EQUALITY-FINISH-LINE.md`) held by
  `OneEqualityLedgerTest`: the comparison code only shrinks; a pin moves up only on the user's own word; a step is done
  when its deletion is done and its independent audit is in; every report leads with the ledger.

### The world-map tenet

→ [`docs/decisions/world-map-tenet.md`](docs/decisions/world-map-tenet.md); `docs/WORLD_MAP.md`
- Pure code is **natives** (one Java SQL lowering rule each), **platform semantics** (Java, designed from the engine's
  Pure as spec; the deletion test decides) or **programs** (input to the compiler, whoever wrote them, never ported to
  Java).
- The unroll compares spelled tokens and rearranges shapes; it never computes a value (the database does, through
  residual `CASE`s).
- The platform ships declarations and views over its own system tables, no other Pure bodies; residue is named, never
  ported.

## The map

**The authoritative spec** is `core/README.md`: folder layout, per-package contracts, open decisions. The layers'
rationale is `docs/pipeline-architecture.md` (backend) and `docs/frontend-architecture.md` (frontend), written against
the frozen `engine/` tree: their reasoning governs, their type names do not; take names from here and `core/README.md`.

**One tree, three folders.** The legacy `engine/` module is deleted (2026-08-11; its sources are in git history at
`4e3f0552` and its ancestors; never resurrect them). A file is placed by what it is:
- `core/` is the product: the compiler, the planner, exec, the dialects, the server, the compatibility edge's product
  half (`com.legend.edge`), and the product's own tests.
- `test-runner/` is the test runner, built on the core: `testplan`, `testexecutionplan`, `testexec`, `test`, `probe`,
  `testdoor`.
- `compatibility/` runs legend-engine's tests and judges against its text (`com.legend.compat`): its test runner and
  its harness.

The walls between them are guarded: no package in two modules; the core reaches no test machinery; no shipped artifact
carries the test runner or the harness. The core's contract with the test runner only shrinks
(`CoreContractLedgerTest`). No row of a core guard registers a test-runner or compatibility class or file: such rows
go in compatibility's `System<Guard>` subclasses. The SQL-text referee (`compatibility/test-harness`) runs the SQL for
a row match even when the texts are equal (the user, 2026-12-04: "I don't mind always running the sql for row match
no matter if equal or not"). **The core collects no answer for a caller** `[CONVENTION: no guard measures
it]`: exec writes every answer to the writer its caller hands it; collecting a whole answer is the test runner's. →
[`docs/decisions/three-folders.md`](docs/decisions/three-folders.md)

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

**G½ runs on every execution path** — do not omit it when reasoning about the
pipeline.

**A second, user-facing phase vocabulary exists** and does not use letters:
`error/LegendCompileException.Phase` = `PARSE, RESOLVE, NORMALIZE, MODEL,
TYPE, MAPPING, LOWER, RENDER, EXECUTE`: nine. `RENDER` is a plan-construction phase that no error carries today, so
every user-visible error carries one of the other eight.

### Entry points

- `Compiler.compileModel(String)`: A→F, strict (the first error aborts). `Compiler.buildModule(ParsedModel)`: A→F,
  tolerant (every error, a wall map); the two differ by one argument to `NameResolver.resolve`.
- `Compiler.compileAllBodies(ctx)` (eager G, never throws) and `Compiler.compileFailures(model, edition)` (a whole
  model's errors as typed failures, in the code's edition).
- `Compiler.query(ctx, query)` → `TypedQuery`; `TypedQuery.plan(runtime)` and `Execution.run(...)` are the production
  seams.
- `testdoor.TestExecution` runs a test body: planned whole by the test planner into a test plan (data), run by the test
  runner; a body the program road does not plan is refused by name (the walk is deleted).
- Outside the planner, the test planner and the lowering, a class reaches the planner's packages only by a listed entry
  point (`ArchitectureTest.PLANNER_ENTRIES_ONLY`, default-deny). Each door method is one planning call and one run call.

The full table, what each entry does and how it fails:
[`docs/decisions/pipeline-and-entry-points.md`](docs/decisions/pipeline-and-entry-points.md)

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
| **The judges** (the test runner's `testplan/` and `testexec/`) | a test body's verdict over typed rows: the host lattice, the grid compare, the canonical instruments, the verdict batch (the SQL-text replay referee is compatibility's, `compatibility/test-harness`) | sending a statement; reaching a connection; a product query's path (reachable from the verdict seam alone: `hostVerdictIsReachableOnlyFromTheVerdictSeam`) |

## Invariants

> **These numbers are load-bearing:** javadoc sites cite them by number ("AGENTS.md invariant 4"). **Do not renumber;**
> append new rules at the end. `[ENFORCED]` means a test fails if you break it; `[CONVENTION]` means nothing checks it,
> so it is on you. `core/README.md` has its own, separate 12-invariant list; do not merge the two. The full text of
> each, with its history: [`docs/decisions/the-invariants.md`](docs/decisions/the-invariants.md)

### 1. The frontend does ALL AST walking and typing `[CONVENTION]`

The element compiler (phase F) and the expression compiler (phase G: `SpecCompiler`, `Typer`, `InferenceKernel` and the
per-construct checkers) are the single source of truth for types: every expression and every call gets a type, every
overload resolves to a concrete signature. A type missing downstream is a frontend bug — fix the frontend.

### 2. The Lowerer does no type inference `[CONVENTION]`

It reads annotated HIR (structure from typed nodes, types from the annotations) and emits typed MIR records — never raw
SQL, never SQL function names. It MUST NOT infer or resolve types (no model lookups, no compatibility checks), validate
correctness, inspect HIR for type dispatch (`instanceof CInteger` to pick a MIR shape), parse function names to guess
types, contain SQL syntax or SQL function names, or import a dialect. It MAY read HIR structure (function names,
parameters, lambda bodies, ColSpec names, nesting), read type annotations, pattern-match typed HIR for structural
dispatch, and use binding tables to map a resolved signature to a typed MIR variant.

### 3. The dialect owns ALL SQL rendering `[CONVENTION]`

- Type names, keyword spellings, function names, quirks and dialect-specific decompositions live in the dialect, never
  in lowering. One interface, `SqlDialect` (`render(SqlQuery)`, `renderStatement`, `render(SqlDdl)`, `render(SqlDml)`);
  base `AnsiSqlRenderer`; the dialects: `DuckDb`, `Postgres`, `SQLite`, `MariaDb` (→ `MySql`), `Trino`, `ClickHouse`,
  `Snowflake`, `Databricks`, `BigQuery`, `MongoDb` (an aggregation pipeline, not SQL) and `H2` (2.5.252);
  `com.legend.database.Databases` constructs the one a database type runs on.
- A dialect writes SQL into ONE `SqlWriter`, each bound parameter at its `?`. A render method writes and returns the
  writer, never a rendered string a caller pastes; a helper that wraps SQL it does not build takes or returns a
  `SqlWriter.Piece`. A run-time parameter's placeholder is typed by its declared Pure type.
- Never edit rendered SQL after it is written. Exec may do exactly three things beyond sending a plan's text, and
  nothing else (`docs/TENET_CHARTER.md` A3): **keyed regions** (a dynamic pivot's columns: the plan's fragment written
  once per key, each key bound); **planned branches** (only a test body's `if` whose sides hold asserts; a product `if`
  stays the database's `CASE`); **declared read-backs** (statements the plan's target declares: MariaDB's and MySQL's
  raised error, H2's settings). Proven by type `[ENFORCED]`: a session's
  statements take a `PlannedSql`, never a `String` (`ArchitectureTest.onlyThePlansReadersMintPlannedSql`,
  `aSessionsStatementsTakeNoText`).
- Render methods are switch expressions with **no `default ->` arm**; a variant a dialect cannot express gets an arm
  that throws.

### 3a. The MIR is closed and pure data `[CONVENTION — dependency half ENFORCED]`

- Sealed roots in `com.legend.sql`: `SqlQuery`, `SqlSource`, `SqlExpr`, `SqlAgg`, `SqlType`, `DateFmt`.
- No method on a MIR type returns SQL; no MIR type references a dialect; no MIR record has a `String` field encoding a
  SQL operation (one carve-out: `SqlExpr.Cast(expr, pureTypeName)`, a Pure type name).
- No `FunctionCall(String name, args)` catch-all: a new native is a new MIR variant and a new render arm. Lambdas are
  `SqlExpr.Lambda`; the MIR never holds a Pure AST node. A new dialect is one class; the MIR does not change.
- `ArchitectureTest.sqlLayerIsStandalone` and `sqlLayerIsFullyStandalone` enforce the dependency half; the rest has no
  test.
- **Stop signs:** a MIR record with a `toSql()`; a `FunctionCall("someFunc", args)` or a `mapXxxName(String)` in a
  lowering; `default ->` in a render method; a `sealed interface` with no `permits` clause.

### 4. NO FALLBACKS. NO DEFAULTING. `[CONVENTION]`

If a type is unknown, fail. If a binding is missing for a resolved overload, throw — never fall through to a
stringly-typed catch-all. Every defaulting branch is a bug hiding behind a safety net.

### 5. Lazy loading of user packageable elements `[CONVENTION in core]`

Platform types (`builtin/Pure.java`) are always loaded; user types are referenced by FQN
(`Type.ClassType("my::app::Person")` does not imply the class is loaded). Structural access goes through
`ModelContext.findClass` / `findEnum` / `findFunction`; long-lived fields hold FQN strings; never walk a dependency
graph by field access. No guard checks this in core.

### 6. F must not trigger G `[CONVENTION]`

Function bodies stay `ValueSpecification` inside `TypedFunction`, type-checked on demand.

### 7. Store-only nodes must not escape their phase `[ENFORCED — runtime]`

`TypedGetAll` and `TypedUserCall` must not survive phase H (`StoreResolver.assertNoStoreOnlyEscapees`, pinned by
`StoreResolverTest`); no store-only node reaches the Lowerer.

### 8. The wall `[ENFORCED — ArchitectureTest, rule "THE WALL"]`

No `com.legend..` → `com.gs.legend..` dependency, ever; no `util/` package anywhere. (`ArchitectureTest` numbers its
own rules, "6g", "7a-c": they do not map to this list.)

## Where things are written down

- **The register** of every deliberate difference from legend-pure and legend-engine: `docs/SEMANTICS_REGISTER.md`
  (its rules) and `docs/register/` (one file a row; a new row is a file named by a slug, with no number).
- **The gates**: `docs/GATES.md` (the standing rules; read it before claiming anything is green) and `docs/gates/log/`
  (one file an entry).
- **The rulings**: `docs/decisions/` (one file each; a new ruling is a new file named by a slug, an amendment a dated
  "Amended" section added to its ruling's file).
- **Data in the plan** (`docs/DATA_IN_THE_PLAN_2026_11_09.md`): data enters a database through a load and only a load
  — a reference with a digest, never a machine path, never large rows.
- **For people bringing a legend-engine project**: `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`.
- **Programs and their state**: each program's own plan and start page under `docs/` and `docs/records/`. Who is
  working on what: the open pull requests and the `claude/...` branches. The table of program documents as it stood on
  2026-12-09: [`docs/decisions/standing-documents.md`](docs/decisions/standing-documents.md).
  - `docs/records/edition-homework/one-edition-CLEAN-SHEET-2026-12-04.md` is a DIRECTION, not rulings: the rulings
    (this file and `docs/decisions/`) stand where the two differ.
  - The one-edition program's plan of record, the plan that is executed:
    `docs/records/edition-homework/one-edition-BUILD-PLAN-2026-12-04.md`.
  - Read `docs/records/engine-plan-generator-NOTE-2026-12-04.md` before growing plan export or adding plan import.
  - `docs/PLANNER_DRIVER_SEAM_PROGRAM_2026_10_30.md` is NOT ratified: the user rules on its §6 first.
  - **The compiler rebuild (`docs/EXECUTION_PLAN_2026_09_26.md`) is parked since 2026-10-04**: do not follow its §0
    checklist unless the user resumes it.
  - Older plans and queues (PROGRAM_MAP, ONE_PLATFORM_PLAN, END_TO_END_PLAN, OPEN_REGISTER, ENGINEERING_LOG's queue,
    REAL_PLAN_2026_09_25) are history, not instructions.
- **How CI works, a PR and a night**: `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md` (the design of record
  for the nightly and its one link to PRs, the cache); the CI clean sheet's plan is `PLAN.md` beside it.
- **Bazel in a cloud session**: `docs/CLOUD_SESSIONS.md`.

## The dev loop: focused tests here, everything else in CI (the user, 2026-12-09)

Rewritten 2026-12-09, when CI became about 10 minutes on 150 runners with a shared cache (the CI clean sheet,
`docs/records/ci-clean-sheet-2026-12-07/`): the local loop proves the change, CI proves everything else. The user's
words: "should we rethink our local dev loop strategy holistically?", then, of the tiers, "Yes widen, rarely rarely all
platforms, sometimes all heavy with cloud and sometimes without", and a standing yes to draft PRs for CI's feedback.
The sections it replaces (the fast dev loop of 2026-11-24, the fast setup of 2026-11-25: full local rounds, a session
for the heavy tests, a session per database lane) are, word for word,
[`docs/decisions/dev-loop-and-fast-setup-2026-11-24.md`](docs/decisions/dev-loop-and-fast-setup-2026-11-24.md).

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
user's word. Scratch branches (`claude/...`) stay free, for anything not meant for CI (the user, 2026-11-26: "Def can
push to scratch branches or make any number of branches you need without my permission").

**The labels** widen a PR's CI. `run-heavy` and `run-cloud` judge as the nightly does (a target on
`tools/ci/nightly_known_red.txt` is main's red and leaves the job green); the jobs `run-platforms` adds are judged
strictly. Their tests run cached, the cloud's too (since #173, 2026-12-09: a cloud test re-runs only
when its inputs change, and the night runs it afresh). **A label is one-shot** (the user, 2026-12-10: "Label one shot
yes"): it goes on for one run, on the final commit, put on or taken off only when no run is in progress, and it comes off
when that run ends. A label left on re-runs its jobs on every later push, and adding or removing one starts a new run,
cancelling one in progress, as a push does.

| Label | Adds | When |
|---|---|---|
| `run-heavy` | the nightly's heavy groups (`//gates:nightly_extra`: the server databases' PCT and #TS tests, PCT's other databases and channels, the door-parity and reference corpora, the reports, the scale measures) | sometimes: a change to core, the planner, a dialect, exec or the build |
| `run-cloud` | the cloud databases (Snowflake with its #TS tests, Databricks, BigQuery) | sometimes: a change a cloud database could answer differently |
| `run-platforms` | macOS, Windows, and Linux arm64's lanes | rarely: numerics, file paths, processes, the build |

Nothing joins a PR by itself: PRs never read the night (the simple nightly, 2026-12-09), and the plan job of `gate.yml`
adds only what a label asks for (`tools/ci/pr_plan.py`). The `workflow security` job runs zizmor over every workflow on
every PR; an exception is a line of `.github/zizmor.yml` with its reason.

**A major change takes the heavy run once, on its final commit.** This keeps two rulings of 2026-11-27 in the new
form: "Have to run the lanes always when making major changes" -- a change to core, the planner, a dialect, exec or
the build gets `run-heavy`, and `run-cloud` where a cloud database could answer differently, without asking; and "No
check twice" / "Don't start all the work if it's not done" -- the labels go on once the code is final (the session's
own round and the audit's fixes in), not on every draft push. The by-hand tests no label runs (`//gates:heavy_dispatch`:
the #IQ corpus, the Postgres regression, the probes needing a corpus or an account kept out of the repository) are
run by hand when the change can touch them.

**The nightly** (`nightly.yml`; its design of record is `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md`) runs
twice a day, at 00:41 and 12:41 UTC, each the other's backup: GitHub's cron has started this repository's schedules
hours late or not at all (`docs/gates/log/2026-12-09-github-cron-lateness.md`), so a night skips itself when another
started jobs in the last 6 hours (the user, 2026-12-10: "2 is good and let's run cloud for both"). It runs everything
AFRESH on every platform, the heavy groups and the cloud, and uploads every result, so the PRs that follow find them in
the cache; it is never a step of a landing, and PRs never read it. It tells people: one issue, open while there is
something to do, and, when tests newly fail, a comment on each PR merged since the previous night naming them. People
put entries on the known-red list and take them off (the user, 2026-12-09: "go on and come off are both human"); the
night names an entry that passed as ready to come off. A run whose every failure is the infrastructure's is re-run once,
PR and night alike (`auto-rerun.yml`, `tools/ci/rerun.py`). By hand: a dispatch is a night only with `night` on and
`platforms` set to `all` (and it skips itself if another night started in the last 6 hours); any other dispatch is a
trial, which tells nobody.

**What judges a change** is the tests' answers (core, PCT, the relational corpus, the stress corpus) and the product's
SQL size pins, which may only go down. SQL text staying the same is not a goal.

**How a session works:**
1. **The narrowest runner first.** A failure, local or CI's, is reproduced alone (its target, `--test_filter`,
   `corpus_one`); never a full regeneration to see one failure. No session runs `//gates:local`, the corpus or the
   stress suites as a round: the draft PR does. The one exception is condition 1 of a direct push to `main` ("Landing a
   change", below).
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

## Landing a change

The rules of the former "Pushing to main", in one order; its text as written is
[`docs/decisions/pushing-to-main.md`](docs/decisions/pushing-to-main.md).

- **A change lands through a pull request, merged on the user's word** (the draft PR above), or by the direct push
  below. A landing of more than one change (a long-lived branch, a merge of `main` carried back) always goes through a
  PR, so CI runs before it lands. That CI is Linux, as every PR's, with no `run-platforms` needed: the other platforms
  are checked by the nightly, twice a day (the user, 2026-12-10: "No PR CI stays fast on Linux, the 2 nightly CI check
  other platforms"). So does a
  change large enough to need an independent review (`.github/pull_request_template.md`). A documentation-only PR gets
  no gate run (`gate.yml`'s `paths-ignore`), so `gates green` never reports on it: the owner merges it by bypass.
- **No session pushes to `main` without the user's explicit word, in that session** (the user, 2026-10-26, after a
  170-commit landing went straight to `main`, turned 15 CI lanes red, and was reverted and reset). A ratified plan that
  names a landing is not the go. A revert, a reset or a force push of `main` is likewise the user's call, never a
  session's own.
- **A direct push to `main`**, for one small change the user asked to land (decision D17's fast loop), needs all of
  the following. `main`'s ruleset lets the repository owner push, and sessions run as the owner, so these are kept by
  convention, not by GitHub:
  1. **The local gate is green.** Rebase onto the latest `origin/main`, then
     `bazel test --lockfile_mode=error //gates:local`; say so in the commit message ("local gate: //gates:local green").
     It is lighter than CI: the heavy lanes and `bazel build //...` run there only.
  2. *(Retired 2026-12-07, kept so the numbering holds: the CODEOWNERS path for Windows-sensitive changes. The Windows
     guard is the nightly, and `run-platforms` on a PR.)*
  3. **Revert on red.** After the push, watch `main`'s CI; if it goes red, revert your own commit at once, fix it in a
     PR, and tell the user either way.

  The conditions are necessary, never sufficient: a session that has met them says so and asks. (Not carried here; it
  stays in the original text in `docs/decisions/pushing-to-main.md`: the build rebuild program's landing without PRs,
  2026-10-06, and its question OD-9, which the original called open. The 2026-10-26 rule applies "whatever the rules
  above say", so a branch landing goes through a PR.)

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
