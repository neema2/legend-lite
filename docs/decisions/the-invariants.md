# The invariants, in full

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 712-920 at `ca100650`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

## Invariants

> **These numbers are load-bearing.** 31 javadoc sites under
> `core/src/main/java` cite them *by number* — "AGENTS.md invariant 4" appears
> 15 times alone. **Do not renumber.** Append new rules at the end.
>
> **Enforcement is marked honestly.** `[ENFORCED]` means a test fails if you
> break it. `[CONVENTION]` means the rule is real and expected but **nothing
> checks it** — breaking it will not turn anything red, so it is on you.

### 1. The frontend does ALL AST walking and typing `[CONVENTION]`

Two cooperating compilers:

- **Element compiler** (phase F — `compiler/element/PureModelContext.from`,
  plus `ModelBuilder` and `element/{ClassCompiler,FunctionCompiler,StoreCompiler}`):
  builds the typed model from parsed definitions.
- **Expression compiler** (phase G — `compiler/spec/SpecCompiler`, `Typer`,
  `InferenceKernel` and the per-construct checkers): type-checks
  `ValueSpecification` against the model and produces typed HIR.

Together they are the **single source of truth for types**:

- Every expression and every call MUST get a type.
- Every overload MUST resolve to a concrete signature.
- If a type is missing downstream, **the frontend has a bug — fix the
  frontend**, usually `Typer` or the relevant checker.

### 2. The Lowerer does no type inference `[CONVENTION]`

The Lowerer reads **annotated HIR** — structure from typed nodes, types from
the annotations.

It MUST NOT: infer or resolve types (no model lookups, no compatibility
checks); validate correctness; inspect HIR for **type** dispatch
(`instanceof CInteger` to pick a MIR shape); parse function names to guess
types; contain SQL syntax or SQL function names; import a dialect.

It MAY: read HIR structure (function names, parameters, lambda bodies, ColSpec
names, nesting); read type annotations; pattern-match typed HIR for
**structural** dispatch; use binding tables to map a resolved signature to a
typed MIR variant.

The Lowerer emits typed MIR records — never raw SQL, never SQL function names.

### 3. The dialect owns ALL SQL rendering `[CONVENTION]`

Type-name mapping, keyword spellings, function names, syntactic quirks, and
dialect-specific decompositions all live **here**, not in lowering.

**Core's render entry points are on one interface** (`core/src/main/java/com/legend/sql/dialect/SqlDialect.java`):

```java
String render(SqlQuery query);                       // a query as text: no bound parameters
RenderedStatement renderStatement(SqlQuery query);   // a query to execute with bound values: text + its ? parameters
String render(SqlDdl ddl);                           // a table's or schema's DDL
String render(SqlDml dml);                           // rows in, rows out
```

Base impl `AnsiSqlRenderer`. **A dialect writes SQL into ONE `SqlWriter`** (2026-10-08,
docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §10, "E"): text in order, and each bound parameter at the place its `?` is
written, so a statement's parameters are in placeholder order by construction. A render method writes and returns the
writer (so its dispatching switch stays an expression javac checks, below) — never a rendered string that a caller
pastes (a piece pasted twice would carry its parameter once); a method that only spells a name, a literal or a type
returns its text; a helper that wraps SQL it does not build takes or returns a `SqlWriter.Piece`, never that SQL's
text. E is complete (2026-10-09): every dialect writes all of a query, and DML's rows, into the writer; DDL spells only
names, types and keywords, so it is text. Never edit rendered SQL after it is written, at planning or at run: the
runner sends a plan's text as it is. Exec may do THREE things beyond that, and nothing else (`docs/TENET_CHARTER.md`
A3 says what and why; the user ratified the list, 2026-11-12):
(a) **keyed regions**: a dynamic pivot's columns are data, so the runner writes the plan's fragment once per key read
by the plan's first statement, each copy's key BOUND (`PlanRunner.expand`; the hosts' `expandKeyed`);
(b) **planned branches**: a test body's `if` whose sides hold asserts -- the database computes the Boolean, the runner
sends the named side's planned statements and never the other (a product `if` stays the database's `CASE`);
(c) **declared read-backs**: statements the plan's target declares, sent as written -- MariaDB's and MySQL's raised
error (a SELECT cannot raise our text there: `SIGNAL` runs only in a stored program, so the message waits in
`@legend_raise` and is read back after the failure, `SqlDialect.raiseReadBack`; D4, C2), and H2's settings, which the
DATABASE compares on a session lite did not open (`JdbcStatements.verifySettings`). A bound parameter is not an
exception. The per-execution trace comment `JdbcStatements.stamped`
wrote at run (D3) went with C1, 2026-11-12: the execution id is a bound value, S304. It is proven by type: a session's
statements take a `PlannedSql` and no `String`, minted only where a plan is read and by `expand`
(`ArchitectureTest.onlyThePlansReadersMintPlannedSql`, `aSessionsStatementsTakeNoText`; the C checkpoint's MUST-FIX 1,
2026-11-12), and witnessed at run on every road (`SentStatementsAreThePlansTest`; MongoDB's command,
`MongoDbPlanTest.theCommandSentIsThePlans_itsParametersBoundByTheLet`).
A run-time parameter's placeholder is typed by its DECLARED Pure type when the plan
is made, per database, as upstream's database extension writes its template (D1 of docs/GOALS_OF_RECORD_2026_11_07.md;
`SqlDialect`'s `parameterType`, a date or date-time bound as its text); the type hole that let the runner write a
value's type into the statement was deleted 2026-11-09 (the total wall's M2, P4). The legacy engine-text printers
(`EngineStyleH2`, `EngineStyleDB2`, `EngineStyleComposite`, which wrote legend-engine's own SQL spellings) were deleted
2026-11-19 (A2 of the compatibility program, stage A ratified by the user; CP-4: upstream's SQL text is never promised):
the compatibility routes print lite's own SQL through the edge's dialect (`PureText.dialect`), and a database lite has no
dialect for is refused by name.

> **If you have read otherwise:** `SQLDialect`, `SqlAggregate`, `SqlRelation`
> and legend-engine's three-render-method contract on that `SQLDialect` are **engine-only**. They do not exist
> in core. `WindowAggregate` exists in neither tree.

Dialects: `AnsiSqlRenderer` → `DuckDb`, `Postgres`, `SQLite`, `MariaDb` (→ `MySql`), `Trino`,
`ClickHouse`, `Snowflake`, `Databricks`, `BigQuery`, `MongoDb` (whose text is an aggregation pipeline, not SQL:
docs/MONGODB_PLAN_2026_10_16.md); `H2` (lite's one H2, 2.5.252; `H2Modern`, the second dialect a server's version
chose, went 2026-11-05 with every plan's server versions). `com.legend.database.Databases` constructs the
one a declared database type runs on; a compatibility door plans in the same dialects (`PureText.dialect`), H2's given
legend-engine's session settings as its connection's data (P8; census C03, L6). (Until 2026-12-02, its L2, the edge
subclassed every database's dialect; ten of them overrode nothing since A2. The last two went in L3 and L4 the same
day: H2's, and SQLite's, which wrote a Decimal's arithmetic as REAL where the product refuses it -- the user, that day:
"for sqlite try to be consistent with other dbs"; item 22 (4) of the one-edition plan of record.)

Render methods are switch **expressions** with **no `default ->` arm**, so
javac enforces exhaustiveness. When a dialect genuinely cannot express a
variant, the arm **throws** `UnsupportedOperationException` — that is still an
arm. `default ->` is not an acceptable substitute.

### 3a. The MIR is closed and pure data `[CONVENTION — dependency half ENFORCED]`

Sealed roots in `com.legend.sql` (15 files, ~1,743 LOC):

| Root | Variants |
|---|---|
| `SqlQuery` | `permits SqlSelect, SqlUnion, SqlWith` |
| `SqlSource` | 11 — `Pivot, SourceUrl, Table, Cte, VarSetPlaceholder, Dual, Subselect, Values, RawSql, Catalog, Join` (counted 2026-10-17) |
| `SqlExpr` | 45 — incl. `Lambda` (**not** `LambdaExpr`), `Call`, `Cast`, `WindowCall`, `SqlAgg.Reducer`, `Tagged` (a mixed selection's winner as a tag plus typed slots, 2026-10-23; recounted from the permits clause that day -- `RowJson` went 2026-10-20) |
| `SqlAgg` | carries `enum Fn` (~35) + `Reducer` |
| `SqlType` | `Scalar` enum, `Decimal(p,s)`, `Array`, `Map` |
| `DateFmt` | — |

- **No method on a MIR type returns SQL.** No `toSql()`, no `render()`.
- **No MIR type references a dialect.**
- **No MIR record has a `String` field encoding a SQL operation.** The single
  carve-out is `SqlExpr.Cast(expr, pureTypeName)` — a *Pure* type name mapped
  by the dialect. Pure type names are not SQL.
- **No `FunctionCall(String name, args)` catch-all in MIR.** Every operation is
  its own typed record. New native = new MIR variant + new render arm.
- **Lambdas live in MIR as data** — `SqlExpr.Lambda`. MIR never holds a Pure
  AST node.
- **New dialect = one class implementing `render(SqlQuery)`.** MIR does not change.

`ArchitectureTest`'s `sqlLayerIsStandalone` and `sqlLayerIsFullyStandalone` enforce that `sql/` depends on nothing else.
The "no `toSql()` / no SQL-encoding `String` field" half has **no test**.

> **A record named `FunctionCall` does exist** at
> `model/RelationalOperation.java:189` — the parsed `###Relational` dynaFunc
> node. That is not MIR and is fine.

**Stop signs** — if you are writing one of these, re-read this section:

- `record Foo(...) implements SqlExpr { String toSql(...) {...} }`
- a `FunctionCall("someFunc", args)` in a lowering
- `private static String mapXxxName(String pureName)` in a lowering
- `default ->` in a render method (add a real arm; throw if unsupported)
- `sealed interface ...` with no `permits` clause

### 4. NO FALLBACKS. NO DEFAULTING. `[CONVENTION]`

*The most-cited invariant in the codebase — 15 javadoc sites.*

- The **whole point** of the compiler is to catch mistakes early.
- If a type is unknown, **fail**. Do not guess, default, or fall back.
- If a binding is missing for a resolved overload, **throw** — never fall
  through to a stringly-typed catch-all.
- Every defaulting branch is a bug hiding behind a safety net.

### 5. Lazy loading of user packageable elements `[CONVENTION in core]`

Cross-project dependencies must not force-load the transitive graph.

- **Platform types** (everything in `builtin/Pure.java`) are always loaded and
  safe to classify eagerly.
- **User types** are referenced by FQN. `Type.ClassType("my::app::Person")` is
  an FQN in a typed wrapper; it does **not** imply the class is loaded.
- Structural access (`findProperty`, `isSubtype`, superclass walks) MUST go
  through `ModelContext.findClass` / `findEnum` / `findFunction` — the sole
  layer that owns load triggering.
- Long-lived fields hold **FQN strings**, never resolved element objects.
  `TypedClass.superClassFqns: List<String>` is the canonical example.
- Never walk a dependency graph by field access; go through `ModelContext`
  every step.

> **The two automated guards — `NoEagerTypeReferencesTest` and
> `NoEagerUserClassLoadsTest` — died with the engine module.** Core has
> **no lazy-loading enforcement at all**. If
> you break this in core, nothing turns red.

### 6. F must not trigger G `[CONVENTION]`

Function bodies stay as `ValueSpecification` inside `TypedFunction` and are
type-checked on demand. Compiling elements must not compile specs.

### 7. Store-only nodes must not escape their phase `[ENFORCED — runtime]`

`TypedGetAll` and `TypedUserCall` MUST NOT survive phase H.
`StoreResolver.assertNoStoreOnlyEscapees:220` walks every resolved statement
and throws, naming the construct; `StoreResolverTest` pins it. Likewise no
store-only node reaches the Lowerer — those are "resolver bug" walls.

### 8. The wall `[ENFORCED — ArchitectureTest, rule "THE WALL"]`

No `com.legend..` → `com.gs.legend..` dependency, ever. Also: no `util/`
package anywhere (`ArchitectureTest`, the `..util..` rule).

`ArchitectureTest` is mostly dependency-direction rules (37 tests as of
2026-09-29, including `staticFieldsAreFinal`); it asserts no sealedness,
record-ness, or exhaustiveness (plan W1.11 adds an exhaustiveness check).
Line numbers drift: search by rule name. It uses its own
numbering ("6g", "7a-c") that does **not** map to this list or to
`core/README.md`'s. Do not merge the numbering schemes.

> `core/README.md` has its **own** 12-invariant list, also cited by number from
> code (`TypedElement.java:11`, `Type.java:16` cite "core/README invariant 11").
> The two lists are separate. Do not merge or renumber either.

## Amended 2026-11-16: invariant 3 for a runtime whose requests are not SQL text (Deephaven)

The user's ruling of 2026-11-16 (`docs/TENET_CHARTER.md` A3; `docs/DEEPHAVEN_RUN_SIDE_2026_11_16.md`), carried by the
Deephaven branch (`claude/deephaven-3-browser`; in `AGENTS.md`'s invariant 3 there until main's terse rewrite of
2026-12-10, moved here at main's merge into the branch the same day): **every request a runtime sends is one the plan
declares; the runtime chooses only when** (a table's drop; its rows fetched once or followed live). Its session's ids
are written into the places the plan lists, as a `?` is bound; it is given no planner, encodes no request and reads no
type to plan with (`DeephavenSteps`; witnessed byte for byte by `engine-client/test/deephaven-session.test.ts`).
