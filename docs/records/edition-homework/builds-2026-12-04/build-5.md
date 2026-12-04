# Build 5: the guard (the one-edition program, 2026-12-04)

*The scoreboard spike's measure (`claude/spike-scoreboard-f4703r`, `OneSeamScoreboardTest`, which pinned nothing) made
the guard: every number read from the compiled classes, every pin exact. Branch `claude/build-guard-f4703r`, from the
working branch `claude/c07-wip-z7trsb`. Main code untouched: the build adds a guard, its bytecode reader and its plants.*

**The user's words this build serves (2026-12-04):** "make sure everything sticks to our tenets of not checking or
building new hidden flags or enums or 'ifs' or workarounds or hooks that change behavior or hidden checks for what
edition is being run - does it make sense? Do we have some guards that enforce this somehow". The honest answer before
this build was "mostly, with four blind spots found only by audits" (the build plan, section 1a). This build closes
three of the four mechanically (function doors, flags carried as data, edge-only types checked outside the edge) and
says plainly what still sees the fourth (a catch that continues on another path) and what no guard sees.

## The headline (the report line)

On the working branch with builds 4 and 1 merged (`105b8e4`), the guard's first pinned reading:

```
HEADLINE_MERGED
```

The first shrinks, with the same measure (the guard copied into a scratch worktree at each commit, nothing committed
there):

| Tree | Calls from outside a hook's place (instance wrappers among them) | Flags | Hook types | Ways into the step after inlining | Function doors (rows) | Flag doors (rows) | Edge-only checks |
|---|---|---|---|---|---|---|---|
TABLE_ROWS

Build 1's own session measured with the prototype (static wrappers only): 244 -> 178 with builds 4 and 1 (the
prototype does not follow an instance wrapper; this guard does, below).

## What each measure counts, and what it cannot see

Every measure reads the jars of the guard target's product, authored doors and edge
(`ArchitectureTest.coreAndTheHostsDoors`, the import the first guard reads). "The edge" is the packages
`com.legend.edge` and `com.legend.compat` (`OneSeamLedgerTest.EDGE_PACKAGES`); "ours" is `com.legend` and the authored
doors' `planner` package.

**M1. The hook types.** A hook type is a type of ours outside the edge that an edge class implements or extends (an
interface or an abstract class), that a lambda or method reference written in the edge stands for, or -- new against the
first guard -- a CONCRETE class outside the edge that an edge class extends (the harness's subclasses of the product's
DuckDB and Postgres SQL writers, which the first guard did not see). Each is pinned with its place, a row of `PLACES`
(below), or UNPLACED. A new hook type fails; a place that names a type that is no hook any more fails (a stale row).
*Cannot see:* a hook held as a JDK function value (that is M5); a hook the edge reaches by reflection.

**M2. The calls into a hook from outside its place (the headline number, target 0).** Every call and method reference
written outside the edge to a method of a hook type, from a class that is not the hook's place (and is not one of the
type's own implementers calling itself). Through a wrapper too: a method outside the edge and outside the place that
calls the hook -- a static one, as the first guard counts it, and an INSTANCE one (new, on the orchestrator's finding
from build 4's audit: `PlanStyle#dialect` calls the hook part `PlanStyle$Writers` once and is called from eight classes,
which a static-only rule cannot see) -- and each call of that wrapper from another class is a call from outside too.
Pinned per hook type, with the total. *Cannot see:* a wrapper of a wrapper (one level only); a call to a wrapper through
a subtype's name (the receiver typed as a subclass of the wrapper's class); a call made by reflection.

**M3. The ways into each POINT place.** A place is one class. A POINT is a place in a flow that should have ONE way in:
the door before the planner, the harness's run entry (and, until build 3 deletes it, the planner's step after
inlining). Its ways in are the calls from another class outside the edge to a method of the place's class that reaches
its hook (to a fixed point inside the place). Pinned per point, target 1. A LAYER is a place the product passes through
on many of its own roads, which are no decisions by who is asking -- the type-checker reading the edition rows, the
result library writing to the door's writer, an error worded from its record -- and its ways in are REPORTED, never
pinned. The two kinds are explicit in the code (`OneSeamScoreboardTest.Kind`, each `Place` carrying its kind).
*Cannot see:* a way in through an instance method of another class that is itself only a relay (one level).

**M4. The flags.** A hook type's "what am I" method: no parameter, answering a boolean or an enumeration (the first
guard's rule, over M1's hook types, so the concrete SQL writers' own capability questions count too). A named list,
target none.

**M5. The function doors (blind spot 1).** Every method, constructor (a record's among them: its components) or field of
ours outside the edge, typed as a `java.util.function` type, `Runnable` or `Callable`, that an edge class fills: a call
or a method reference whose target takes such a parameter, or a field write of such a field. Pinned as rows
"(what it fills) <- (the edge's top-level class)"; a new row fails. *Cannot see:* a JDK functional interface outside
those (a `Comparator`); a function handed over inside a collection or an `Object`.

**M6. The flag doors (blind spot 2).** Every method or constructor of ours outside the edge with a parameter (a record's
component among them) typed `boolean`, `Boolean` or an enumeration declared outside the edge, that an edge class calls.
Rows "(signature) <- (the edge's top-level class)". M6_RULING *Cannot see:* a flag that is no parameter's type -- a
nullable field the edge leaves null where the product tests for null, a String label compared with a literal, an
`int` code; a field the edge writes directly (only parameters are read).

**M7. The edge-only types checked outside the edge (blind spot 3).** Every `instanceof`, cast and pattern-switch label
written outside the edge, of a type of ours that only the edge implements or makes, or of an edge type itself. A type is
edge-only when each of its concrete types is the edge's or is made by the edge alone (its makes classed as
`EdgeOnlyDataTest` classes them: a record's own code and the plans' codecs copy, never make) and no lambda outside the
edge stands for it; a type made by nobody (reflection, a codec, dead code) is no edge-only type. The checks are read
from the bytecode by `TypeCheckSites`, a JDK-only class-file reader (a type switch's labels are no instruction: they are
the class constants a `SwitchBootstraps.typeSwitch` call site takes as its bootstrap arguments). Rows
"(type) <- (the checking top-level class) (kind)", target none. Not counted, and listed beside: a check of a type that
`EdgeOnlyDataTest` already holds (a row "variant X: by the edge" there: today `sql.SqlDdl$DropSchema`, 8 checks in the
dialects' render switches, its READ_API row), and a check written at its hook type's own place (the place reading its
own hook, as M2 does not count a call at a place: `EditionRules` casting `EditionRows` and its `WhenTyped` rows,
`LegendHttpServer` casting its `MountProvider`). *What EdgeOnlyDataTest covers of this:* it checks that every record
component, enumeration constant and sealed variant of four packages (`sql`, `executionplan`, `testexecutionplan`,
`compiler.spec.typed`) has a real product use, so a variant the edge alone MAKES there is already one of its rows; it
reads no `instanceof`, cast or switch, no type outside those packages, and no interface only the edge implements. *Cannot
see:* a cast javac writes for an erased generic is a cast here, as a written one is (so a cast row can be no decision at
all; the rows say their kind); a test by class name or `getClass()` comparison.

**M8. A catch that continues on another path (blind spot 4): no new measure.** What holds it today:
- `ErrorShapeGuardrailTest.broadCatchCountsPinnedPerFile` (the core's guard, `//core:guardrails`) and its subclass
  `SystemErrorShapeGuardrailTest` (`//compatibility/test-runner:guardrails`): a SOURCE scan that counts, per file, the
  `catch (...)` clauses naming `RuntimeException`, `Exception` or `Throwable` anywhere in the parameter (a multi-catch
  included), against a per-file ceiling (`BROAD_CATCH_COUNTS`). The core's run reads the core's main sources
  (`core/src/main/java`, the edge's product half `com.legend.edge` among them, and `core/src/main/duckdb`); the system run
  reads those and where their files moved -- the test runner's main sources (`test-runner/src/main/java`) and
  compatibility's (`compatibility/test-runner/src/main/java`, `compatibility/test-harness/src/main/java`) -- with the
  test runner's and compatibility's rows. So all three modules have a census of broad catches. A count above its ceiling
  fails; a count below it passes (a ceiling, not an exact pin).
- `ErrorShapeGuardrailTest.catchThatReturnsValueOnlyShrinks`: a catch of any type whose body returns a value other than
  `null`, `Optional.empty()`, `true` or `false`, counted over the same sources, one global ceiling (32).
- `ArchitectureTest.theTestRoadsPlanRowsCatchNamedConditionsAlone` (bytecode): the planner's `PlanAllocations` and
  `FramePlanner` catch only three named conditions; bitten by `planner.PlantedBroadCatch`.
- *What none of them sees:* a catch of a NARROW type (`IllegalStateException`, `LegendCompileException`, a refusal's own
  type) that continues on another path, anywhere but those two planner classes; a catch that continues without
  returning a value (it sets a variable, falls through, tries another branch); the wasm and native edges' own source
  trees (`wasm/src/edge`, `native/src/edge`). Nothing is built here: each module has a census, so the build plan's
  hidden-switch checklist (its line 7) stays the reviewer's for a narrow catch. A proposal, not built: a bytecode rule
  over the try-catch blocks of the core's and the test runner's classes, pinning every handler that does not end in a
  throw, per method, exact.

**What no guard sees, said plainly.** A value-level flag (a nullable field a door writes, a label compared with a
literal, an `int` code); a decision by a NAME (a function's, a test's, a dialect's) compared with a literal, which the
checklist's line 6 holds; a wrapper of a wrapper; reflection; a narrow catch that continues. Each is the hidden-switch
checklist's, in every build's audit.

## The places (`PLACES`): a proposal, not ruled

| Hook type | Place | Kind | The one class |
|---|---|---|---|
| `compiler.spec.edition.EditionRows` | TYPE_CHECKER | LAYER | `compiler.spec.edition.EditionRules` |
| `compiler.spec.CrossTypeRule` | TYPE_CHECKER | LAYER | `compiler.spec.Typer` |
| `planner.AfterInlining` | AFTER_INLINING | POINT | `planner.StepAfterInlining` (build 3 deletes the step whole: the row leaves with it) |
| `result.ResultSink` | PRESENTER | LAYER | `result.Batcher` |
| `error.ErrorRecord$Words` | PRESENTER | LAYER | `error.ErrorRecord` |
| `server.LegendHttpServer$Mount`, `$Routes`, `server.MountProvider` | DOOR_INPUT | POINT | `server.LegendHttpServer` |
| `test.Audience` | HARNESS | POINT | `test.PureTestRunner` |

Every other hook type is UNPLACED: every call into it counts. The largest group, the SQL writers the harness subclasses
(`SqlDialect`, `AnsiSqlRenderer`, `DuckDb`, `Postgres`, and build 4's `PlanStyle$Writers`), is SQL_WRITERS_COUNT of the
SQL_TOTAL. If the user rules the SQL dialect a LAYER (the user's list, C2), the measure must still name its ONE class,
and a dialect is called from every lowering road: ruling it a layer reports its ways in, but its calls from outside that
one class still count, unless the user rules how a layer's calls are counted. That is the user's question, not this
build's.

## The pins and the bites

Every pin is exact: a number above its pin fails ("refused: a pin moves up only on the user's word"), a number below it
fails too ("pin it down in this change, with a dated note naming the step"); a new row of a named list fails, a row that
went fails until it is taken out. Each pin block carries its dated note (the first reading, 2026-12-04, naming builds 4
and 1 and what each took and added).

Each measure M2 to M7 bites on a planted violation, written as the first guard's bites are (planted test classes, the
measure run over them alone): `testplan.PlantedScoreboardSeam` (a hook with a "what am I" method, its place, a function
door, a flag door, an edge-only type), `compat.PlantedScoreboardEdge` (the edge's side: it implements the hook, fills the
three function doors, hands a boolean and an enumeration over and makes the edge-only type),
`testexec.PlantedScoreboardOutsider` (the test runner reaching through: a second call into the hook from outside its
place, two ways into its point, an `instanceof` and a pattern switch of the edge-only type).

| Measure | Bite test | The planted violation, and what the guard reports |
|---|---|---|
| M1, M2 | `m2_bitesASecondCallIntoAPointsHookFromOutsideItsPlace` | the hook found and placed; the outsider's call counted outside, the step's at the place; against a pin of 0: "UP 0 -> 1" |
| M3 | `m3_bitesASecondWayIntoAPoint` | two ways into the planted point; against a pin of 1: "UP 1 -> 2" |
| M4 | `m4_bitesAWhatAmIMethod` | `Hook#isTheEdges` listed; against an empty list: NEW |
| M5 | `m5_bitesAFunctionTheEdgeFills` | a method's `UnaryOperator`, a field's `Supplier`, a record's `Runnable`: three rows, NEW |
| M6 | `m6_bitesABooleanAndAnEnumTheEdgeHandsOver` | `take(boolean, Mode)` and a record's `Boolean`: two rows, NEW |
| M7 | `m7_bitesAnEdgeOnlyTypeCheckedOutsideTheEdge` | `instanceof EdgeOnly.Made` and a `case EdgeOnly e` label: their rows, NEW |

## The proposed wording for `AGENTS.md` (the user's to rule; not edited by this build)

In "The one-seam goal", replacing the paragraph "**Proof is a number.** ..." and, in the amendment, the sentence "A report
then leads with ... Until the guard measures that number, a report leads with the two old numbers and says they are the
old measure.":

> - **Proof is a number, read by `OneSeamScoreboardTest`** (compatibility's system guards; the one-edition program's
>   build 5, 2026-12-04, on the user's word). From the compiled classes, never from a list a session keeps, it pins
>   exactly (up only on the user's word; down in the change that shrinks it, with a dated note):
>   the hook types, each with its place or UNPLACED; the calls into a hook from OUTSIDE its place (a call or a method
>   reference from any class but the place's, and each call of a wrapper -- a method outside the place that calls the
>   hook, static or instance -- from another class); the ways into each POINT place (the door before the planner; the
>   harness's run entry), target one each; the flags (a hook's "what am I" methods); the function doors (a JDK
>   function-typed parameter, component or field of the core or the test runner that the edge fills); the flag doors
>   (FLAG_DOOR_WORDING); and the edge-only types checked outside the edge (an `instanceof`, a cast or a switch label of
>   a type only the edge implements or makes), target none. A LAYER the product passes through on its own roads (the
>   type-checker reading the edition rows, the result writer, an error worded from its record) has its ways in
>   reported, never targeted. Each place is one class, a row of the guard's `PLACES`, which moves only on the user's
>   word. Each measure is bitten by a planted violation.
> - **Every report leads with:** "calls from outside a hook's place N -> 0; flags M -> 0; hook types K, each listed",
>   then the ways into each point, then the function doors, the flag doors and the edge-only checks.
> - **What the guard does not see, held by every build's audit (the build plan's hidden-switch checklist):** a
>   value-level flag (a nullable field, a label compared with a literal, an `int` code), a decision by a compared NAME, a
>   wrapper of a wrapper, reflection, and a catch of a narrow type that continues on another path (the broad catches are
>   `ErrorShapeGuardrailTest`'s census).

And, with the user's C5 (the step after inlining deleted by build 3), the table's fifth row leaves and "five places"
reads "four places" in the amendment's point 1 and 2. `OneSeamLedgerTest` is retired on the user's word, in the same
change.

## Guard files touched

- `compatibility/test-runner/src/test/java/com/legend/OneSeamScoreboardTest.java` (new: the guard)
- `compatibility/test-runner/src/test/java/com/legend/TypeCheckSites.java` (new: its bytecode reader)
- `compatibility/test-runner/src/test/java/com/legend/testplan/PlantedScoreboardSeam.java`,
  `.../compat/PlantedScoreboardEdge.java`, `.../testexec/PlantedScoreboardOutsider.java` (new: the bites' plants)
- `compatibility/test-runner/tests.bzl` (the five files listed in `COMPAT_GUARD_SRCS`, so `:guardrails` runs the guard
  and `CompatTestsHaveATargetTest` finds them)

Not touched: `OneSeamLedgerTest` (it stays as it is until the user retires it), `AGENTS.md`, any main code.

## What was run

RUNS

## The full listing

`build-5-scoreboard-105b8e4.txt` beside this page: the report the guard writes (the test's undeclared outputs,
`one-seam-scoreboard.txt`): the headline, the table per hook type, the ways into each place, every list in full, every
call from outside a hook's place by its class, method and line, and the measure written as the pins are.
LISTINGS
