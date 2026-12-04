# Build 5: the guard (the one-edition program, 2026-12-04)

*The scoreboard spike's measure (`claude/spike-scoreboard-f4703r`, `OneSeamScoreboardTest`, which pinned nothing) made
the guard: every number read from the compiled classes, every pin exact. Branch `claude/build-guard-f4703r`, from the
working branch `claude/c07-wip-z7trsb`. Main code untouched: the build adds a guard, its bytecode reader and its plants.
Rewritten the same day after the guard's independent audit (`audit-build-5.md`): its fixes 1 to 9, commit `7de9d71`.*

**The user's words this build serves (2026-12-04):** "make sure everything sticks to our tenets of not checking or
building new hidden flags or enums or 'ifs' or workarounds or hooks that change behavior or hidden checks for what
edition is being run - does it make sense? Do we have some guards that enforce this somehow". The honest answer before
this build was "mostly, with four blind spots found only by audits" (the build plan, section 1a). This build closes
three of the four mechanically (function doors, flags carried as data, edge-only types checked outside the edge) and
says plainly what still sees the fourth (a catch that continues on another path) and what no guard sees.

## The guard's second audit (`audit-build-5-fixes.md`, at `7de9d71`): its fixes 1 to 7 (`a8ec5f0`)

*As a shrink-only ratchet, fit; as the proof of the goal, not fit, and that part is the user's rulings. The guard is
pinned once, on the integrated tree (builds 3 and 2 in), on the orchestrator's word; until then each branch pins its
own tree.*

**THE FOUR NUMBERS, the ruled seams' first** (the method level with only the goal table's RULED seams as places:
the edition rows read in the package `compiler.spec.edition`, the harness's door table at its run entry, the step
after inlining at its step; the door's input and presenter name no product hook type, so they place nothing):

| | The working branch before build 3 (the guard's branch, `a8ec5f0`) | With build 3 merged (`bb6eb29`, measured, not pinned) |
|---|---|---|
| **(iv) the ruled seams alone, method level** | **425** (398 if `CrossTypeRule` is ruled part of the edition's seam) | **341** (314) |
| (i) raw, no places | 821 (165 chains end at a method answering no hook, flag or part of one; the literal fixed point 6,682) | 702 (155; 5,806) |
| (ii) method level, no places | 582 | 492 |
| (iii) under the proposal (not ruled) | 136 counted, 639 at a layer, 25 at a place | 23 counted, 639 at a layer, 24 at a place |
| hook types | 30 | 27 |
| ways into DOOR_INPUT / HARNESS | 5 / 9 (AFTER_INLINING 5) | 5 / 9 (AFTER_INLINING: no hook placed there) |
| flags, named objects, function doors, flag doors (FLAG), edge-only checks | 22 (3 at the method level), 9, 13, 8, 27 | 22 (3), 8, 8, 8, 27 |

The audit estimated 247 for (iv) on the working branch before its fix 1. Fix 1 is the difference: it changes the
method level itself, so every number that reads it rose by the measure alone, no code moving.

1. **The method level's hole: DONE.** A class calling itself is exempt, but not where the method is one the edge
   overrides: the override runs there (a template method). **The SQL writer's tie at the method level reads 114, not
   the 9 calls of `raw` reported before:** `AnsiSqlRenderer` 105 (one call of `raw` in the renderer's own code,
   `AnsiSqlRenderer#source:671`, and 104 calls from other classes of the renderer's methods that reach it --
   `render` 11, `expr` 11, `SqlDialect.renderStatement` 10 by dispatch, `source` 9, `nullSafe` 9, `select` 7 and the
   rest), `SqlDialect` 9 (the calls of `raw` from outside), `DuckDb` 0, `Postgres` 0; `PlanStyle$Writers`, which
   chooses the writer, 61 beside it. `SqlRewriter` reads 77 at the method level (`InProtocol`'s three overrides run in
   every rewrite; build 3 deletes it). The bite that asserted the hole now asserts the call.
2. **The fourth number: DONE**, printed first, pinned per hook type and in total (`RULED_TOTAL`); the ruled rows are
   labels.
3. **Every label-decided drop against a label-free number: DONE.** A point's ways in against the raw total; the FLAG
   rows against the flag doors' rows (`FLAG_DOOR_ROWS`); the counted and layer totals against the raw total. A drop more
   than its label-free number is refused as a label's.
4. **The misfire the other way: DONE.** Each hook type's at-place count and ways in are pinned (`CALLS` holds seven
   numbers a hook); a counted drop the raw count's drop, the at-place rise and the ways-in rise together match is a real
   consolidation, pinned with its dated note; the point's own ways-in pin still holds its target.
5. **The forwarder cut: PINNED AS A LABEL**, not replaced. No cut that is bounded escapes wrapping, whatever decides it,
   and the one that does -- the literal fixed point -- counts the whole call graph above a hook (6,682) and moves with
   every caller the product adds. So the cut stays where a return type puts it, and every method where a chain ends is
   pinned (`CHAIN_ENDS`, 165): the audit's move (a boolean made a one-field record) adds a chain end, refused, the
   user's word.
6. **The bites: DONE**: a chain that must stop at a wrapper answering nothing (`PlantedScoreboardGate.relay`, its caller
   not counted), a constructor's way in and the edge's way in (four ways into the planted point), the flag-door kinds in
   the label bite, a real consolidation passing and a label's drop refused.
7. **The limits: DONE** in the javadoc: an `instanceof` or cast of a product implementation of a hook, `NONE.equals(x)`
   and `Objects.equals(x, NONE)`, identity with a named object that only holds a hook; a call moved into a nested class of
   a place counts as at the place; a place of the goal's spans several classes; the phase reason corrected
   (`LiteV1Api#refusal` branches on PARSE, never on the TYPE the door passes).

Not this build's: retiring `OneSeamLedgerTest` (an `AGENTS.md` edit, the user's word).

Listings: `build-5-scoreboard-a8ec5f0.txt`, `build-5-finish-table-a8ec5f0.txt` (the guard's branch),
`build-5-scoreboard-bb6eb29.txt`, `build-5-finish-table-bb6eb29.txt` (build 3 merged).

## The headline, three ways (the user rules which is the headline)

The audit found that the guard's one headline number could be lowered by a LABEL -- a hook's place, a place's kind, a
flag door's kind -- with no code changing, and that the guard's own message then said "pin it down". So the headline is
now measured three ways side by side, two of them with no label at all, and every label is pinned: it moves only on the
user's word.

- **(i) RAW**: no places. Every call written outside the edge into a method of a hook type, and each wrapper's callers.
- **(ii) METHOD LEVEL**: no places. The hook is the METHODS the edge overrides or implements: for a concrete product type
  the edge subclasses, the methods its subclass declares (the harness's H2 text overrides `raw` of two dialects, nothing
  else); for an interface or abstract type the edge implements, every method it implements. *The orchestrator
  recommends this one as the headline.*
- **(iii) UNDER THE PROPOSAL** (a proposal, not ruled): each hook type's label -- a PLACE's calls from outside its one
  class counted, a LAYER's reported, a type TO GO counted until its build lands, an OPEN row counted.

On the working branch (`7de9d71`, the working branch at `6477455` merged; `5a64e82` merges its documentation-only head
`8106f0c`, no pin moved):

```
calls from outside a hook's place, three ways (the user rules which is the headline):
  (i)   raw, no places: 639 -> 0 (151 direct, 488 through a wrapper; the literal fixed point, every caller up to the doors, would read 6293)
  (ii)  method level, no places: 398 -> 0 (the methods the edge overrides or implements)
  (iii) under the proposal (PROPOSED, NOT RULED): 60 -> 0 counted; at a layer 533 (reported); at a place 25
flags 22 -> 0 (method level 3; beside them the edition rows' 2, the ruled exception); hook types 30, each listed (13 PLACE, 12 LAYER, 3 TO_GO, 2 OPEN, proposed)
ways into each point (under the proposal): AFTER_INLINING 5 -> 1; DOOR_INPUT 5 -> 1; HARNESS 9 -> 1;  (layers, reported: PRESENTER 0; TYPE_CHECKER 0;)
named objects 9 (29 reads from another class); function doors 13 (17 rows with their edge classes); flag doors (kind FLAG) 8 -> 0 (64 rows of 45 code units and fields, every kind); edge-only types checked outside the edge 27 -> 0 (9 of them class tests, 4 of a type EdgeOnlyDataTest holds, 2 at a proposed place)
```

On build 3's head (`0beacde`, its branch, not merged; the same guard copied into a scratch worktree):

```
  (i)   raw, no places: 596 -> 0 (146 direct, 450 through a wrapper; the literal fixed point would read 5804)
  (ii)  method level, no places: 385 -> 0
  (iii) under the proposal (PROPOSED, NOT RULED): 23 -> 0 counted; at a layer 533 (reported); at a place 24
flags 22 -> 0 (method level 3); hook types 27 (the step after inlining, NativeDispatch$Routine and SqlRewriter gone)
ways into each point: AFTER_INLINING 0 (no hook placed there: the step is deleted) -> 1; DOOR_INPUT 5 -> 1; HARNESS 9 -> 1
named objects 8 (23 reads); function doors 8 (10 rows); flag doors (kind FLAG) 8 -> 0 (47 rows); edge-only checks 27 -> 0
```

The 23 counted there under the proposal: the ExtensionCodec's 14 (an OPEN row: the test plan's codec reading the
harness's record), the referee's ledger asked at planning 4 (build 7's (c), a known remainder, below), the hearing 3 (the
run's `printed` outside `BodyRun`, and `TestRun$Judges.sides` twice through an instance wrapper: build 7's (b), below),
and lite's planning route beside `LiteV1Api` 2 (build 7's (a)).

**Why the raw and method-level numbers are larger than the first reading's 197.** The first reading counted calls under
the spike's places, wrappers one level, and only a call whose receiver was typed as the hook type itself. The audit's
fix 3 follows a wrapper to a fixed point WITHIN ITS CLASS: a class whose own code reaches a hook is a wrapper for every
call of it from another class. Most of the rise is that: the type-checker reads the edition rows inside `Typer`, so the
79 calls of `Typer.synth` from the checkers count against `EditionRows` (147 at both levels); `UserCallInliner.inlineBody`'s
18 callers count against `CrossTypeRule`; `ErrorRecord.sentence`'s 14 callers against `ErrorRecord$Words`;
`BodyDriver$ExecEnv.withTarget`'s 9 and `PlanStyle.dialect`'s 8 against `PlanStyle$Writers`. A call through an
interface that a product decorator implements now reaches the decorator by dispatch (`ProgramRunner`'s two calls of the
run's sink are HARNESS ways in). The literal fixed point -- every caller up to the doors -- is reported, never pinned:
6,293 counts the product's whole call graph above the type-checker and the SQL writer, which says nothing a reviewer can
act on, so the chain across classes follows only a method that HANDS ON the hook or its answer (a forwarder, below).

**The first reading, kept as history** (one number, the spike's places; `build-5-scoreboard-105b8e4.txt`):

```
calls from outside a hook's place 197 -> 0 (17 of them through an instance wrapper); flags 24 -> 0; hook types 30, each listed (9 with a place, 21 UNPLACED)
ways into each point: AFTER_INLINING 5 -> 1; DOOR_INPUT 0 -> 1; HARNESS 0 -> 1;  (layers, reported: PRESENTER 24; TYPE_CHECKER 17;)
function doors 13 (17 rows with their edge classes); flag doors (kind FLAG) 5 -> 0 (64 rows of 45 code units, every kind); edge-only types checked outside the edge 15 -> 0 (4 more held by EdgeOnlyDataTest, 6 at their hook's place)
```

The first shrinks, with the same measure (the guard copied into a scratch worktree at each commit, nothing committed
there):

| Tree | Calls from outside a hook's place (instance wrappers among them) | Flags | Hook types | Ways into the step after inlining | Function doors (rows) | Flag doors (rows) | Edge-only checks |
|---|---|---|---|---|---|---|---|
| `8e9252d`, the base (before builds 4 and 1) | 271 (25) | 27 | 35 | 5 | 13 (17) | 52 (71) | (measured with the earlier M7 rule) |
| `d44b2af`, build 4 merged | 247 (18) | 26 | 34 | 5 | 13 (17) | 52 (71) | (measured with the earlier M7 rule) |
| `105b8e4`, builds 4 and 1 merged (the pins) | 197 (17) | 24 | 30 | 5 | 13 (17) | 45 (64) | 15 |
| `d0dd56e`, build 3's head (its branch, in its audit fixes; not merged) | 193 (17) | 24 | 27 | 0 | 8 (10) | 38 (47) | 15 |

So build 4 took 24 calls from outside (271 -> 247) and build 1 took 50 (247 -> 197). Build 1's own session measured with
the prototype (static wrappers only, method references to a wrapper not followed): 244 -> 178 with builds 4 and 1; this
guard also follows an instance wrapper and a method reference to a wrapper, which is the difference (271 against 244 on
the base: 25 through instance wrappers, 2 through references).


## The audit's fixes, each done or why not (`audit-build-5.md`, F1 to F25; the orchestrator's nine fixes)

1. **The labels pinned; only the user moves them (F6, F7, F15, F16, F18).** DONE. `LABELS` pins every label line: each
   hook type's proposal (its fate, and a place's kind and ONE class), each place's kind, each flag door's kind but
   DATA's (listed), and DATA's count -- 54 lines. A line that moves fails "A LABEL MOVED (refused: a label is the user's
   to rule; quote the user's word in a dated note beside it)", never "pin it down". While the labels differ from their
   pin, every drop of a number the labels decide (the proposal's counts, a layer's, the ways in, the FLAG rows) is
   refused the same way; and, whatever else moved, a drop of the proposal's count that the raw count does not match is
   refused as "a label's drop, not the code's". A layer's count is pinned exactly per hook type. Every hook type has a
   proposal (an OPEN row at least); a proposal for a type that is no hook fails.
2. **The headline three ways (F14, F15).** DONE, above; each pinned per hook type and in total (`CALLS`, `RAW_TOTAL`,
   `METHOD_TOTAL`, `COUNTED_TOTAL`, `LAYER_TOTAL`). The method level turns the SQL writer's tie into what it is: the
   dialects 9 (calls of `raw`) where the raw view reads 216, and 3 flags where the raw view reads 22.
3. **M2's reach (F1, F2, F8, F9, F10, F21).** DONE, with one bound said plainly. A wrapper is followed to a fixed point
   within its top-level class (one private helper hides no caller) and, across classes, through every method that hands
   the hook or its answer on (a FORWARDER: its result a hook type, a part of one, a boolean or an enumeration); a
   wrapper that does its own work with the hook ends the chain -- its callers counted, theirs not. The literal fixed
   point is reported (6,293), not pinned, for the reason above. A call is counted where its receiver's static type is
   the hook type; only a class calling ITSELF is exempt (the type, its nested classes, a subclass calling inherited
   code), so a product decorator forwarding to a delegate counts (`ProgramRunner$Through`, `SideShapes$Cardinality`); a
   call through a product subtype or implementation (`ProgramSink`, a product SQL rewriter) cannot reach the edge's
   implementation, and reaches a forwarding product method BY DISPATCH, where it counts. The first try counted every
   call through a subtype (`SqlRewriter` read 180, the product's own rewriters); dispatch is the honest form. A lambda
   or method reference over a hook is counted once where written; its later calls are not seen (said in the javadoc).
4. **M3 (F5).** DONE. Constructor calls and references, and the EDGE'S callers, are ways in; a call through an
   interface the place's method implements reaches it by dispatch. The door reads 5 and the harness 9 (structural zeros
   before). A point with no caller in the import says "not measured"; one with no hook placed says so. "Counted by call
   site, not by calling class" is reported as M3's open point; the measure is unchanged.
5. **M6 by the plan's test (F16, F17, F18, F19).** DONE. The kinds are the plan's checklist line 2 ("a value a door,
   the harness or an edition sets, directly or as data on a node or a plan record, and that product or test-runner code
   branches on, is a FLAG, whatever it is called"); DATA only where nothing branches on the value or no door set it.
   FLAG 8: the two grammar rows, the three composer rows (the door's default layout, PRETTY, where the request names
   none: one more than the list asked, `PureComposer.lambda(String, Style)`, by the same test, called by the edge
   alone), the harness's session policy, the test-data route's `viewRoot`, and the door's `nonExecutable`
   post-processor (row 10, status "for the user: legend-engine's definition of toNonExecutableSQLString, one test").
   The count's history is in the pin's note: 11 first, 6 then 5 after re-kinds, 8 now. EDITION is checked per
   parameter (a flag beside the edition fails); the FLAG count is over the MEASURED rows; a flag-typed FIELD the edge
   sets is read (none today).
6. **M7 (F4, F12).** DONE. A check of a type `EdgeOnlyDataTest` holds is counted (`sql.SqlDdl$DropSchema` in the
   dialects' render switches); and the tests of a value's CLASS are read from the bytecode on a hook type, an
   implementation of one, or an edge-only type: a `getClass()` call, a named field compared by identity, a class literal
   compared or tested. Seen now: `PlanMaker`'s `decided.getClass() != dialect.getClass()` (and two more in it), `ProgramState`'s
   and `RowLoad`'s `getClass()` of a dialect, the test plan's codec's of an `Extension`, `JudgePlans`' of the print's
   note (what the first reading counted as a call into `TypedPrinted$Print`).
7. **M4 and the do-nothing objects (F11, F14, F23).** DONE. THE NAMED OBJECTS: every static final field of the core or
   the test runner whose type is a hook type, implements one or holds one, with its reads from another class -- 9, 29
   reads: `PlanStyle.PRODUCT` 12, `StepAfterInlining.REFUSING` 6, `LiteCrossTypeRule.INSTANCE` 4, `NoEdge.NONE` 2, and
   `CrossTypeRule.AS_WRITTEN`, `LiteV1Api$Models.COMPILED`, `Audience.PRODUCT`, `NoEdgeRun.NONE`, `NoUpstreamPlans.NONE`
   one each. M4's flags at the method level: 3 (`CrossTypeRule#readsBodies`, `LegendHttpServer$Routes#rawPath`,
   `testexecutionplan.Edge#records`) -- the dialects' 18 capability questions leave, the edge overriding none; the edition
   rows' two are pinned beside the count as the ruled exception.
8. **The bites (F22).** DONE: every path that carries a number bites on a planted violation (below), each asserted
   exactly, so a measure that returned nothing would fail.
9. **The javadoc (F1, F3, F13, F20, F24, F25).** DONE: instance wrappers followed and how far; the PCT harness
   (`pct/`) and the corpus harness (`spec/`) NOT imported, a hook only they implement unseen, their scope the user's;
   `Extension` and `ExtensionCodec` have no implementer outside compatibility, so they are OPEN rows (a place, the
   codec `TestPlanJson`, or gone with the referee's ledger), not layers; every remaining limit listed. The pins were
   re-read on the working branch's current head. *Not done, the user's word:* `OneSeamLedgerTest` still runs beside
   this guard with its own pins (F24); retiring it is an `AGENTS.md` edit.

**What is still unseen, said plainly:** a value-level flag (a nullable field a door writes, a label compared with a
literal, a NAME compared to select behaviour, an `int` code); a value that changes inside a pinned door (a DATA row whose
edge call starts passing a constant only it uses: rows are signatures); a function passed inside a collection or
returned by an edge hook; a JDK functional interface other than `java.util.function`, `Runnable`, `Callable`; a lambda's
later calls; a wrapper chain past a method that does its own work with the hook; a "what am I" with a parameter or
answering a String; an identity compare of a value held in a local; reflection; a narrow catch that continues on
another path; whatever the PCT and corpus harnesses implement.

## What each measure counts

Every measure reads the jars of the guard target's product, authored doors and edge
(`ArchitectureTest.coreAndTheHostsDoors`). "The edge" is the packages `com.legend.edge` and `com.legend.compat`
(`OneSeamLedgerTest.EDGE_PACKAGES`); "ours" is `com.legend` and the authored doors' `planner` package. Not imported:
the PCT harness (`pct/`) and the corpus harness (`spec/`).

**M1. The hook types.** A type of ours outside the edge that an edge class implements or extends (an interface or an
abstract class), that a lambda or method reference written in the edge stands for, or a CONCRETE class outside the
edge that an edge class extends (the harness's subclasses of the product's DuckDB and Postgres writers). 30 on the
working branch. A new one fails.

**M2. The calls into a hook, three ways** (above). A WRAPPER is a method that makes a counted call; every method of the
same top-level class that calls a wrapper is one too, to a fixed point; each call of a wrapper from ANOTHER class is
counted; where the wrapper is a FORWARDER (its result a hook type or a part of one, a boolean or an enumeration), its
caller is a wrapper in turn, to a fixed point across classes. A call written on an interface or superclass that a
wrapper's class implements reaches the wrapper by dispatch. Pinned per hook type: `c(raw, method level, counted under
the proposal, at a layer)`, and the four totals.

**M3. The ways into each POINT place** under the proposal: calls, method references and constructor calls from another
class, the edge's included, to a code unit of the place's class that reaches its hook (within the class, by dispatch
too). A POINT has ONE way in, the target; a LAYER's ways in are reported. Pinned: AFTER_INLINING 5, DOOR_INPUT 5,
HARNESS 9.

**M4. The flags.** A hook type's "what am I" methods (no parameter, answering a boolean or an enumeration): 24 at the
raw level (22 and the edition rows' two, the ruled exception), 5 at the method level (3 and the same two).

**The named objects.** A static final field of ours outside the edge whose type is a hook type, implements or extends
one, or holds one in an instance field, and each read of it from another top-level class: the product choosing its own
hook implementation by name. 9, 29 reads.

**M5. The function doors (blind spot 1).** Every method, constructor (a record's components) or field of ours outside
the edge typed as a `java.util.function` type, `Runnable` or `Callable`, that an edge class fills. 13 code units, 17
rows.

**M6. The flag doors (blind spot 2).** Every method, constructor (a record's components) or field of ours outside the
edge typed `boolean`, `Boolean` or an enumeration declared outside the edge, that an edge class calls or sets; each row
with its kind (below). 64 rows of 45 code units and fields; FLAG 8, the headline's number.

**M7. The edge-only types checked outside the edge, and the class tests (blind spot 3).** Every `instanceof`, cast and
pattern-switch label written outside the edge of a type only edge or compatibility classes implement or make (a type
`EdgeOnlyDataTest` holds included), and every `getClass()`, identity compare with a named field, and compared class
literal on a hook type, an implementation of one or an edge-only type. Read from the bytecode by `TypeCheckSites`, a
JDK-only class-file reader. 27 rows, 9 of them class tests.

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

## The flag doors (M6), each row with its kind

The kinds, each checkable in one line (`OneSeamScoreboardTest.DoorKind`):
- `FLAG`: THE PLAN'S TEST, checklist line 2 of the build plan's section 1a -- "a value a door, the harness or an
  edition sets, directly or as data on a node or a plan record, and that product or test-runner code branches on, is a
  FLAG, whatever it is called". Each FLAG row says its status: "to go: how" or "for the user: what is asked".
- `DATA`: a value that no product or test-runner code branches on, or that no door set: the program's or the request's
  own, the plan's own reference, a piece of a statement or a program the edge composes (a spelling written out), a
  counter's key, a sample bound to a parameter, and connection data, which the goal's table rules data.
- `EDGE_ALONE`: DATA, and the code unit is the edge's alone (checked: a caller outside the edge fails).
- `EDITION`: the code's edition, or an edition row's data, read by the type-checker's one reader -- the ruled permanent
  exception (`AGENTS.md`, tenet 6, 2026-11-25). Checked per parameter: every boolean or enumeration of the row is
  `Edition` or an edition row's own type; a flag beside the edition fails.

Counts: DATA 46, FLAG 8, EDITION 7, EDGE_ALONE 3. The FLAG count's history (2026-12-04): 11 at the first reading (the
build's own kinds); 6, then 5, after re-kinds on a looser test ("the product's own callers pass every value the edge
passes"), which the audit's F16 found; 8 now by the plan's own test. Re-kinded by the fix: the two composer rows that
were DATA and EDGE_ALONE (`PureComposer.lambda` with a JSON object, and with a String: the door chooses PRETTY where the
request names no layout, and the composer lays out by it), and the door's `nonExecutable` post-processor (the door writes
it on a program's context where the program declared none, and the planner branches on it). Reasons sharpened, kind
unchanged: the error's phase (nothing branches on it), `hashStrings` (the program's own argument, read from the request),
a precision compared (a computation the edge asks of a value).

| # | Row: (signature) <- (the edge's class) | Kind | Reason (a FLAG row's with its status) |
|---|---|---|---|
| 1 | `Compiler.compileFailures(java.lang.String, parser.GrammarLevel, compiler.spec.edition.Edition) <- edge.ModelInput` | FLAG | the door's choice of grammar, read by the parser; the one-edition program's F02, 2026-12-03 (its edition, beside it, is the code's: tenet 6). Status: for the user: whether the grammar a text is written in is the code's own, as its edition is |
| 2 | `Compiler.compileModel(java.lang.String, parser.GrammarLevel) <- edge.ModelInput` | FLAG | the door's choice of grammar, read by the parser; the one-edition program's F02, 2026-12-03. Status: for the user: whether the grammar a text is written in is the code's own, as its edition is |
| 3 | `protocol.ModelComposer.model(protocol.Protocol$PureModelContextData, protocol.PureComposer$Style) <- edge.PureV1Routes` | FLAG | the layout: the request's renderStyle, or PRETTY where it names none -- legend-engine's default, the door's choice -- and the product composer lays out by it (the plan's test, checklist line 2: a value a door sets that product code branches on; the guard's audit, fix 5, 2026-12-04). Status: for the user: the default a door's own (presentation at the door), or the layout the request's own option on every door (then DATA) |
| 4 | `protocol.PureComposer.lambda(json.Json$Obj, protocol.PureComposer$Style) <- edge.PureV1Routes` | FLAG | the layout: the request's renderStyle, or PRETTY where it names none -- legend-engine's default, the door's choice -- and the product composer lays out by it (the plan's test, checklist line 2: a value a door sets that product code branches on; the guard's audit, fix 5, 2026-12-04). Status: for the user: the default a door's own (presentation at the door), or the layout the request's own option on every door (then DATA) |
| 5 | `protocol.PureComposer.lambda(java.lang.String, protocol.PureComposer$Style) <- edge.PureV1Routes` | FLAG | the layout: the request's renderStyle, or PRETTY where it names none -- legend-engine's default, the door's choice -- and the product composer lays out by it (the plan's test, checklist line 2: a value a door sets that product code branches on; the guard's audit, fix 5, 2026-12-04). Status: for the user: the default a door's own (presentation at the door), or the layout the request's own option on every door (then DATA) (called by the edge alone) |
| 6 | `test.Audience.options(boolean) <- compat.ServiceTestRunner` | FLAG | the harness's session policy (FRESH_PER_TEST, or the test's effects) handed to the audience's own options; the product's audience ignores it. Status: to go: the harness's audience makes its session choice itself |
| 7 | `testdatagen.TestDataPlanner.seed(compiler.element.ModelContext, protocol.spec.LambdaFunction, java.lang.String, boolean, testdatagen.TestDataPlanner$Queries) <- edge.TestDataRoutes` | FLAG | viewRoot=true is passed by legend-engine's test-data route alone (the test runner passes false); the planner words its refusal by it. Status: to go: the route words its own refusal (the presenter), the planner refusing one way |
| 8 | `record compiler.spec.typed.ExecutionContext$PostProcessors.<init>(java.util.Map, boolean, boolean) <- compat.SqlTextAtTheDoor` | FLAG | the door writes nonExecutable on a program's context where the program declared none (compat.SqlTextAtTheDoor), for legend-engine's toNonExecutableSQLString (toSQLString.pure:83-86), and the planner branches on it (ProductStatements, BodyPlanner): a value a door sets that product code branches on, carried as data on a record (the plan's test, checklist line 2; the audit's F16 and fix 5, 2026-12-04, reversing the re-kind to DATA of the same day). Status: for the user: legend-engine's definition of toNonExecutableSQLString, one test |
| 9 | `Compiler.compileFailures(protocol.Protocol$PureModelContextData, compiler.spec.edition.Edition) <- edge.ModelInput` | EDITION | the door sets the edition its code is typed in, read by the type-checker's one reader |
| 10 | `TypedQuery.inEdition(compiler.spec.edition.Edition) <- edge.EngineComparisons` | EDITION | the door's admit setting its code's edition, read by the type-checker's one reader (called by the edge alone) |
| 11 | `TypedQuery.inEdition(compiler.spec.edition.Edition) <- edge.PureComparisons` | EDITION | the door's admit setting its code's edition, read by the type-checker's one reader (called by the edge alone) |
| 12 | `record compiler.spec.edition.EditionRows$WhenTyped.<init>(compiler.spec.edition.EditionRows$Fact, model.FunctionId) <- edge.EngineEditionRows` | EDITION | an edition row's own data, read by the type-checker's one reader |
| 13 | `record compiler.spec.edition.EditionRows$WhenTyped.<init>(compiler.spec.edition.EditionRows$Fact, model.FunctionId) <- edge.PureEditionRows` | EDITION | an edition row's own data, read by the type-checker's one reader |
| 14 | `record compiler.spec.edition.EditionRows$WhenTyped.<init>(compiler.spec.edition.EditionRows$Fact, model.FunctionId) <- edge.UpstreamTies` | EDITION | an edition row's own data, read by the type-checker's one reader |
| 15 | `record compiler.spec.edition.EditionRows$WhenTyped.<init>(compiler.spec.edition.EditionRows$Fact, model.FunctionId, java.lang.String) <- edge.EmptyCellTexts` | EDITION | an edition row's own data, read by the type-checker's one reader |
| 16 | `record sql.SqlDdl$DropSchema.<init>(java.lang.String, boolean) <- edge.EnginePlans` | EDGE_ALONE | made by the edge alone (EdgeOnlyDataTest's READ_API row) |
| 17 | `record sql.SqlDdl$DropSchema.<init>(java.lang.String, boolean) <- edge.EngineSeedText` | EDGE_ALONE | made by the edge alone (EdgeOnlyDataTest's READ_API row) |
| 18 | `record testexecutionplan.PrintedAnswer$BooleanValue.<init>(java.lang.Boolean) <- compat.PrintedSides` | EDGE_ALONE | made by the edge alone (the ruled hook EdgeHearing#printed's answer, build C) |
| 19 | `database.Databases.dialect(model.ConnectionDefinition$DatabaseType, java.util.List) <- compat.HarnessText` | DATA | the connection's database type: connection data, which the goal's table rules data, not a hook |
| 20 | `database.PlanStyle.dialect(model.ConnectionDefinition$DatabaseType) <- edge.PureText` | DATA | the connection's database type: connection data, which the goal's table rules data, not a hook |
| 21 | `error.ModelException.<init>(error.LegendCompileException$Phase, java.lang.String) <- compat.UpstreamTestBodies` | DATA | the phase of an error the door raises: the record's own value, which the product spells and branches on nowhere (read 2026-12-04) |
| 22 | `executionplan.DataStores.read(executionplan.DataRef$Namespace, java.lang.String) <- compat.CompatEdge` | DATA | the namespace of the plan's own data reference, read as the plan's load read it |
| 23 | `json.Json$Obj.getBoolOr(java.lang.String, boolean) <- edge.TestDataRoutes` | DATA | a field of the request, read with the JSON library's default |
| 24 | `json.Json$Writer.writeBool(boolean) <- edge.Presenter` | DATA | a Boolean value the presenter writes |
| 25 | `json.Json.bool(boolean) <- edge.Presenter` | DATA | a Boolean value the presenter writes |
| 26 | `sql.SqlExpr$Call.of(sql.SqlFn, [Lsql.SqlExpr;) <- edge.TestDataFetches` | DATA | an operator of the statement the edge writes |
| 27 | `sql.SqlExpr$Call.of(sql.SqlFn, [Lsql.SqlExpr;) <- edge.TestDataRoutes` | DATA | an operator of the statement the edge writes |
| 28 | `sql.SqlExpr$Column.physical(java.lang.String, java.lang.String, boolean) <- edge.TestDataFetches` | DATA | whether the column was declared quoted (the allocation's quoted alias) |
| 29 | `testdatagen.TestDataGenerator.onDate(java.lang.String, model.DatabaseDefinition$TableDefinition, java.lang.String, sql.SqlFn, java.lang.String) <- edge.TestDataFetches` | DATA | a comparison operator of the milestoning filter the edge writes |
| 30 | `testdatagen.TestDataPlanner.plan(compiler.element.ModelContext, protocol.spec.LambdaFunction, java.lang.String, java.util.List, testdatagen.TestDataGenerator$MilestoningDates, boolean, testdatagen.TestDataPlanner$Views, testdatagen.TestDataPlanner$Seed, testdatagen.LitePrinting) <- edge.TestDataRoutes` | DATA | hashStrings, the program's own argument to planTestDataGeneration, read from the request: set by the person asking, not by the door |
| 31 | `testexecutionplan.TestCensus.inc(testexecutionplan.TestCensus$Key) <- compat.CompiledPureHostForms` | DATA | a counter's key: the census counts it, nothing branches on it |
| 32 | `values.PureDateLiteral$Precision.atLeast(values.PureDateLiteral$Precision) <- edge.Presenter` | DATA | the precision compared: a computation the edge asks of a value, its answer the edge's to use |
| 33 | `values.PureDateLiteral$Precision.atLeast(values.PureDateLiteral$Precision) <- edge.PureValueText` | DATA | the precision compared: a computation the edge asks of a value, its answer the edge's to use |
| 34 | `record compiler.spec.typed.ExecutionContext.<init>(java.util.Optional, java.util.Optional, java.util.List, java.util.Map, java.util.List, java.util.List, compiler.spec.typed.ExecutionContext$PlanConnection, boolean, java.lang.String, java.lang.String, compiler.spec.typed.TypedNewInstance, java.lang.String, boolean, java.util.List, compiler.spec.typed.ExecutionContext$PostProcessors, java.util.Set) <- compat.SqlTextAtTheDoor` | DATA | a copy of the program's own context, its booleans as written; the door's choice is the PostProcessors row |
| 35 | `record compiler.spec.typed.TypedCBoolean.<init>(boolean, compiler.element.type.ExprType) <- compat.LineageTreeLines` | DATA | the lineage function's own default for an argument the program leaves out |
| 36 | `record compiler.spec.typed.TypedCBoolean.<init>(boolean, compiler.element.type.ExprType) <- compat.SqlTextReferee` | DATA | a sample value the referee's replay binds to a Boolean parameter |
| 37 | `record compiler.spec.typed.TypedCBoolean.<init>(boolean, compiler.element.type.ExprType) <- compat.UpstreamPrints` | DATA | a value the run answered, read back as a literal |
| 38 | `record compiler.spec.typed.TypedCBoolean.<init>(boolean, compiler.element.type.ExprType) <- edge.PureCrossTypes` | DATA | legend-pure's answer to a cross-type comparison the program wrote: false, as its edition defines it (the door's ruled rewrite) |
| 39 | `record compiler.spec.typed.TypedCrossTypeComparison.<init>(compiler.spec.typed.TypedSpec, compiler.spec.typed.TypedCrossTypeComparison$Kind, java.lang.String, compiler.element.type.Type, compiler.element.type.Type, protocol.SourceInfo) <- edge.PureCrossTypes` | DATA | the comparison's kind, computed by the product (EqualityClasses.heldCrossing) from the call the program wrote |
| 40 | `record executionplan.ExecutionPlan$Column.<init>(java.lang.String, java.lang.String, executionplan.ExecutionPlan$Multiplicity, java.lang.String, sql.SqlDdl$ColumnType, executionplan.ExecutionPlan$Precision) <- edge.PureV1Writer` | DATA | a result column's multiplicity and precision |
| 41 | `record model.ConnectionDefinition.<init>(java.lang.String, java.lang.String, model.ConnectionDefinition$DatabaseType, model.ConnectionSpecification, model.AuthenticationSpec) <- compat.ServiceTestRunner` | DATA | the test runtime's connection: connection data, which the goal's table rules data, not a hook |
| 42 | `record model.RelationalOperation$BooleanOp.<init>(model.RelationalOperation, model.LogicalOp, model.RelationalOperation) <- edge.TestDataFetches` | DATA | the mapping's own operator, copied |
| 43 | `record model.RelationalOperation$Comparison.<init>(model.RelationalOperation, model.ComparisonOp, model.RelationalOperation) <- edge.TestDataFetches` | DATA | the mapping's own operator, copied |
| 44 | `record protocol.spec.AppliedFunction.<init>(java.lang.String, java.util.List, java.util.List, protocol.SourceInfo, boolean, boolean, boolean) <- compat.UpstreamPrints` | DATA | how a call of the program the door's rewrite writes is spelled (property call, grouped, infix): plainly |
| 45 | `record protocol.spec.KeyExpression.<init>(protocol.spec.ValueSpecification, boolean, boolean) <- compat.UpstreamPrints` | DATA | how a key of the program the door's rewrite writes is spelled (isAdd, isLocal): plainly |
| 46 | `record sql.SqlDdl$CreateSchema.<init>(java.lang.String, boolean) <- edge.EnginePlans` | DATA | the statement's own IF NOT EXISTS |
| 47 | `record sql.SqlDdl$CreateSchema.<init>(java.lang.String, boolean) <- edge.EngineSeedText` | DATA | the statement's own IF NOT EXISTS |
| 48 | `record sql.SqlExpr$BoolLit.<init>(boolean) <- edge.EngineSeedText` | DATA | a Boolean literal of the statement the edge writes |
| 49 | `record sql.SqlExpr$BoolLit.<init>(boolean) <- edge.TestDataFetches` | DATA | a Boolean literal of the statement the edge writes |
| 50 | `record sql.SqlExpr$Call.<init>(sql.SqlFn, java.util.List) <- edge.InProtocol` | DATA | an operator of the statement the edge writes |
| 51 | `record sql.SqlExpr$Call.<init>(sql.SqlFn, java.util.List) <- edge.PlanEnumForm` | DATA | an operator of the statement the edge writes |
| 52 | `record sql.SqlExpr$Case.<init>(java.util.List, sql.SqlExpr, sql.SqlExpr$Reason) <- edge.PlanEnumForm` | DATA | why the CASE stands in the statement: copied, or its declared type |
| 53 | `record sql.SqlExpr$Case.<init>(java.util.List, sql.SqlExpr, sql.SqlExpr$Reason) <- edge.TestDataRoutes` | DATA | why the CASE stands in the statement: copied, or its declared type |
| 54 | `record sql.SqlExpr$Cast.<init>(sql.SqlExpr, sql.SqlType, sql.SqlExpr$Reason) <- edge.PlanEnumForm` | DATA | why the cast stands in the statement: copied, or its declared type |
| 55 | `record sql.SqlExpr$Cast.<init>(sql.SqlExpr, sql.SqlType, sql.SqlExpr$Reason) <- edge.TestDataRoutes` | DATA | why the cast stands in the statement: copied, or its declared type |
| 56 | `record sql.SqlExpr$JsonArrayAgg$Key.<init>(sql.SqlExpr, boolean) <- edge.TestDataRoutes` | DATA | the aggregate's own sort direction |
| 57 | `record sql.SqlExpr$PlanParam.<init>(java.lang.String, sql.SqlExpr$PlanParam$ValueType, boolean, sql.TypeFact, sql.DeclaredKind) <- edge.EngineParams` | DATA | the parameter's declared value class and optionality, the program's |
| 58 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.EngineAllocations` | DATA | the statement's own DISTINCT |
| 59 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.PlanEnumForm` | DATA | the statement's own DISTINCT |
| 60 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.PlanText` | DATA | the statement's own DISTINCT |
| 61 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.TestDataFetches` | DATA | the statement's own DISTINCT |
| 62 | `record sql.SqlSelect.<init>(java.util.List, boolean, sql.SqlSource, sql.SqlExpr, java.util.List, sql.SqlExpr, sql.SqlExpr, java.util.List, java.lang.Long, java.lang.Long, java.util.List) <- edge.TestDataRoutes` | DATA | the statement's own DISTINCT |
| 63 | `record sql.SqlSource$Join.<init>(sql.SqlSource, sql.SqlSource, sql.SqlSource$Join$Kind, sql.SqlExpr) <- edge.PlanText` | DATA | the join's own kind |
| 64 | `record sql.SqlSource$Join.<init>(sql.SqlSource, sql.SqlSource, sql.SqlSource$Join$Kind, sql.SqlExpr) <- edge.TestDataFetches` | DATA | the join's own kind |

## Found on the way (each held by a pin now; none changed: this build changes no main code)

- **A function door build 1 added at the door:** `compiler.spec.AssertConditions.unrolledElement(..., BiFunction hook)`
  filled by `compat.SqlTextAtTheDoor` (M5); the test runner's `AssertVerdicts` passes `rawHook`, and `UserCallInliner`
  carries it as a nullable field, branching on null. A hook passed as a JDK function and a "null means the product"
  branch, both of the kinds the build plan's checklist names.
- **A second reader of the edition rows:** `compiler.spec.edition.OfTheDatabase#where` calls `EditionRows.databaseRows`
  beside `EditionRules`, and casts `EditionRows` and its `DatabaseRow` (M7).
- **The product's planner tests door-made nodes:** `TypedJudgedAtEdge` (made by `compat.SqlTextAtTheDoor` alone) is
  tested in `StatementEffects`, `Lowerer`, `CollectionLanes`, `AssertVerdicts` and `TestPlanner`; `TypedPrinted` (made by
  the door alone) in `OrderView`, `Lowerer`, `CollectionLanes`, `HostJudge` and `JudgePlans` (M7).
- **Class identity tests on the SQL writer:** `planner.PlanMaker` compares two dialects' classes three times
  (`copyInto`, `plan`, `project`), `planner.ProgramState#besideAnotherSource` and `setup.RowLoad#refuseFinerThanKept`
  take a dialect's class: a harness's subclass of a product dialect is a different class there (M7, the audit's F4).
- **The door's post-processor is a flag:** `compat.SqlTextAtTheDoor#nonExecutable` sets `nonExecutable = true` on a
  copy of the program's execution context; the planner branches on it (`ProductStatements`, `BodyPlanner`). A FLAG by
  the plan's test (above).
- **A route's constant the planner words its refusal by:** `edge.TestDataRoutes` calls `TestDataPlanner.seed(...,
  viewRoot = true, ...)` where the test runner passes `false` (a FLAG row of M6).

## THE FINISH TABLE (every label PROPOSED, NOT RULED)

Measured by the guard's report test `theFinishTableReportsTheProposal` (`build-5-finish-table-7de9d71.txt` beside this
page; on build 3's head `build-5-finish-table-0beacde.txt`). The proposal as the orchestrator asked it on 2026-12-04:
`OrderedAsserts$AtAssert` and the test-data planner's two reads are LAYERS now (each has a product implementation:
`OrderedAsserts::refused`; the test runner's `GeneratedTestData`), and `Extension` and `ExtensionCodec` are OPEN rows
(no implementer outside compatibility: not a layer).

| Hook type | Proposal | raw | method | counted | layer | at its place | The one class / why |
|---|---|---|---|---|---|---|---|
| `compiler.spec.CrossTypeRule` | LAYER | 42 | 38 | 0 | 42 | 0 | the type-checker applying its comparison rule (lite's own, `LiteCrossTypeRule`) |
| `compiler.spec.NativeDispatch$Routine` | TO GO | 1 | 1 | 1 | 0 | 0 | build 3 (the plan texts' hooks) |
| `compiler.spec.OrderedAsserts$AtAssert` | LAYER | 4 | 4 | 0 | 4 | 0 | the one walk the product's refusal (`OrderedAsserts::refused`) and a door's rewrite share |
| `compiler.spec.edition.EditionRows` | LAYER | 147 | 147 | 0 | 147 | 0 | the type-checker reading the edition rows |
| `compiler.spec.typed.TypedJudgedAtEdge$Judgment` | PLACE, DOOR_INPUT | 0 | 0 | 0 | 0 | 0 | `TypedJudgedAtEdge`: the door's record on the SQL-text assert's node |
| `compiler.spec.typed.TypedPrinted$Print` | PLACE, PRESENTER | 0 | 0 | 0 | 0 | 0 | `testplan.JudgePlans`: the door's note of the print it took off (its one use there a `getClass()`, M7) |
| `database.PlanStyle$Writers` | LAYER | 61 | 61 | 0 | 61 | 0 | the SQL writer, chosen by connection data |
| `error.ErrorRecord$Words` | LAYER | 15 | 15 | 0 | 15 | 0 | an error worded from its record |
| `planner.AfterInlining` | TO GO, at AFTER_INLINING until then | 6 | 6 | 0 | 0 | 1 | `planner.StepAfterInlining`: build 3 deletes the step whole |
| `result.ResultSink` | LAYER | 44 | 44 | 0 | 44 | 0 | the result writer |
| `server.LegendHttpServer$Mount` | PLACE, DOOR_INPUT | 1 | 1 | 0 | 0 | 1 | `server.LegendHttpServer`: which doors a server serves |
| `server.LegendHttpServer$Routes` | PLACE, DOOR_INPUT | 3 | 3 | 0 | 0 | 3 | `server.LegendHttpServer` |
| `server.LiteV1Api$Models` | PLACE, DOOR_INPUT | 7 | 7 | 1 | 0 | 3 | `server.LiteV1Api`: lite's routes' models (build 7's (a)) |
| `server.LiteV1Api$Runner` | PLACE, DOOR_INPUT | 0 | 0 | 0 | 0 | 0 | `server.LiteV1Api` |
| `server.LiteV1Planning$Runner` | PLACE, DOOR_INPUT | 2 | 2 | 1 | 0 | 0 | `server.LiteV1Api` (build 7's (a)) |
| `server.MountProvider` | PLACE, DOOR_INPUT | 3 | 3 | 0 | 0 | 3 | `server.LegendHttpServer` |
| `sql.SqlRewriter` | TO GO | 30 | 0 | 30 | 0 | 0 | build 3 (its edge subclass deleted); its 30 are wrappers' callers |
| `sql.dialect.AnsiSqlRenderer` | LAYER | 6 | 0 | 0 | 6 | 0 | the SQL writer |
| `sql.dialect.DuckDb` | LAYER | 19 | 0 | 0 | 19 | 0 | the SQL writer (`DuckDbHostOperations` holds one; reached by dispatch) |
| `sql.dialect.Postgres` | LAYER | 0 | 0 | 0 | 0 | 0 | the SQL writer |
| `sql.dialect.SqlDialect` | LAYER | 191 | 9 | 0 | 191 | 0 | the SQL writer; at the method level the 9 calls of `raw` |
| `test.Audience` | PLACE, HARNESS | 4 | 4 | 0 | 0 | 4 | `test.PureTestRunner`: the harness's door table |
| `testdatagen.TestDataPlanner$Queries` | LAYER | 2 | 2 | 0 | 2 | 0 | the test-data planner's own reads (the test runner implements them) |
| `testdatagen.TestDataPlanner$Views` | LAYER | 2 | 2 | 0 | 2 | 0 | the same |
| `testexec.EdgeHearing` | PLACE, HARNESS | 7 | 7 | 3 | 0 | 2 | `testexec.BodyRun`: the run's one hearing of the harness (build 7's (b)) |
| `testexec.EdgeRun` | PLACE, HARNESS | 4 | 4 | 0 | 0 | 1 | `testexec.TestRunner`: the harness's run |
| `testexecutionplan.Edge` | PLACE, HARNESS | 14 | 14 | 4 | 0 | 5 | `testexec.TestRunner`: the referee's ledger (build 7's (c), a known remainder) |
| `testexecutionplan.Extension` | OPEN | 0 | 0 | 0 | 0 | 0 | for the user: a place (the codec `TestPlanJson`) or gone with the referee's ledger |
| `testexecutionplan.ExtensionCodec` | OPEN | 14 | 14 | 14 | 0 | 0 | for the user: as `Extension` |
| `testplan.UpstreamPlans` | PLACE, HARNESS | 10 | 10 | 6 | 0 | 2 | `testplan.SeedSqlForms`: legend-engine's setup SQL for a seed |

**The bottom line on the working branch:** raw 639; method level 398; under the proposal 60 counted (31 of them TO GO,
counted until build 3 lands), 533 at a layer, 25 at a place. **On build 3's head:** raw 596; method level 385; under the
proposal 23 counted (`ExtensionCodec` 14, the ledger asked at planning 4, the hearing 3, lite's planning route 2), 533 at
a layer, 24 at a place. The layers are the type-checker (`EditionRows` 147, `CrossTypeRule` 42, the assert walk 4), the
SQL writer (`SqlDialect` 191, `PlanStyle$Writers` 61, `DuckDb` 19, `AnsiSqlRenderer` 6), the result writer 44, an
error's words 15 and the test-data planner's reads 4: each LAYER a label, the user's word.

## A KNOWN REMAINDER for the user: the referee's ledger (build 7's (c); not built, not spiked)

*The orchestrator's ruling, 2026-12-04: written down as a known remainder, no lanes spent on a spike.*

**What it is.** The SQL-text replay referee (compatibility's test harness) checks lite's run against legend-engine's
own SQL text by replaying that text on a reference H2. To replay, it keeps a MIRROR of each test's data on that H2,
written in H2's dialect. The mirror is planned beside the test: at planning, the test door (`testplan.TestDoor#planned`)
asks the harness's hook (`testexecutionplan.Edge`) one question and hands it two things:
- `edge.records()` -- "do you record?" -- a flag: the product's own edge answers no and nothing is planned; the
  harness answers yes;
- `edge.effect(texts, queries)`, for each scripted effect step: the statements' texts, so the harness can file them;
- `edge.seed(steps, content)`, for each seed step: the referee's COPY of the seed, which the test runner writes in
  H2's dialect from the seed's typed steps (`testplan.RefereeCopy.of`: the platform's DDL and the rows' inserts in H2's
  spelling, an author's statement as written);
- what the harness answers is carried in the test plan, per step (`TestPlan.extensionsByStep`), and the run hands it
  back at each step that ran (`testexec.TestRunner`'s `seeded` and `effectRan`, each asking `records()` again).
On a DuckDB corpus run, 88,996 of the 110,191 statements sent are this mirror's seeding.

**Why the run cannot hand it over instead.** The copy is written from the seed's TYPED steps (`CsvSeed.Step`: its
schema, its rows, its clears, an author's SQL), in H2's dialect. A plan carries the seed's load in the TARGET's dialect
and its rows as a content blob; by the time the run executes, the typed steps are gone, and nothing at the run can write
H2's spelling of them. So the harness must be asked while the typed steps exist: at planning.

**Three ways it could change, each with its cost** (none spiked; estimates from reading the code):
1. *Typed seed steps in every test's plan.* The test plan carries the seed's typed steps (not only its load), so the
   harness writes its H2 copy at run from the plan. Deletes the flag, the two planning calls and the per-step map.
   Cost: every test plan grows by its seed's typed form (its rows twice, typed and loaded), for every door, product
   included; the plan codec and its pins change; data in the plan's rule ("a load, and only a load") gets a second
   form of the same rows.
2. *The copy planned as a fact of every seed.* The test planner always plans the H2 copy as part of the seed, for every
   run, and the harness reads it at run. Deletes the flag. Cost: every product run plans (and carries) an H2 copy it
   never sends -- the product doing compatibility's work on every run, against tenet 6 (no modes in the core) only
   by doing it always.
3. *The referee replaying on the run's own database.* No mirror: the referee replays legend-engine's text on the
   database the run used. Deletes the mirror and its 88,996 statements. Cost: the referee no longer checks
   legend-engine's H2 text on H2 -- its point, since legend-engine's corpus is written against H2 -- and the text often
   does not run on another database at all.

Each costs more than the remainder it removes: five planning-time calls (counted by the guard: the four of
`testexecutionplan.Edge` outside its proposed place, and the flag) and one flag beside them. Its effects alone (the
effect texts) are not worth a build. It stays named, counted, and the user's to rule.

## The pins and the bites

Every pin is exact: a number above its pin fails ("refused: a pin moves up only on the user's word"), a number below it
fails too ("pin it down in this change, with a dated note naming the step") -- unless a label decides it (above). The
pins: `LABELS` (54 lines), `HOOK_TYPES` (30), `CALLS` (per hook type, four numbers), the four totals,
`WAYS_INTO_POINTS`, `FLAGS` (24) and `METHOD_FLAGS` (5), `NAMED_OBJECTS` (9), `FUNCTION_DOORS` (17 rows), `FLAG_DOORS`
(64 rows with their kinds) and `FLAG_DOORS_OF_KIND_FLAG` (8), `EDGE_ONLY_CHECKS` (27 rows).

Each path bites on a planted violation, measured over the planted classes alone and asserted exactly:
`testplan.PlantedScoreboardSeam` (a hook and its sub-interface, the product's do-nothing object of it and its
implementation, a static gate reaching the hook through a private helper, a product decorator, an instance holder, a
concrete writer, the place, a function door, flag doors, an edge-only type), `testplan.PlantedScoreboardGate` (a second
forwarder in its own top-level class), `compat.PlantedScoreboardEdge` (the edge's side: it implements the hook,
subclasses the writer overriding one method, fills the function doors, hands the flags and the edition over, makes the
edge-only type), `testexec.PlantedScoreboardOutsider` (the test runner reaching through).

| Bite test | The planted violation, and what the guard reports |
|---|---|
| `m2_bitesEveryWayACallReachesAHook` | raw 14: a direct call, a method reference, the decorator's two calls and the call through the sub-interface that reaches it by dispatch, the static gate's caller (through its private helper), the second forwarder's call and its caller, the instance holder's caller, the place's call and its two callers; under the proposal 11 counted and 1 at the place; against a pin of 0, "UP 0 -> 14" |
| `m2_bitesTheConcreteSuperclassAtTheMethodLevel` | the writer a hook by the concrete path, its hook `raw` alone; raw 2 (`raw`, `render`), method level 1; the writer calling itself counted nowhere |
| `labels_biteAMoveAndADropByALabel` | a label moved: refused both ways; a drop of the proposal's count with no raw drop: refused as a label's; a drop with a raw drop: "pin it down"; a drop while the labels moved: refused |
| `m3_bitesASecondWayIntoAPoint` | two ways into the planted point; against a pin of 1, "UP 1 -> 2" |
| `m4_bitesAWhatAmIMethod` | `Hook#isTheEdges` at both levels, the writer's `quick` at the raw level alone |
| `namedObjects_biteAProductObjectChosenByName` | the seam's `NONE`, read by name once from the outsider |
| `m5_bitesAFunctionTheEdgeFills` | a method's `UnaryOperator`, a field's `Supplier`, a record's `Runnable` |
| `m6_bitesAFlagTheEdgeHandsOverAndEachKindCheck` | three rows; EDGE_ALONE with a product caller, EDITION with a flag beside the edition, EDITION with no edition, and a FLAG row more each refused |
| `m7_bitesAnEdgeOnlyTypeCheckedAndAClassTestedOutsideTheEdge` | an `instanceof`, a switch label and a standalone cast of the edge-only type; a `getClass()` of the hook, an identity compare with the named object, a compared class literal |

## The proposed wording for `AGENTS.md` (the user's to rule; not edited by this build)

In "The one-seam goal", replacing the paragraph "**Proof is a number.** ..." and, in the amendment, the sentence "A report
then leads with ... Until the guard measures that number, a report leads with the two old numbers and says they are the
old measure.":

> - **Proof is a number, read by `OneSeamScoreboardTest`** (compatibility's system guards; the one-edition program's
>   build 5, 2026-12-04, on the user's word). From the compiled classes, never from a list a session keeps, it pins
>   exactly (up only on the user's word; down in the change that shrinks it, with a dated note): the hook types; the
>   calls into each, THREE WAYS -- raw (no places), at the method level (the methods the edge overrides or implements)
>   and under the labels (a place's calls from outside its one class) -- each wrapper's callers counted (to a fixed point
>   within its class, and through every method that hands the hook or its answer on); the ways into each POINT place,
>   target one each; the flags (a hook's "what am I" methods), the edition rows' own the ruled exception; the named
>   objects (the product's own hook implementation chosen by name); the function doors; the flag doors, each row with
>   its kind by the plan's test, the FLAG rows the number, to zero; and the edge-only types checked, and the classes
>   tested, outside the edge, target none. THE LABELS -- each hook type's place (one class) or LAYER, each place's kind,
>   each flag door's kind -- are pinned and move only on the user's word; a drop a label makes is refused. Each measure
>   is bitten by a planted violation.
> - **Every report leads with:** "calls from outside a hook's place: raw N, method level M, under the labels C -> 0;
>   flags F -> 0; hook types K, each listed", then the ways into each point, the named objects, the function doors, the
>   flag doors and the edge-only checks. [Which of the three is THE headline is the user's to rule; the orchestrator
>   recommends the method level.]
> - **What the guard does not see, held by every build's audit (the build plan's hidden-switch checklist):** a
>   value-level flag (a nullable field, a label or a name compared with a literal, an `int` code), a value that changes
>   inside a pinned door, a lambda's later calls, reflection, the PCT and corpus harnesses' own code, and a catch of a
>   narrow type that continues on another path (the broad catches are `ErrorShapeGuardrailTest`'s census).

And, with the user's C5 (the step after inlining deleted by build 3), the table's fifth row leaves and "five places"
reads "four places" in the amendment's point 1 and 2. `OneSeamLedgerTest` is retired on the user's word, in the same
change.

## Guard files touched

- `compatibility/test-runner/src/test/java/com/legend/OneSeamScoreboardTest.java` (new: the guard)
- `compatibility/test-runner/src/test/java/com/legend/TypeCheckSites.java` (new: its bytecode reader)
- `compatibility/test-runner/src/test/java/com/legend/testplan/PlantedScoreboardSeam.java`, `.../testplan/PlantedScoreboardGate.java`,
  `.../compat/PlantedScoreboardEdge.java`, `.../testexec/PlantedScoreboardOutsider.java` (new: the bites' plants)
- `compatibility/test-runner/tests.bzl` (the files listed in `COMPAT_GUARD_SRCS`, so `:guardrails` runs the guard and
  `CompatTestsHaveATargetTest` finds them)

Not touched: `OneSeamLedgerTest` (it stays as it is until the user retires it), `AGENTS.md`, any main code, any other
guard's rows. `ParserBoundaryArchTest.dialectIsConfinedToTheNamedClasses` scans every source for the grammar level's
full name, and four of the pinned rows spell it (two in `FLAG_DOORS`, two in `LABELS`): the guard writes the name in two
parts (`GRAMMAR_LEVEL`), as that guard writes its own patterns.

## What was run

- After the audit's fixes, on `7de9d71`: `bazel test //compatibility/test-runner:guardrails` -- 332 of 333, the one red
  `OneEqualityLedgerTest.theCodeThatComparesOnlyShrinks` (red by design on the working branch since build 1's merge:
  12,112 against its pin 12,070, the user's to rule; not touched). The scoreboard's 20 tests (the report, the finish
  table, the labels, M1 to M7 and the named objects pinned, nine bites) all pass.
- The same guard copied into a scratch worktree at build 3's head `0beacde` (nothing committed there, the worktree and
  its output base deleted after): its report and finish table beside this page.
- Before the audit (history): the guard alone on each commit; the three guard targets on `31274cb` and `9f01f99`; the
  scratch measures of `8e9252d`, `d44b2af`, `d0dd56e`.
- Not run: the corpus lanes, PCT, the database lanes, `//gates:local`. This build changes no main code: no answer can
  move.

## The full listing

`build-5-scoreboard-7de9d71.txt` beside this page: the report the guard writes (the test's undeclared outputs,
`one-seam-scoreboard.txt`): the headline, the table per hook type, the ways into each place, every list in full, every
call into each hook by its class, method and line, marked raw or raw and method level, and the measure written as the
pins are. Beside it: `build-5-finish-table-7de9d71.txt`, build 3's head `build-5-scoreboard-0beacde.txt` and
`build-5-finish-table-0beacde.txt`, and `build-5-flag-doors.tsv` (the 64 rows of M6 with their kinds and reasons, as
pinned). The first reading's listings (`105b8e4`, `8e9252d`, `d44b2af`, `d0dd56e`) stay as history.
