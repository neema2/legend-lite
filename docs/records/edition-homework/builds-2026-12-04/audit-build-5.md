# Audit of build 5 (OneSeamScoreboardTest), independent, 2026-12-04, worktree at 79b53fcc

## Running findings (appended as found)

F1 (H, doc contradiction): class javadoc L76-78 says "a wrapper is followed one level, and a static one only (an
instance method that calls a hook hides its callers)"; throughWrappers (L257-263) and the OUTSIDE pin comment (L841)
say instance wrappers ARE counted. The limits list is stale on the guard's own headline measure.

F2 (H, M2 miss): `sites` (L194) matches only when the call's target OWNER is the hook type. A call through an
implementer's or a subtype's static type (e.g. a ResultSink method called on a `JsonWriter`/`Batcher`-typed receiver,
a dialect method called on `DuckDb`-typed receiver) is not a call "into the hook" here. Not listed as a limit for
M2 (only for wrappers, L263).

F3 (H, scope): "the edge" = inEdge = packages com.legend.edge. and com.legend.compat. (OneSeamLedgerTest L49-53),
used identically by every measure (OK). The IMPORT is legend.product/authored/edge jars = core_jars + test-runner jars
+ core edge_jars + compatibility/test-runner :jars (incl. test-harness main). NOT imported: the PCT harness (pct/,
org.finos.legend.lite.pct.*: ChannelB#referee builds an EdgeRun, PctPlanRoute/RouteAudience choose the door), the
corpus harness (spec/, com.legend.rcorpus: MinimalCorpus$CorpusObserver implements test.TestObserver), the referee
backend test lib. AGENTS.md names "a harness" among who is asking; hooks these harnesses implement or fill (and their
lambdas) are not found; nothing in the javadoc says the harnesses outside compatibility/ are out of scope.

F4 (M, M7 miss, example in the code): TypeCheckSites reads instanceof/checkcast/typeSwitch class labels only (its
bytecode reading checked: constant pool tags, Code/LineNumberTable, BootstrapMethods, opcode lengths incl. wide,
tableswitch/lookupswitch padding -- sound). NOT seen: getClass()==/!=, Class.isInstance/cast, identity compare with a
do-nothing object (`x == NoEdgeRun.NONE`), class-literal ldc compares. Live example: core planner/PlanMaker.java:216
`decided.getClass() != dialect.getClass()` refuses when the dialect is not the product's own class -- the harness's
HarnessText subclasses of DuckDb/Postgres differ by class: a "what am I" by class identity on a hook type, seen by no
measure (M4 needs a no-arg method; M7 needs instanceof/cast).

F5 (H, M3 measures nothing at 2 of 3 POINTs): waysIn (L237-255) scans getMethodCallsFromSelf + method references
only, skipping CONSTRUCTOR calls, and skips every caller inEdge. DOOR_INPUT's hooks are called in
LegendHttpServer#<init> (scoreboard L487-491), so `reaching` holds `LegendHttpServer#<init>` and its ways in are
`new LegendHttpServer(..)` -- at LegendHttpServer.java:691 (same class) and edge/EdgeServer.java:88 (edge): neither can
count. HARNESS: PureTestRunner#run's callers are the harness (compat, excluded) or test code not imported. So the
pins DOOR_INPUT 0 and HARNESS 0 (L884-885) are structural zeros, and the headline prints "0 -> 1" as if a target were
unmet. Only AFTER_INLINING's 5 is a real measure. The javadoc's "a POINT has ONE way in, the target" is not
measured for the door or the harness, and this is not said.

F6 (H, B: lower a number without consolidating -- the place CLASS is not pinned): HOOK_TYPES/M1 (L1235-1257) pins only
each hook's Place NAME (`hookPlaces()` L574-578), never `Placed.placeClass`. Editing PLACES to name, as a hook's place
class, the class where its calls happen to be (e.g. ResultSink -> Output; PlanStyle$Writers given a place at
PlanStyle) moves calls from OUTSIDE to "at place"; M2 then fails only with "DOWN ... (pin it down in this change, with
a dated note naming the step)" (L742-745) -- the guard TELLS the session to re-pin. Only a Place-name change
(UNPLACED->X) trips "a place is the user's to rule", and even that is fixed by editing HOOK_TYPES. Fix: pin
`hook -> place:placeClass` in HOOK_TYPES, and make any DOWN that coincides with a PLACES/Kind/kind edit fail with "the
user's word", or pin PLACES' content hash.

F7 (H, B: Kind is a session's edit): Place.kind (L92-94) is hard-coded; TYPE_CHECKER and PRESENTER are LAYER. The goal's
table gives the presenter ONE call site ("the door, after the run"); making it LAYER un-pins its ways in (24
reported, never pinned, L640-660). Turning AFTER_INLINING into LAYER makes its WAYS_INTO_POINTS row "GONE (take its
row out in this change, with a dated note)" -- no user's word needed. And a call moved INTO a LAYER place's class
(Typer, EditionRules, Batcher, ErrorRecord) leaves M2 and is never counted again: for LAYER places the move-the-call
beat works silently.

F8 (H, M2 miss, trivially exploitable): throughWrappers follows one level AND the second loop skips callers in the
wrapper's own class (L289 `!a.getTargetOwner().getName().equals(c.getName())`). So: class C { static a(){ b(); }
private static b(){ hook.m(); } } -- counted: b's hook call (1) + callers of b from other classes (0). Every caller of
a() is invisible. One private helper hides all callers; no cross-class second wrapper needed. `reaching` (L205-233)
already computes the in-class fixed point for place classes; wrappers do not get it. Not stated as a limit (the
javadoc says only "a wrapper of a wrapper hides its callers").

F9 (M, M2 miss): a lambda or method reference that calls a hook is excluded as a wrapper (L273 `lambda$`); the
function value the product builds over a hook (e.g. `Function f = hook::m`, `x -> hook.m(x)`) is counted once where
written and its every later call is invisible. M5 counts only functions the EDGE fills, so a product-made function
over a hook is no measure's. Not stated.

F10 (M, M2 miss): `sites` matches target owner == hook only; a call through an implementer's or subtype's static type
is not counted (e.g. a ResultSink method invoked on a JsonWriter- or Batcher-typed receiver; a SqlDialect method on a
`DuckDb`-typed receiver counts toward DuckDb only if DuckDb itself is a hook type). Stated only for wrappers (L263).
Also, implementers of a hook (`c.isAssignableTo(owner)`) are exempt outright: a product class that implements the hook
and calls it on ANOTHER instance (a delegating product implementation, `NoEdgeRun`-style, or any ResultSink writer
forwarding to a delegate sink) is never counted.

F11 (M, unseen choice of a do-nothing object): product code choosing the product's own hook implementation by name --
PlanStyle.PRODUCT x13, StepAfterInlining.REFUSING x7, NoEdgeRun.NONE x4, LiteCrossTypeRule.INSTANCE x4,
NoUpstreamPlans.NONE x2, in 12 files of core/test-runner main -- is a field read, seen by no measure (M2 counts
method calls; M6 counts boolean/enum parameters from the edge). AGENTS: "a product 'does nothing' object ... is a hook
implementation"; choosing it is the product door's side of the same switch. Not stated as a limit.

F12 (H, M7 "held by EdgeOnlyDataTest, not counted twice" is "counted by neither"): EdgeOnlyDataTest.OPEN pins that a
VARIANT exists with only an edge maker (L84, L126-132), never where it is CHECKED. So the 8 dialect checks of
SqlDdl$DropSchema and any check of PrintedAnswer$BooleanValue/IntegerValue/Lines/Text are excluded from M7
(`counts`, L629-631) and pinned nowhere: a new `instanceof PrintedAnswer.Lines` in the test runner passes both guards.

F13 (H, C: LAYER claimed for types with no product implementation): testexecutionplan.Extension and ExtensionCodec are
implemented ONLY by compatibility (EffectTexts, SqlTextAtTheDoor, RefereeLoad, PrintedSides; EdgeCodec). The finish
table proposes both LAYER ("a product would have it with no compatibility at all" -- false: no product implementer
exists), which would drop them from the count, while the guard's own M7 comment (L1142) calls the test planner's
instanceof of Extension "blind spot 3 itself". The proposal would mark the named blind spot as a layer.

F14 (H, C: the SQL writer's 141 under LAYER, and M4's dialect flags are noise): the compatibility tie of SqlDialect,
AnsiSqlRenderer, DuckDb, Postgres is ONE overridden method: HarnessText$DuckDb/$Postgres override `raw(String,String)`
only (compat/HarnessText.java:70-104), branching inside on `RawSqlBoundary.ENGINE_TEXT.equals(writtenFor)` (a label
compare carried as connection data). Because the guard is TYPE-granular, M2 counts 119+11+2 product dialect calls that
the harness changes nothing about, and M4 pins 15 dialect capability questions (supportsQualify, keysSnapshot, ...)
as "flags" that no edge class overrides; the LAYER label then hides all of it, including the calls to `raw`, which are
the real who-is-asking point. A method-granular measure (calls to the methods an edge class OVERRIDES or implements)
would show the true number. "A product would have it" is true of SqlDialect; it is not the question -- the question
is the override.

F15 (H, C/B: places multiply to where the calls are): nothing enforces "five places, each named as one class". Placed
is per hook TYPE; the proposal names 5 classes for DOOR_INPUT (OrderedAsserts, TypedJudgedAtEdge, LegendHttpServer,
LiteV1Api, TestDataPlanner), 4 for HARNESS (PureTestRunner, BodyRun, TestRunner, SeedSqlForms), 3 for PRESENTER
(Batcher, ErrorRecord, JudgePlans). TypedPrinted$Print placed at testplan.JudgePlans (a test planner class) as a
PRESENTER (LAYER: ways in unpinned) zeroes its 5 (1 call + 4 wrapper callers) by label alone -- the spike's warning
("a gate class in the middle is not a place because it funnels calls"). UpstreamPlans at SeedSqlForms is the class
holding its calls. Finish table d0dd56e: 193 -> 10 counted, 204 "reported at a LAYER": ~95% of the headline is
removed by labels, not code. The table is honest that it is a proposal; the guard should not let the labels lower
the pinned number without the user's word (see F6/F7).

F16 (H, F: M6's reviewer's test is looser than the plan's definition, and the FLAG count was lowered by re-kinding):
DoorKind.FLAG's test (L954-958): "if the product's own callers pass every value the edge passes, it is the product's
own option (DATA)". The build plan's checklist line 2 (1a): "A value a door, the harness or an edition sets, directly
or as data on a node or a plan record, and that product or test-runner code branches on, is a FLAG, whatever it is
called." These differ: the guard asks whether the value SET is reachable from the product, the plan asks WHO SET it.
Row 10, `ExecutionContext$PostProcessors.<init>(Map, boolean, boolean) <- compat.SqlTextAtTheDoor` (L1038-1039): the
door writes nonExecutable=true on a program's context where the program did not declare it
(SqlTextAtTheDoor.java:822-829, `nonExecutable(base)`), for one legend-engine function, and the planner branches on it
(planner/ProductStatements.java:502,516; BodyPlanner.java:145). By the plan's definition that is a flag carried as
data -- blind spot 2 verbatim. It passes the guard's test only because ContextReading.java:95-100 can also yield true
from a program's declared post-processor. Git history: FLAG 11 (author's kinds, 6646e595) -> 6 (orchestrator's,
a255cf2a) -> 5 (3dd0327e, "row 10 re-kinded DATA") -- the guard's own rule says "a row re-kinded FROM FLAG, only on
the user's word" (L975-976); the pin comment (L1110) cites the orchestrator, not the user. And the check enforcing
it (L1317-1322) reads a FLAG decrease as "pin it down in this change".

F17 (M, F: EDITION's mechanical check is weak): `editionShaped` (L1114-1131) passes a row if ANY parameter is typed
Edition. The FLAG row `compileFailures(String, GrammarLevel, Edition)` would pass the EDITION check if re-kinded: a
flag riding beside an Edition parameter is invisible to it. Kinds are per row, not per parameter; rows with several
flag parameters (ExecutionContext.<init>'s two booleans; AppliedFunction's three) get one kind.

F18 (L, F: self-referential count): FLAG_DOORS_OF_KIND_FLAG (L1317) counts the PINNED map's FLAG values, not the
measured rows; it guards the map against edits but is satisfied by editing both together.

F19 (M, M6 misses, unstated): `flagDoors` passes fields=false (L410): a boolean/enum FIELD the edge sets is not a flag
door (M5 reads fields; M6 does not). Also unseen: a flag as int/String/Optional/List<Enum>/EnumSet, or inside a record
the product builds; a "what am I" with a parameter (`boolean isEngine(Object)`), or returning a String/record --
M4 reads only no-arg boolean/enum methods DECLARED on the hook type (getMethods, not inherited).

F20 (M, M5 misses, unstated): a function the edge passes inside a collection (`List<Function>`, `Map<String,
Supplier>`), a function an edge hook implementation RETURNS to the product, and JDK functional types outside
java.util.function besides Runnable/Callable (stated for Comparator only).

F21 (M, live examples for F10's implementer exemption): ProgramRunner$Through (exec/ProgramRunner.java:180-202, a
ProgramSink, which extends ResultSink) forwards 4 ResultSink calls to a delegate; SideShapes$Cardinality
(testexec/SideShapes.java:118-161) forwards 5. All exempt by `c.isAssignableTo(owner)` (L194); and calls typed through
ProgramSink (a product sub-interface of the hook) have owner ProgramSink, never counted.

F22 (M, E: bites miss the parts that carry the numbers): the M2 bite's outsider `once` is itself a static wrapper with
no caller, so `throughWrappers` returning empty would still pass; no bite plants a static-wrapper caller, an
instance-wrapper caller (17 of the 197 are instance-wrapper rows; PlanStyle$Writers 8 of 9), or a method reference.
No bite for M1's concrete-superclass path (the 4 dialect types), for M7's cast kind, for EDGE_ALONE's productCalls
check, for EDITION's editionShaped check, or for the FLAG-count check. The bites that exist go through the same
`measure` as the real pins (good), assert exact sets (good), and no planted class shows in a real pin (checked:
HOOK_TYPES/FLAGS/doors/checks hold no Planted name).

F23 (L, D: pins): every pin exact; up "refused", down "pin it down ... dated note" -- correct form. But (a) the pins
say 105b8e4 while main code changed after it (compat/SqlTextAtTheDoor +223/-54, planner/LetPlanner) and the record
says green at d5c35e1: the comments name a commit other than the one the pins were last confirmed on; (b)
WAYS_INTO_POINTS pins DOOR_INPUT 0 and HARNESS 0 under a target of 1 (structural zeros, F5): reaching the target reads
"UP 0 -> 1 (refused)"; (c) M4's target "none" counts EditionRows#edition and #impossibleCastIsTheDatabases, flags on
the edition rows, which AGENTS allows ("Flags are allowed nowhere but inside the edition rows' one reader"): the
target is wrong for those two; (d) the place of EditionRows is the CLASS EditionRules while AGENTS names the PACKAGE
`compiler.spec.edition` as the reader -- OfTheDatabase's 1 call and 2 casts count against the goal for that reason.

F24 (M, scope): the old guard OneSeamLedgerTest still runs with its own pins (297-era numbers) beside this one; the
build plan's Build 5 says "the old count retired". Two pinned numbers for one goal; AGENTS still names
OneSeamLedgerTest as the proof. Retiring it is an AGENTS edit (user's word); not done or stated.

F25 (M, H): checklist line 6 (a NAME compared to select behaviour: a function's, a test's, a dialect's, a label's) and
value-level changes in a pinned door (a DATA row whose edge call starts passing a constant only it uses) are unseen;
rows are signatures, not values. Only "a label compared with a literal" is stated.

## Verdict
Not fit to be the goal's proof as it stands; fit as a shrink-only ratchet with the fixes below. The bytecode reader
is sound and the measures go through one code path, but the headline can be lowered by label edits the guard itself
asks a session to re-pin (F6, F7, F16), by a private helper or a product decorator (F8, F10, F21), and M3 reads
structural zeros at the door and the harness (F5).
