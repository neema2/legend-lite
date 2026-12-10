# Piece 2: a test body planned as a product program (the design, 2026-12-04)

*The orchestrator's design, written from two read-only maps of the code (`research-A-sides.md`, `research-B-frames-lets.md`,
both with file:line and checked at their central claims) and from 2A's four rounds and four audits
(`builds-2026-12-04/audit-build-2a-round*.md`, `build-2a-round4.md` on `claude/build-2a-road-f4703r`). The user's words:
"we MUST converge the product and test" and "that does not mean you have to pick the current product behavior if the test
behavior (or something else) is BETTER/MORE CORRECT", and of the program as a whole, "consolidate and delete". NOT RULED:
it is put to the user with the spike's numbers.*

## Why 2A failed four times

2A tried to make one "getting ready" step while the test planner kept planning an assert's sides OUTSIDE the product
planner: a second walk of the body (`HostAsserts.plan`, `DatabaseAsserts.plan`) with its own let loop and its own shared
environment (`BodyDriver.ExecEnv`), whose results are pushed into the product planner through a callback
(`ProgramKinds`: `plan`, `targetOf`, `plannedAhead`, `ownsItsTarget`, `answersAsATest`, `catalogPreloaded`). The map
counts 24 points where the same expression is handled differently as a product statement and as an assert's side. Every
round moved a difference rather than deleting it, because the second walk stayed. The second walk is history, not a rule:
it is the deleted walk's code, moved whole (the map's section 3). Its real constraints are four, and none needs it:
the host judge needs a side's rows back in Java (a step kind); judge-only code stays out of the shipped planner (a library
wall); a run plans nothing; one target per step.

## The design in one sentence

**The test planner WRITES a program and the product planner PLANS it, as it plans any program, asking nothing; the test
planner then READS the planned statements' rows into its verdicts.** No callback, no second walk, no shared environment.

## 1. What the test planner writes (program to program, before planning)

- **An assert's sides, host judge:** each side becomes a statement of the program whose rows are READ (exec already
  hands a read step's rows to a sink: `ProgramRunner.OpenProgram.read`). The verdict is the test planner's step after
  them, naming the statements it reads. The host judge stays the one Java comparison (tenet 5 of the six).
- **The asserts, database judge:** the asserts of a segment become ONE statement (each assert's Pure condition,
  `AssertConditions`, one row each), planned by the product as any statement. Today's fusion (`VerdictSql.batch`) is a
  speed measure (892 round trips against 2,275, `HostSideBatching`); written as one statement, the product's own frame
  rule then holds inside it.
- **What the product does not have** (an effect, `executeInDb`'s raw SQL, register S307; a seed; a test-data generator):
  stays a step of the TEST plan, at its position. The product planner plans the product statements between those steps
  as one program; the test planner composes the two lists by position. Nothing is asked of the planner per statement.

## 2. One rule each, on every program (the product planner's, measured where it moves)

- **Getting ready:** 2A's one preparation (one inliner set-up, one refusal check, flags settled alike, activities and
  lineage through it). A statement and a side are both statements now, so there is no side road left to differ.
- **Lets:** each statement gets its own environment holding exactly the lets it READS, one definition of "read" (a JSON
  URL's `${name}` counts: the URL rule, the user's to rule). Pure evaluates every let once at the let and an unread let can
  raise (legend-pure's interpreter, `research-B` section 3): lite already plans an unread let as its own statement
  (`LetPlanner.unreadAsStatements`), on every program now, not the test door alone.
- **A value read by several statements:** Pure binds it once. The product splices a let into each reader and holds a
  raw grid read after an effect in a table at its turn (`STAGED_GRID`, decision D75). One rule generalises that: **a let
  read after a later effect is held at its turn; otherwise it is spliced, and a frame pasted more than once into ONE
  statement is read by reference** (the product's `Recorder.again`). Counted over the statement the database runs, so the
  database judge's one statement evaluates a frame once, as today, and nothing is computed twice.
- **The last statement:** today a test body answers differently in four cases (`answersAsATest`: a written value with no
  value, a handle, an `execute(...)` answer, an effect no kind plans). Each gets ONE rule; where it changes what a product
  query answers, the user rules it.
- **The target:** a test body's database is "its own" (no declared setup, a repeatable session, any statement may read
  the catalog; `ownsItsTarget`). One rule: the runtime's database with its declared setup, a test body's seeds after it.
  Measured; any answer that moves goes to the user.
- **The corpus's preload:** unchanged (the user, 2026-12-04). `catalogPreloaded` becomes a product planning option about
  the model's catalog with a product caller (a server holding a model), set by whoever preloaded, never by who asks.

## 3. Open forks (the spike decides or measures each)

- **F1 `let r = execute(...)`, a "frame".** The product query door refuses a let-bound `execute` (`PlanMaker.planLet`'s
  FRAME arm); only the test door plans one. Either (a) the product admits it as a let of a query (a product feature), or
  (b) the door's rewrite writes it as the query it runs (`execute(|q, m, rt)` is `q` from `m` on `rt`). (b) keeps the
  product smaller; the spike tries (b) first.
- **F2 a side whose planning fails.** Today it becomes a raise planned at its assert's turn (`Failures.atItsTurn`); the
  product refuses at planning. For `assertError` the raise is the subject; elsewhere the spike measures whether any verdict
  depends on it.
- **F3 the result shape a side reads** (a graph fetch as one JSON cell today; the product streams objects): the host
  judge reads what the product answers; the spike measures what moves.

## 4. What is deleted when it lands (expected; the spike measures it)

`ProgramKinds` and every `kinds.*` question in `PlanMaker` (13 reads); `TestKinds`' per-statement planning; the
judges' let loops and `BodyDriver.ExecEnv` side road (about 260 lines); `JudgePlans`' side planning (about 300);
`BodyPlanner.side`/`inlinedSide`/`stagedSide`; the judges' second frame planning (`ExecFrame`, `spliceHook`). Kept:
the body's class (`BodyClass`), the database judge's one-statement rewrite, the verdict steps, the run.
**Done when:** the planner asks nothing about whether it plans a test (a guard); the measured hooks, flags and main code
go down; no verdict moves that the user has not ruled; the corpus inside its time bounds; an independent audit says so.

## 5. The spike (proves the hard part before anything is built)

A real slice, on a scratch branch from the working branch, measured by the real suites:
1. HOST JUDGE, DuckDB first: a body's asserts written as read statements of ONE program planned by `PlanMaker.program`
   with no `ProgramKinds` question for them; the verdict reading those rows. Then H2.
2. The let and frame rules above, on that program.
3. F1 (b) for `let r = execute(...)`.
4. DATABASE JUDGE: a segment's asserts as one statement.
Measured each step: every corpus, PCT (channels A and B) and core verdict that moves, with its cause; the corpus's
timings (DuckDB under 100 s, H2 50 to 60); the lines and the `ProgramKinds` reads deleted. A step that cannot be made is
a result: what broke and what it would take.
