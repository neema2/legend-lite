# The one-seam goal: the finish line, and the one meaning of "consolidated"

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 201-280 at `ca100650`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

**The one-seam goal: the finish line, and the one meaning of "consolidated"** (the user, 2026-12-03: "shouldnt we
only have exactly one hook per blessed seam and that hook should only be used exactly once at that seam? each hook is
just a glorified if statement is it not?"; then "we need to write this down somewhere and make it the actual goal ...
so that is cannot be misunderstood", and "yes lets do it" to the wording below) `[CONVENTION until its guard,
OneSeamLedgerTest]`. Written because "are we consolidating the calls into one place?" was answered "yes" more than
once when the honest answer was "sometimes, but really no": the core's decision points went from 94 to 17, but the
test runner's stayed near 99, and the differences moved behind interfaces called from about 50 places (two
independent audits, `docs/records/edition-homework/handoff-2026-12-03/`).
Behaviour may differ by who is asking (lite, legend-pure or legend-engine; a door; a harness) only at these seams,
each with ONE hook, each hook called from ONE place:

| Seam | Its one hook | Its one call site |
|---|---|---|
| The edition | the edition rows | the type-checker's reader (`compiler.spec.edition`) |
| The door's input | admit: program -> program, or a refusal | the door, before the planner |
| The door's presenter | present: typed answer -> text | the door, after the run |
| The harness | the harness's door table | the harness's run entry, once |

(A fifth row, the planner's step after inlining (`planner.AfterInlining`, called at `planner.StepAfterInlining`), was
added on 2026-12-03 and DELETED by build 3 of the one-edition program, its commit Z (2026-12-04): its last use, a
table's DDL text for three tests, is written at the compatibility door's input since, and nothing after the door calls
out. The table is back to four places: the user, 2026-12-04, "Okay", to piece 1's batch 3, row 5, and to C5 of
`docs/records/edition-homework/builds-2026-12-04/FOR-THE-USER.md`. `planner.StepAfterInlining` keeps its name as the
planner's refusal of a function whose value the core does not compute, no seam.)

Connection data (which database, its settings) is data the dialect reads, not a hook. A seam is added only on the
user's word, as a row of this table.
- **A hook** is any interface, abstract class, function-typed field or parameter, or enum constant with behaviour,
  whose implementation differs by who is asking. A product "does nothing" object (`NoEdgeRun.NONE`,
  `NoUpstreamPlans.NONE`; `StepAfterInlining.REFUSING` until build 3's commit Z deleted it, 2026-12-04) is a hook
  implementation, not an absence of one.
- **A flag** is a boolean or enum value that code branches on (a field, a parameter, a method answering "what am I",
  a comparison with a named door, style or product object). Flags are allowed nowhere but inside the edition rows'
  one reader.
- **A call site** is each place in main code that calls a hook, directly or through a wrapper.
- **"Consolidated" means the measured hooks and call sites equal the table above, and nothing else.** Fewer ifs is
  not consolidated; an if moved behind an interface is not consolidated; a do-nothing object in place of a null is
  not consolidated; a hook "in one class" called from many places is not consolidated.
- **Proof is a number.** `OneSeamLedgerTest` (compatibility's system guards) finds the hooks from the compiled
  classes itself (every type the edge, compatibility or the harness implements, and every type a door installs) --
  never from a list a session keeps -- counts their call sites, and pins both: shrink-only, a new hook or call site
  fails the build, a pin moves up only on the user's word. A planted second call site and a planted "what am I"
  method each fail it (its bite tests).
- **Every report leads with the numbers** ("hooks N -> target 4; call sites M -> target 4"). "Are we consolidating?"
  is answered by those two numbers, never by a description. Every step that claims to lower them gets an independent
  audit given this definition and the diff, never the author's conclusion.

**Amended the same day, once the goal was measured against the code** (the user, 2026-12-03: "is the goal even
correct? if no, what should it be?", then "yes to both", to the two asks put to them: "the corrected finish line: five
places, and zero calls from outside a hook's place", and "adding the after-inlining row to the goal's table")
`[CONVENTION until the guard measures it: the one-seam program's first spike, the scoreboard]`.
1. **The fifth place is the planner's one step after inlining**, the table's last row. Ruled for legend-engine's
   plan texts the same day (the plan of record's item 35, "one neutral core step") and proven needed: the spike that
   answered them before inlining broke three ways, and its audit found a wrong default it hid
   (`docs/records/edition-homework/one-edition-MAP-2026-12-03.md`, section 5). It was missing from the table.
   SUPERSEDED (2026-12-04): build 3 of the one-edition program deleted the step (commit Z, the orchestrator's ruling on
   the user's "Okay we can delete the second PlanGen"), and the table is back to four places (the user, 2026-12-04,
   "Okay", piece 1's batch 3, row 5).
2. **The finish line is ZERO CALLS FROM OUTSIDE A HOOK'S PLACE, not "4 and 4".** The rule stands as written: a
   difference by who is asking lives only at a named place, and nothing in between calls out. What changes is the
   number that proves it. One hook called once cannot be reached by the design the spikes proved, and the guard's own
   list of call sites shows why: the result writer (`result.ResultSink`) is the product's own streaming protocol (its
   columns, its batches, its end), which the JSON, CSV and Arrow writers implement too, so one call would hold every
   answer whole; and the type-checker asks the edition rows ten different questions, every one of them inside the
   type-checker. Chasing "4 and 4" is how a step came to move a decision and call it progress (batch A: hooks 31 to
   33, the plan-text decision 15 calls to 14, measured by the guard on both commits). So:
   - every hook type belongs to exactly ONE of the places (five as ruled that day; four since build 3's commit Z,
     2026-12-04), named as one class;
   - the number that must reach zero is the calls into a hook from outside its place, and the flags with them;
   - the hook types of each place are listed, and the list grows only on the user's word.

   A report then leads with "calls from outside a hook's place N -> 0; flags M -> 0; hook types K, each listed".
   Until the guard measures that number, a report leads with the two old numbers and says they are the old measure.
3. **Unchanged:** what a hook and a flag are; what is NOT consolidation (fewer ifs, an if moved behind an interface, a
   do-nothing object in place of a null); proof by a guard that reads the compiled classes, never a list a session
   keeps; an independent audit of every step. And how the work is done (the user, the same day): "the thing that has
   been working is real spikes for each thing we are unsure about instead of trying to guess and then doing the work
   expertly after spike proves" -- each uncertain piece gets a spike with a pass or fail measured by the real suites,
   and only what passed is built and landed.

## Amended (2026-12-12): the door's named entries

**Signed off:** the user, 2026-12-12: "1 - option a", their answer to the first of four decisions put to them that
day on the serving path's steps 0 to 2 (`docs/records/serving-path-2026-12-11/PLAN.md`, section 3, has the options
in both wordings and the answer). The option as last put to them before they answered: "(a) Name the two calls as
the server's front door and exempt them (my pick). The count stays at 164. Downside: this is the first exception in
a guard built to have none, and exceptions are how such guards erode. The list would be fixed at exactly two
entries, so a third fails the build. It needs a small change to the guard."

What it rules. Since the serving path's step 2 the server's transport is a module of its own (Jetty's core; the core
names no transport), so two calls that the JDK made until then, out of the scoreboard's sight, are made by code of
the product: the transport handing the server's routes each request (`Transport.Handler.handle`, entering
`LegendHttpServer$Entry#handle`), and the transport module's `main` starting the server (`LegendHttpServer.launch`).
Each reaches hook types of the door's input (the routes and the mount the edge implements) from outside their place,
and neither decides anything by who is asking: they are how a request, and the process, come to the door.

- **The two calls are the door's entries, named, and in none of the counts.**
  `OneSeamScoreboardTest.DOOR_ENTRIES` lists them exactly: a row names the hook type reached, the calling class and
  method, the method called, and the method of the door's place it enters (so the module's `main`, which reaches
  three hook types, is three rows). A call on a row is not counted as a call into a hook from outside its place,
  ends no chain and is no counted way into the place; the scoreboard reports the entries under their own heading,
  never among the calls. With step 2 the ways into the door's input fall from 5 to 4, pinned with the same words:
  the edge's own `main` is deleted, and what starts a server is a named entry.
- **Every other call is counted as before.** A call on no row counts and fails its pin, a second call by the same
  caller and another caller of the same method among them. A row no call matches, a row whose hook is not at the
  door's input or whose entered class is not at the door's place, and a row written in the edge each fail the build
  (the guard's bite tests).
- **The list is these two calls, and grows only on the user's own word**, as the two ledgers' pins and the places'
  lists of hook types do: a third entry is a question for them, never a dated note.
- **The finish line is unchanged:** zero calls into a hook from outside its place, and zero flags. The entries are
  no progress toward it and are never reported as such; they are the two calls that number could not reach while
  the server's transport is a module of its own.
