# The clean sheet: what the one-edition program is for, how the whole thing should look, and the referee's plan (2026-12-04)

*Written down at the user's request (2026-12-04: "Have we written down your whole clean sheet vision and explain so
compaction does not lose it? It was really well articulated and clearly laid out"). It records an answer the working
session gave in conversation on 2026-12-04, the explanation of the referee that followed, what has been measured and
ruled since, and the plan. Sections 2 and 3 are the answers AS GIVEN, word for word, so nothing is re-derived; where a
later measurement corrected a sentence, the correction is marked beside it.*

**The plan that is being executed is `one-edition-BUILD-PLAN-2026-12-04.md`** (the design on one screen, six builds in order, the one decision it forks on). This page is the direction and its reasons.

## 0. What this page is, and what it is not

- **It is the direction of the program**, as the user heard it and liked it: "I like everything you explained here - I
  very much like the vision and the program/test view" (the user, 2026-12-04).
- **It is not a set of rulings.** `AGENTS.md` holds the rules; its one-seam goal (five places, zero calls from outside
  a hook's place) stands as ruled. Where this page and a rule disagree, the rule stands until the user rules. The
  rulings that HAVE been given since are in section 5, each in the user's own words.
- **It says which parts are proven and which are opinion** (section 6). The method does not change (the user,
  2026-12-03): "the thing that has been working is real spikes for each thing we are unsure about instead of trying to
  guess and then doing the work expertly after spike proves".

## 1. The question that was asked

The user, 2026-12-04, after the spikes' first results:

> Can we take a giant step back - and first talk about the spirit of the thing we are trying to accomplish here -
> forget about all the measurements and rules and ruling
>
> First do we agree it's a worthwhile goal in general? We want to be able to switch between 3 "editions" - pure and
> engine that are as compatible as makes sense with their upstream projects, and third which is lite that tries to
> stay as close to pure as makes sense but also improves and extends
>
> In that context, we want to set the project up to separate concerns as much as possible and keep the core product as
> lean as possible - especially to not have logic spread all over the place that changes the core product all over so
> impossible to reason about
>
> Clean sheet how would you design the whole thing - if you had no rulings and no constraints except that we need to be
> as faithful as possible to upstream in compatibility mode
>
> What would you suggest Knowing everything we know now

## 2. The answer, as given

Yes, I think it is a worthwhile goal, and I think the instinct behind it is right. I'd sharpen it in one way, though,
and that changes what I would build.

### Two goals are hiding inside "compatibility"

- **Running upstream's programs.** Someone brings a legend-engine project and it means what it meant there. That is a
  product promise.
- **Running upstream's test suites as our own QA.** PCT and the relational corpus assert on generated SQL text, plan
  text, printed strings, error wording, H2-specific setup. That is not a product promise; it is how we measure
  fidelity.

Most of the mess that is left is the second one. Treating it like the first is what let it leak into the middle of the
test planner and runner.

### The spirit, as one test

You should be able to read and reason about the core without knowing compatibility exists. Delete the compatibility
folders and the core still compiles and behaves the same. Nothing after the front end can tell which edition or door a
program came from.

### Clean sheet, I would build five things

1. **One core language.** Strict, with primitives named by what they do. One compiler, planner and exec. It returns
   typed values and typed errors, and knows nothing about upstream.
2. **An edition is a library.** For each upstream function or operator whose meaning differs, the library says which
   core primitive it becomes. It is chosen per project and resolved by the front end, so afterwards it is just ordinary
   calls. Ideally it is written in Pure itself, so every difference is readable in one place and testable like any
   code.
3. **Two facts the planner already knows, exposed honestly.** Where code runs (inside a store query or outside) and
   which database. legend-engine's meaning genuinely depends on both, so the edition library needs to be able to say
   "inside a store, this; outside, that".
4. **A door is an adapter.** Request in, program out; typed answer in, upstream's format out. Connection differences
   (H2's settings, "this text was written for H2") are data.
5. **The test runner has one extension: host functions applied to a typed result at the end of an assert's side.**
   Think custom matchers and printers, which users' own tests would want anyway. Upstream's test suites then become
   three things:
   - a translator that rewrites their idioms into ordinary lite tests up front;
   - a small library of those functions (upstream's printers, its error wording, the SQL referee);
   - the reference H2 as just a second connection.

### The rule of thumb I'd replace the counting with

An extension point is fine if a product would have it anyway: a database dialect, a result writer, an API adapter, an
edition library, a test matcher. It is a smell if it exists only so compatibility can reach in. That is a judgement,
not a number, but it is closer to what you actually care about.

### How today's code compares

| Area | Today | Against the clean sheet |
|---|---|---|
| Meaning | edition rows the type-checker turns into plain calls; the planner settles placement and database | essentially right, and proven. The rows are Java tables, not Pure; I would not rewrite that now |
| Format | presenters at the doors | right |
| Connection | data | right |
| `PlanStyle` | a door object the planner asks questions | wrong shape; delete it, nearly there |
| Plan texts | a hook after inlining, used only by tests | exists only for compatibility. Clean sheet: "explain" is a product feature (a query's plan as data), and the harness prints that in upstream's layout |
| H2 setup SQL | the harness contributes a DuckDB dialect that translates H2 text | I now think this is the right shape already: a dialect chosen by connection data. It only looked bad because of how we counted |
| Test run | the harness intercepts inside planning and running | the real problem. Spikes C and D are steps toward "host functions at the verdict" |

### What that would change in what we are doing

- **Stop the H2 setup SQL work as spiked.** It builds new machinery to remove something benign.
- **Reframe the test-run work** around that one extension and a translator, not around collapsing hooks one by one.
- **Treat the step after inlining as temporary,** to be replaced by a product "explain", rather than polishing it into
  a permanent seam.

None of these three is spiked; they are design opinions from what I have read today. The builds for B and C and spike
D's next step are useful either way, so I have left them running.

*(The answer ended with a question: does the split between "programs" and "tests" match how you think about it? The
user's reply is section 0's quote.)*

## 3. The referee, explained (as given to the user, 2026-12-04, to "can you teach me / explain clearly in plain English how the referee stuff will happen? Is the design right? Do you like it?")

### What the referee is for

About 1,500 of the 2,613 corpus tests say, in effect, "the SQL you generate for this query must be exactly this text."
Lite never writes legend-engine's SQL text, by design, so read literally all of them fail.

The referee reads such a test as what it really means: the query must mean what that SQL means. So it:

1. runs **our query** on our database and gets our rows;
2. runs **their SQL text** (the "golden") on a **reference database**, which is legend-engine's own H2 version loaded
   with the same test data;
3. compares the rows.

There are four possible outcomes (the DuckDB lane on the working base):

| Outcome | Meaning | Count |
|---|---|---|
| Match | same rows, test passes | 1,598 |
| Diverged | different rows, a real failure | 13 |
| Declined | the reference could not run the golden (a schema it does not have, for example), so the test falls back to the text and fails | 28 |
| Fault | the referee itself broke, test fails | 0 |

### The three moving parts

- **Our rows.** *As given:* "The test usually only asked for the SQL text and never ran the query. So the plan for
  that assert carries one extra statement: the query itself, executed." **CORRECTED the same day by spike E's census:**
  wrong for about nine asserts in ten. Of 1,694 SQL-text asserts on the DuckDB lane about 1,555 compare the SQL of a
  result the test EXECUTED (`sqlRemoveFormatting($result)`, `assertSameSQL(golden, $result)`,
  `assertEqualsH2Compatible`); only 63 are a `toSQLString` whose query the test never runs, and 76 compare a plan
  text. So for most asserts "our rows" are the rows the test fetched already.
- **The reference database.** A second H2 kept beside the run, which the product never sees. Every setup statement a
  test runs is noted as the test wrote it and replayed there, so it holds the same tables and rows. That replay is
  88,996 of the 110,191 statements a corpus run sends.
- **The comparison.** It has its own rules: order counts only if the query ends in a sort, a paged query is compared
  by membership, and enum codes are decoded.

### How it happens today, and how it will

**Today:** the run reaches the assert and the texts differ; the harness says "hold that" and the test carries on;
after the whole body has finished, the harness goes back, plans and runs its own queries for our rows, asks the
referee, and rewrites the reports it had kept back. That detour is why the test run calls out to the harness from so
many places.

**In the design:** everything happens at the assert, in order. The plan already holds, as data, the golden, our text,
the statement for our rows and the comparison's facts. The run reaches the assert and makes ONE call to the harness
with typed values. The harness runs the golden on the reference, compares, and answers pass or fail with a sentence.
Nothing is held and nothing runs afterwards.

### Is it right, and do I like it

**The idea: yes, a lot.** A text match would only prove we wrote the same words. This proves we get the same answer
as legend-engine's SQL on legend-engine's database. It is also what frees the product from imitating upstream's SQL.
And it sits entirely on the "tests" side of the split: the product contributes two ordinary things, running a query
and returning typed rows.

**The run half: yes.** One call, at the assert, typed values in, a verdict out.

**Three things not right yet** (as given; what has happened to each since is in section 4):

1. The planning half is still tangled: recognising "this is an SQL-text assert" happens inside the test planner, which
   asks the harness five different questions from fifteen places, backed by about 1,600 lines. It should be one
   rewrite at the door before planning, the way printing was done.
2. We did not know how strong a match is (both sides empty proves nothing).
3. The referee has its own row-comparison code, a third one beside the product's and the host judge's.

**Two limits that stay.** The reference is H2 only, so a golden written for another database's SQL cannot be replayed.
And a declined test is not checked at all.

## 4. What has been measured since (2026-12-04; every number is filed in `spikes-2026-12-03/RESULTS.md`)

- **How strong a match is.** Of 1,598 matches on DuckDB: 120 compare nothing with nothing, 335 exactly one row, 777 two
  to five, 366 more than five (H2: 120 / 335 / 746 / 359). 110 tests, the same on both lanes, hold ONLY empty matches;
  up to 68 of them have no other assert and plausibly pass on no evidence (a count match, not a proof).
- **How often our text equals the golden.** Once in 1,660 judged asserts.
- **The shapes** (spike E's census, DuckDB / H2): over an executed result's SQL 746 / 740 (and 44 / 44),
  `assertSameSQL` 425 / 416 (and 22 / 21), `assertEqualsH2Compatible` 305 / 303, a `toSQLString` producer 63, a plan
  text 76. The golden is a constant of the plan in every one.
- **Judged at the assert works** (spike D5): every shape, the hold and the decision after the run deleted, both corpus
  lanes identical to the baseline, every replay keeping its outcome. Its audit: the approach stands with conditions.
- **Printing through one typed call works** (build C): built, audited, fixed, merged onto the working branch.
- **The step after inlining as one call works** (build B): built and audited (ready with fixes); three ways in, all
  the planner's, where there were five.

## 5. What the user has ruled since, in their words (2026-12-04)

| Ruling | The user's words |
|---|---|
| The direction | "I like everything you explained here - I very much like the vision and the program/test view" |
| The rows always decide an SQL-text assert, equal texts or not | "Even if the texts are equal, I don't mind always running the sql for row match no matter if equal or not" |
| Build C's six guard rows (one print member answering a closed typed answer; the cost named to them: the compiler's guarantee of each answer's type becomes a check at the run) | "Okay I'm good with C" |
| The size pin for C10's list print, and the same test's plan-JSON pin | "Size pin is fine"; "Yes to 7" |
| The second, test-only plan generator is deleted (legend-engine's plan and SQL texts are not written for tests; the product's `generatePlan` route stays); price: four passing tests | "Okay we can delete the second PlanGen" |
| Every remaining SQL-text assert shape is spiked before build 1 starts | "We can start build 1 but if we get to the other asserts and can't do them I'm going to be pissed - are we sure we don't want to test/spike those first" |

Earlier, 2026-12-03: "yes to both" (five places with zero calls from outside a hook's place; the after-inlining row in
the goal's table), recorded in `AGENTS.md`.

## 6. The plan

### 6.0 The whole plan, end to end, in plain English (as told to the user, 2026-12-04, to "what is the end to end proposed plan as of now for everything in plain English")

**Where it ends.** The core (compiler, planner, exec) can be read without knowing compatibility exists. Three things
sit around it and nothing else: the type-checker turns each edition's meaning into ordinary calls; a door adapts a
request on the way in and a typed answer on the way out; the test runner can ask the harness one kind of question,
at an assert, with typed values. A guard that reads the compiled code proves it and keeps it so.

**1. The test run talks to the harness only at an assert.** The biggest block of what is left.
- Printing through one typed call: DONE (build C, merged on the working branch).
- An error's wording asked in one place: DONE (with build C).
- An SQL-text assert judged at the assert, the rows always deciding: proven as a spike; to BUILD.
- SQL-text asserts recognised once at the door before planning, so the test planner stops asking the harness about
  them: BEING SPIKED. The two are built together, once, when the spike has reported and been audited.
- The reference database filled from the test plan's own setup steps: works today in a heavier form; lean form
  designed; built last.
- "Matched on nothing" reported as its own outcome: small; with the build.
After this the test run asks the harness three things, all at an assert: print this side, word this error, judge
these sides. Whether those three become literally one kind of call is a design step after them, not yet looked at.

**2. The planner calls out at one point.**
- The step after inlining as one call: BUILT (build B), its audit's fixes in progress. Three roads lead to it.
- The planner's two inlining passes merged, so one road leads to it: NOT STARTED; a spike first, its size unknown.
- The door object the planner asks questions (`PlanStyle`) deleted; what is left of it is connection data: spiked,
  stands with conditions; built after the merge above.
- Later, with data: whether the step is needed at all. It exists to produce legend-engine's SQL and plan texts for
  tests. If the tests no longer need our text for a verdict (being counted), the step can go, or become a product
  feature that shows a query's plan. Decided when the count is in; nothing is built for it now.

**3. What is left alone, because it is already the right shape.**
- The H2 setup SQL translation stays a SQL dialect the harness supplies, chosen by the connection's data. No work.
- One old gap beside it is closed whatever else happens: setup SQL on a runtime handed to `execute(...)` is silently
  dropped today; it should be refused by name (the user's decision).

**4. The measure and the guard.**
- The user rules what is counted: a POINT (the door, the step after inlining, the harness's entry) has one way in; a
  LAYER the product would have anyway (a SQL dialect, a result writer, error wording) is reported, not driven to zero;
  what must reach zero is calls from the middle of the planner and the test runner into things that exist only for
  compatibility.
- The scoreboard spike becomes the guard: it reads the compiled classes, is pinned shrink-only, has tests that it
  bites, and the old count is retired. A dozen small unclassified calls are placed then.

**5. Landing.**
- Each piece goes onto the step branch only in final form: proven, measured on both corpus lanes, independently
  audited.
- The corpus rosters are regenerated once; every answer that moved is put to the user in one list before it lands.
- The outside checks run once, on the final commit: CI on the pull request, the database lanes, the heavy tests.
- The pull request's branch and `main` only on the user's word.

**Not planned:** rewriting the edition rows as a Pure library (today's shape is right); folding the referee's own row
comparison into the host judge (wanted, not known to be reachable; last, if at all).

**What the user is asked along the way,** in the order it comes up: build B's one moved product answer and four guard
rows; the reworded line of the goals of record and one failure wording, when the SQL-text assert is built; the
refusal for the dropped setup SQL; the measure's definition and the goal's table to match; whether the step after
inlining stays, once the count is in; the list of moved answers at the landing.

### 6.1 The referee, in four parts

| Part | End state | Where it stands |
|---|---|---|
| **A. The run.** | At the assert the run makes ONE call to the harness with typed values and takes a verdict back; the rows always decide. The rows are CARRIED by the assert's node (not walked as its children in the typed tree) and planned and read ALWAYS, as the assert's sides; rows that cannot be PLANNED are handed over as a value; a read that fails at RUN raises like any side's read (spike E's "E2", measured: no verdict moves; 30 failure messages a lane move, all in tests that already fail). No hold, no decision after the run, no reader handed to the harness. (CORRECTED 2026-12-04 by spike E's stage 5: "our rows as an ordinary side", this page's first wording, moved five verdicts and 31 messages a lane and is wrong; the ruling itself moves none.) | Proven at the verdict by spike D5, with the read on demand. To BUILD in the simpler form the ruling allows: ordinary sides, always read. Its audit's conditions carry over: no swallowed refusal, the body's shape measured (which session is its home, the snapshot), the caller's-message wording moved out of the host judge, PCT, the service tests and Postgres run. |
| **B. The planning.** | The door rewrites the typed body ONCE before planning (where `UpstreamPrints.marked` already stands) and leaves one marked node: ordinary sides and a typed record for the harness. The test planner plans it generically and knows nothing of SQL text: `EngineTestText` (5 members, 15 calls), `TextCollector` (10) and the gates go. | Spike E, running. Its census is in: recognition, routing and the declines can be done at the door; the rest is ordinary planner facts; FOUR things may not fit (the enumerations the referee decodes; 10 asserts inside an unrolled list; 5 on a second runtime; 83 goldens that are joins of literals). Its first shape (44% of the asserts) is being built end to end. |
| **C. The reference's data.** | The reference H2 is filled from the test plan's own setup steps, as data: the harness applies each step as the run reports it. No recorder reached into from the run. | Works today through the harness's `Edge` (four calls at planning and at the run). The lean form is designed (spike D2: the two step events the run already reports), not built. Last of the four. |
| **D. Honest reporting.** | A match of nothing against nothing is its own outcome in the report, and the tests that pass only on such matches are listed. | Measured; not built. Small. |

**Open questions on the referee, in order of weight:**
1. **Does an SQL-text assert need OUR text at all**, once the rows always decide? It seems to be needed only for a
   failure's sentence and for the answer where the reference declines. Producing it is the reason the planner's step
   after inlining exists. Spike E's census is counting how many asserts need our text for a VERDICT. If the answer is
   near none, the fifth place may be removable. Not established.
   **Counted since (2026-12-04, `spikes-2026-12-03/RESULTS.md`, "What the step after inlining is needed for"):** the
   step answers 500 calls in 281 corpus tests and none in PCT. Where the text alone would decide (147 tests), 0 pass.
   20 passing tests depend on the text's content (five firm); 31 need the step to RUN something (28 execute a plan
   handle). The code that writes the texts is about 3,700 lines of the edge in `core/`, used by no product route. So
   the step cannot simply go, but dropping the TEXTS is being spiked (E3), to put the list of tests that would flip
   before the user.
2. **The referee's own comparison code** (a third comparison): typed rows from the reference judged by the host
   judge, with the special allowances as plan data. Not known to be reachable. Last.

**Owed by the user when part A is built:** the goals of record's P1 line (it says the appeal runs its own statements
after the body's run; it would say an SQL-text assert's rows are ordinary sides of its assert); the failure text of a
messaged assert whose rows diverge (recommended: the caller's message, then the rows' sentence).

### 6.2 The rest of the program, in order

1. **Build B's audit fixes**, then merged onto the working branch (one moved product answer and four guard rows go to
   the user first).
2. **The planner's two inlining passes merged**, so the step after inlining has ONE way in (three today).
3. **The test run**: parts A and B above, built once, in their final shape, after spike E reports and is audited.
4. **`PlanStyle` deleted**: what is left of it is connection data (spike A2: stands with conditions).
5. **The H2 setup SQL**: by the clean sheet, LEFT as it is (a dialect chosen by connection data). The spiked move to
   the step after inlining is not built unless the user asks for it.
6. **The guard**: the scoreboard (`OneSeamScoreboardTest`, a spike on `claude/spike-scoreboard-f4703r`) becomes the
   measure once the user has ruled its two kinds of place: a POINT has one way in; a LAYER (the type-checker, the
   result writer, the error wording) is passed through by the product's own roads and is reported, not driven to zero.
7. **The landing**: the working branch's pieces onto the step branch (`claude/one-edition-l4-z7trsb`) at a milestone,
   each audited and measured; PR #148's branch only on the user's word; the corpus rosters regenerated then, with every
   moved answer put to the user first.

### 6.3 What is proven and what is opinion

| Claim | Status |
|---|---|
| Meaning lives in edition rows read by the type-checker alone | proven (the one-edition proof's spikes P1 to P9; landed) |
| An SQL-text assert can be judged at its verdict with nothing held | proven by spike (D5), audited; not built |
| Printing through one typed call at the verdict | built, audited, merged on the working branch |
| The step after inlining as one hook call | built, audited (ready with fixes); three ways in |
| The rows always decide, as ordinary sides | ruled; expected to move no verdict; NOT yet measured |
| SQL-text asserts recognised once at the door | being spiked (E); census done, four possible misfits |
| "An edition is a library", ideally in Pure | opinion; today's Java rows are right in shape; no rewrite planned |
| Plan texts as a product "explain" replacing the step after inlining | opinion; not spiked; the "does an assert need our text" count bears on it |
| H2 setup SQL is already the right shape | opinion from reading; the spike that moved it found a hole in its own move (A3) |
| One test-runner extension: host functions on a typed result at the end of an assert's side | the direction; C and D5 are its first two instances; not designed as one extension yet |

## 7. Where everything is

- **The working branch:** `claude/c07-wip-z7trsb` (batch A with its audit's fixes; build C; the C10 pins; the records).
  Nothing of this has gone to `claude/one-edition-l4-z7trsb`, `claude/jolly-dirac-z7trsb` (PR #148) or `main`.
- **The records:** `docs/records/edition-homework/spikes-2026-12-03/`: `BRIEFS.md` (every spike's brief), `RESULTS.md`
  (every report, measurement, audit summary and ruling, in order), the audits (`audit-*.md`), the probes
  (`probe-*.txt`). The handoff and the rules: `handoff-2026-12-03/START_HERE.md`; `AGENTS.md`, "The one-seam goal".
- **The branches of the pieces:** `claude/build-c-print-f4703r` (merged), `claude/build-b-one-step-f4703r`,
  `claude/spike-d-replay-f4703r`, `claude/spike-e-door-text-f4703r`, `claude/spike-a-setup-sql-f4703r`,
  `claude/spike-scoreboard-f4703r`, `claude/spike-baseline-f4703r` (the baseline every corpus comparison uses, and the
  measurements), `claude/size-pin-c10-f4703r`.
- **How a claim is checked before it is told** (learned twice in this program): against the code or a count, never
  from a report or an inference; an audit is given the brief and the diff, never the author's conclusion.
