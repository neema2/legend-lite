# Handoff, 2026-12-03: the one-edition program, for a session in any account

**Start here to continue the one-edition program from a fresh session (this account or another).** Everything this
page names is on GitHub; nothing depends on the container it was written in. Written at the user's request (2026-12-03:
"if we run out of token credits here that I can move to another account and pick up the final work from there ...
collect any local context, research, homework, work and write up that is only available here").

## State as of 2026-12-04: read THIS first

**The plan being executed: `../one-edition-BUILD-PLAN-2026-12-04.md`** (the design on one screen; six builds in
order, each with what makes it done; the one decision the plan forks on; what the user is asked and when). Measuring
is over but for four runs named there.

**The direction, the referee's plan and what is ruled are on one page:
`../one-edition-CLEAN-SHEET-2026-12-04.md`** (written at the user's request so that no session loses it). It holds,
word for word, the clean-sheet answer the user liked ("I like everything you explained here - I very much like the
vision and the program/test view"): two goals hide inside "compatibility" (running upstream's PROGRAMS, a product
promise; running upstream's TEST SUITES, our own measure of fidelity), the five things a clean sheet would build, the
rule of thumb (an extension point is fine if a product would have it anyway); the referee explained in plain English;
what has been measured; the user's rulings of 2026-12-04 in their words; the plan in order; and which claims are
proven and which are opinion. It is a direction, not a set of rulings: `AGENTS.md` stands where the two differ.
Every report, measurement and audit since the spikes began is in `../spikes-2026-12-03/RESULTS.md`.

## State as of 2026-12-03 (late): read this before the sections below

A session in another account picked this handoff up the same day. What changed, in the order it matters:

1. **Read more than this page names.** Sections 1 to 8 send a fresh session to three documents. That was not enough:
   the design of record and its proof are `../one-edition-holistic-design-2026-12-02.md` (what we want, each kind of
   difference and its one home, how a request flows) and `../one-edition-proof-2026-12-02.md` (spikes P1 to P9), and
   the spikes of the map are in `../one-edition-MAP-2026-12-03.md`, section 5. That section lived only on
   `claude/one-edition-spikes-z7trsb` until it was recovered onto this branch; a session without it designs from a
   one-line sketch and repeats a spike that already failed.
2. **The goal is corrected** (`AGENTS.md`, the one-seam goal's amendment; the user's "yes to both"). Five places: the
   type-checker, the door's input, the door's presenter, the planner's one step after inlining, the harness's door
   table. The finish line is zero calls from outside a hook's place, with the flags, not "4 and 4".
3. **Batch A is NOT landed.** Section 4's "order to land it" (the audit, then a squash into commits (a) to (h)) is
   withdrawn. The audit ran (`audit-batch-a-2026-12-03.md`); the guard was run on the base (hooks 31 -> 33, call sites
   315 -> 297: a move, not consolidation); the squash was dropped as work that moves nothing. Batch A is the working
   base on `claude/c07-wip-z7trsb` with the audit's truth fixes. Nothing goes to `claude/one-edition-l4-z7trsb` until a
   piece is in its final form: proven by a spike, measured on the corpus, independently audited.
4. **The work is done by spikes** (`../one-edition-PLAN-2026-12-02.md`, section 0a, "As amended"): eight, each with a
   pass or fail, run in parallel sessions grouped by dependency; then what passed is built in order. Section 5 below
   ("what is left after batch A") is replaced by that list. Its step 3's one line ("the harness door rewrites such an
   assert before planning") was never designed or spiked; do not build from it.
5. **Section 7's decisions** still wait on the user, with two corrections: "S464" names no register row on any branch
   (the rows go S463, S465); and the pure/v1 refusal sentence is no longer a moved answer (restored to the wording
   ruled on 2026-11-26).

## 0. Before anything: access, branches, environment

- **GitHub.** The session's account must reach `neema2/legend-lite` (claude.ai's GitHub connector, with the Claude
  GitHub App on the repository). Fetch the three branches below by name.
- **Which branches you may push.** A new session's harness names a working branch of its own (`claude/<something>`).
  The user's word for this handoff (given in the message that starts the session) is what lets it push to the branches
  below: `claude/c07-wip-z7trsb` (scratch, free) and `claude/one-edition-l4-z7trsb` (the step branch). PR #148's branch,
  `claude/jolly-dirac-z7trsb`, only with the user's explicit go in that session; `main` never without it. Any other
  scratch branch `claude/...` is free (AGENTS.md, "Scratch branches").
- **The environment.** The main work needs only package registries (Bazel's dependencies come through
  `tools/cloud-distdir.sh`, `docs/CLOUD_SESSIONS.md`). The cloud database lanes (Databricks, Snowflake, BigQuery) need
  an environment that sets `DB_AWS_ACCESS_KEY_ID` and `DB_AWS_SECRET_ACCESS_KEY` (this account's "Legend Dev"); a new
  account creates its own, or leaves those lanes to CI and to the user. Never paste a key into a session or the repo.
- **Sessions in this account** (lanes, workers) cannot be reached from another account; their work arrives only through
  pushed branches.

## 1. Read first, in this order

1. `AGENTS.md`, the section **"The one-seam goal"**. It is the finish line, and the one meaning of "consolidated":
   one hook per seam, each hook called from one place; a hook is a glorified `if`; proof is a number, never a
   description. The user approved its wording on 2026-12-03 ("yes lets do it").
2. `docs/records/edition-homework/one-edition-PLAN-2026-12-02.md`, **section 0a**: the measured gap per hook and the
   order of work. Then sections 0-2 for the program's rulings.
3. The two independent audits in this folder:
   - `audit-who-is-asking.md`: every decision by who is asking, at the census commit and at `a5f4140b7`. The core went
     94 -> 17 sites, mostly into real data; the test runner stayed near 99; the newest steps (C07, C13, C12d) moved
     decisions sideways. Its evidence: `audit-who-is-asking-added-lines.txt`.
   - `audit-parallel-paths.md`: where the pure and engine editions do not reuse the product (11 findings, F1-F11).
4. `AGENTS.md` as a whole (the tenets, the print rule, the text rule, the equality rule, the fast dev loop).

## 2. The user's words of 2026-12-03, in order (the ones this handoff turns on)

- On the test-data generator: "I don't mind if the backwards compatible one is multi-statement as long as the product
  is single statement - but does multi-statement break any of our invariants". (Answered: it breaks the print rule
  and makes the tables disagree on a live database; the route now runs the product's one statement, batch A.)
- "why do we keep introducing new flags/enums? we are supposed to be deleting all".
- "we literally had only 2 invariants to keep in this whole program (single edition seams, no decisions made outside of
  those blessed seams, no IF statements everywhere ...; and two, editions should be edge changes to products typed rows,
  not parallel implementations)".
- "lets fix the test generator too while we wait", and "we ALSO need to do another sweep where pure/engine editions
  dont use the product too" (the second audit).
- "what are all of these enums: StepAfterInlining.REFUSING, NoUpstreamPlans.NONE, NoEngineTestText.NONE? are they
  hidden mode flags? are there more?"
- "shouldnt we only have exactly one hook per blessed seam and that hook should only be used exactly once at that
  seam? each hook is just a glorified if statement is it not?"
- To option A (finish this batch as an intermediate step, with a guard counting hooks and call sites, then design the
  collapse): "we can do A, but we need to write this down somewhere and make it the actual goal". To the wording:
  "yes lets do it".

## 3. The branches

| Branch | Head | What it is |
|---|---|---|
| `claude/jolly-dirac-z7trsb` | `7921985a0` | **PR #148**, the program's one pull request. CI green there (55/55). A push to it is a deliberate CI run. |
| `claude/one-edition-l4-z7trsb` | `0784e1c79` | The step branch: 32 commits past PR #148 (L4 through C10/C11), pushed. **Not green**: `//core:census` fails there (section 4). |
| `claude/c07-wip-z7trsb` | its head (this page's last commit) | Batch A in progress, on top of the step branch: scratch commits, to be squashed into clean commits on the step branch. Not for landing as is. |

`main` is never pushed without the user's explicit word in that session (AGENTS.md, "Pushing to main").

## 4. Batch A: what it holds, and what is left to land it

**In the code** (the scratch commits from `c53cf79fc` on):
- C07a/C07b: the plan texts answered after inlining by one neutral core step the harness installs (item 35's ruling).
- The test-data generator: legend-engine's routes run the product's ONE statement and re-lay out its text in Java
  (`edge/TestDataRoutes.routesText`); `TestDataPlanner.lines` (a statement a table) deleted. One answer moved: within a
  table the route's lines come in the product's row order (by the cells in lite's column order) where they came in the
  route's column order; upstream's route sorts nothing as far as the records say (unverified: its Java is not in the
  pinned jars). A decision for the user, with a register row.
- The absent hooks replaced by the product's objects (`StepAfterInlining.REFUSING`, `NoUpstreamPlans.NONE`,
  `NoEngineTestText.NONE`): every "is it installed?" check gone. **Under the one-seam goal these are still hooks with
  many call sites** (plan §0a): an intermediate step, not consolidation.
- `compat.Harness` and `compat.HarnessDoor`: their five booleans replaced by parts (`HarnessDoor.Edge`, two bundles).
  The session's own proposal (not yet put to the user as a decision): each door row lists its parts directly, with no
  `NONE`/`COMPATIBILITY` bundle names, which are still mode labels.
- C13: the generator's timestamp format is data the type-checker writes (`TypedTestDataGen.timestampText`, a
  `List<DateFmt>`), no boolean; `DateFmt.SECONDS` added.
- F9: H2's `JSON_ARRAYAGG` key order written with its null order, never left to the session. F11: `setUpDataSQLs`
  refuses a database that does not resolve (was a fallback to lite's own seed text).

**The focused round at `8091b224f`** (before F9/F11 and the last test fix): 36 of 42 targets green. Left:
- `//core:core_tests_compiler`, `TypedSpecChildrenTest` (3): needs a dummy rule for `com.legend.sql.DateFmt` (the new
  `List<DateFmt>` component of `TypedTestDataGen`).
- `//core:census`, `JavaEvalLedgerTest` (2) -- **also failing on the pushed step branch**, because that target was not
  in the earlier rounds: `AggAwareActivities.java` 250 lines against a pin of 226 (grown by C14/C15's commits: reduce
  it, or re-pin with the dated reason); `BodyPlanner.java` 291 < 316 (re-pin down); the funnel registers need
  `planner/StepAfterInlining.java` and `result/Answer.java` (C35) with their tenet arguments.
- `//core:core_edge_tests`, `UpstreamProtocolFieldsTest` (1): its planted runner answered nothing the route reads;
  fixed in `75c22d7a4` (the runner answers the generator's text for a table with no row) -- unverified.
- `//compatibility/test-runner:tests` and `:tests_as_legend_engine` (10 each):
  - `BodyRouterParityTest`, every test: "a row no body meets: [Refused[... body=DatabaseType.DB2 ...]]". A class-level
    check of refused rows; find what registers the DB2 row (likely the rewritten `productText`, which now plans at
    the query door in two styles and then runs on the test road).
  - `DatabaseHalfDe5Test.aPlanHandleOnTheProductIsRefusedByNameUnderEveryJudge`: the refusal had become a new
    exception type (since deleted: the plan handle's tolerance moved into the harness's step, the product's refusal a
    plain `NotImplementedException` again).
  - `EngineProjectAudienceTest`: expects no SQL-text arm (`null`); it is now `NoEngineTestText.NONE`.
- `//compatibility/test-runner:guardrails` (13): each a pin the new objects need, with a dated note, or a re-measure:
  `OpenClassMembersTest` (2), `HookRulingTest.everyImplementerOfARuledHookIsTheEdges`, `EdgeSeparationTest` (test side
  names the vocabulary), `SystemArchitectureTest` (the facet rule, the planner entries from `Harness`'s static
  initialiser, the measured entries), `SystemEditionReadsLedgerTest`, `SystemJavaEvalLedgerTest` (BodyDriver 545 ->
  521; the funnel registers), `SystemOneEditionFinishLineTest.everyHookImplementationIsPinned`, `HookLambdasTest` (2),
  `EdgeOnlyMembersTest`, `CoreContractLedgerTest` (count 9: 1365 -> 1366). Read each with the snippet in section 6.

**Since this page was first written** (commits after `62dab2395` on the scratch branch): `OneSeamLedgerTest` is built
and pinned at its first reading, **33 hooks and 297 call sites (target 4 and 4)**, with its bite tests; the round's
failures above are fixed in the code (the census re-pins with dated reasons, `TypedSpecChildrenTest`'s dummy,
`EngineProjectAudienceTest`, the plan handle's tolerance moved into the harness's step so the product's refusal stays a
plain `NotImplementedException`, the parity test's `productText` read off a failing assert -- its earlier rewrite was
the real cause of the "DB2 row" failures -- and every guard's pin for the product's objects, each dated and marked
INTERIM).

**The focused round is GREEN on batch A** (2026-12-03): all 42 targets of `focused-round-targets.txt` passed at
`4cee198f9` except four, which were fixed (tests and guard pins only, no main code) and passed at `7c3b9a6ab`. What
is left: steps 3-4 below (the independent audit, then the squash). The edition-reads growth is ruled (section 7,
item 0).

**The order to land it:**
1. Build `OneSeamLedgerTest` first (the one-seam goal's guard; compatibility's system guards), its bite tests, pinned
   at the measured numbers. Every later report leads with its two numbers. (Done.)
2. Fix the round's failures above; one focused round (section 6) green. (Done, 2026-12-03.)
3. An independent audit of batch A, given the one-seam goal and the diff, never the author's conclusion.
4. Squash the scratch commits into clean commits on `claude/one-edition-l4-z7trsb` (`git diff 0784e1c79 <head>` is
   the whole batch), one commit per change, each compiling and each with its own guard pins: (a) the one-seam goal, the
   plan's section 0a and this handoff (documents); (b) `OneSeamLedgerTest` and its planted classes; (c) the core
   census's re-pins for the already-pushed C14/C15/C12d/C35 (they were never measured); (d) C07a/C07b, the plan texts
   after inlining; (e) the test-data route on the product's one statement; (f) the product's objects in place of absent
   hooks and the harness tables' parts; (g) C13 as data; (h) F9 and F11. Push; then, with the user's go, merge into PR
   #148's branch for CI on every OS.

## 5. What is left after batch A, in order (plan §0a)

1. `PlanStyle` and the planner's `Edition` deleted (C01, C16a; L9 of the plan).
2. `AfterInlining` and `UpstreamPlans` to ONE call at the planner's one point after inlining (5 and 4 today).
3. The harness's assert machinery (`EngineTestText` ~14 calls, `Edge` ~10 and its `records()` flag in 4 branches,
   `EdgeRun`/`EdgeHearing` ~6) collapsed to the door's input and one post-run call. **Design first; bring it to the
   user before coding.**
4. The second audit's parallel paths, each a decision for the user (section 7).
5. C04(b): the harness hands the test planner the H2 translator; `SqlDialect.raw` deleted (ruled "11 okay"). The
   spike `b946effbb` has a reusable `testplan.SetupText`; port it to after inlining (as one call, per the goal). Open:
   `PlanMaker.target` plans a runtime's declared setup SQL in the core via `CsvSeed` -- find whether the corpus needs it
   translated; if so it is the user's decision.
6. The audit misses: dead DDL type spellings (`setup.Ddl.dataTypeToSqlText`, `DdlSpelling.engineText`).
7. L10: the matrix test, the census re-run, the full round with the door-parity pins regenerated, an independent
   audit, the database lanes, CI on PR #148.

## 6. How to work (cloud session)

- Setup: `export PATH=/root/.local/bin:$PATH; tools/cloud-distdir.sh <targets>` (`docs/CLOUD_SESSIONS.md`).
- Two trees: Bazel builds one (`/home/user/legend-lite`); edit in a second worktree (`git worktree add <dir> <branch>`),
  never in a tree Bazel is building. Move work across by committing in the edit tree and `git checkout --detach
  <commit>` in the build tree (both trees share one object store).
- The focused round: `bazel test $(cat docs/records/edition-homework/handoff-2026-12-03/focused-round-targets.txt)
  --keep_going --jobs=3 --local_test_jobs=2`, in the background (about an hour). It includes `//core:census`, which
  earlier rounds lacked. Never `bazel build //spec:all`: it runs the corpus's host passes as build actions.
- Read failures from each target's `test.xml` (`bazel-testlogs/<pkg>/<target>/test.xml`), e.g. in Python:
  `for tc in ET.parse(p).getroot().iter('testcase'): f = [c for c in tc if c.tag in ('failure','error')]`, printing
  the class, the test and the message. The system guards' measured lists are in
  `bazel-testlogs/compatibility/test-runner/guardrails/test.outputs/`.
- Rules that bit this session: one Bazel at a time; long runs in the background; compile before committing; no model
  identifiers in the repository; commit messages end with the attribution lines the session's harness gives; guard pins
  and lists move only with a dated note naming the task; `EdgeOnlyMembersTest` entries and the OneEquality LINES pin
  rising need the user's word; a difference from legend-engine is posted to the user and becomes a ruled row of
  `docs/SEMANTICS_REGISTER.md`; a sentence of `AGENTS.md` a step makes untrue is amended in that step.
- Database lanes: one new session per lane group, measure only, `lane-prompt-template.md` here (fill its placeholders;
  a session in another account cannot be messaged back, so the lane pushes its report to a scratch branch).

## 7. Decisions waiting on the user

From batch A and the second audit:
0. The edition-reads ledger (`SystemEditionReadsLedgerTest`, which grows only on the user's word): batch A adds 8
   reads -- the harness tables and the options' defaults naming the product's objects where `null` stood, and the
   test planner's one call to check a body -- and removes more (the ledger's total 173 -> 167, rows 138 -> 135). Put to
   the user on 2026-12-03 with the recommendation to approve them as interim, marked to leave with step 3 of section
   5 (the harness's assert machinery out of the test runner). **RULED by the user, 2026-12-03: "Yes the 8 is okay as
   temporary".** Done; no longer waiting.
1. The test-data route's line order (section 4): accept, with a register row?
2. F2, the seed route (`TestDataRoutes.seedData`/`seedJson`): the edge writes its own SQL and spells a timestamp in SQL
   as legend-engine's Java does. The clean fix needs a relation-typed planned value in the core (today
   `TypedPlannedValue` lowers to a scalar subquery only), so the route runs the product's seed rows once and writes the
   JSON in Java. Recommend it.
3. The plan-text family (F4-F7: `EnginePlans.engineSql`'s own `Lowerer` and its rewrites after lowering,
   `TestDataFetches`, `EngineSeedText`'s CSV reader, `RelationalMapperRenames`): print lite's own plan in legend-engine's
   layout, as `generatePlan` already does. It can move corpus answers that assert SQL text: measure on a scratch branch
   first, then post the moved answers.
4. F8: pure/v1 `execute` writes parameter values into the statement as constants; bind them at run as lite's own route
   does.
5. Carried from earlier in the day (not yet posted as one list): S464; S466 and the `asTheEditionMeans` rename; C15's
   S361 amendment; C12d's URL-safe gap; the H2 base64 gap; the new guard-list entries (the `EdgeOnlyMembersTest`
   READ_API entries, `HookRulingTest`'s hook argument types with `AfterInlining`, the new style member and ledger
   kinds); the OneEquality shrink; the empty-connection decode fix; the answers C10/C11 moved; C07b as built and its
   refusal wording (the pure/v1 golden message changed); `toSQLString`'s H2 default now refused; `allowEmptyShould` on
   the facet rule.

## 8. Other material in this folder

- `l7-briefs-2026-12-03.md`: the L7 briefs (the format mechanisms leaving the core's planning and lowering), research
  written for the steps that landed as C05-C35.
- `map-2026-12-03-working-draft.md`: the working draft of `one-edition-MAP-2026-12-03.md`, with rows the committed map
  condensed.
- `focused-round-targets.txt`: the round's targets.
- `lane-prompt-template.md`: a database lane's prompt.
