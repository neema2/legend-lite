# How many ways the code chooses between lite, Pure and legend-engine: a census (2026-11-30)

The user, 2026-11-30: "How many different flags do we have that say to do things in pure vs engine vs lite - seems
kind of crazy? We have to put as a follow up to have exactly one way for each edition."

**Answer: eight separate mechanisms carry the choice today, with about thirty named values and questions between them.**
AGENTS.md's ruling is one: an edition (`lite`, `pure`, `engine`) is a property of the code, read only by the
type-checker, in one package, and nothing after the type-checker can see it; meaning follows the code, format follows
the door ("B5's goal is 'the switch counts read one'"). The census below is what stands between today and that.

Measured on `claude/step9-xm1q5` at `649b46e126` (step 8's part A, PR #142, underneath), with step 9's slice S3 in
flight on `claude/step9-s3-xm1q5`. Read from the sources (each row names the type to search for), not run.

## The eight

| # | Mechanism | Where | Its values | Who reads it |
|---|---|---|---|---|
| 1 | **The plan style** | `database.PlanStyle` | 7: `PlanStyle.PRODUCT`; `edge.PureText.UPSTREAM`, `PURE_V1`, `ENGINE_TESTS`, `ENGINE_PCT`; the tests' harness's `edge.HarnessText.UPSTREAM`, `ENGINE_TESTS` | the planner, the lowering, the dialects, the test planner |
| 2 | **What a style answers** | `edge.PlanStyleFacets` | 14 questions: 9 two-form kinds (`DateTimeTexts`, `ListTexts`, `TestDataPlanner.Printing`, `ExecutedValues`, `RoutedQueries`, `ActivityTexts`, `LoweringForms`, `DatabaseSettingsForm`, `planner.Edition`), 3 facet kinds (`UpstreamPlans`, `PureOnlyTexts`, `ResultEnvelopes`), `judgesEngineText()`, `PureText.isEdgeStyle()` | the planner and the lowering, one call site each |
| 3 | **The planner's edition** | `planner.Edition` | 3: `LiteEdition`, `edge.PureTable`, `edge.EngineTable` | the planner |
| 4 | **The lowering's edition table** | `lowering.EditionTable` | 3: `LiteEditionTable`, `PureTable`, `EngineTable` | the lowering |
| 5 | **The type-checker's comparison rule** | `compiler.spec.CrossTypeRule` | 4: `LiteCrossTypeRule`, `edge.PureComparisons`, `edge.EngineComparisons`, `CrossTypeRule.AS_WRITTEN` | the type-checker |
| 6 | **The door's rewrite of a test body** | the edge | `UpstreamTestBodies.admitted` (legend-engine) and `admittedForPure`; `UpstreamPrints.marked`; `EngineComparisons.asTheDatabases` | the corpus, PCT, the edge's tests |
| 7 | **The test run's audience** | `testexec`, `test` | host forms 2 (`LiteHostForms`, `CompiledPureHostForms`); run hook 2 (`NoEdgeRun`, `AppealRun`); audience 3 (`Audience.PRODUCT`, the corpus's, step 9's `EngineProjectAudience`) | the test runner |
| 8 | **The test harnesses' own switches** | tests | `-Dlegend.edge.program.door=engine` (`testing/EdgeProgram`); PCT's `PctPlanRoute.Audience` (`LEGEND_PURE`, `LEGEND_ENGINE`, `LITE`) | core's edge tests, PCT |

Not an edition, and not counted: the planner's door (`planner.ProgramState.Door`, `QUERY` or `TEST`: step 9's S9
deletes it) and the judge mode (`PlanningOptions.JudgeMode`: which judge, not which meaning).

Where the choice is read today: the type-checker (5), the planner (1, 2, 3), the lowering (1, 2, 4), the dialects (1),
the door (6) and the test run (7). AGENTS.md's rule is the type-checker alone.

## What step 9 did to the count

Honestly: one value more, none fewer. S3 (2026-11-30) added a third audience, `EngineProjectAudience` (a legend-engine
project's own tests, product by the user's D12), and `NoEdgeRun.with(forms)` to give it the compatibility host forms. It
also took one question off the shipped edge: `judgesEngineText()` is now true for the tests' harness's styles alone, and
the facet it gates left the edge's list. Neither is a new edition switch in the core, but each is one more place a
reader must know about until this follow-up is done.

## The follow-up: exactly one way per edition

The target, from AGENTS.md's edition ruling (the user, 2026-11-25) and the edition design
(`docs/records/edition-design-2026-11-25.md`):

1. **One value.** An edition, `lite`, `pure` or `engine`, carried by the code (per project; until projects declare one,
   by the door that admits the code), and nothing else that names an audience's meaning.
2. **Read once.** The type-checker reads it, in one package, and turns each edition-dependent construct into ordinary
   typed calls that mean the same in every edition (`Pure.Lite.EQUAL_AS_WRITTEN_IN_PLACE` is the pattern, step 6B's
   slice 7). So mechanisms 3, 4 and 5 fold into it, and the meaning half of 1 and 2 goes with them.
3. **Format at the door alone.** What is left of the plan style is format: the dialect's spellings for a compatibility
   answer and the presenters (the print rule). The two-form kinds that are meaning (`LoweringForms`, `ExecutedValues`,
   `RoutedQueries`, `ActivityTexts`, `planner.Edition`) move into 2; the ones that are format stay with the door.
4. **The tests choose one value too.** The audience (7) becomes the edition plus the door's presenter; the harness's
   switches (8) read the same edition.
5. **A guard** that counts the places an edition is read, pinned at one (B5's "the switch counts read one").

This overlaps item F of `WHAT-IS-LEFT-2026-11-30.md` section 3 ("the rest of the door's table into the type-checker,
then step 10 ... the old switch machinery is deleted") and the edition program's phase E1's guards; it is listed there
as item H so the measure (eight mechanisms to one) is kept.
