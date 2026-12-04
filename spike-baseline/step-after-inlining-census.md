# What the planner's step after inlining is needed for: a census by count (measure only)

**Where:** build B's branch `claude/build-b-one-step-f4703r` at **`8b28d15b3445e31e1c4dfad7c79a9735657f0d9d`**, in a worktree
(`/home/user/wt-buildb`), both corpus lanes. The step is one call there (`planner.StepAfterInlining#afterInlining`),
and `edge.EnginePlans` answers three kinds of call: seed SQL (`seedSqlAnswered`), plan handles (`handleAnswered`), and
plan, SQL and DDL texts (`textAnswered`).

**PCT has none.** No PCT test function (`<<PCT.test>>`, 121 legend-pure files and 133 legend-engine files at the pins)
calls `toSQLString`, `planToString`, `setUpDataSQLs*`, `executionPlan` or a `toDDL` generator. The one upstream file
that names them, `pct_relational.pure`, is legend-engine's own relational PCT adapter, not run by lite. The four hits
in `pct/src` are Java API calls. No PCT run was needed.

## The temporary print (reverted)

Applied in the worktree only and reverted with `git checkout -- core test-runner` after the run (`git status` clean
after). Never committed. The scripts are kept here as `stepprobe_apply.py.txt` and `stepprobe_ctx_apply.py.txt`.
- `edge/EnginePlans.java`: at the top of `answered()`, a walk of the statement (`mapChildren`, the same predicates as
  the three answer functions) that prints every answerable call with its path from the statement's root and the
  statement's position in the body (`[stepprobe] cand`). In `textAnswered` (plan or SQL text, and DDL text),
  `seedSqlAnswered` and `handleAnswered`, one line each time an answer is given (`[stepprobe] ans`), joined to its
  candidate by the node's identity. Every one of the 500 answers a lane joined.
- Context markers (a system property, set and restored around the call) in the test runner, so a side's answers name
  the assert they stand in: `HostSides.plan` (`host-assert:<assert>#<side>`), `EngineTextPlanning.evalSide` and
  `plannedSide` (`engine-text-side`: the edge's SQL-text and plan-text verdicts), the if-conditions of
  `DatabaseAsserts` and `HostAsserts`, `DatabaseJudge`'s two sides, and `BodyDriver`'s `stagedRoot` call
  (`helper-root`). With no marker set, the answer is the statement road's.

**The probed run equals build B's lane results.** DuckDB pass 2277, fail 279, skipped 7; H2 2148, 414, 7. On both lanes
the fail, skipped and unordered rosters are identical to the baseline's. The one difference in failure messages is
`testAdjustDateTranslationInMappingAndQuery`, which now reads "SQL dialect for database type 'DB2' is not implemented
yet", as expected on build B. Two runs with the probe (without and with the context markers) gave identical rosters.

## 1. Every answer

The same on both lanes, because the step runs at planning and the database does not enter it: **500 answers in 281
tests.**

| Kind | answers | tests |
|---|---|---|
| plan handle (`executionPlan`) | 156 (+11 with no rows) | 90 (+11) |
| plan text (`planToString` 131, `planToStringWithoutFormatting` 16) | 147 | 112 |
| SQL text (`toSQLString` 111, `toSQLStringPretty` 7, `SQLResult.toSQLString` 2, `toNonExecutableSQLString` 1) | 121 | 89 |
| DDL text (`createTableStatement` 42, `createSchemaStatement` 9, `dropSchemaStatement` 9, `dropTableStatement` 2) | 62 | 6 |
| seed SQL (`setUpDataSQLs`, assert road) | 3 | 3 |

By function: `summary-<lane>.txt`. Every answer, with its test, kind, function, context, category and path, is in
`step-answers-<lane>.tsv`.

## 2. Where each answer goes

Categories (the brief's, refined where the data split them):
- **(i) referee rows**: a side of the edge's SQL-text or plan-text verdict, in a test where the referee returned a row
  verdict (MATCH or DIVERGED; joined with `referee-match-strength/`). Our text is the "ours" side; rows decide.
- **(i*) text decided**: the same kind of side, but the referee returned no row verdict for the test, either none at
  all or only DECLINED. The text would decide.
- **(ii) looks into the text**: `contains`, `indexOf`, `size`, `equalAsWritten`, `not`, `or`, an `assertSize` over a
  plan's nodes, a quantified assert's equality.
- **(ii') host equality with a golden**: a side the HOST judge compares with a written golden (`assertEquals`,
  `assertSameElements`, `assertSameSQL`), including a plan handle's node properties read and compared. The text
  itself decides, with no replay.
- **(iii) runs**: a handle executed for its rows (`execute(executionPlan(…))`), and DDL texts mapped over and run.
- **(iv) a print**, **message only** (`helper-root` message arguments, `formatAsPure` in a failure message), and
  **let's turn**: a let's value answered at its turn and answered again in each reader, where it is counted.

| Kind | (i) rows | (i*) text, no replay | (i*) text, referee declined | (ii) looks into | (ii') host equality | (iii) runs | let's turn | message | print |
|---|---|---|---|---|---|---|---|---|---|
| plan handle | 7 | 7 | 22 | 2 | 41 | 28 | 49 | | |
| plan handle, no rows | | 4 | | 1 | 6 | | | | |
| plan text | 22 | 74 | 8 | 13 | 17 | | 12 | | 1 |
| SQL text | 45 | 50 | 8 | 2 | 11 | | | 5 | |
| DDL text | | | | | 5 | 57 | | | |
| seed SQL | | | | | 3 | | | | |

Nothing fell outside these categories. No answer goes to a let that is never read: every let's-turn answer has
readers.

Tests per category (passing / failing in the lane, DuckDB; H2 differs only in (i), 62 / 3):

| Category | tests | passing | failing |
|---|---|---|---|
| (i) referee rows | 65 | 61 | 4 |
| (i*) text, no replay | 119 | **0** | 119 |
| (i*) text, referee declined | 28 | **0** | 28 |
| (ii) looks into text | 14 | 2 | 12 |
| (ii') host equality with a golden | 61 | 18 | 43 |
| (iii) runs | 31 | 31 | 0 |
| message only | 4 | 2 | 2 |
| print | 1 | 1 | 0 |

## 3. The three numbers a lane (the same on DuckDB and H2)

- **Verdict depends on the content of our SQL or plan text: 198 tests, of which only 20 PASS** (178 already fail in the
  lane). Every text-decided engine-text side (147 tests) is in a failing test. The 20 passing ones are 18 (ii') and 2
  (ii): `step-verdict-on-text-<lane>.txt`. **15 of those 20 also have a referee MATCH in the same test**, so their
  verdict may be the referee's rows. The 5 with no row verdict at all are `testPersonToFirmUsingFromProject`,
  `testSQLCommentsInPlan` and `createDropTableStatement` (plan-node or DDL text against a golden), and
  `testDatabaseConnectionSQLPopulation` with its `Legacy` twin (an `assertSize` over the plan's nodes).
- **Text needed only for a failure's sentence, a print, or as the "ours" side beside a row verdict: 50 tests.**
- **The step must RUN something: 31 tests, all passing**: 28 execute a plan handle for its rows, and 3 run generated
  DDL. No overlap with the first number. The list is `step-runs-<lane>.txt`.

Every category's test list is `step-cat-<category>-<lane>.txt`. The analysis scripts are `stepan.py.txt` and
`stepclass.py.txt`.
