# The plan re-measured on PR #141's head (2026-11-30)

The plan was measured on `claude/one-equality` at `ec4e388b3`. PR #141 (`claude/modest-galileo-h6swr4`, head
`8a2c6641e`) is that branch 131+ commits on: step 6B's slices, "one equality" phases 0 to 4, the landing audit's
fixes. This folder is the probe of `../Probe.java.txt` re-run on it, with the same 60 jars and the same roots.

| Measured (**run**) | At `ec4e388b3` | At `8a2c6641e` |
|---|---|---|
| Classes outside the test runner that depend on it (`reverse.tsv`) | 21 | 21, the same classes |
| Members of the core the test runner, its doors and the harness call (`contract-members.tsv`) | 991 of 241 classes | 981 of 245 classes. New callees: `compiler.spec.EqualityClasses`, `lowering.EqForm`, `EqSame`, `EqTagged` (the clean equality classes the checker now calls) |
| Code units no shipped surface reaches and the test code does (`product-unreached.tsv`) | 989 of 32,414 | 990 of 32,431 |

**By git** (`git diff ec4e388b3 8a2c6641e`): 45 files of `core/src/main/java` changed, nearly all step 6B's
(`VerdictSql` -440 lines, `SideEqualities` -841, `DatabaseJudge` rewritten, `JudgmentFacts` -74, seven new
`lowering/Eq*` classes). The test runner's own packages barely moved (`testplan` +4 lines, `testexec` +42,
`testexecutionplan` +18, `test` 0). None of the files the first slices touch changed: `PlanStyleFacets`,
`EngineTextGates`, `TestDoor`, `TestRunner`, `ProgramRunner`, `PlanRunner`, `PlanMaker`, `ProgramKinds`,
`test/Audience`, `NoEdgeRun`, `core/BUILD.bazel`, `ArchitectureTest`, `tools/deps/core-layers.txt`. Of the guards,
`JavaEvalLedgerTest` and `OneEqualityLedgerTest` changed. `TypedNullCell` is still made in one place
(`VerdictQueries`, now line 737). Step 9's slice 2 (`claude/edition-step9-slice2-clean`) branched 586 commits
behind the head; of its code, only `edge/PureText` moved since (+6 -3 lines).

**Applied on the head** (cherry-pick, no conflict): the homework branch's commit `2163620e7` and the null-cell
experiment `1a4e4285b`.

Not re-done on the head: the 64-file test split (slice S4 makes its list by the compiler, on whatever head it
starts from), the judge split, any test run.
