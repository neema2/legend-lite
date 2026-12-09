# 2026-10-20 — writes: the hundred-and-fourth landing — a count answer over execute refused before it runs

Branch `claude/keen-noether-v5mis0`; the plan is `docs/WRITES_DESIGN_2026_10_18.md` §8, leg 7.
- **What it fixes:** over `pure/v1/execution/execute`, a program that writes and answers with a count (an L1 write
  as its last statement) ran its plan, so the write landed, and only then failed to serialize the answer. (A Cypher
  write with no RETURN answers its empty relation, so it runs: `CypherWritePlansTest`.) A value's answer there is unprobed, as a read's is. `Execution.executeUpstream` now refuses
  any answer but a relation's rows or a graph fetch's objects by name before the plan runs.
- **Measured:** `WritePlansH2Test.executeRefusesACountAnswerBeforeItsWriteRuns` failed with the fix reverted (nothing
  thrown: the plan ran) and passes with it. `//core:core_tests_integration`, `//core:core_tests_server`
  and `//core:guardrails` are green.
- **The local gate** at `835eabef` (the branch head, these four landings and their test pins): `bazel test
  --lockfile_mode=error //gates:local` under `tools/postgres/as_unprivileged.sh` ran 383 of 384 tests, 381 passing,
  one skipped; the two that failed (`//datacube:upload_test`, `//engine-client:model_data_test`) fail only under that
  wrapper and pass without it.
