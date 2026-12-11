# CI where Bazel judges: every job's result is Bazel's exit code (2026-12-10)

**Signed off:** the user, 2026-12-10: "Yes go"

The design of record is the plan, `docs/records/ci-bazel-judges-2026-12-10/PLAN.md`, which the user approved on
2026-12-10 with the words above (its status line records them). This page only gives that plan a place in
`docs/designs/`; it restates the plan in brief below and changes nothing in it. Where the two seem to differ, the plan
governs.

## What the plan does

CI read Bazel's console text to decide what passed, and wrapped Bazel to retry it; both could turn a real failure green
(the plan's section 1). The plan makes Bazel's exit code every job's result, Bazel's event log only describing (the
job's summary, the night's report); makes the known reds suites that no gating job runs, a nightly quarantine normally
empty; retries a flaky test and reports every one; prevents infrastructure failures by Bazel's own flags first, then
reruns a job once from facts alone; and decides where tests run by Bazel's constraints, not CI's filters. Its rulings,
with the user's words, are its section 2; its design, section 6; its order of PRs, section 10.

## Why this page

The merge flow (`docs/decisions/merge-flow-2026-12-10.md`, section 1) puts a design in `docs/designs/`, and the commit
status `independent audit` (`tools/ci/audit_gate.py`) accepts a design only there or in `docs/decisions/`, with its
sign-off line. The plan was written in `docs/records/` before this folder held designs, so a record line naming it was
refused. A PR of this program names this page (`Design: docs/designs/2026-12-10-ci-bazel-judges.md`, and `design=`
the same in its audit's record line); its auditor checks the PR against the plan.

## Tier and landing

Tier 2 (the merge flow's section 4: `docs/designs/`). A PR adding a design lands on the user's word.
