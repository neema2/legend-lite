# CI where Bazel judges: every job's result is Bazel's exit code (2026-12-10)

**Signed off:** the user, 2026-12-10: "Yes go"

The design is the plan the user approved with those words, `docs/records/ci-bazel-judges-2026-12-10/PLAN.md` (its
status line records them). This page is its place in `docs/designs/`, a pointer that holds no design of its own; where
the two seem to differ, the plan governs.

## The problem
CI read Bazel's console text to decide what passed, and wrapped Bazel to retry it; both could turn a real failure
green (the plan's section 1).

## The rulings it rests on
The user's, 2026-12-10, in their words: the plan's section 2.

## The approach
Bazel's exit code judges every job, and its event log only describes; known reds are a nightly quarantine no gating
job runs, normally empty; infrastructure failures are prevented by Bazel's own flags first, then a job is rerun once,
from facts alone. Each CI platform runs a suite of lanes, with a constraint only where a test cannot run, and the heavy
correctness tests run on every PR at about the same wall time (6.8); since PR 6, a PR's CI on a change to core runs
in under ten minutes (6.11, the user, 2026-12-11: "Let's do the PR to bring PR under 10 min"). In full: the plan's
sections 3, 4 and 6.

## What it will not do
The plan's sections 7 and 11.

## The proof
The plan's section 9, and the runs each PR's "As built" records.

## Tier and landing
Tier 2 (the merge flow's section 4). Its PRs from PR 6 on name this page as their design (`Design:
docs/designs/2026-12-10-ci-bazel-judges.md`, and `design=` the same in the audit's record line; PRs 1 to 5 named the
plan), and the auditor checks each against the plan. A section that records what was built or measured (an "As built",
an "As measured", a profile) changes none and needs no word of the user's (the merge flow, amended 2026-12-11: "a doc
that records needs no word"); one that departs from the plan's rulings, end state or principle, or changes what CI runs
or how it judges, amends this design and lands on the user's word (the merge flow, section 1). The plan itself, in
`docs/records/`, cannot be named: the commit status `independent audit` accepts a design only in `docs/designs/` or
`docs/decisions/` with its sign-off line, so a record line naming the plan would be refused.
