# Designs: signed off before the work starts

The merge flow (`docs/decisions/merge-flow-2026-12-10.md`, section 1): work that adds a mechanism or a contract,
changes what the product means, adds a difference from upstream, changes CI or landing policy, changes a ruling, or is
a big refactor starts from a design the user has signed off. This folder holds them, one file each, named `<date>-<slug>.md`.

A design is one page. It is not a plan of record and not a progress log: those live in `docs/records/`. A ruling
(`docs/decisions/`) is its own design and carries the same sign-off line. A PR adding a design or a ruling, or amending
one, lands on the user's word; its sign-off line, `**Signed off:** the user, <date>: "<their words>"`, goes in before
its last audit, and nothing else in that place ("Not yet signed off.") counts as one.

```markdown
# <What it does, in one line> (<date>)

**Signed off:** the user, <date>: "<their words approving it>"   <- added only when the user approves; until then
                                                                    "Not yet signed off."

## The problem
What is wrong or missing, with evidence (a run, a test, a measurement), not a guess.

## The rulings it rests on
The rules and the user's words it follows (`AGENTS.md`, `docs/decisions/`), and any it would change.

## The approach
What it builds, in the fewest mechanisms. For each new mechanism: why the existing ones cannot do it.

## What it will not do
The scope's edges, and the obvious extensions left out on purpose.

## The proof
Which runs and tests will show it works, before any audit reads it.

## Tier and landing
Its tier (the merge flow's section 3), the PRs it lands in, and what each needs (`run-heavy`, a trial night, ...).
```

A PR implementing a design names it (`Design: docs/designs/<file>.md`); the auditor checks the PR against it, and
anything the work must do differently is an escalation to the user, never a quiet change.
