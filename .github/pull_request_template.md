<!-- Bazel workplan P0-15 (C4). Delete the sections that do not apply. -->

## What this closes

<!-- Workplan item IDs (P1-01, ...) and gap IDs (G-12, L:G-4, ...), or "none: not a workplan change". -->

## Proof

<!-- The proof commands from each item, with their result. Heavy proofs: name the lane (H-pct, H-browser, ...). -->

## Windows

<!-- CI green on Linux, macOS AND Windows, every Windows job included. For a "Windows proof (C2)" item, the
evidence: the Windows job or run that shows it, and the PowerShell desk lane once it exists (P5-09). A change under a .github/CODEOWNERS path always comes
through a PR. -->

## Tier and design

<!-- The merge flow (docs/decisions/merge-flow-2026-12-10.md). Tier: the highest of the PR's paths (its section 4):
2 for core/, the build, CI, the guards and the rules; 1 for other code; 0 for documents.
Design: docs/designs/<file>.md, signed off by the user; docs/decisions/<file>.md for a ruling (its own design); or
none:<kind>, the kind one of fix, test, refactor, revert, bump, docs. A PR adding a design or a ruling, or amending one,
carries the user's sign-off line and lands on the user's word. -->

Tier:
Design:

## Independent review

<!-- An audit from tools/ci/AUDIT_BRIEF.md at an effort proportional to the change (at most the tier's), by an agent or
a person who wrote none of it. Its
report is posted on the PR as a comment starting with its record line:
independent-audit sha=<head> tier=<n> effort=<e> verdict=pass design=<docs/designs/....md|docs/decisions/....md|none:<kind>>
A new push needs a new record for its sha (the fix's diff alone, re-audited with the earlier reports), unless every
commit since the last record is Markdown outside the rules or a clean merge of main: the gate carries that record. -->
