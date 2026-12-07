# Proof of audit

The user, 2026-12-07 ~04:10Z: "You can only merge with proof of audit".

A pull request is merged only with this proof:

1. Every independent audit's report is filed here, verbatim, and named by its PR and the commit it read: `PR<n>-<kind>-audit-<sha>.md`.
2. `audit_coverage.py <repo> origin/main <head> <audited sha>...` passes on the PR's final head, and its output is filed as `PR<n>-proof.txt`. It checks every commit the PR brings that changes main code, and the PR's own merge resolutions, for an audit that covers it. A commit is covered when it is an ancestor of a commit an audit read.
3. The PR's body has an "Audits" section that names both files.

Any code written after an audit gets a narrow audit of that delta, filed here, before the proof is run again. A commit that changes only records, pins, goldens or tests is not checked, because the script counts only `*/src/main/*`.
