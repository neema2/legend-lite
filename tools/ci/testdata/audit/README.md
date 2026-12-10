# The audit gate's diffs (tools/ci/audit_test.py)

Written by real `git` (2.43) in a scratch repository, 2026-12-10: `commit.diff` is a commit that changes a line, adds
a line, adds a file and deletes one (`git diff HEAD~1 HEAD`); `revert.diff` is its `git revert`; `not-exact.diff` is
that revert with one change put back by hand, so it is not the exact revert.

`sql-commit.diff` (`git diff -M`) adds two lines to a SQL file, one a comment starting `--`, renames a file, makes a
script executable and adds an empty file; `sql-revert.diff` is its `git revert`; `sql-not-exact.diff` is that revert
that also deletes an unrelated `-- keep this note` line from another file (the audit of #205, 2026-12-10, M3: such
lines were read as file headers).
