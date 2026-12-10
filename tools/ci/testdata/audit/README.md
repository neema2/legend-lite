# The audit gate's diffs (tools/ci/audit_test.py)

Written by real `git` (2.43) in a scratch repository, 2026-12-10: `commit.diff` is a commit that changes a line, adds
a line, adds a file and deletes one (`git diff HEAD~1 HEAD`); `revert.diff` is its `git revert`; `not-exact.diff` is
that revert with one change put back by hand, so it is not the exact revert.
