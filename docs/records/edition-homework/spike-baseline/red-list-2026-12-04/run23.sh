#!/bin/bash
export PATH=/root/.local/bin:$PATH
S=/tmp/claude-0/s/001289739549/scratchpad/red
cd /home/user/legend-lite
for c in "$@"; do
  git checkout -q --detach $c && h=$(git rev-parse --short=8 HEAD) && python3 $S/probe23.py || { echo "$c probe failed"; git checkout -q -- core; continue; }
  bazel test //core:lean_sql_baseline_test //core:cast_case_census_test --jobs=3 --local_test_jobs=2 --cache_test_results=no --test_output=errors > $S/$h.bazel.log 2>&1; echo "$h exit $?"
  grep -a '^\[letstmt\]' bazel-testlogs/core/lean_sql_baseline_test/test.log > $S/let-$h.tsv; grep -a "^\[letref\]" bazel-testlogs/core/lean_sql_baseline_test/test.log > $S/letref-$h.tsv
  grep -a '^\[ccc\]' bazel-testlogs/core/cast_case_census_test/test.log > $S/ccc-$h.tsv
  cp bazel-testlogs/core/lean_sql_baseline_test/test.log $S/$h.lean.log; cp bazel-testlogs/core/cast_case_census_test/test.log $S/$h.ccc.log
  wc -l $S/let-$h.tsv $S/ccc-$h.tsv
  git checkout -q -- core
done
git checkout -q claude/spike-baseline-f4703r
