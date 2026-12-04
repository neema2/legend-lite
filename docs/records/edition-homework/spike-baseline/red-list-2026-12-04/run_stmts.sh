#!/bin/bash
export PATH=/root/.local/bin:$PATH
S=/tmp/claude-0/s/001289739549/scratchpad/lean
cd /home/user/legend-lite
for c in "$@"; do
  git checkout -q --detach $c && h=$(git rev-parse --short=8 HEAD) && python3 $S/probe_stmts.py
  bazel test //spec:lean_sql_corpus_duckdb --jobs=3 --local_test_jobs=2 --cache_test_results=no > $S/stmts-$h.bazel.log 2>&1; echo "$h exit $?"
  grep '^\[leanstmt\]' bazel-testlogs/spec/lean_sql_corpus_duckdb/test.log > $S/stmts-$h.tsv; wc -l < $S/stmts-$h.tsv
  git checkout -q -- spec/src/test/java/com/legend/rcorpus/LeanSqlCorpusTest.java
done
git checkout -q claude/spike-baseline-f4703r
