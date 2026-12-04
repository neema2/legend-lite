#!/bin/bash
# usage: run.sh <commit> <lanes...>
export PATH=/root/.local/bin:$PATH
S=/tmp/claude-0/s/001289739549/scratchpad/lean
cd /home/user/legend-lite
c=$1; shift
git checkout -q --detach $c && h=$(git rev-parse --short=8 HEAD) && python3 $S/probe.py && python3 $S/probe_door.py
for l in "$@"; do
  bazel test //spec:lean_sql_corpus_$l --jobs=3 --local_test_jobs=2 --cache_test_results=no > $S/door-$h-$l.bazel.log 2>&1; echo "$h $l exit $?"
  cp bazel-testlogs/spec/lean_sql_corpus_$l/test.log $S/door-$h-$l.test.log
  grep '^\[leanrefused\]' $S/door-$h-$l.test.log > $S/door-$h-$l.refused.tsv; wc -l < $S/door-$h-$l.refused.tsv
done
git checkout -q -- spec/src/test/java/com/legend/rcorpus/LeanSqlCorpusTest.java
git checkout -q claude/spike-baseline-f4703r; git status --short | head -3
