#!/bin/bash
# the build's measurement chain, one Bazel command at a time
S=/tmp/claude-0/s/532843817493/scratchpad; M=$S/build/m
export PATH=/root/.local/bin:$PATH
cd /home/user/legend-lite
git log --oneline -1 > $M/commit.txt
run() { name=$1; shift; echo "=== $name $(date -u +%T)"; start=$(date +%s); "$@" > $M/$name.log 2>&1; echo "exit $? wall $(( $(date +%s) - start ))s"; grep -E "PASSED|FAILED|NO STATUS|Executed" $M/$name.log | tail -40; }
run corpus_duckdb bazel test --jobs=3 --local_test_jobs=2 --test_output=errors //spec:corpus_duckdb
cp bazel-bin/spec/judge_host_duckdb/host.log $M/corpus_duckdb.host.log; cp bazel-bin/spec/judge_host_duckdb/duckdb-fail-roster.txt $M/corpus_duckdb.fail-roster.txt 2>/dev/null
run corpus_h2 bazel test --jobs=3 --local_test_jobs=2 --test_output=errors //spec:corpus_h2
cp bazel-bin/spec/judge_host_h2/host.log $M/corpus_h2.host.log; cp bazel-bin/spec/judge_host_h2/h2-fail-roster.txt $M/corpus_h2.fail-roster.txt 2>/dev/null
run pct bazel test --jobs=3 --local_test_jobs=2 --keep_going --test_output=errors //pct:pct_duckdb //pct:pct_channel_b
run core_tests bazel test --jobs=3 --local_test_jobs=2 --keep_going --test_output=errors //core:core_tests
echo "=== chain done $(date -u +%T)"
