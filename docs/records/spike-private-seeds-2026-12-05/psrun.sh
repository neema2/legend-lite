#!/bin/bash
# usage: psrun.sh <label>  -- both corpus lanes timed with the disk cache off, then the guards
export PATH=/root/.local/bin:$PATH
L=$1; O=/tmp/claude-0/s/698947322181/scratchpad/ps/$L; rm -rf $O; mkdir -p $O
cd /home/user/legend-lite
git log --oneline -1 > $O/COMMIT
for lane in duckdb h2; do
  rm -rf bazel-bin/spec/judge_host_$lane
  s=$(date +%s)
  bazel build //spec:judge_host_$lane --disk_cache= > $O/build_$lane.log 2>&1; echo "exit=$? secs=$(( $(date +%s)-s ))" > $O/time_$lane
  cp bazel-bin/spec/judge_host_$lane/host.log $O/host_$lane.log 2>/dev/null
  cp bazel-bin/spec/judge_host_$lane/outcomes.tsv $O/outcomes_$lane.tsv 2>/dev/null
done
bazel test //core:guardrails //core:census //compatibility/test-runner:guardrails --keep_going --cache_test_results=no > $O/guards.log 2>&1; echo "exit=$?" > $O/guards_exit
for t in core/guardrails core/census compatibility/test-runner/guardrails; do mkdir -p $O/g/$t; cp bazel-testlogs/$t/test.xml bazel-testlogs/$t/test.log $O/g/$t/ 2>/dev/null; done
echo done > $O/DONE
