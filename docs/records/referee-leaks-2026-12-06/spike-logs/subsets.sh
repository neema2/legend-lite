#!/bin/bash
# usage: subsets.sh lane ; per-code strict runs over the tests that fired the code, plus a base subset run
cd /home/user/legend-lite; export PATH=/root/.local/bin:$PATH
S=/tmp/claude-0/s/556149567185/scratchpad; lane=$1
SPIKE_TESTS=$S/list-$lane-ALL.txt bazel run //spec:corpus_one -- $lane > $S/sub-$lane-base.log 2>&1; echo "EXIT sub base $lane $?" >> $S/runs.txt
for c in L2 L3 L4 L5 L6 L7 L8 L9 L12; do
  [ -f $S/list-$lane-$c.txt ] || continue
  SPIKE_TESTS=$S/list-$lane-$c.txt LEGEND_REFEREE_STRICT=$c bazel run //spec:corpus_one -- $lane > $S/sub-$lane-$c.log 2>&1; echo "EXIT sub $c $lane $?" >> $S/runs.txt
done
echo "SUBSETS DONE $lane" >> $S/runs.txt
