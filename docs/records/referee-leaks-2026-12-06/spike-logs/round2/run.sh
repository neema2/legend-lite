#!/bin/bash
cd /home/user/legend-lite; export PATH=/root/.local/bin:$PATH; S=/tmp/claude-0/s/556149567185/scratchpad/r2
for lane in duckdb h2; do
  bazel run //spec:corpus_one -- $lane > $S/base-$lane.log 2>&1; echo "EXIT base $lane $?" >> $S/runs.txt
  for c in L4a L4n; do LEGEND_REFEREE_STRICT=$c bazel run //spec:corpus_one -- $lane > $S/strict-$c-$lane.log 2>&1; echo "EXIT $c $lane $?" >> $S/runs.txt; done
  for i in 1 2 3 4 5; do LEGEND_REFEREE_STRICT=L9 bazel run //spec:corpus_one -- $lane > $S/strict-L9-$i-$lane.log 2>&1; echo "EXIT L9-$i $lane $?" >> $S/runs.txt; done
done
echo ALLDONE >> $S/runs.txt
