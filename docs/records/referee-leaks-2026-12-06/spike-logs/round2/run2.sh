#!/bin/bash
cd /home/user/legend-lite; export PATH=/root/.local/bin:$PATH; S=/tmp/claude-0/s/556149567185/scratchpad/r2
for lane in duckdb h2; do
  bazel run //spec:corpus_one -- $lane > $S/base3-$lane.log 2>&1; echo "EXIT base3 $lane $?" >> $S/runs.txt
  SPIKE_TESTS=$S/list-L8page.txt LEGEND_REFEREE_STRICT=L8 bazel run //spec:corpus_one -- $lane > $S/strict-L8page-$lane.log 2>&1; echo "EXIT L8page $lane $?" >> $S/runs.txt
done
echo ALLDONE2 >> $S/runs.txt
