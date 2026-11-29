#!/bin/bash
# abar.sh <file of bodies, one a line> [dbs]: each body under each checker with AssertBarTest's model, no Bazel
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=/home/user/ll-grid
cp $T/tools/equality-measure/positions-store-model.txt $S/store-model.keep
cp $S/assertbar-model.txt $T/tools/equality-measure/positions-store-model.txt
first=1
while IFS= read -r body; do
  [ -z "$body" ] && continue
  echo "## $body"
  if [ $first = 1 ]; then EQUALITY_DATABASES=${2:-DuckDB,H2} bash $S/fast2.sh $T --store-assert-run "$body" 2>&1 | grep "^@@\|COMPILE\|error:" | cut -c1-240; first=0
  else EQUALITY_DATABASES=${2:-DuckDB,H2} BUILD_WORKSPACE_DIRECTORY=$T /home/user/legend-lite/bazel-bin/core/equality_measure --main_advice_classpath=$S/jc-out2 --store-assert-run "$body" 2>&1 | grep "^@@" | cut -c1-240; fi
done < "$1"
cp $S/store-model.keep $T/tools/equality-measure/positions-store-model.txt
