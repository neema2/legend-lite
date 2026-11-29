#!/bin/bash
# lean.sh <tree> <label>: the lean-SQL pin test (CI's) run here against the LANDED baseline, the tree's classes in front
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=$1; L=$2
MAINO=$S/jc-main-lean-$L; FAST_OUT=$MAINO bash $S/fast2.sh $T --run '|1' > $S/lean-main-$L.log 2>&1 || { echo "MAIN COMPILE FAILED"; head -20 $S/lean-main-$L.log; exit 1; }
mkdir -p $S/tt-lean-$L
cd $T && TEST_TMPDIR=$S/tt-lean-$L XML_OUTPUT_FILE=$S/tt-lean-$L/out.xml BUILD_WORKSPACE_DIRECTORY=$T /home/user/legend-lite/bazel-bin/core/lean_sql_baseline_test --main_advice_classpath=$MAINO --jvm_flag=-Xmx3g --select-class=com.legend.leansql.LeanSqlBaselineTest > $S/lean-$L.log 2>&1
grep -c "GREW" $S/lean-$L.log; grep "tests successful\|tests failed" $S/lean-$L.log
