#!/bin/bash
# regen-lean.sh <tree>: the lean-SQL size baseline and the cast-and-case census regenerated WITHOUT Bazel, by the
# generators' own main classes (the lean-SQL test's launcher, the tree's changed classes in front); they write into
# the tree's core/src/test/resources/lean-sql.
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=$1
MAINO=$S/jc-main-regen; FAST_OUT=$MAINO bash $S/fast2.sh $T --run '|1' > $S/regen-main.log 2>&1 || { echo "MAIN COMPILE FAILED"; head -20 $S/regen-main.log; exit 1; }
for main in com.legend.leansql.LeanSqlBaseline com.legend.leansql.CastCaseCensus; do
  ( cd $T && JAVABIN=$S/javabin-swap.sh SWAP_MAIN=$main SWAP_ARGS="" TEST_TMPDIR=$S/tt-regen BUILD_WORKSPACE_DIRECTORY=$T /home/user/legend-lite/bazel-bin/core/lean_sql_baseline_test --main_advice_classpath=$MAINO --jvm_flag=-Xmx3g 2>&1 | grep -v "^WARNING\|^Picked" | tail -30 | cut -c1-200 )
done
cd $T && git status --short core/src/test/resources/lean-sql
