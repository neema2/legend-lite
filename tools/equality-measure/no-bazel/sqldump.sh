#!/bin/bash
# sqldump.sh <tree> <out dir>: the product's SQL for every query of the lean-SQL sets, per database, WITHOUT Bazel
# (SqlDump through the lean-SQL test's launcher, the edit tree's changed classes in front). sql.tsv in <out dir>.
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=$1; OUT=$2; mkdir -p $OUT
MAINO=$S/jc-main-dump-$(basename $T); FAST_OUT=$MAINO bash $S/fast2.sh $T --run '|1' > $OUT/main-compile.log 2>&1 || { echo "MAIN COMPILE FAILED"; head -20 $OUT/main-compile.log; exit 1; }
O=$S/jc-dump-$(basename $T); sed -e "s#$S/jc-test#$O#g" -e "s#$S/jc-out2#$MAINO#g" $S/tcompile.sh > $S/tcompile-dump.sh
tc=$(bash $S/tcompile-dump.sh /home/user/ll-grid core/src/test/java/com/legend/equalitymeasure/SqlDump.java); echo "$tc" | grep -q "error:" && { echo "DUMP COMPILE FAILED"; echo "$tc" | head; exit 1; }
cd $T && JAVABIN=$S/javabin-swap.sh SWAP_MAIN=com.legend.equalitymeasure.SqlDump SWAP_ARGS="/home/user/ll-grid/core/src/test/resources/lean-sql
$OUT" TEST_TMPDIR=$OUT BUILD_WORKSPACE_DIRECTORY=$T /home/user/legend-lite/bazel-bin/core/lean_sql_baseline_test --main_advice_classpath=$O:$MAINO --jvm_flag=-Xmx3g > $OUT/dump.log 2>&1
ls -la $OUT/sql.tsv 2>&1 | cut -c20-120; tail -3 $OUT/dump.log | cut -c1-300
