#!/bin/bash
# jtp.sh <tree> <launcher> <--select-... args>: a real test target's run without Bazel, EVERY test file the edit tree
# changed against the build tree's commit compiled in front (the architecture tests aside: they need ArchUnit).
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=$1; L=$2; shift; shift
base=$(git -C /home/user/legend-lite rev-parse HEAD)
files=$( cd $T && (git diff --name-only --diff-filter=d $base -- 'core/src/test/java/*.java'; git ls-files -m -o --exclude-standard -- 'core/src/test/java/*.java') | sort -u | grep -v "SqlFnSortedTest\|ArchitectureTest\|equalitymeasure/EqualityMeasure\|equalitymeasure/PositionReport\|/edge/" )
MAINO=$S/jc-main-$L; FAST_OUT=$MAINO bash $S/fast2.sh $T --run '|1' > $S/jt-main-$L.log 2>&1 || { echo "MAIN COMPILE FAILED"; head -20 $S/jt-main-$L.log; exit 1; }
O=$S/jc-test-$L; rm -rf $O; mkdir -p $O
sed -e "s#$S/jc-test#$O#g" -e "s#$S/jc-out2#$MAINO#g" $S/tcompile.sh > $S/tcompile-$L.sh
tc=$(bash $S/tcompile-$L.sh $T $files); if echo "$tc" | grep -q "error:"; then echo "TEST COMPILE FAILED"; echo "$tc" | head -20; exit 1; fi
mkdir -p $S/tt-tmp-$L
cd $T && TEST_TMPDIR=$S/tt-tmp-$L XML_OUTPUT_FILE=$S/tt-tmp-$L/out.xml BUILD_WORKSPACE_DIRECTORY=$T /home/user/legend-lite/bazel-bin/core/$L --main_advice_classpath=$O:$MAINO "$@" 2>&1 | grep -v "^WARNING\|^Picked"
