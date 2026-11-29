#!/bin/bash
# guards.sh <tree> [launcher=guardrails] [extra JUnitMain args]: core's guard tests run here on the TREE's sources
# (an overlay of the launcher's runfiles, overlay.py), the tree's changed main and test classes in front. The tests
# that read compiled jars (ArchitectureTest and the like) still read the build tree's and are left out by name.
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=$1; L=${2:-guardrails}; shift; shift
O=$(python3 -I $S/overlay.py core/$L $T) || exit 1
MAINO=$S/jc-main-g-$L; FAST_OUT=$MAINO bash $S/fast2.sh $T --run '|1' > $S/g-main-$L.log 2>&1 || { echo "MAIN COMPILE FAILED"; head $S/g-main-$L.log; exit 1; }
base=$(git -C /home/user/legend-lite rev-parse HEAD)
files=$( cd $T && (git diff --name-only --diff-filter=d $base -- 'core/src/test/java/*.java'; git ls-files -m -o --exclude-standard -- 'core/src/test/java/*.java') | sort -u | grep -v "SqlFnSortedTest\|ArchitectureTest\|equalitymeasure/EqualityMeasure\|equalitymeasure/PositionReport\|/edge/" )
TO=$S/jc-test-g-$L; sed -e "s#$S/jc-test#$TO#g" -e "s#$S/jc-out2#$MAINO#g" $S/tcompile.sh > $S/tcompile-g-$L.sh
tc=$(bash $S/tcompile-g-$L.sh $T $files); echo "$tc" | grep -q "error:" && { echo "TEST COMPILE FAILED"; echo "$tc" | head; exit 1; }
tag=guardrail; [ "$L" = census ] && tag=census
mkdir -p $S/tt-g-$L
( cd $T && JAVA_RUNFILES=$O TEST_SRCDIR=$O TEST_UNDECLARED_OUTPUTS_DIR=$S/tt-g-$L TEST_TMPDIR=$S/tt-g-$L XML_OUTPUT_FILE=$S/tt-g-$L/out.xml BUILD_WORKSPACE_DIRECTORY=$T /home/user/legend-lite/bazel-bin/core/$L --main_advice_classpath=$TO:$MAINO --select-package=com.legend --include-tag=$tag '--exclude-classname=.*(ArchitectureTest|SqlFnSortedTest|ConstantPool|TaggedClassesHaveATarget).*' "$@" > $S/g-$L.log 2>&1 )
grep -h "tests successful\|tests failed\|tests found\|IllegalArg" $S/g-$L.log | tr -s ' ' | tr '\n' ' '; echo
N=$(grep -n "Failures (" $S/g-$L.log | head -1 | cut -d: -f1); [ -n "$N" ] && sed -n "$N,\$p" $S/g-$L.log | grep -v "^       org.junit\|^       java.base\|^\s*\[\.\.\.\]" | cut -c1-420 | head -60
