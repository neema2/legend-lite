#!/bin/bash
# jt.sh <tree> <launcher under bazel-bin/core> <Class#method or Class> [test files to compile...]
# A REAL test class run without Bazel: the build tree's test launcher, with the edit tree's changed main classes
# (the fast loop's, recompiled here) and the named test files compiled in front.
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=$1; L=$2; SEL=$3; shift; shift; shift
bash $S/fast2.sh $T --run '|1' > $S/jt-main.log 2>&1 || { echo "MAIN COMPILE FAILED"; cat $S/jt-main.log | head -20; exit 1; }
[ $# -gt 0 ] && bash $S/tcompile.sh $T "$@" | grep -v "^test compile" 
mkdir -p $S/tt-tmp
case "$SEL" in *'#'*) A="--select-method=$SEL";; *) A="--select-class=$SEL";; esac
cd $T && TEST_TMPDIR=$S/tt-tmp XML_OUTPUT_FILE=$S/tt-tmp/out.xml BUILD_WORKSPACE_DIRECTORY=$T /home/user/legend-lite/bazel-bin/core/$L --main_advice_classpath=$S/jc-test:$S/jc-out2 $A 2>&1 | grep -v "^WARNING\|^Picked"
