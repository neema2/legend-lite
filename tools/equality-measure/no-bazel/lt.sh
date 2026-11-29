#!/bin/bash
# lt.sh <tree> <label> <bazel-bin launcher, e.g. pct/pct_duckdb_grammar>...: built test launchers run here with the
# tree's changed MAIN classes in front (their own tests and data as built at the landed commit), one after another.
# Each launcher's Bazel `select`/args are read from its BUILD target by name where it needs them (PCT suites below).
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=$1; L=$2; shift; shift
MAINO=$S/jc-main-lt-$L; FAST_OUT=$MAINO bash $S/fast2.sh $T --run '|1' > $S/lt-main-$L.log 2>&1 || { echo "MAIN COMPILE FAILED"; head -20 $S/lt-main-$L.log; exit 1; }
for t in "$@"; do
  n=$(basename $t); mkdir -p $S/tt-lt-$L-$n
  cap() { echo "$1" | sed 's/^./\U&/'; }
  case "$n" in
    pct_channel_b_*) s=${n##*_}; sel="--select-class=org.finos.legend.lite.pct.channelb.ChannelB$(cap $s)Test";;
    pct_duckdb_lite_*) s=${n##*_}; sel="--select-class=org.finos.legend.lite.pct.Test_LegendLite_LiteRules_$(cap $s)Functions_PCT";;
    pct_h2_*) s=${n##*_}; sel="--select-class=org.finos.legend.lite.pct.Test_LegendLite_H2_$(cap $s)Functions_PCT";;
    pct_duckdb_*) s=${n##*_}; sel="--select-class=org.finos.legend.lite.pct.Test_LegendLite_$(cap $s)Functions_PCT";;
    *) sel="";;
  esac
  be=""; case "$n" in pct_h2_*) be=h2;; esac
  ( cd $T && [ -n "$be" ] && export LEGENDLITE_PCT_BACKEND=$be; cd $T && TEST_UNDECLARED_OUTPUTS_DIR=$S/tt-lt-$L-$n TEST_TMPDIR=$S/tt-lt-$L-$n XML_OUTPUT_FILE=$S/tt-lt-$L-$n/out.xml BUILD_WORKSPACE_DIRECTORY=$T timeout 3000 /home/user/legend-lite/bazel-bin/$t --main_advice_classpath=$S/res-ratchets:$MAINO $sel > $S/lt-$L-$n.log 2>&1 )
  echo "== $n: $(grep -h 'tests successful\|tests failed\|IllegalArgument' $S/lt-$L-$n.log | tr -s ' ' | tr '\n' ' ')"
done
