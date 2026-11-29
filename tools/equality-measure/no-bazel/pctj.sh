#!/bin/bash
# pctj.sh <suite> <label> [main advice dir]: a lite-lane suite with each test's checker SQL printed (@@J lines)
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
s=$1; lab=$2; adv=$S/jc-pctdbg; [ -n "$3" ] && adv=$adv:$3
C=$(echo $s | sed 's/^./\U&/'); mkdir -p $S/tt-pctj-$lab-$s
( cd /home/user/legend-lite && TEST_TMPDIR=$S/tt-pctj-$lab-$s XML_OUTPUT_FILE=$S/tt-pctj-$lab-$s/out.xml TEST_UNDECLARED_OUTPUTS_DIR=$S/tt-pctj-$lab-$s timeout 3000 bazel-bin/pct/pct_channel_b_lite_$s --main_advice_classpath=$adv --jvm_flag=-Dpctj.dump=${PCTJ_DUMP:--} --select-class=org.finos.legend.lite.pct.channelb.ChannelB${C}Test > $S/pctj-$lab-$s.log 2>&1 )
grep -c "^@@J" $S/pctj-$lab-$s.log; grep -h "AssertionError\|tests successful" $S/pctj-$lab-$s.log | head -2 | cut -c1-200
