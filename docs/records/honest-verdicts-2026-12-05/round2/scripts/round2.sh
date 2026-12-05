#!/bin/bash
# round 2 runs, one at a time
set -u
export PATH=/root/.local/bin:$PATH
H=/tmp/claude-0/s/698947322181/scratchpad/honest; X=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/external
E=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/execroot/_main
cd /home/user/legend-lite
bazel build //spec:spec_tests_lib //spec:claims //spec:source_tree //spec:generators //spec:imports_generator //test-runner:body_probe //compatibility/test-harness:referee_backend //core:lean_sql_baseline_lib > $H/r2_build.log 2>&1 || { echo build-failed > $H/R2_DONE; exit 1; }
# 1. corpus, t1d + t2s (t1 off: the golden compare stays loose, its 2-ULP rule intact)
C=$H/corpus_r2; rm -rf $C; mkdir -p $C/out $C/tmp $C/outputs
sed -e "s#$H/corpus_t1/#$C/#g" -e 's#-Dhonest.t1=true#-Dhonest.t1d=true -Dhonest.t2s=true#' $H/corpus_t1/params > $C/params
grep -c 'honest.t1d' $C/params > $C/flagcount
echo "cd $E && $X/rules_java++toolchains+remotejdk25_linux/bin/java @$C/params" > $C/COMMAND
(cd $E && s=$(date +%s); $X/rules_java++toolchains+remotejdk25_linux/bin/java @$C/params > $C/stdout.log 2> $C/stderr.log; echo "exit=$? secs=$(( $(date +%s)-s ))" > $C/EXIT)
# 2. PCT channel A, t5 numeric
for run in "pcta_r2_numeric|//pct:pct_duckdb|-Dhonest.t5=numeric" "chb_r2|//pct:pct_channel_b|-Dhonest.t1d=true -Dhonest.t2s=true"; do
  IFS='|' read name tgt flags <<< "$run"
  D=$H/$name; rm -rf $D; mkdir -p $D
  cmd="bazel test $tgt --cache_test_results=no --keep_going --local_test_jobs=2 --test_env=LL_ORD_COUNT=1 --test_env=JAVA_TOOL_OPTIONS=\"$flags\" --test_output=all"
  echo "$cmd" > $D/COMMAND
  eval "$cmd" > $D/run.log 2>&1; echo "exit=$?" > $D/EXIT
  for l in $(find bazel-testlogs/pct -name test.log -newer $D/COMMAND); do n=$(echo $l | sed 's#bazel-testlogs/pct/##; s#/test.log##; s#/#_#g'); cp $l $D/$n.log; x=${l%test.log}test.xml; [ -f $x ] && cp $x $D/$n.xml; done
done
echo done > $H/R2_DONE
