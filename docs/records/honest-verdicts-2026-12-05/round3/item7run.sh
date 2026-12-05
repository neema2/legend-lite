#!/bin/bash
export PATH=/root/.local/bin:$PATH
H=/tmp/claude-0/s/698947322181/scratchpad/honest; W=/tmp/claude-0/s/698947322181/scratchpad/work
X=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/external; E=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/execroot/_main
cd /home/user/legend-lite
bazel build //spec:spec_tests_lib > $H/i7_build.log 2>&1 || { echo build-failed > $H/I7_DONE; exit 1; }
C=$H/corpus_i7; rm -rf $C; mkdir -p $C/out $C/tmp $C/outputs
sed -e "s#$H/corpus_t1/#$C/#g" -e "s#-Dhonest.t1=true#-Dhonest.t3=true -Dscratch.seeds=$W/item7.seeds#" $H/corpus_t1/params > $C/params
echo "cd $E && $X/rules_java++toolchains+remotejdk25_linux/bin/java @$C/params" > $C/COMMAND
(cd $E && $X/rules_java++toolchains+remotejdk25_linux/bin/java @$C/params > $C/stdout.log 2> $C/stderr.log; echo "exit=$?" > $C/EXIT)
echo done > $H/I7_DONE
