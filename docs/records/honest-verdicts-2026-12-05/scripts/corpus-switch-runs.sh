#!/bin/bash
H=/tmp/claude-0/s/698947322181/scratchpad/honest; X=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/external
E=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/execroot/_main
for sw in t1 t2 t3 t4; do
  C=$H/corpus_$sw; rm -rf $C/out $C/tmp $C/outputs; mkdir -p $C/out $C/tmp $C/outputs; rm -f $C/EXIT

  echo "cd $E && $X/rules_java++toolchains+remotejdk25_linux/bin/java @$C/params" > $C/COMMAND
  (cd $E && s=$(date +%s); $X/rules_java++toolchains+remotejdk25_linux/bin/java @$C/params > $C/stdout.log 2> $C/stderr.log; echo "exit=$? secs=$(( $(date +%s)-s ))" > $C/EXIT)
done
echo DONE > $H/CORPUS2_DONE
