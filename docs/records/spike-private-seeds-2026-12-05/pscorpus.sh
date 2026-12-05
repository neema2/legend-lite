#!/bin/bash
# usage: pscorpus.sh <label> "<extra -D flags>"  -- builds the corpus classpath, then runs both lanes by hand
export PATH=/root/.local/bin:$PATH
L=$1; FLAGS=$2
O=/tmp/claude-0/s/698947322181/scratchpad/ps/$L; rm -rf $O; mkdir -p $O
X=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/external; E=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/execroot/_main
cd /home/user/legend-lite; git log --oneline -1 > $O/COMMIT; echo "$FLAGS" > $O/FLAGS
labels=$(sed -n '16p' bazel-bin/spec/judge_host_duckdb/judge-host.tsv-0.params | tr ':' '\n' | grep '^bazel-out/k8-fastbuild/bin/.*/lib[^/]*\.jar$' | sed -E 's#bazel-out/k8-fastbuild/bin/(.*)/lib([^/]*)\.jar#//\1:\2#' | grep -v '^//external' | sort -u)
bazel build $labels > $O/build.log 2>&1 || { echo build-failed > $O/DONE; exit 1; }
for lane in duckdb h2; do
  D=$O/$lane; mkdir -p $D $D-tmp
  sed -e "s#bazel-out/k8-fastbuild/bin/spec/judge_host_${lane}_tmp#$D-tmp#g" -e "s#bazel-out/k8-fastbuild/bin/spec/judge_host_${lane}#$D#g" \
      -e "s#^external/#$X/#" -e "s#=external/#=$X/#g" -e "s#:external/#:$X/#g" bazel-bin/spec/judge_host_$lane/judge-host.tsv-0.params > $D/params
  { head -1 $D/params; for f in $FLAGS; do echo "$f"; done; tail -n +2 $D/params; } > $D/params2
  echo "cd $E && $X/rules_java++toolchains+remotejdk25_linux/bin/java @$D/params2" > $D/COMMAND
  (cd $E && s=$(date +%s); $X/rules_java++toolchains+remotejdk25_linux/bin/java @$D/params2 > $D/stdout.log 2> $D/stderr.log; echo "exit=$? secs=$(( $(date +%s)-s ))" > $D/EXIT)
done
echo done > $O/DONE
