#!/bin/bash
# run_corpus.sh <label> [lanes...]: each lane's corpus test alone (its pass not taken from a cache), its pass log kept
S=/tmp/claude-0/s/532843817493/scratchpad
export PATH=/root/.local/bin:$PATH
label=$1; shift
cd /home/user/legend-lite
mkdir -p $S/runs/$label
git log --oneline -1 > $S/runs/$label/commit.txt
for lane in "${@:-duckdb h2}"; do
  for l in $lane; do
    echo "=== $label $l $(date -u +%T)"
    # the pass is a cached build action: its outputs removed, so it runs again (the disk cache refused too)
    chmod -R u+w bazel-bin/spec/judge_host_$l 2>/dev/null; rm -rf bazel-bin/spec/judge_host_$l
    start=$(date +%s)
    bazel test --jobs=3 --local_test_jobs=2 --noremote_accept_cached --disk_cache= --test_output=errors //spec:corpus_$l > $S/runs/$label/bazel-$l.log 2>&1
    echo "exit $? wall $(( $(date +%s) - start ))s"
    cp bazel-bin/spec/judge_host_$l/host.log $S/runs/$label/host-$l.log 2>/dev/null
    cp bazel-bin/spec/judge_host_$l/*.txt $S/runs/$label/ 2>/dev/null
    for f in bazel-bin/spec/judge_host_$l/*.txt; do cp $f $S/runs/$label/$l-$(basename $f); done 2>/dev/null
    grep "\[corpus2\] pass=" $S/runs/$label/host-$l.log
    grep -E "PASSED|FAILED|NO STATUS" $S/runs/$label/bazel-$l.log | head -12
  done
done
echo "=== done $(date -u +%T)"
