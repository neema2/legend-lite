#!/bin/bash
# The value-level and marked-tables forms of S181 (MEASURED, NOT LANDED): applied to the tree, built, measured, reverted.
S=/tmp/claude-0/s/532843817493/scratchpad; M=$S/build/vf; mkdir -p $M
export PATH=/root/.local/bin:$PATH
cd /home/user/legend-lite
git apply $S/value-form.diff || { echo "apply failed"; exit 1; }
echo "=== build $(date -u +%T)"
bazel build --jobs=3 //spec:corpus_on_postgres //pct:setup_replay > $M/build.log 2>&1 || { echo "build failed"; tail -30 $M/build.log; git apply -R $S/value-form.diff; exit 1; }
rm -rf /tmp/spike/bin8 && mkdir -p /tmp/spike/bin8 && cp -rL bazel-bin/pct/setup_replay bazel-bin/pct/setup_replay.runfiles /tmp/spike/bin8/ 2>/dev/null; chmod -R o+rX /tmp/spike/bin8
for form in value marks; do
  flag=""; [ $form = marks ] && flag="--jvm_flag=-Dlegend.valueform=marks"
  d=/tmp/spike/pgcorpus/$form; rm -rf $d; mkdir -p $d; chmod 777 $d
  echo "=== corpus postgres $form $(date -u +%T)"
  bazel run --jobs=3 --run_under="env TEST_TMPDIR=$d HOME=$d $PWD/tools/postgres/as_unprivileged.sh ubuntu" //spec:corpus_on_postgres -- $flag postgres > $M/corpus_postgres.$form.log 2>&1
  grep -a "corpus2\] pass=" $M/corpus_postgres.$form.log
done
for form in value marks; do
  flag=""; [ $form = marks ] && flag="--jvm_flag=-Dlegend.valueform=marks"
  for db in Postgres MariaDB MySQL; do
    out=/tmp/spike/replay-build/vf-$form/$db; mkdir -p /tmp/spike/replay-build/vf-$form /tmp/spike/tmp-vf-$db; chmod 777 /tmp/spike/replay-build/vf-$form /tmp/spike/tmp-vf-$db
    echo "=== replay $form $db $(date -u +%T)"
    (cd /tmp && timeout 3600 setpriv --reuid=ubuntu --regid=ubuntu --init-groups env HOME=/tmp/spike/home TEST_TMPDIR=/tmp/spike/tmp-vf-$db \
      /tmp/spike/bin8/setup_replay $flag /tmp/spike/capture-duckdb.tsv $out $db > $M/replay.$form.$db.log 2>&1)
    sed -n 2,3p $out/summary.txt
  done
done
git apply -R $S/value-form.diff && echo "=== reverted $(git status --short | wc -l) changes left"
echo "=== done vf $(date -u +%T)"
