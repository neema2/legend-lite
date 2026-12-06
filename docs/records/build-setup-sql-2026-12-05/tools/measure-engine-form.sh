#!/bin/bash
# The engine form of S181 (the user's ruling of 2026-12-05, item 7; MEASURED, NOT LANDED), against main, with the test
# that overflows Postgres's list rendering on main (debugPrint::testSomeAST_thenIsWrapped) left out of both.
S=/tmp/claude-0/s/532843817493/scratchpad; M=$S/build/ef; mkdir -p $M
export PATH=/root/.local/bin:$PATH
cd /home/user/legend-lite
OOM=meta::relational::functions::sqlQueryToString::debugPrint::testSomeAST_thenIsWrapped
cut -f2 $S/runs/capture-duckdb/corpus2-elapsed.txt | grep -vx "$OOM" > /tmp/spike/oom/all-but-oom.txt; chmod 644 /tmp/spike/oom/all-but-oom.txt
echo "tests $(wc -l < /tmp/spike/oom/all-but-oom.txt)"
git checkout -- core/src/main/java/com/legend/setup/RowLoad.java core/src/main/java/com/legend/sql/dialect/MariaDb.java \
  core/src/main/java/com/legend/sql/dialect/Postgres.java core/src/main/java/com/legend/sql/dialect/SqlDialect.java \
  pct/setup_replay/SetupReplay.java test-runner/src/main/java/com/legend/testplan/EffectPlanner.java \
  test-runner/src/main/java/com/legend/testplan/ForeignSql.java test-runner/src/main/java/com/legend/testplan/TestKinds.java
git apply $S/value-form.diff || { echo "apply failed"; exit 1; }
echo "=== build $(date -u +%T)"
bazel build --jobs=3 //spec:corpus_on_postgres //pct:setup_replay > $M/build.log 2>&1 || { echo "build failed"; tail -30 $M/build.log; exit 1; }
rm -rf /tmp/spike/bin9 && mkdir -p /tmp/spike/bin9 && cp -rL bazel-bin/pct/setup_replay bazel-bin/pct/setup_replay.runfiles /tmp/spike/bin9/ 2>/dev/null; chmod -R o+rX /tmp/spike/bin9
corpus() { # <label> <flag or empty>
  d=/tmp/spike/pgcorpus/$1; rm -rf $d; mkdir -p $d; chmod 777 $d
  echo "=== corpus postgres $1 $(date -u +%T)"
  bazel run --jobs=3 --run_under="env TEST_TMPDIR=$d HOME=$d $PWD/tools/postgres/as_unprivileged.sh ubuntu" //spec:corpus_on_postgres -- $2 postgres /tmp/spike/oom/all-but-oom.txt > $M/corpus_postgres.$1.log 2>&1
  grep -a "corpus2\] pass=\|OutOfMemory" $M/corpus_postgres.$1.log | head -2
}
corpus engine --jvm_flag=-Dlegend.valueform=engine
corpus value-lite ""
for db in Postgres MariaDB MySQL; do
  out=/tmp/spike/replay-build/ef-engine/$db; mkdir -p /tmp/spike/replay-build/ef-engine /tmp/spike/tmp-ef-$db; chmod 777 /tmp/spike/replay-build/ef-engine /tmp/spike/tmp-ef-$db
  echo "=== replay engine $db $(date -u +%T)"
  (cd /tmp && timeout 3600 setpriv --reuid=ubuntu --regid=ubuntu --init-groups env HOME=/tmp/spike/home TEST_TMPDIR=/tmp/spike/tmp-ef-$db \
    /tmp/spike/bin9/setup_replay --jvm_flag=-Dlegend.valueform=engine /tmp/spike/capture-duckdb.tsv $out $db > $M/replay.engine.$db.log 2>&1)
  sed -n 2,3p $out/summary.txt
done
git apply -R $S/value-form.diff && echo "=== reverted; $(git status --short | wc -l) changes left"
git checkout -q 837c14a5 && corpus main "" ; git checkout -q claude/build-setup-sql-f4703r
corpus build ""
echo "=== done ef $(date -u +%T) on $(git log --oneline -1 | cut -c1-12)"
