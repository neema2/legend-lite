#!/bin/bash
# Postgres's list-rendering overflow (main's own): every debugPrint test tried alone on main; then main and the engine
# form, with every overflowing test left out of both.
S=/tmp/claude-0/s/532843817493/scratchpad; M=$S/build/ef2; mkdir -p $M
export PATH=/root/.local/bin:$PATH
cd /home/user/legend-lite
E=$S/runs/capture-duckdb/corpus2-elapsed.txt
corpus() { # <label> <tests file> <flag or empty>
  d=/tmp/spike/pgcorpus/$1; rm -rf $d; mkdir -p $d; chmod 777 $d; chmod 644 $2
  bazel run --jobs=3 --run_under="env TEST_TMPDIR=$d HOME=$d $PWD/tools/postgres/as_unprivileged.sh ubuntu" //spec:corpus_on_postgres -- $3 postgres $2 > $M/corpus_postgres.$1.log 2>&1
}
git checkout -q 837c14a5 || exit 1
echo "=== on $(git log --oneline -1 | cut -c1-12) $(date -u +%T)"
: > /tmp/spike/oom/overflow.txt
for t in $(cut -f2 $E | grep "::debugPrint::"); do
  echo "$t" > /tmp/spike/oom/t.txt
  corpus probe /tmp/spike/oom/t.txt ""
  if grep -aq OutOfMemory $M/corpus_postgres.probe.log; then echo "$t" >> /tmp/spike/oom/overflow.txt; echo "OOM $t"; else echo "ok  $t: $(grep -a 'corpus2\] \(PASS\|FAIL\)' $M/corpus_postgres.probe.log | cut -c1-140)"; fi
done
cut -f2 $E | grep -vxF -f /tmp/spike/oom/overflow.txt > /tmp/spike/oom/all-but-overflow.txt
echo "=== left out $(wc -l < /tmp/spike/oom/overflow.txt); running $(wc -l < /tmp/spike/oom/all-but-overflow.txt)"
echo "=== corpus main $(date -u +%T)"
corpus main /tmp/spike/oom/all-but-overflow.txt ""
grep -a "corpus2\] pass=\|OutOfMemory" $M/corpus_postgres.main.log | head -2
git checkout -q claude/build-setup-sql-f4703r || exit 1
git apply $S/value-form.diff || { echo "apply failed"; exit 1; }
echo "=== corpus engine $(date -u +%T)"
corpus engine /tmp/spike/oom/all-but-overflow.txt --jvm_flag=-Dlegend.valueform=engine
grep -a "corpus2\] pass=\|OutOfMemory" $M/corpus_postgres.engine.log | head -2
git apply -R $S/value-form.diff && echo "=== reverted; $(git status --short | wc -l) changes left"
echo "=== done ef2 $(date -u +%T)"
