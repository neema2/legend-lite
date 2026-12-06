#!/bin/bash
# The final commit's measurement, one Bazel command at a time; then main's SQLite lanes for the test-by-test comparison.
S=/tmp/claude-0/s/532843817493/scratchpad; M=$S/build/final; mkdir -p $M
export PATH=/root/.local/bin:$PATH
cd /home/user/legend-lite
BRANCH=claude/build-setup-sql-f4703r
git log --oneline -1 > $M/commit.txt
run() { name=$1; shift; echo "=== $name $(date -u +%T)"; "$@" > $M/$name.log 2>&1; echo "exit $?"; grep -E "PASSED|FAILED|NO STATUS|Executed" $M/$name.log | tail -30; }
keep_logs() { # <label> <bazel testlogs subdir glob>
  mkdir -p $M/$1; for d in $(ls -d bazel-testlogs/pct/$2 2>/dev/null); do cp $d/test.log $M/$1/$(basename $d).log 2>/dev/null; done; }
run guards bazel test --jobs=3 --local_test_jobs=2 --keep_going --test_output=errors //core:core_tests //core:guardrails //test-runner:guardrails //compatibility/test-runner:guardrails //test-runner:runner_tests_testplan
grep -o "expected: <count[^>]*> but was: <[^>]*>" bazel-testlogs/compatibility/test-runner/guardrails/test.log
mkdir -p $M/contract && cp bazel-testlogs/compatibility/test-runner/guardrails/test.outputs/core-contract-*.txt $M/contract/
run corpus_duckdb bazel test --jobs=3 --local_test_jobs=2 --test_output=errors //spec:corpus_duckdb
cp bazel-bin/spec/judge_host_duckdb/host.log $M/corpus_duckdb.host.log 2>/dev/null
run corpus_h2 bazel test --jobs=3 --local_test_jobs=2 --test_output=errors //spec:corpus_h2
cp bazel-bin/spec/judge_host_h2/host.log $M/corpus_h2.host.log 2>/dev/null
grep -a "corpus2\] pass=" $M/corpus_duckdb.host.log $M/corpus_h2.host.log
run pct bazel test --jobs=3 --local_test_jobs=2 --keep_going --test_output=errors //pct:pct_duckdb //pct:pct_channel_b
run sqlite_build bazel test --jobs=3 --local_test_jobs=2 --keep_going --test_output=errors --cache_test_results=no //pct:pct_sqlite //pct:pct_channel_b_sqlite
keep_logs sqlite_build '*sqlite*'
d=/tmp/spike/pgcorpus/final; rm -rf $d; mkdir -p $d; chmod 777 $d
echo "=== corpus_on_postgres $(date -u +%T)"
bazel run --jobs=3 --run_under="env TEST_TMPDIR=$d HOME=$d $PWD/tools/postgres/as_unprivileged.sh ubuntu" //spec:corpus_on_postgres -- postgres /tmp/spike/oom/all-but-overflow.txt > $M/corpus_on_postgres.log 2>&1
grep -a "corpus2\] pass=\|OutOfMemory" $M/corpus_on_postgres.log | head -2
echo "=== replays $(date -u +%T)"
bazel build --jobs=3 //pct:setup_replay > $M/replay_build.log 2>&1
rm -rf /tmp/spike/bin10 && mkdir -p /tmp/spike/bin10 && cp -rL bazel-bin/pct/setup_replay bazel-bin/pct/setup_replay.runfiles /tmp/spike/bin10/ 2>/dev/null; chmod -R o+rX /tmp/spike/bin10
for db in Postgres MariaDB MySQL; do
  out=/tmp/spike/replay-build/final3/$db; mkdir -p /tmp/spike/replay-build/final3 /tmp/spike/tmp-f3-$db; chmod 777 /tmp/spike/replay-build/final3 /tmp/spike/tmp-f3-$db
  (cd /tmp && timeout 3600 setpriv --reuid=ubuntu --regid=ubuntu --init-groups env HOME=/tmp/spike/home TEST_TMPDIR=/tmp/spike/tmp-f3-$db \
    /tmp/spike/bin10/setup_replay /tmp/spike/capture-duckdb.tsv $out $db > $M/replay.$db.log 2>&1)
  echo "$db: $(sed -n 2,3p $out/summary.txt | tr '\n' ' ')"
done
echo "=== main's SQLite lanes $(date -u +%T)"
git checkout -q 837c14a5 || { echo "checkout failed"; exit 1; }
run sqlite_main bazel test --jobs=3 --local_test_jobs=2 --keep_going --test_output=errors --cache_test_results=no //pct:pct_sqlite //pct:pct_channel_b_sqlite
keep_logs sqlite_main '*sqlite*'
git checkout -q $BRANCH
echo "=== done final $(date -u +%T) back on $(git log --oneline -1 | cut -c1-12)"
