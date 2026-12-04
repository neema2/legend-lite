#!/bin/bash
export PATH=/root/.local/bin:$PATH
S=/tmp/claude-0/s/001289739549/scratchpad/red
U="--strategy=TestRunner=standalone --run_under=$S/u/as_unprivileged.sh ubuntu"
cd /home/user/legend-lite
git checkout -q --detach 46a364e6
T="//core:cypher_parity_postgres_test //core:iq_parity_postgres_test //core:is_numeric_probe_test //core:postgres_arm_test //core:pure_meaning_postgres_test //core:relation_to_one_postgres_test //core:sql_island_postgres_test //core:sql_parity_postgres_test //core:store_writes_postgres_test //core:ts_documents_postgres_test //core:ts_island_postgres_test //core:ts_replay_postgres_test //core:window_read_through_a_list_postgres_test //compatibility/test-runner:data_delivery_matrix_postgres_test //pct:pct_postgres_essential //pct:pct_postgres_grammar //pct:pct_postgres_relation //pct:pct_postgres_standard //pct:pct_postgres_unclassified //warehouse:postgres_live //warehouse:postgres_live_native //datacube:verify_app_test"
bazel test $T --keep_going --jobs=3 --local_test_jobs=2 --cache_test_results=no --test_timeout=3600 "--strategy=TestRunner=standalone" "--run_under=$S/u/as_unprivileged.sh ubuntu" > $S/item5-main.log 2>&1; echo "main exit $?"
for t in //datacube:stress_markets_test //datacube:timeseries_ts_parity_test; do
  n=$(echo $t | tr '/:' '__')
  bazel test $t --jobs=3 --local_test_jobs=1 --cache_test_results=no --test_timeout=3600 "--strategy=TestRunner=standalone" "--run_under=$S/u/as_unprivileged.sh ubuntu" > $S/item5-$n.log 2>&1; echo "$t exit $?"
done
mkdir -p $S/item5-logs
for t in $T //datacube:stress_markets_test //datacube:timeseries_ts_parity_test; do p=${t#//}; p=${p/://}; cp bazel-testlogs/$p/test.log $S/item5-logs/$(echo $t | tr '/:' '__').log 2>/dev/null; done
git checkout -q claude/spike-baseline-f4703r
