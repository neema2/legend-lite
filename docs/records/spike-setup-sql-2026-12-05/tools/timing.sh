#!/bin/bash
# the timing round, nothing else running: each design's lanes, the baseline first and last
S=/tmp/claude-0/s/532843817493/scratchpad
cd /home/user/legend-lite
run() { git checkout -q $1 && $S/run_corpus.sh $2 ${@:3}; }
run 12c16a57 t-baseline1 duckdb h2
run spike-a-tmp t-A duckdb h2
run 8645f1ab t-B duckdb h2
run claude/spike-setup-sql-f4703r t-B-H2 h2
run 12c16a57 t-baseline2 duckdb h2
git checkout -q claude/spike-setup-sql-f4703r
echo "=== timing done $(date -u +%T)"
