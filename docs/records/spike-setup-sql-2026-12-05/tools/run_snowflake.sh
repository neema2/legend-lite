#!/bin/bash
S=/tmp/claude-0/s/532843817493/scratchpad
export LEGENDLITE_PCT_CLOUD_PROPERTIES=$HOME/.legendlite/cloud-pct.properties
cd /home/user/legend-lite
for d in A B; do
  echo "=== Snowflake $d $(date -u +%T)"
  timeout 2400 env JAVA_TOOL_OPTIONS="$JAVA_TOOL_OPTIONS -Dspike.nocompare=true" bash $S/replay.sh $S/capture-duckdb.tsv $S/replay/Snowflake-$d Snowflake $d - distinct 2>&1 | grep -v "^Picked up\|WARNING\|SLF4J\|^Dec \|^INFO\|^SEVERE" | head -60
done
echo "=== done $(date -u +%T)"
