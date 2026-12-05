#!/bin/bash
S=/tmp/claude-0/s/532843817493/scratchpad
cd /tmp
DESIGNS="A B" $S/run_replays.sh DuckDB SQLite Postgres
DESIGNS="A B B-H2" $S/run_replays.sh H2
DESIGNS="B" SUFFIX="-ts9plain" SPIKE_FLAGS="-Dspike.ts9=plain" $S/run_replays.sh Postgres DuckDB
DESIGNS="A B" $S/run_replays.sh MariaDB MySQL
DESIGNS="A B" TIMEOUT=2700 $S/run_replays.sh ClickHouse
echo "=== round done $(date -u +%T)"
