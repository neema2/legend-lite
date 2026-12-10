#!/bin/bash
# build_replays.sh <bin dir> <label> <database> [max tests]...: the setup replay as the unprivileged user
BIN=$1; LABEL=$2; shift 2
for spec in "$@"; do
  db=${spec%%:*}; max=${spec#*:}; [ "$max" = "$spec" ] && max=""
  out=/tmp/spike/replay-build/$LABEL/$db; mkdir -p /tmp/spike/tmp-b-$db; chmod 777 /tmp/spike/tmp-b-$db; mkdir -p /tmp/spike/replay-build; chmod 777 /tmp/spike/replay-build
  echo "=== $LABEL $db $(date -u +%T)"
  timeout 3600 setpriv --reuid=ubuntu --regid=ubuntu --init-groups env HOME=/tmp/spike/home TEST_TMPDIR=/tmp/spike/tmp-b-$db \
    $BIN/setup_replay /tmp/spike/capture-duckdb.tsv $out $db $max 2>&1 | grep -v "^Picked up\|WARNING\|SLF4J" | head -20
done
echo "=== done $LABEL $(date -u +%T)"
