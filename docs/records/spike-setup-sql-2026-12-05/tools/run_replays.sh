#!/bin/bash
# run_replays.sh <database>...: DESIGNS (default "A B") on each, as the unprivileged user (embedded servers refuse root),
# from a copy of the binary and its runfiles (/tmp/spike/bin), so a rebuild cannot change it mid-round
for db in "$@"; do
  for d in ${DESIGNS:-A B}; do
    out=/tmp/spike/replay/$db-$d${SUFFIX:-}
    echo "=== $db $d$SUFFIX $(date -u +%T)"; mkdir -p /tmp/spike/tmp-$db-$d; chmod 777 /tmp/spike/tmp-$db-$d
    timeout ${TIMEOUT:-3600} setpriv --reuid=ubuntu --regid=ubuntu --init-groups env HOME=/tmp/spike/home \
      TEST_TMPDIR=/tmp/spike/tmp-$db-$d JAVA_TOOL_OPTIONS="$JAVA_TOOL_OPTIONS ${SPIKE_FLAGS:-}" \
      /tmp/spike/bin/spike_setup_replay /tmp/spike/capture-duckdb.tsv $out $db $d 2>&1 \
      | grep -v "^Picked up\|WARNING\|SLF4J" | head -60
  done
done
echo "=== done $(date -u +%T)"
