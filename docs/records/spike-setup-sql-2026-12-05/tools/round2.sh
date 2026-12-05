#!/bin/bash
# ClickHouse on the first 60 tests in capture order (a full replay ran past 11 minutes for one design)
S=/tmp/claude-0/s/532843817493/scratchpad
cd /tmp
for d in A B; do
  out=/tmp/spike/replay/ClickHouse-$d-first60
  echo "=== ClickHouse $d first60 $(date -u +%T)"; mkdir -p /tmp/spike/tmp-ch-$d; chmod 777 /tmp/spike/tmp-ch-$d
  timeout 2400 setpriv --reuid=ubuntu --regid=ubuntu --init-groups env HOME=/tmp/spike/home TEST_TMPDIR=/tmp/spike/tmp-ch-$d \
    /tmp/spike/bin/spike_setup_replay /tmp/spike/capture-duckdb.tsv $out ClickHouse $d 60 2>&1 | grep -v "^Picked up\|WARNING\|SLF4J" | head -60
done
echo "=== round2 done $(date -u +%T)"
