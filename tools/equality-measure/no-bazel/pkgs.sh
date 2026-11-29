#!/bin/bash
# pkgs.sh <label> <package...>: each named core test package's whole run, one after another, summarized
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
lab=$1; shift
for p in "$@"; do
  bash $S/jtp.sh /home/user/ll-grid core_tests_$p --select-package=com.legend.$p > $S/pkg-$lab-$p.log 2>&1
  echo "== $p: $(grep -h 'tests successful\|tests failed\|MAIN COMPILE\|error:' $S/pkg-$lab-$p.log | tr -s ' ' | tr '\n' ' ')"
done
