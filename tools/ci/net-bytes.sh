#!/usr/bin/env bash
# THE RUNNER'S RECEIVED BYTES so far, every interface but loopback (the CI clean sheet, 2026-12-07: what a job downloads --
# the downloads cache, BuildBuddy's cache hits and test inputs, the pinned archives -- measured per job). Linux only;
# prints 0 elsewhere.
set -euo pipefail
total=0
for f in /sys/class/net/*/statistics/rx_bytes; do
  [ -e "$f" ] || continue
  case "$f" in */lo/*) continue ;; esac
  # an interface enslaved to another (Azure's accelerated-networking VF under its synthetic NIC) carries the same bytes
  # again: counted once, at its master (the first CI reading, 2026-12-07, was twice the downloads cache's size)
  [ -e "${f%/statistics/rx_bytes}/master" ] && continue
  total=$((total + $(cat "$f")))
done
echo "$total"
