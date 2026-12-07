#!/usr/bin/env bash
# THE RUNNER'S RECEIVED BYTES so far, every interface but loopback (the CI clean sheet, 2026-12-07: what a job downloads --
# the downloads cache, BuildBuddy's cache hits and test inputs, the pinned archives -- measured per job). Linux only;
# prints 0 elsewhere.
set -euo pipefail
total=0
for f in /sys/class/net/*/statistics/rx_bytes; do
  [ -e "$f" ] || continue
  case "$f" in */lo/*) continue ;; esac
  total=$((total + $(cat "$f")))
done
echo "$total"
