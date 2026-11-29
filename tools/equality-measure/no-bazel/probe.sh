#!/bin/bash
# probe.sh <file of "<mode>\t<body>" lines> [<tree> [<db>]]: each body's outcome, one compile per run kept apart from a grid's
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=${2:-ll-grid}; DB=${3:-DuckDB}
while IFS=$'\t' read -r mode body; do
  [ -z "$mode" ] && continue
  echo "## $body"
  FAST_OUT=$S/jc-$T EQUALITY_DATABASES=$DB bash $S/fast2.sh /home/user/$T --$mode "$body" 2>&1 | grep "^@@\|COMPILE\|error:" | cut -c1-260 | sed 's/^/   /'
done < "$1"
