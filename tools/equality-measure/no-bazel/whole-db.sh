#!/bin/bash
# whole-db.sh <db> <label>: the whole grid on one database, 4 workers
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
rm -rf $S/grid2/$2; FAST_OUT=$S/jc-grid-$2 EQUALITY_DATABASES=$1 bash $S/fast2.sh /home/user/ll-grid --jvm_flag=-Dmeasure.threads=4 --positions $S/grid2/$2 > $S/grid2/$2.log 2>&1
cut -f1-7 $S/grid2/$2/positions-counts.tsv | tail -1
