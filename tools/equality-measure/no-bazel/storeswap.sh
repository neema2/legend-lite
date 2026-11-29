#!/bin/bash
# storeswap.sh <tree> <model file> <fast2 args...>: one run with another store model in place of the grid's, restored after
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=$1; M=$2; shift; shift
cp $T/tools/equality-measure/positions-store-model.txt $S/store-model.keep
cp $M $T/tools/equality-measure/positions-store-model.txt
bash $S/fast2.sh $T "$@"
cp $S/store-model.keep $T/tools/equality-measure/positions-store-model.txt
