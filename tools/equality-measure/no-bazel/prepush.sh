#!/bin/bash
# prepush.sh <edit tree>: what must be clean before a scratch commit goes to the worker.
#  1. the null check (na.sh). Seven errors are artifacts of checking outside Bazel (a record's @Nullable component
#     read from a jar: HostJson x5, AssertVerdicts x2 -- the real build is green on them); anything else is real.
#  2. the ledger's line counts, as OneEqualityLedgerTest counts them.
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
T=${1:-/home/user/ll-grid}
real=$(LINES_MAX=4000 bash $S/na.sh $T 2>&1 | grep "error:" | grep -v "testexecutionplan/HostJson.java:\(189\|190\|279\|543\|817\)\|testplan/AssertVerdicts.java:\(1110\|1119\)")
if [ -n "$real" ]; then echo "NULL CHECK: ERRORS"; echo "$real" | cut -c1-240; else echo "NULL CHECK: clean (the 7 known artifacts aside)"; fi
cd $T/core/src/main/java/com/legend
old=$(cat lowering/SideEqualities.java lowering/Equalities.java lowering/InstanceEquality.java lowering/MixedEncoding.java lowering/TaggedLists.java lowering/HeldKinds.java lowering/VerdictSql.java planner/RootComparison.java planner/SidePlanner.java testplan/DatabaseJudge.java testplan/JudgmentFacts.java testplan/AssertVerdicts.java compiler/spec/EqualityClasses.java compiler/spec/LiteCrossTypeRule.java compiler/spec/VerdictQueries.java sql/dialect/SameValuesForm.java builtin/Comparisons.java | wc -l)
clean=$(cat lowering/EqForm.java lowering/EqSame.java lowering/EqTagged.java lowering/EqOverRows.java | wc -l)
pin=$(grep -o "LINES = [0-9_]*" $T/core/src/test/java/com/legend/OneEqualityLedgerTest.java | tr -d '_' | grep -o "[0-9]*$")
echo "LEDGER: old $old (pin $pin), clean $clean (ceiling 1500)"
