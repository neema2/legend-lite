#!/bin/bash
# THE NO-BAZEL LOOP, any edit tree: compile the edit tree's files that differ from the build tree's commit with plain
# javac against the build tree's jars, then run the measure's launcher with those classes in front.
#   fast2.sh <edit tree> <measure args...>     e.g. fast2.sh /home/user/ll-s1 --sql '<body>'
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
E=$1; shift; B=/home/user/legend-lite
cd $E
base=$(git -C $B rev-parse HEAD)
# (the measure's own two classes always: the built launcher's may be another commit's)
files=$( (git diff --name-only --diff-filter=d $base -- 'core/src/main/java/*.java'; git ls-files -m -o --exclude-standard -- 'core/src/main/java/*.java'; echo core/src/test/java/com/legend/equalitymeasure/EqualityMeasure.java; echo core/src/test/java/com/legend/equalitymeasure/PositionReport.java) | sort -u)
OUT=${FAST_OUT:-$S/jc-out2}
rm -rf $OUT; mkdir -p $OUT
if [ -n "$files" ]; then
  BB=$(readlink -f $B/bazel-bin); EXT=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/external
  JAVAC=$EXT/rules_java++toolchains+remotejdk25_linux/bin/javac
  # (newest first, and no deploy or aggregate jar: an older jar that also holds a class must not win over the
  # package's own fresh one -- 2026-11-28, a stale copy of a lowering class hid a new method)
  CP=$(ls -t $BB/core/*.jar $BB/base/libbase.jar $BB/json/lib*.jar 2>/dev/null | grep -v "native-header\|-src\|-hjar\|-tjar\|_deploy\|libcore_next" | tr '\n' ':')
  err=$( unset JAVA_TOOL_OPTIONS _JAVA_OPTIONS; $JAVAC -proc:none -nowarn -d $OUT -cp "$CP" $files 2>&1 | grep -v "^Note:" | head -30 )
  if [ -n "$err" ]; then echo "COMPILE FAILED:"; echo "$err"; exit 1; fi
  echo "compiled $(echo $files | wc -w) changed files" >&2
fi
BUILD_WORKSPACE_DIRECTORY=$E $B/bazel-bin/core/equality_measure --main_advice_classpath=$OUT "$@" 2>&1
