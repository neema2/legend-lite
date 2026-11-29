#!/bin/bash
# na.sh <edit tree>: the NULL CHECK without Bazel -- the changed main files compiled by plain javac with Error Prone's
# NullAway alone (the build's flags, tools/nullaway/defs.bzl), against the build tree's jars. Prints NullAway's errors.
S=/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad
E=$1; B=/home/user/legend-lite
cd $E
base=$(git -C $B rev-parse HEAD)
files=$( (git diff --name-only --diff-filter=d $base -- 'core/src/main/java/*.java'; git ls-files -m -o --exclude-standard -- 'core/src/main/java/*.java') | sort -u)
OUT=$S/jc-na; rm -rf $OUT; mkdir -p $OUT
BB=$(readlink -f $B/bazel-bin); EXT=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/external
JAVAC=$EXT/rules_java++toolchains+remotejdk25_linux/bin/javac
CP=$(ls -t $BB/core/*.jar $BB/base/libbase.jar $BB/json/lib*.jar 2>/dev/null | grep -v "native-header\|-src\|-hjar\|-tjar\|_deploy\|libcore_next" | tr '\n' ':')
PP=$EXT/rules_java++toolchains+remote_java_tools/java_tools/JavaBuilder_deploy.jar:$EXT/rules_jvm_external++maven+com_uber_nullaway_nullaway_0_13_8/file/v1/com/uber/nullaway/nullaway/0.13.8/nullaway-0.13.8.jar:$EXT/rules_jvm_external++maven+org_checkerframework_dataflow_nullaway_4_0_0/file/v1/org/checkerframework/dataflow-nullaway/4.0.0/dataflow-nullaway-4.0.0.jar:$(find -L $EXT/rules_jvm_external++maven+org_checkerframework_checker_qual_4_0_0 $EXT/rules_jvm_external++maven+org_jspecify_jspecify_1_0_0 -name "*.jar" | tr '\n' ':')
J=""; for p in api code comp file main model parser processing tree util; do J="$J -J--add-exports=jdk.compiler/com.sun.tools.javac.$p=ALL-UNNAMED -J--add-opens=jdk.compiler/com.sun.tools.javac.$p=ALL-UNNAMED"; done
( unset JAVA_TOOL_OPTIONS _JAVA_OPTIONS; $JAVAC $J -nowarn -d $OUT -cp "$CP" -processorpath "$PP" -XDcompilePolicy=simple --should-stop=ifError=FLOW -Xmaxerrs 10000 \
  "-Xplugin:ErrorProne -XepDisableAllChecks -Xep:NullAway:ERROR -XepOpt:NullAway:AnnotatedPackages=com.legend -XepOpt:NullAway:CustomNullableAnnotations=com.legend.base.Nullable -XepOpt:NullAway:CustomNonnullAnnotations=com.legend.base.NonNull -XepOpt:NullAway:JSpecifyMode=true -XepOpt:NullAway:CheckOptionalEmptiness=true" \
  -XDaddTypeAnnotationsToSymbol=true $files 2>&1 ) | grep -v "^Note:" | grep -A3 "error:\|warning: \[NullAway\]\|Exception\|plug-in" | head -${LINES_MAX:-80}
echo "na.sh: $(echo $files | wc -w) files checked"
