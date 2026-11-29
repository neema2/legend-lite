#!/bin/bash
# a JAVABIN for a Bazel test launcher: the launcher's own java, its main class replaced by $SWAP_MAIN and the
# launcher's own program arguments (after the main class) replaced by $SWAP_ARGS (newline-separated)
REAL=/home/user/legend-lite/bazel-bin/core/lean_sql_baseline_test.runfiles/rules_java++toolchains+remotejdk25_linux/bin/java
args=()
for a in "$@"; do
  if [ "$a" = "com.legend.tools.junit.JUnitMain" ]; then
    args+=("$SWAP_MAIN"); while IFS= read -r x; do [ -n "$x" ] && args+=("$x"); done <<< "$SWAP_ARGS"; break
  fi
  args+=("$a")
done
exec "$REAL" "${args[@]}"
