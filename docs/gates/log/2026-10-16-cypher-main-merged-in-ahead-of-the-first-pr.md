# 2026-10-16 — `#Cypher{...}#`: main merged in (the dialect program's Phases 2 and 4), ahead of the first PR (the eleventh line)

Branch `claude/keen-noether-v5mis0`, `origin/main` at 4fb892f (#45) merged in. Six conflicts: `SqlExpr`'s permits
list (both sides' new literals), the lowering's date-part units (main's `DatePart` enum, with `NANOSECOND` added for
the island's nanosecond leg: DuckDB spells it, every other dialect's exhaustive switch refuses it by name, the
nanosecond `dateDiff` over the nanosecond epoch kept), this file (both sides' entries), and the generated
dialect-capability pages (regenerated from the merged code).

1. **The ledger after the merge.** Unchanged: DuckDB PASS 2612, REFUSED 631, BOTH_ERROR 709, SKIP 368; Postgres
   PASS 2262, REFUSED 981, BOTH_ERROR 709, SKIP 368; 0 FAIL, 0 BUG, 0 ERROR on both; the oracle's check clean.
2. **The runs.** The local gate, `bazel test --lockfile_mode=error //gates:local`, is running at this commit; its first two attempts stopped on the container, not on a test (Maven downloads the proxy refuses, seeded by `tools/cloud-maven-distdir.sh`; then the disk allowance, Bazel's repository-contents cache dropped); its result is the entry above ("the local gate after the merge"). Both lanes in update mode, the oracle's check.
