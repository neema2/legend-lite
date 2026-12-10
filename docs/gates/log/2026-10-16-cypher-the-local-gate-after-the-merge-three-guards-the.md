# 2026-10-16 — `#Cypher{...}#`: the local gate after the merge — three guards the branch had moved, each with its reason (the eleventh line)

Branch `claude/keen-noether-v5mis0`, on the merge commit bee4fe2 and the fix after it. No translator code changed.

1. **The run.** `bazel test --lockfile_mode=error //gates:local` on bee4fe2, in the cloud container (the recipe in
   `docs/CLOUD_SESSIONS.md`: Maven's jars seeded by `tools/cloud-maven-distdir.sh`, the repository-contents cache and
   the action disk cache dropped for the disk allowance, the LLVM toolchain re-fetched): 174 of 184 pass, 1 skipped
   (`//tools/guards:classpath_test`, arm64-only), 9 fail.
2. **The nine.** Six are the Postgres targets as root (`initdb` refuses root): `//core:iq_parity_postgres_test`,
   `sql_parity_postgres_test`, `sql_island_postgres_test`, `host_operations_postgres_test`, `postgres_arm_test` and
   `cypher_parity_postgres_test`, all green under `tools/postgres/as_unprivileged.sh` (the five in one run, the
   Cypher lane in the merge entry below). The other three are guards the branch's own legs had moved, none by the
   merge, each fixed with its reason:
   - `//tools/guards:markdown_inputs_test`: the TCK's `README.md` was an input of the Cypher parity tests (the glob
     over the TCK tree); `core/BUILD.bazel` excludes `tck/**/*.md`, the features and the LICENSE stay.
   - `//spec:spec_tests` (`CatalogUpstreamDiffTest`): NOT_UPSTREAM 43 → 47, the island's four `meta::legend::lite`
     natives (`timeOf`, `atTime`, `instantIn`, `localIn`: the time-of-day and the zoned date-time legs), declared by
     `Pure.Lite` and never upstream's; the pin moves with its dated justification.
   - `//parser-equivalence:update_ratchets_test`: `own_corpus.matched` 2855 → 2856, the duration leg's
     `Class g::Duration` in the harness's inferred graph model (`CypherGraph`), one more element the oracle matches;
     regenerated with `bazel run //parser-equivalence:update_ratchets`.
3. **After the fixes.** The three guards re-run green; the DuckDB lane in update mode after the BUILD change
   unchanged (4320 cases: PASS 2612, REFUSED 631, BOTH_ERROR 709, SKIP 368; 0 FAIL, 0 BUG, 0 ERROR); the five
   Postgres targets green unprivileged. The full CI run on the branch is the user's, with the PR.
