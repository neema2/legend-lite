# 2026-10-14 — The dialect program's Phase 1 complete, main merged in, every lane re-measured (the ninth line, on its branch)

Branch `claude/great-wright-p6t5s1` at beebe47, not landed (Phase 1 waits for the user's review, decision D7).
- **What landed on the branch since D1:**
  - Phase 1b steps 3 and 3b;
  - P1a, P1c (D2) and P1d (D8);
  - the capability matrix (b563e84, 6ff3815; `docs/dialect-capability/`, its data diff-tested in `//:generated`).

  Then origin/main (91 commits: C5/D5, the Python line, the parity fix) was merged as beebe47. Two conflicts:
  `datacube/src/upload.ts` and this file. The record: `docs/DIALECT_LEAK_CENSUS_AND_PLAN_2026_10_12.md`, Phase 1.
- **`//gates:local` on beebe47**, in a root cloud container (the recipe above, items 1 to 4): 358 of 362 passed on
  the first run. The other four:
  - the root-only pair passed as root;
  - `//datacube:browser_guard_test` (new with main) passed with the proxy cleared (item 4);
  - `//tools/guards:classpath_test` was skipped as before.

  Also green: `//core:stress_suites` and `//core:stress_suites_h2` (308 s).
- **Every PCT lane, both channels, on beebe47**, in five sibling containers: 102 of 102 targets pass.
  - 100 have the baseline's SQL, by digest. Postgres's grammar suite keeps the two digests D8 gave it at 9b609f8, so
    the merge moved no query's SQL.
  - Channel B's counts are unchanged on every database.
  - One target was killed for memory, not by a test: `//pct:pct_trino_standard`, a cgroup OOM with
    `pct_channel_b_trino_standard` beside it, the two Trino servers and their two JVMs at JOBS=2. It passed alone,
    with the baseline's digest. That is the first such kill in five identical runs; Trino at JOBS=1 avoids it.
  - `//spec:corpus_duckdb` and `//spec:corpus_h2`: 12 of 12, no roster or register moved.
- **Found on the way:** the first gate run of the capability matrix failed `//tools/guards:markdown_inputs_test`. G17
  says no test reads Markdown, and the matrix's pages were diff-tested; 6ff3815 diff-tests its data instead.
- **After the PR #39 audit's fixes (c437c0c,** the record: `docs/DIALECT_LEAK_CENSUS_AND_PLAN_2026_10_12.md`, Phase 1,
  "The independent review"):
  - CI run 38596414110: all 52 checks green (Linux, Linux ARM, macOS, Windows).
  - `//gates:local` in this container: 364 of 368 on the first run. The root-only pair passed as root, the browser
    guard with the proxy cleared (items 3 and 4), and `classpath_test` was skipped. The stress suites pass.
  - Every PCT lane, both channels, in the five sibling containers: 102 of 102 targets pass, each with beebe47's
    digest, and Channel B's counts are unchanged.
  - The lane dumps hold query statements only, so the seed and DDL spelling changes show in no digest: the targets
    passing are their proof there.
  - `//spec:corpus_duckdb` and `//spec:corpus_h2`: 12 of 12, no roster or register moved.
