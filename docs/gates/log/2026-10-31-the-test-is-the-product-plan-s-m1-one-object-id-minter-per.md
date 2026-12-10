# 2026-10-31 — The test-is-the-product plan's M1: one object-id minter per program

The plan `docs/TEST_IS_THE_PRODUCT_PLAN_2026_10_31.md` §6 B9 and §7 (M1); the decisions log D100. Zero test movement.

1. **Built:**
   - The lowering's `ObjectSites` is the one minter, with its spelling (`o`, or the test road's `i`); the planner's
     `InstanceIds`, its copy, is deleted.
   - `PlanMaker.program` lowers every statement of a program with one minter (until now one per statement's lowering,
     each from `o1`).
   - `PlanMaker.program` inlines each statement under a mark of its position (`UserCallInliner.inlineBody(body,
     statement)`, `TypedQuery.resolve(..., statement)`): a site's instantiation numbers are counted per inliner run,
     so one function's construction called in two statements had one site.
   - The lets are reduced before the mark, so a let's construction keeps one site across statements.
   - The test road keeps one minter per body, as before.
2. **The audit** (independent, R15): no blocker. Folded:
   - the statement mark (its should-fix 1, a narrow product regression the counter's scope made visible);
   - the `count` step on the program's minter;
   - the driver's dead accessor deleted;
   - two stale javadocs and `docs/OBJECT_IDENTITY_2026_10_20.md` §3.2;
   - a stronger `ProgramObjectSitesTest`: two statements' objects, a function called twice, a let read around another
     construction, planning twice. Each fails on the old code.
   - The plan's MV5 row and §2.A row reconciled.
   - The test road's own limit (each statement and each verdict side inlined in its own run) recorded in S111 and in
     B1, which removes it at M5.
3. **Every test's ids checked:** every core test package was run before and after with every sent statement dumped:
   17,373 statements, byte-identical (27 targets passing both times; in the `exec` package two adjacent type-probe
   statements change order from run to run, the same multiset).
4. **Guards, dated:**
   - `JavaEvalLedgerTest`'s planner register drops `InstanceIds.java`.
   - `BodyDriver` 1,012 -> 1,009 (the dead accessor).
   - The parser-equivalence ratchet `own_corpus.matched` 3,008 -> 3,013: the new test's model joined the own corpus,
     and its five elements match the reference parser.
5. **Measured locally:** `corpus_duckdb`, `corpus_h2` and `pct_channel_b` uncached pass, and each corpus pass's
   statement-origins census and pass/fail counts are identical to the M0 baseline (DuckDB host 2,471/108, database
   2,473/108; H2 host 2,289/295, database 2,233/353; `probe=0`). `bazel test --lockfile_mode=error //gates:local`
   (`--local_test_jobs=2`): 445 pass and 1 skipped. Two more passed on a re-run after the dated moves above:
   `//core:census` and `//parser-equivalence:update_ratchets_test`. The 9 that start a Postgres refuse root here and
   pass 9 of 9 unprivileged (one at a time).
