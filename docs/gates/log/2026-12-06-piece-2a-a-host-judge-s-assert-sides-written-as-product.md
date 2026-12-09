# Piece 2A: a host judge's assert sides written as product statements; ruling 5 (2026-12-06)

Branch `claude/build-piece2a-f4703r`; the record `docs/records/build-piece2a-2026-12-05/BUILD.md` (its audit:
`audit-BUILD.md` on `claude/c07-wip-z7trsb`). Every roster, golden and pin change below:
- **The H2 fail roster (`rcorpus/h2-fail-roster.txt`), -1:**
  `meta::relational::testDataGeneration::tests::testGenerateNecessaryTableColumnsForSingleTable` passes now (2 of 2
  verdicts): its assert's side, written as a statement of the body's program, is answered by the product where the
  judge's road needed a list read lite's H2 dialect does not write. The DuckDB rosters are unmoved.
- **The edge golden net's host ledgers (`edge/corpus_{duckdb,h2}_host_judge-host.tsv`), re-recorded
  (`bazel run //spec:update_edge_corpus_duckdb`, `//spec:update_edge_corpus_h2`):** the one change of a verdict is the
  test above (H2, two PASS lines). The rest are counts, messages and the asserted function's name: the compatibility door's exact order-free forms
  of position reads (ruling 5, S131 amended by the user, "Yes amend s131 and widen lite refusal") make one assert of
  several, and each rewritten assert is recorded under the function it now is -- on each lane, keyed by (test, assert),
  151 `assertEquals`, 8 `assertSize`, 3 `assertEq`, 2 `assertSameSQL` and 1 `assertEqWithinTolerance` read `assert`, and
  `query::routing`'s 8 `assertEquals` read `assertSameElements` (measured against the branch's base, 837c14a5); 24 rows on
  DuckDB and 26 on H2 added, 12 on each removed, where one assert became several or several one -- and a failure's SQL text no longer carries the deleted `ScanOrder`'s `_ROWID_` order. The per-test outcomes
  (`corpus_*_host_outcomes.tsv`) are unmoved on both lanes.
- **The corpus's lean SQL (`rcorpus/lean-sql-baseline.tsv`):** `query::qualifier` 11 -> 10 statements on both lanes;
  H2 `testDataGeneration::tests` refused 5 -> 4 (the test above).
- **Stacked on step 1 (2026-12-06, each on the orchestrator's go):** PCT channel B H2's edge golden
  (`edge/channel_b_h2_relation_outcomes.tsv`), `composition::testCoalesceInPreFilter` ERROR (`LIST_GET reached a dialect
  without a list encoding`) -> PASS: its side is planned whole on the written road, which H2's dialect writes. The
  equality matrix's baseline (`tools/equality-measure/positions-baseline.tsv`) regenerated: DuckDB's "a table's Decimal
  column, the same value" wrong -> right in 6 host places (BURN_DOWN {1,228, 43, 20} -> {1,228, 41, 18}); H2 refused ->
  right in 46 host places and refused -> DataError in 6 (the product's own places there fail so already; BUILD.md's
  follow-up 15), H2's numbers unchanged. The parser-equivalence floor `own_corpus.matched` 3435 -> 3445. The native
  consumer catalog (`builtin/native-claims.tsv`) lists `OrderedAsserts`.
