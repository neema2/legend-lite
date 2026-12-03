# Baseline for the one-seam spikes (measure only)

Base: branch `claude/c07-wip-z7trsb` at commit `6e8cd3b0d7e57c8456655004ac807948473b402a` (batch A with its audit's
fixes). Nothing tracked was edited; this folder is the only addition. Container: 4 cores, 15 GB, Bazel with
`--jobs=3 --local_test_jobs=2`.

## 1. The corpus lanes

`bazel test //spec:corpus_duckdb //spec:corpus_h2 --keep_going --jobs=3 --local_test_jobs=2`: 2 min 35 s wall
(23:06:35 to 23:09:10 UTC; the host passes 109 s on DuckDB, 80 s on H2, run in parallel; setup took 4.5 min before).

| Lane | pass | fail | skipped | of | accepted divergences | verdict | against the committed rosters |
|---|---|---|---|---|---|---|---|
| DuckDB | 2277 | 279 | 7 | 2613 (plus 50 accepted) | 50 | PASSED | **RED: 4 tests differ** (fail roster and unordered register) |
| H2 | 2148 | 414 | 7 | 2613 (plus 44 accepted) | 44 | PASSED | green: all three rosters identical |

(`pass + fail + skipped` = 2563; the other 50 / 44 of the 2613 are the accepted divergences of the lane's accepted
roster, listed in `summary.txt`'s "accepted divergences" line.)

### DuckDB: the four tests that differ from the committed rosters (batch A's first corpus measurement)

`//spec:update_rcorpus_duckdb_0_test` (fail roster) and `_2_test` (unordered register) FAIL; `_1_test` (skipped) passes.

Newly FAILING (in the measured fail roster, not in the committed one):
- `meta::relational::tests::mapping::sqlFunction::testAdjustDateTranslationInMappingAndQuery`:
  `NotImplementedException: toSQLString over a database argument whose type is not statically readable (an enumeration's value, or a connection that names its type)`
  (the committed DuckDB unordered register had it as an `unordered-chain` pass; on H2 it fails with the same message, as committed)
- `meta::relational::tests::projection::qualifier::testQualifierFunctionConsistencyWithDataTypeProperty`:
  `AssertFailed: expected: "SELECT t1.eventType AS tradeDateEventTypeFROM tradeTable AS t0LEFT OUTER JOIN tradeEventTable AS t1 ON t0.ID = t1.trade_id AND t1.eventDate = t0.tradeDate", actual: "SELECT t1.eventType AS tradeDateEventTypeInlinedFROM ..."`
  (it keeps its committed unordered-chain line; on H2 it passes)

Newly PASSING (in the committed fail roster, not in the measured one; each gains an `unordered-chain` line):
- `meta::relational::tests::map::testSubAggregationMultiLevelJoinString` (on H2 it still fails:
  `DialectCapability: collection reduction 'STRING_AGG' reached a dialect without a list encoding`)
- `meta::relational::tests::mapping::sqlFunction::base64::testBase64H2` (on H2 it still fails:
  `DialectCapability: encodeBase64 reached H2, which has no to_base64()`)

**Which moved with batch A** (`moved-with-batch-a.md`, each test run alone at `0784e1c79` and at the base): only
`testAdjustDateTranslationInMappingAndQuery`, which passes at 0784e1c79 and fails at the base, a regression of batch A.
The other three were already off the committed rosters at 0784e1c79: `testQualifierFunctionConsistencyWithDataTypeProperty`
failed there with the same message, and the other two already passed.

## 2. The focused round

`bazel test $(cat docs/records/edition-homework/handoff-2026-12-03/focused-round-targets.txt) --keep_going --jobs=3
--local_test_jobs=2`: **42 of 42 targets PASSED, no failing test case**, in 11 min wall (23:10:19 to 23:21:17 UTC; the
build was warm from the corpus run). The `//compatibility/test-runner:guardrails` target, which holds `OneSeamLedgerTest`,
passed (312 cases), so its pins match the base. Per-target counts of test cases are in `focused/test-counts.tsv`. The system guards' measured lists
are in `focused/system-guardrails-outputs/`, and Bazel's console is in `focused/focused-run.log`.

## Files

Per lane, `corpus_<lane>/`:
- `<lane>-fail-roster.txt`, `<lane>-skipped-roster.txt`, `<lane>-unordered-register.txt`: the MEASURED rosters
  (copied from `bazel-bin/spec/judge_host_<lane>/`), to diff a spike's against.
- `failures.tsv`: every failing test, tab, its failure message (the first line; cut at 600 characters; the full text is
  in `host.log`).
- `skipped.tsv`: every skipped test and its reason.
- `diff-vs-committed.txt`: the measured rosters against `spec/src/test/resources/rcorpus/` (`+` measured only, `-`
  committed only).
- `update_rcorpus_<lane>_{0,1,2}_test.log`: the lane's three diff tests (0 fail roster, 1 skipped roster, 2 unordered
  register).
- `summary.txt`: every `[corpus2]` summary line of the pass (counts, accepted divergences, referee, census, slow tests).
- `host.log`: the host pass's whole log; `judge-host.tsv`: its per-assert ledger; `outcomes.tsv`, `verdict.txt`.

`corpus-run.log`: Bazel's console for the corpus run.

To compare a spike: `diff <(sort spike-baseline/corpus_duckdb/failures.tsv) <(grep '^\[corpus2\] FAIL ' bazel-bin/spec/judge_host_duckdb/host.log | sed 's/^\[corpus2\] FAIL //; s/ :: /\t/' | awk -F'\t' '{m=$2; if(length(m)>600) m=substr(m,1,600)"..."; print $1"\t"m}' | sort)`,
and the same for the three rosters.
