# The one-road spike, timed before anything is deleted (2026-12-07)

The user, 2026-12-07 ~09:40Z, on 23: "we need to measure remote databases before we delete not after". Invariant 2.7:
no build slower than main. If a database is slower, the deletion ships with that database's batching in the product.

BASE 3b336f7cdfdb13b953c14fa796431720fb8586f4 (main); SPIKE ee0a75e93c81e6742d0bb36f115e03f7a22ec2ae
(`claude/spike-g1-one-road-f4703r`: HostSideBatching and HostSideBatch deleted; PCT channel B's judge statements
1,427 -> 2,636). PCT channel B per suite, interleaved base, spike, base, spike, one suite at a time. Channel B's
test.xml has one census test case per suite, so a suite's time is its whole run.

## MariaDB, MySQL, ClickHouse (embedded, loopback; session_0195rQEm6g95iTywaw6h4bqU)

Mean of the two base runs against the mean of the two spike runs (log time, seconds):

| Database | Base | Spike | Change |
|---|---|---|---|
| ClickHouse | 53.9 | 54.1 | +0.2 (+0.3%) |
| MySQL | 52.7 | 52.3 | -0.4 (-0.8%) |
| MariaDB | 78.1 | 72.9 | -5.2 (-6.6%), noisy: one commit varies up to 2x between its own runs |
| All | 184.7 | 179.3 | -5.4 (-2.9%) |

Per suite within +-2.5% on MySQL and ClickHouse, under the run-to-run noise. Verdicts: nothing moved. One base run's
MariaDB essential failed on the known order flake `zip::testZipFirstListsIsOfPairs` (the same three Pairs, order
[2,1,3] where [1,3,2] was written): decision 22's zip fix.

Caveat: a round trip here costs well under a millisecond. This measures the per-statement cost, not a remote server's
latency; the cloud lanes measure that.

## Snowflake, Databricks, BigQuery (cloud; session_0195rQEn2HzwxSPcMKhkAD1z)

Base, spike, base, spike, back to back; a build before each test run; 15 suites, `--local_test_jobs=6`. Sum of the
five suites' test.log time per database, seconds:

| Database | Base runs | Base mean | Spike runs | Spike mean | Change |
|---|---|---|---|---|---|
| Snowflake | 568.9, 513.3 | 541.1 | 516.2, 640.9 | 578.5 | +37.4 (+6.9%): all of it spike run 2's `snowflake_standard` (199.3 against 143.9-157.6 in the other three runs) |
| Databricks | 632.9, 596.8 | 614.9 | 601.1, 603.7 | 602.4 | -12.4 (-2.0%) |
| BigQuery | 381.5, 323.3 | 352.4 | 319.7, 334.1 | 326.9 | -25.5 (-7.2%) |
| All | 1583.3, 1433.4 | | 1437.0, 1578.7 | | -0.5 (-0.0%) |

Two runs of the same commit differ by about 10% in total and up to 35% on one suite: more than any base-to-spike
difference.

Verdicts: BigQuery Unclassified goes red to green. Its 3 known failures (`coalesce_AllEmpty`, `coalesce2_AllEmpty`,
`coalesce3_AllEmpty`: "Column 4 in UNION ALL has incompatible types: STRING, INT64") were the fused assert
statement's UNION ALL, which the spike deletes: AGREE-PASS 88 -> 91, WIRE-BUG 3 -> 0. Nothing else moved.

## Postgres, Trino, the corpus on Postgres (embedded; session_0195rQEmuduDF1tnwdrmGeEW)

Pending.
