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

Base, spike, base, spike, unprivileged, 10 channel B targets then the corpus each run, all green. Mean of the spike
runs minus mean of the base runs (test.log time):

| Target | Base | Spike | Change |
|---|---|---|---|
| channel B, Postgres (5 suites) | 56.2 | 54.7 | -1.5 (-2.6%) |
| channel B, Trino (5 suites) | 453.6 | 430.7 | -22.9 (-5.0%) |
| corpus on Postgres | 186.0 | 179.5 | -6.5 (-3.5%) |
| All | 695.8 | 664.9 | -30.9 (-4.4%) |

Inside the run-to-run spread (base against base up to 23% on Trino relation); the container warmed over the runs,
which favours the spike by about that margin. Embedded on loopback: no network hop priced here. Verdicts: no
difference, test by test, in either pair.

## Snowflake, a second look (the user, ~10:20Z: "Can you figure out if the snowflake thing is a real problem before we
delete?")

Requested of the cloud lane: four more interleaved pairs on Snowflake alone, suites one at a time, with Snowflake's own
query history per run (statements, elapsed, compilation, execution, queued).

**Part 1 (reported ~11:41Z): NOT a real problem.** Four interleaved pairs of `//pct:pct_channel_b_snowflake`
(b, s, b, s, b, s, b, s), built first each time, `--local_test_jobs=1`; server times from
`INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER` (one Snowflake session per suite, so per suite exactly). All 40 suite runs
passed, with the same failing-statement counts per suite (18/1/2) on both commits.

| Per commit, mean (min-max) | Base | Spike |
|---|---|---|
| Whole target, s | 562.8 (521-645, sd 56) | 552.9 (524-587, sd 26) |
| Statements | 4,395 | 4,434 (+39, +0.9%; essential 1,329 -> 1,360) |
| Snowflake server time, s | 279.5 (249-336) | 272.1 (250-302) |
| Execution time, s | 11.63 | 11.63 |
| Server time a statement, ms | 63.6 | 61.4 |

Every suite's mean is inside its own commit's spread, and four of five are lower on the spike. About 95% of server time
is Snowflake compiling; this round's slow outlier was a BASE run (s3-base, 645 s: compilation 323 s against 238-258 s
in the other base runs, the same statement count). The first round's 199 s `snowflake_standard` on the spike is read
as the same compile-time variance, which hits either commit.

**Part 2 (reported ~12:05Z): confirms it.** `//pct:pct_channel_b_snowflake_standard` alone, four interleaved pairs:
base mean 165.6 s (157-182, median 161.4), spike 174.4 s (154-222, median 161.2); statements 1,360 on both. The one
slow run (ss4-spike, 222 s) is the same event: Snowflake's compile time 121.5 s against 71-91 s in the other runs, the
statement count unchanged. Over all 16 standard runs: base mean 164.5 s, spike 166.9 s (median 159.6). Execution time
a statement 3.29 against 3.39 ms; client-side time 83.3 against 83.2 s a run. The spike's real cost is its +39
statements a full target at about 62 ms of server time each: about +2.4 s, against a same-commit spread of 50-120 s.
**Verdicts and messages: nothing moved** (part 2, test by test: 0 verdict and 0 message differences in all four pairs,
205 agree-pass each run; part 1: every suite passed in all 8 runs, its per-test logs lost to a script bug).

**So: the one-road spike is slower on no database measured** (MariaDB, MySQL, ClickHouse, Snowflake, Databricks,
BigQuery, Postgres, Trino, the corpus on Postgres). Under ruling 23 ("batching if slower"), no database needs its
batching kept; the judge-statement pin (1,427 -> 2,636) is the user's word.
