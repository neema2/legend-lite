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

Pending.

## Postgres, Trino, the corpus on Postgres (embedded; session_0195rQEmuduDF1tnwdrmGeEW)

Pending.
