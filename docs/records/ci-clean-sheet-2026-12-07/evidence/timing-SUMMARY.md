# CI timing analysis — neema2/legend-lite gate.yml (sampled 2026-12-07)

Sample: the 32 most recent completed gate.yml runs (2026-12-06 08:47 .. 2026-12-07 11:43 UTC; 1,760 jobs, 22,672 steps).
Deep dive: run 47784509679 (push to main, all green, attempt 1). PR comparisons: 47759196194, 47754442389, 47733555541.

Files:
- jobs.tsv / steps.tsv / runs.tsv: raw per-job, per-step, per-run extraction
- summary_jobs.md: tables a-e
- lane_platform_durations.tsv: p50/p90 per lane x platform
- step_breakdown_p50.tsv: per-step p50 per lane x platform
- run_wall.tsv: per-run wall clock, per-platform finish, last job
- log_phases_run47784509679.txt, log_phases_pr_runs.txt: per Bazel invocation phases from job logs
- lane_phases_and_parallelism_run47784509679_linux.tsv: pre-bazel / analysis / execution / test sum per Linux lane
- test_times_run47784509679_linux.tsv: per-target in-JVM test time from artifacts (test.xml/test.log)
- logs/, logs_pr/: the raw job logs; art/: the unzipped artifacts

Key findings
1. Account concurrency cap: max 20 jobs running at once across the account and 5 on macOS, observed exactly (public
   user-owned repo => GitHub Free limits). 52 lane jobs per run => waves. 220 min of the window at 20/20.
2. Queue wait (lane jobs): linux p50 5.3 min / p90 21 min; macOS p50 23 min / p90 59 min; windows p50 9 min / p90 24 min.
3. Linux per-lane fixed overhead ~4-5 min: ~40-75 s before Bazel (checkout 8 s, 3.07 GB repo-cache restore ~32 s)
   + Bazel analysis 190-335 s (macOS 49-73 s, Windows 76-139 s), with a ~2-3 min stall just before
   toolchains_llvm's sysroot (15,676 files) is configured; Linux configures ~16k more targets than macOS for the same
   lane. The restore caches only content_addressable/ (downloads); ~13 GB of repos are unpacked per job.
4. The remote cache works: PR and main runs show the same counts (core 1452/1453 remote hits, 87-88 local = the tests;
   product 1224 hits, 0 local; native images, TeaVM, wasm all cache hits). No heavy rebuilds seen.
5. Test work is small vs overhead for corpus/pct: pct_duckdb exec 136-148 s of a ~420 s job; corpus_duckdb exec 6-100 s
   of a 250-380 s job (its corpus pass is a BUILD action, judge_host_duckdb, cached remotely when inputs are unchanged).
6. core is throughput-bound on 4 vCPU: 5,343 s of test time in a 1,499 s execution phase (3.56x).
7. Superseded PR runs: 45 of last 100 runs cancelled; in the 32-run sample they burned 4,118 runner-minutes (27%).
## e. Run outcomes
sampled 32: pull_request/cancelled=12, pull_request/failure=2, pull_request/success=9, push/failure=1, push/success=7, schedule/failure=1
last 100: pull_request/action_required=3, pull_request/cancelled=45, pull_request/failure=11, pull_request/success=19, push/failure=3, push/success=13, schedule/failure=4, schedule/success=2
cancelled runs (last 100): 45; minutes run before cancel p50=29.6 p90=64.9

## a. Job duration (successful jobs), minutes: p50 / p90 / n
| lane | linux | macos | windows | linux-arm |
|---|---|---|---|---|
| product | 10.7 / 17.7 / 27 | 9.3 / 24.1 / 22 | 9.4 / 14.8 / 26 | - |
| core | 28.0 / 34.7 / 24 | 29.9 / 33.7 / 19 | 29.6 / 37.6 / 19 | - |
| checks | 17.8 / 23.3 / 20 | 23.7 / 33.3 / 18 | 25.4 / 27.9 / 19 | - |
| corpus_duckdb | 5.5 / 7.1 / 27 | 3.4 / 4.7 / 22 | 4.5 / 5.4 / 27 | - |
| corpus_h2 | 5.6 / 6.9 / 27 | 3.2 / 4.9 / 27 | 3.9 / 4.9 / 27 | - |
| pct_duckdb | 8.7 / 11.9 / 28 | 9.6 / 13.3 / 26 | 7.5 / 10.0 / 29 | - |
| pct_h2 | 8.3 / 10.1 / 28 | 9.1 / 11.0 / 23 | 5.7 / 7.4 / 28 | - |
| pct_postgres | 7.3 / 8.7 / 29 | 7.2 / 8.4 / 25 | 5.8 / 6.1 / 28 | - |
| pct_channel_b | 6.9 / 8.5 / 29 | 4.8 / 5.5 / 24 | 10.0 / 10.6 / 27 | - |
| edge_net | 9.8 / 13.8 / 28 | 11.8 / 16.7 / 23 | 8.9 / 12.9 / 28 | - |
| parser_equivalence | 10.2 / 10.9 / 24 | 11.1 / 13.6 / 22 | 9.8 / 10.7 / 24 | - |
| stress | 12.8 / 17.1 / 28 | 16.6 / 19.3 / 24 | 14.7 / 18.8 / 28 | - |
| warehouse | 10.8 / 14.3 / 28 | 12.8 / 22.0 / 20 | 12.8 / 17.3 / 28 | 9.8 / 15.5 / 29 |
| datacube | 17.9 / 21.1 / 27 | 25.6 / 27.6 / 22 | 15.9 / 17.5 / 25 | - |
| ui | 7.7 / 9.4 / 29 | 3.1 / 4.9 / 24 | 4.7 / 7.1 / 29 | - |
| sdlc | 4.9 / 5.5 / 29 | 2.5 / 3.0 / 24 | 2.1 / 3.3 / 29 | - |
| setup | 0.1 / 0.1 / 32 | 0.1 / 0.1 / 32 | 0.1 / 0.1 / 32 | 0.1 / 0.1 / 32 |
| guard pins shrink only | 0.4 / 0.5 / 31 |
| gates green | 0.1 / 0.1 / 16 |

## Runner minutes per run (sum of job durations), attempt-1 successful runs: p50
linux: p50 167 min, p90 181 min (n=12)
macos: p50 172 min, p90 221 min (n=12)
windows: p50 170 min, p90 184 min (n=12)
linux-arm: p50 10 min, p90 10 min (n=12)

## b. Linux lane step breakdown, p50 seconds (successful jobs)

### linux
| lane | job | setup-job | checkout | cache-restore | prereqs | remote-cache-cfg | bazel-build-product | cache-save | wh-native-images | bazel-main | upload-logs | upload-wheel | post/complete | overhead (job - bazel) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| product | 644 | 1 | 8 | 32 | 0 | 0 | 602 | 0 | 0 | 0 | 0 | 0 | 0 | 42 |
| core | 1680 | 1 | 8 | 30 | 0 | 0 | 0 | 0 | 0 | 1630 | 2 | 0 | 0 | 50 |
| checks | 1070 | 1 | 9 | 37 | 0 | 0 | 0 | 0 | 0 | 1018 | 2 | 0 | 0 | 52 |
| corpus_duckdb | 333 | 1 | 8 | 29 | 0 | 0 | 0 | 0 | 0 | 283 | 1 | 0 | 0 | 50 |
| corpus_h2 | 336 | 1 | 8 | 32 | 0 | 0 | 0 | 0 | 0 | 279 | 1 | 0 | 0 | 57 |
| pct_duckdb | 524 | 1 | 9 | 34 | 0 | 0 | 0 | 0 | 0 | 468 | 1 | 0 | 0 | 56 |
| pct_h2 | 498 | 1 | 8 | 32 | 0 | 0 | 0 | 0 | 0 | 450 | 1 | 0 | 0 | 48 |
| pct_postgres | 441 | 1 | 8 | 32 | 0 | 0 | 0 | 0 | 0 | 393 | 1 | 0 | 0 | 48 |
| pct_channel_b | 413 | 1 | 9 | 33 | 0 | 0 | 0 | 0 | 0 | 366 | 1 | 0 | 0 | 47 |
| edge_net | 587 | 1 | 8 | 32 | 0 | 0 | 0 | 0 | 0 | 539 | 2 | 0 | 0 | 48 |
| parser_equivalence | 614 | 1 | 8 | 31 | 0 | 0 | 0 | 0 | 0 | 566 | 1 | 0 | 0 | 49 |
| stress | 769 | 2 | 9 | 36 | 0 | 0 | 0 | 0 | 0 | 703 | 1 | 0 | 0 | 66 |
| warehouse | 650 | 1 | 8 | 33 | 0 | 0 | 0 | 0 | 330 | 248 | 1 | 3 | 0 | 73 |
| datacube | 1074 | 1 | 8 | 31 | 0 | 0 | 0 | 0 | 0 | 1033 | 2 | 0 | 0 | 41 |
| ui | 460 | 1 | 8 | 30 | 0 | 0 | 0 | 0 | 0 | 407 | 1 | 0 | 0 | 53 |
| sdlc | 292 | 1 | 8 | 33 | 0 | 0 | 0 | 0 | 0 | 229 | 1 | 0 | 0 | 63 |

### macos
| lane | job | setup-job | checkout | cache-restore | prereqs | remote-cache-cfg | bazel-build-product | cache-save | wh-native-images | bazel-main | upload-logs | upload-wheel | post/complete | overhead (job - bazel) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| product | 560 | 1 | 11 | 22 | 0 | 0 | 510 | 0 | 0 | 0 | 1 | 0 | 3 | 50 |
| core | 1797 | 1 | 10 | 20 | 0 | 0 | 0 | 0 | 0 | 1750 | 3 | 0 | 4 | 47 |
| checks | 1420 | 1 | 12 | 25 | 0 | 0 | 0 | 0 | 0 | 1368 | 4 | 0 | 4 | 52 |
| corpus_duckdb | 206 | 1 | 10 | 20 | 0 | 0 | 0 | 0 | 0 | 162 | 2 | 0 | 2 | 44 |
| corpus_h2 | 191 | 1 | 11 | 22 | 0 | 0 | 0 | 0 | 0 | 159 | 2 | 0 | 3 | 32 |
| pct_duckdb | 577 | 1 | 10 | 24 | 0 | 0 | 0 | 0 | 0 | 530 | 2 | 0 | 4 | 47 |
| pct_h2 | 543 | 1 | 11 | 24 | 0 | 0 | 0 | 0 | 0 | 505 | 2 | 0 | 5 | 38 |
| pct_postgres | 432 | 1 | 11 | 22 | 0 | 0 | 0 | 0 | 0 | 389 | 2 | 0 | 5 | 43 |
| pct_channel_b | 285 | 1 | 10 | 20 | 0 | 0 | 0 | 0 | 0 | 244 | 2 | 0 | 3 | 40 |
| edge_net | 707 | 1 | 10 | 20 | 0 | 0 | 0 | 0 | 0 | 668 | 2 | 0 | 3 | 39 |
| parser_equivalence | 665 | 1 | 11 | 23 | 0 | 0 | 0 | 0 | 0 | 617 | 2 | 0 | 5 | 48 |
| stress | 993 | 1 | 11 | 20 | 0 | 0 | 0 | 0 | 0 | 954 | 2 | 0 | 4 | 39 |
| warehouse | 765 | 1 | 10 | 26 | 0 | 0 | 0 | 0 | 154 | 553 | 2 | 4 | 3 | 58 |
| datacube | 1534 | 1 | 11 | 21 | 0 | 0 | 0 | 0 | 0 | 1488 | 4 | 0 | 5 | 46 |
| ui | 188 | 1 | 10 | 19 | 0 | 0 | 0 | 0 | 0 | 147 | 2 | 0 | 3 | 40 |
| sdlc | 147 | 1 | 10 | 19 | 0 | 0 | 0 | 0 | 0 | 106 | 1 | 0 | 3 | 41 |

### windows
| lane | job | setup-job | checkout | cache-restore | prereqs | remote-cache-cfg | bazel-build-product | cache-save | wh-native-images | bazel-main | upload-logs | upload-wheel | post/complete | overhead (job - bazel) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| product | 564 | 1 | 12 | 15 | 0 | 0 | 530 | 0 | 0 | 0 | 1 | 0 | 2 | 35 |
| core | 1774 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 1744 | 2 | 0 | 2 | 30 |
| checks | 1523 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 1488 | 3 | 0 | 2 | 35 |
| corpus_duckdb | 271 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 238 | 1 | 0 | 2 | 33 |
| corpus_h2 | 232 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 200 | 1 | 0 | 2 | 32 |
| pct_duckdb | 451 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 419 | 1 | 0 | 2 | 32 |
| pct_h2 | 339 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 307 | 1 | 0 | 2 | 32 |
| pct_postgres | 346 | 1 | 13 | 15 | 0 | 0 | 0 | 0 | 0 | 308 | 1 | 0 | 2 | 37 |
| pct_channel_b | 602 | 1 | 13 | 15 | 0 | 0 | 0 | 0 | 0 | 568 | 1 | 0 | 2 | 34 |
| edge_net | 532 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 502 | 2 | 0 | 2 | 31 |
| parser_equivalence | 588 | 1 | 12 | 15 | 0 | 0 | 0 | 0 | 0 | 556 | 1 | 0 | 2 | 32 |
| stress | 884 | 1 | 12 | 15 | 0 | 0 | 0 | 0 | 0 | 847 | 1 | 0 | 2 | 37 |
| warehouse | 766 | 1 | 12 | 15 | 0 | 0 | 0 | 0 | 434 | 304 | 2 | 3 | 2 | 29 |
| datacube | 952 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 919 | 3 | 0 | 2 | 33 |
| ui | 284 | 1 | 12 | 15 | 0 | 0 | 0 | 0 | 0 | 251 | 1 | 0 | 2 | 33 |
| sdlc | 129 | 1 | 12 | 14 | 0 | 0 | 0 | 0 | 0 | 98 | 1 | 0 | 2 | 31 |

## c. Queue wait (started - created), lane jobs, attempt-1 runs, seconds
linux: p50 317s, p90 1263s, max 2630s (n=385)
macos: p50 1403s, p90 3559s, max 5553s (n=310)
windows: p50 542s, p90 1454s, max 2457s (n=374)
linux-arm: p50 94s, p90 353s, max 695s (n=25)
setup (ubuntu-latest): p50 3s p90 266s

## d. Run wall clock (first job created -> gates green completed), attempt-1 completed runs
n=16: p50 74.7 min, p90 98.0 min, min 43.5, max 108.0
last lane job to finish: macos/checks=5, macos/datacube=4, windows/core=3, macos/edge_net=2, macos/core=1, macos/parser_equivalence=1
last platform to finish: macos=13, windows=3
  platform finished after first job created (linux): p50 33.9 p90 50.5
  platform finished after first job created (macos): p50 74.6 p90 98.0
  platform finished after first job created (windows): p50 39.5 p90 56.5
  platform finished after first job created (linux-arm): p50 13.5 p90 17.1
