# gate.yml failures, 2026-11-16 .. 2026-12-07 (read-only analysis, 2026-12-07)

Runs: 271 = 100 cancelled (all superseded by a newer push, 100/100 verified) + 43 action_required (fork PRs, never ran)
+ 128 with a verdict (68 green, 12 of them only after a manual re-run; 60 red).
Red run-attempts: 72 = 18 REAL (25%) + 53 NOT REAL (74%) + 1 zero-job startup failure (44338040553).
By event: nightly 12 red attempts / 20 runs -> 0 real; push main 9 / 25 -> 1 real (shrink-only guard); PR 51 -> 17 real.
Manual re-runs: 12 runs (all attempt 2, all green): 12/12 not real. red->green 1143 min total (19.1 h): 815 min waiting
for a human, 332 min re-run wall; median 41.5 min.

Gate bug: a macOS job "not acquired" makes the macos reusable-workflow result "abandoned"; `gates green` only greps
failure|cancelled, so 17 red runs had a GREEN required check, 3 of them hiding real macOS failures
(45788970603, 46762929697, 46904294108; results array verified: ["success","abandoned",...]).

Files: gate_runs_window.tsv, jobs_all.tsv, classified_jobs.tsv, red_runs.tsv, reruns.tsv, logs/*.log.gz, raw/*.json
