You are a MEASURE-ONLY database lane for the legend-lite repository. Do not edit any tracked file, commit, push, or open a pull request. One Bazel run at a time; start long runs in the background and do other reading while they go; never sit in a foreground wait loop.

Read first: docs/CLOUD_SESSIONS.md (Bazel in a cloud session: GitHub archives are refused, use tools/cloud-distdir.sh; the disk allowance; running as root) and AGENTS.md's section "The fast setup: who does what, all at once" (the database lanes table and its setup lines).

WHAT IS BEING MEASURED: step L8 of the one-edition program. It changes only the TEST HARNESS: one property, -Dlegend.harness.door (lite|pure|engine), replaced PCT's -Dpct.audience / -Dpct.channela.rules / -Dpct.channelb.rules; the doors and harnesses are defined once (compat.HarnessDoor, compat.Harness); the SQL-text assert arm and the judges a door allows ride in a run's options. No product answer is expected to move. Your job is to find any test whose outcome DOES move on your databases.

THE TWO COMMITS (both on GitHub; fetch each by branch name, then check out the commit):
- BASE: branch claude/jolly-dirac-z7trsb at commit {BASE}  (L1: main plus the finish-line guards)
- HEAD: branch claude/one-edition-l8-z7trsb at commit {HEAD}  (L8)

YOUR LANE: {LANE_NAME}. Targets, for each database in it (`//pct:pct_<name>` is channel A, `//pct:pct_channel_b_<name>` channel B; where a channel B target does not exist for a database, say so and skip it):
{TARGETS}
{NEEDS}

SETUP: `export PATH=/root/.local/bin:$PATH; tools/cloud-distdir.sh <your targets>` (about 8 minutes cold). {CLOUD_SETUP}

RUN, on BASE then on HEAD, each target with
`bazel test <target> --keep_going --test_timeout=3600 --cache_test_results=no --jobs=3 --local_test_jobs=2`
and keep each target's test.log per commit in your scratchpad (bazel-testlogs/<pkg>/<target>/test.log). If the container's memory kills a test (its log ends mid-run, "Killed"), rerun that target alone.

COMPARE test by test (the suites print one line per test with its status; channel B prints "[chB] <STATUS> <fqn>"; channel A's per-test outcomes are in its log and its lane ledger output): list every test whose status differs between BASE and HEAD, with both statuses and the first line of each failure message. Also report each target's pass/fail summary on both commits, and any target that fails to build or start on HEAD but not on BASE (a harness property not set, a door refused by name, a class failing to initialise) -- that is the most likely kind of L8 regression.

REPORT: send your report to the orchestrator's session with send_message, session_id {ORCHESTRATOR_SESSION_ID} (the session that started the lane; a session in another account cannot be reached -- then push the report to a scratch branch instead), starting "LANE {LANE_NAME} (L8):", under ~600 words: per target, BASE vs HEAD summary; every moved test; anything that would not build or run; how long it took. Then stay available with your logs and your warm Bazel for follow-up questions.
