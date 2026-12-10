# The fast dev loop and the fast setup (2026-11-24 and 2026-11-25)

*Moved word for word from `AGENTS.md` on 2026-12-10 (its lines 968-1115 at `ca100650`), found missing by the final
audit of the AGENTS.md briefing: when AGENTS.md became a briefing (2026-12-09), these two sections were left to git
history while their rulings are still cited. Superseded by the dev loop of 2026-12-09
(`dev-loop-and-landing-2026-12-09.md`; in brief, AGENTS.md's "The dev loop"), except what it carries; the rulings
quoted here stand where it does not say otherwise.*

## The fast dev loop (the user, 2026-11-24: "write this down so we stick to this loop")

A full round is 1-2 hours and a corpus regeneration about 40 minutes; one Bazel run at a time per container. So:

1. **A failure goes through the narrowest runner first, never a full regeneration.** A corpus test:
   `bazel run //spec:corpus_one -- <duckdb|h2> <test fqn>` (about 2 minutes); a PCT or core test: its own
   target with `--test_filter`. Only when every failure of a round is fixed this way does the step regenerate.
2. **Probe, don't guess.** Where a fix depends on a shape you have not seen (a typed tree, a plan, a SQL text), print
   it once with a temporary debug line in the Bazel tree (never committed) and the narrow runner, then write the fix.
3. **Read the whole round before fixing anything.** Every failure of a round is read and grouped first; the fixes
   are made together; then ONE regeneration and ONE confirming round per step -- never a regeneration per fix.
4. **The cadence** (2026-11-24, docs/records/compat-b3-progress.md): a fast check after editing (the guards, the census,
   the touched packages: 5-15 minutes); one full round per step; one independent review per step, run beside the next
   work, its fixes in the next commit; the warm lanes only for a change a database could answer differently, and at
   milestones; CI at milestones through the pull request.
5. **While a run goes, do the next thing** (edit in another tree, write the record, prepare the next step) -- never
   wait idle, never start a second Bazel run.
6. **Never block on a run** (the user, 2026-11-25: "make sure we're not always blocking waiting for something in
   background to finish"). Start every long run in the background and let its completion post back; never hold a turn
   in a foreground wait loop (`until ...; sleep`) for a run to end. The one limit is one Bazel server per container:
   while it builds, the work is whatever needs no Bazel -- code, test fixes, records, reviews.

## The fast setup: who does what, all at once (the user, 2026-11-25)

The loop above says what one session does. This is how the work is spread so nothing waits on anything else. The
user's words: "we have to go much much much much much faster"; "very fast loops and then at end of a big chunk or big
step or big milestone do in parallel round of testing, independent audit, update a PR so CI can run in parallel early,
and the subset of the manual tests and heavy tests in subagent or another session, and use the warm lanes"; "when run
long things here run them in background so you can parallelize to do research or other read-only work so we not
sitting idle". Tried on the edition program's step 1 (2026-11-25): a database lane went from nothing to its report in
about 30 minutes.

**Who does what:**

| Work | Where | Model |
|---|---|---|
| Design, code, the fast test loop | the working session (the best code and reasoning stay here) | the session's own |
| Research and other read-only work while a run goes | subagents | Opus 5.5 |
| Independent audits | subagents, given the diff and the rules, never the author's conclusion | Opus 5.5 at high effort; xhigh before a landing |
| Full rounds, the local gate, heavy and manual tests | a new session for each big step | Opus 5.5 at medium effort |
| The server and cloud database lanes | one new session per group of databases, measure only | Opus 5.5 at medium effort |

**What judges a change** is the tests' answers (core, PCT, the relational corpus, the stress corpus) and the product's
SQL size pins, which may only go down. SQL text staying the same is not a goal, and no harness is built to check it.

**For every small change, in the working session (minutes):** compile, then run only what exercises it: one test
class (`--test_filter`), one corpus test (`bazel run //spec:corpus_one -- <duckdb|h2> <test>`), one PCT suite.
No full round and no regeneration for a small change.

**At the end of each big step, all of these at once:**
1. the full round and `//gates:local` in a new session, so the working session's one Bazel stays free;
2. an independent audit of the step's diff;
3. a push to the pull request's branch, so CI runs on every operating system;
4. the heavy and manual lanes in another session;
5. a round on the database lanes.

**Every database lane, every major change** (the user, 2026-11-27: "Have to run the lanes always when making major
changes"): the embedded-server lanes, the cloud lanes and the heavy run (the local gate and the relational corpus) are
started for each big step without asking, and run again after the fixes its checks bring. Saving tokens is no reason
to leave one out.

**No check twice** (the user, 2026-11-27: "do we need to remember to only run the subset of heavy and manual that we
need/doesnt overlap with other stuff running?"; and, the same day, of lanes started before the code was final: "Don't
start all the work if it's not done that mean we have to do it again"). The outside runs start once, on the FINAL
commit: after the working session's own round and the audit of the last fixes are in and fixed. And each check has
one runner:
- **CI on the pull request** (`gate.yml`; the CI clean sheet, 2026-12-07, `docs/records/ci-clean-sheet-2026-12-07/PLAN.md`
  §14) holds every per-push lane (`gates/BUILD.bazel`, `lanes`: the product build, core, the guards, both corpora, PCT on
  DuckDB, H2 and Postgres (channel A), channel B on DuckDB, parser equivalence, stress, the warehouse, DataCube, the UI)
  on LINUX, as shards packed by measured time (`tools/ci/shards.json`, repacked by `tools/ci/repack.sh`; a new test in a
  lane fails `//tools/ci:shards_test` until repacked), with the numerics-sensitive lanes on Linux arm64 too. Test
  results are cached (an unchanged test answers from BuildBuddy). macOS, Windows and Linux arm run nightly, and the
  label `run-platforms` adds them to a PR; PRs never read the night (the simple nightly, 2026-12-09:
  `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md`). **The nightly** (`nightly.yml`, started daily by the
  clock, GitHub's 06:41 and 09:47 UTC schedules its backups) runs everything afresh on every platform, the heavy groups
  and the cloud databases, and fills the cache the PRs read; its failures go to its issue and to the PRs merged since
  the night before. A target red on main is on `tools/ci/nightly_known_red.txt`: people add and remove its entries.
  With CI running, NO session reruns the local gate, the corpus or the stress suites; a red CI job is reproduced
  alone, by the session that will fix it.
- **The database lanes** hold what CI cannot: PCT's two channels on the databases with no per-push lane (channel B alone
  on Postgres), and each database's own manual tests the change can touch (the time-series replays on ClickHouse,
  Postgres and Snowflake when the library's text moved; MongoDB's plan test).
- **The heavy session** holds only the manual tests left over that the change can touch (`gates/BUILD.bazel`, `heavy`:
  lite's own PCT channel A, channel B on H2, channel B twice). Measurements, benchmarks and probes that judge nothing
  are not run for a landing.
- **The working session** runs its focused round before the push (it overlaps CI's Linux lanes on purpose: a push that
  is red on something a local run shows wastes a CI cycle) and the equality measure.

The working session goes on to the next step meanwhile. What the checks find is fixed in the next commit. Every test
whose answer moves and every new difference from legend-engine is gathered and brought to the user at the end of the
step, with its register row.

**While a run goes in the working session:**
- it runs in the background and its completion posts back (rule 6 above: never a foreground wait loop);
- code for the next step is written in a second worktree (`git worktree add <dir> <branch>`), because a tree Bazel is
  building must not be edited; it is merged into the build tree when Bazel is free;
- research for the steps ahead goes to subagents: an inventory of the guards a draft will trip, a sheet of the rows to
  add with upstream's own text beside lite's, the list of tests that will judge a change.

**Scratch branches** (the user, 2026-11-26: "Def can push to scratch branches or make any number of branches you
need without my permission"): a session may create and push any number of scratch branches (`claude/...`) without
asking: work in progress for a worker session to build or measure, a backup of an edit tree, a worker's own results.
So the pull request's branch carries verified work only, and a push to it is a deliberate CI run. Never `main`, and
never a merge of a pull request, without the user's word (below).

**Starting a session** (`create_session`): the environment **Legend Dev** (it sets `DB_AWS_ACCESS_KEY_ID` and
`DB_AWS_SECRET_ACCESS_KEY`, which the cloud lanes need), `model` Opus, `effort` medium, `source_url` this repository,
`source_revision` the branch under test, and a prompt that says: measure only (no tracked file edited, no commit, no
push, no pull request); one Bazel at a time, long runs in the background; what to read (`docs/CLOUD_SESSIONS.md`); the
setup command; the commits to compare; exactly what to report; and to send the report to the orchestrator's session
with `send_message`, then stay available with its logs and its warm Bazel. The reply arrives as a notification.

**The database lanes,** one session each (two or three embedded servers fit a container):

| Lane | Targets (`//pct:pct_<name>` is channel A, `//pct:pct_channel_b_<name>` channel B) | Needs |
|---|---|---|
| Postgres, Trino | `postgres`, `trino` | Postgres run unprivileged (`tools/postgres/as_unprivileged.sh`) |
| MariaDB, MySQL, ClickHouse | `mariadb`, `mysql`, `clickhouse` | nothing |
| SQLite, MongoDB | `sqlite`; `mongodb` (channel A only) | nothing |
| Databricks | `databricks` | credentials |
| Snowflake | `snowflake` | credentials |
| BigQuery | `bigquery` | credentials |

A lane's setup: `export PATH=/root/.local/bin:$PATH; tools/cloud-distdir.sh <its targets>` (about 8 minutes cold). A
cloud lane also needs, in `~/.bazelrc`, `test --test_env=JAVA_TOOL_OPTIONS --test_env=HTTPS_PROXY
--test_env=https_proxy --test_env=NO_PROXY --test_env=no_proxy`, and its credentials:
`tools/cloud-lane-credentials.sh <database>`, then `export LEGENDLITE_PCT_CLOUD_PROPERTIES=$HOME/.legendlite/cloud-pct.properties`.
The script holds no secret: it reads the two environment variables and fetches the database's secret; nobody pastes a
key into a session, a message or the repository. A lane runs each suite with
`bazel test //pct:pct_<name> --keep_going --test_timeout=3600 --cache_test_results=no` and keeps each suite's
`test.log` per commit in its scratchpad, so a later round compares test by test without re-running the base. Its first
round is a baseline: a lane's value is its history.

**Measured (2026-11-25, the Databricks lane, 4 cores):** setup 8 minutes, credentials under a second, a cold build 1
minute, channel A about 5 minutes and channel B about 4 a commit. In the working session a full round is 1.5 to 2
hours and the local gate another 30 minutes, which is why neither runs there for a small change.

**Traps:**
- At Bazel's default concurrency the container's memory limit kills a heavy test now and then (its log ends mid-run,
  the summary says `Killed`): rerun it alone, and give a round `--jobs=3 --local_test_jobs=2`.
- Fourteen targets fail only because the container runs as root (the Postgres-backed tests,
  `//core:is_numeric_probe_test`, `//datacube:verify_app_test`): rerun them through
  `tools/postgres/as_unprivileged.sh` before calling one a regression.
- A golden regenerated at the end of a step can carry a line that is not that step's: read every regenerated diff
  against what the step predicted, and run the odd test alone on the base to see whether it had moved before.
- A session in another account cannot be reached with `get_session` or `send_message`; its work reaches this one only
  through a pushed branch.

