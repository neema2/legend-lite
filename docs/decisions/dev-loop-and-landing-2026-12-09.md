# The dev loop and landing a change (2026-12-09 and 2026-12-10)

*Moved word for word from `AGENTS.md` on 2026-12-10 (its sections "The dev loop" and "Landing a change", as they stood
before AGENTS.md was made terse; the user, 2026-12-10: "Let's rewrite agents.MD to be clean and terse if you think that
is better for agents/context"). `AGENTS.md` states the rules in brief and links here; this file is the text as it was
written, with the user's words and dates. A later ruling is added below as a dated "Amended" section, or as a new file
that names this one; its CI mechanics, when they change, are corrected in a dated "Since" section, as in
`pushing-to-main.md`. Word for word but for two links' targets, made relative to this folder.*

## The dev loop: focused tests here, everything else in CI (the user, 2026-12-09)

Rewritten 2026-12-09, when CI became about 10 minutes on 150 runners with a shared cache (the CI clean sheet,
`docs/records/ci-clean-sheet-2026-12-07/`): the local loop proves the change, CI proves everything else. The user's
words: "should we rethink our local dev loop strategy holistically?", then, of the tiers, "Yes widen, rarely rarely all
platforms, sometimes all heavy with cloud and sometimes without", and a standing yes to draft PRs for CI's feedback.
The sections it replaces (the fast dev loop of 2026-11-24, the fast setup of 2026-11-25: full local rounds, a session
for the heavy tests, a session per database lane) are, word for word,
[`docs/decisions/dev-loop-and-fast-setup-2026-11-24.md`](dev-loop-and-fast-setup-2026-11-24.md).

**The tiers:**

| Tier | What | Where | Time |
|---|---|---|---|
| 1. Focused | compile, then only what exercises the change: one test class (`--test_filter`), one corpus test (`bazel run //spec:corpus_one -- <duckdb\|h2> <test fqn>`), one PCT suite | the working session | minutes |
| 2. The draft PR | every per-push lane on Linux, cached: a test the change does not reach answers from BuildBuddy; widened by labels (below) | CI | about 10 minutes |
| 3. Landing | the PR's last green run, the merge on the user's word | CI | -- |

**The draft PR.** A session opens a DRAFT pull request as soon as it has a first commit worth checking, without asking
(the user, 2026-12-09), and pushes to it for each round of feedback. **Never push to a PR while its CI is running**
unless the push fixes a failure of that same run: a push cancels the run in progress (`gate.yml`'s concurrency), and
a run cancelled with one job left is a round thrown away (2026-12-09, PR #170: 96 jobs done, cancelled by a push of
unrelated work; the user: "This is the opposite of developer friendly fast loops"). New work waits on a local commit
or a scratch branch until the run ends, then goes up in one push. Marking it ready for review, and merging, stay the
user's word. Scratch branches (`claude/...`) stay free, for anything not meant for CI (the user, 2026-11-26: "Def can
push to scratch branches or make any number of branches you need without my permission").

**The labels** widen a PR's CI. `run-heavy` and `run-cloud` judge as the nightly does (a target on
`tools/ci/nightly_known_red.txt` is main's red and leaves the job green); the jobs `run-platforms` adds are judged
strictly. Their tests run cached, the cloud's too (since #173, 2026-12-09: a cloud test re-runs only
when its inputs change, and the night runs it afresh). **A label is one-shot** (the user, 2026-12-10: "Label one shot
yes"): it goes on for one run, on the final commit, put on or taken off only when no run is in progress, and it comes off
when that run ends. A label left on re-runs its jobs on every later push, and adding or removing one starts a new run,
cancelling one in progress, as a push does.

| Label | Adds | When |
|---|---|---|
| `run-heavy` | the nightly's heavy groups (`//gates:nightly_extra`: the server databases' PCT and #TS tests, PCT's other databases and channels, the door-parity and reference corpora, the reports, the scale measures) | sometimes: a change to core, the planner, a dialect, exec or the build |
| `run-cloud` | the cloud databases (Snowflake with its #TS tests, Databricks, BigQuery) | sometimes: a change a cloud database could answer differently |
| `run-platforms` | macOS, Windows, and Linux arm64's lanes | rarely: numerics, file paths, processes, the build |

Nothing joins a PR by itself: PRs never read the night (the simple nightly, 2026-12-09), and the plan job of `gate.yml`
adds only what a label asks for (`tools/ci/pr_plan.py`). The `workflow security` job runs zizmor over every workflow on
every PR; an exception is a line of `.github/zizmor.yml` with its reason.

**A major change takes the heavy run once, on its final commit.** This keeps two rulings of 2026-11-27 in the new
form: "Have to run the lanes always when making major changes" -- a change to core, the planner, a dialect, exec or
the build gets `run-heavy`, and `run-cloud` where a cloud database could answer differently, without asking; and "No
check twice" / "Don't start all the work if it's not done" -- the labels go on once the code is final (the session's
own round and the audit's fixes in), not on every draft push. The by-hand tests no label runs (`//gates:heavy_dispatch`:
the #IQ corpus, the Postgres regression, the probes needing a corpus or an account kept out of the repository) are
run by hand when the change can touch them.

**The nightly** (`nightly.yml`; its design of record is `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md`) runs
twice a day, at 00:41 and 12:41 UTC, each the other's backup: GitHub's cron has started this repository's schedules
hours late or not at all (`docs/gates/log/2026-12-09-github-cron-lateness.md`), so a night skips itself when another
started jobs in the last 6 hours (the user, 2026-12-10: "2 is good and let's run cloud for both"). It runs everything
AFRESH on every platform, the heavy groups and the cloud, and uploads every result, so the PRs that follow find them in
the cache; it is never a step of a landing, and PRs never read it. It tells people: one issue, open while there is
something to do, and, when tests newly fail, a comment on each PR merged since the previous night naming them. People
put entries on the known-red list and take them off (the user, 2026-12-09: "go on and come off are both human"); the
night names an entry that passed as ready to come off. A run whose every failure is the infrastructure's is re-run once,
PR and night alike (`auto-rerun.yml`, `tools/ci/rerun.py`). By hand: a dispatch is a night only with `night` on and
`platforms` set to `all` (and it skips itself if another night started in the last 6 hours); any other dispatch is a
trial, which tells nobody.

**What judges a change** is the tests' answers (core, PCT, the relational corpus, the stress corpus) and the product's
SQL size pins, which may only go down. SQL text staying the same is not a goal.

**How a session works:**
1. **The narrowest runner first.** A failure, local or CI's, is reproduced alone (its target, `--test_filter`,
   `corpus_one`); never a full regeneration to see one failure. No session runs `//gates:local`, the corpus or the
   stress suites as a round: the draft PR does. The one exception is condition 1 of a direct push to `main` ("Landing a
   change", below).
2. **Probe, don't guess.** Where a fix depends on a shape you have not seen (a typed tree, a plan, a SQL text), print
   it once with a temporary debug line in the Bazel tree (never committed) and the narrow runner, then write the fix.
3. **Read the whole round before fixing anything.** Every failure of a CI run is read and grouped first; the fixes are
   made together, then one push. A golden regenerated at the end of a step can carry a line that is not the step's:
   read every regenerated diff against what the step predicted.
4. **Never block on a run** (the user, 2026-11-25). Every long run in the background, its completion posting back;
   never a foreground wait loop. One Bazel server a container: while it builds, do what needs no Bazel (code in a
   second worktree, `git worktree add`, records, reviews), and research goes to subagents.
5. **An independent audit per step**, by a subagent given the diff and the rules, never the author's conclusion (high
   effort; xhigh before a landing), run beside the next work, its fixes in the next commit.
6. **Every test whose answer moves and every new difference from legend-engine** is gathered and brought to the user at
   the end of the step, with its register row.

**Traps:**
- At Bazel's default concurrency the container's memory limit kills a heavy test now and then (its log ends mid-run,
  the summary says `Killed`): rerun it alone, with `--jobs=3 --local_test_jobs=2`.
- In a cloud session, the Postgres-backed tests (`//core:is_numeric_probe_test`, `//datacube:verify_app_test` and the
  rest) fail only because the container runs as root: run them through `tools/postgres/as_unprivileged.sh`.
- A cloud database run by hand in a session (rarely needed now: `run-cloud`) takes its credentials from
  `tools/cloud-lane-credentials.sh <database>` with the Legend Dev environment's AWS key, and
  `LEGENDLITE_PCT_CLOUD_PROPERTIES=$HOME/.legendlite/cloud-pct.properties`; nobody pastes a key anywhere
  (`docs/CLOUD_SESSIONS.md`).
- A session in another account cannot be reached with `get_session` or `send_message`; its work reaches this one only
  through a pushed branch.

## Landing a change

The rules of the former "Pushing to main", in one order; its text as written is
[`docs/decisions/pushing-to-main.md`](pushing-to-main.md).

- **A change lands through a pull request, merged on the user's word** (the draft PR above), or by the direct push
  below. A landing of more than one change (a long-lived branch, a merge of `main` carried back) always goes through a
  PR, so CI runs before it lands. That CI is Linux, as every PR's, with no `run-platforms` needed: the other platforms
  are checked by the nightly, twice a day (the user, 2026-12-10: "No PR CI stays fast on Linux, the 2 nightly CI check
  other platforms"). So does a
  change large enough to need an independent review (`.github/pull_request_template.md`). A documentation-only PR gets
  no gate run (`gate.yml`'s `paths-ignore`), so `gates green` never reports on it: the owner merges it by bypass.
- **No session pushes to `main` without the user's explicit word, in that session** (the user, 2026-10-26, after a
  170-commit landing went straight to `main`, turned 15 CI lanes red, and was reverted and reset). A ratified plan that
  names a landing is not the go. A revert, a reset or a force push of `main` is likewise the user's call, never a
  session's own.
- **A direct push to `main`**, for one small change the user asked to land (decision D17's fast loop), needs all of
  the following. `main`'s ruleset lets the repository owner push, and sessions run as the owner, so these are kept by
  convention, not by GitHub:
  1. **The local gate is green.** Rebase onto the latest `origin/main`, then
     `bazel test --lockfile_mode=error //gates:local`; say so in the commit message ("local gate: //gates:local green").
     It is lighter than CI: the heavy lanes and `bazel build //...` run there only.
  2. *(Retired 2026-12-07, kept so the numbering holds: the CODEOWNERS path for Windows-sensitive changes. The Windows
     guard is the nightly, and `run-platforms` on a PR.)*
  3. **Revert on red.** After the push, watch `main`'s CI; if it goes red, revert your own commit at once, fix it in a
     PR, and tell the user either way.

  The conditions are necessary, never sufficient: a session that has met them says so and asks. (Not carried here; it
  stays in the original text in `docs/decisions/pushing-to-main.md`: the build rebuild program's landing without PRs,
  2026-10-06, and its question OD-9, which the original called open. The 2026-10-26 rule applies "whatever the rules
  above say", so a branch landing goes through a PR.)

## Since (2026-12-10)

What has changed in the mechanics this ruling describes (the plan "CI where Bazel judges",
`docs/records/ci-bazel-judges-2026-12-10/PLAN.md`, approved by the user, 2026-12-10: "Yes go"):

- **Bazel judges.** Every job's result, a PR's and the night's, is Bazel's exit code; `tools/ci/nightly_verdict.py` is
  deleted. Bazel's event log is read only to describe (`tools/ci/bep.py`: the job's summary, and the `results.json` the
  night's report reads). One thing still reads Bazel's console, a stated exception: the warehouse's launch check, a
  `bazel run` of the server that greps its refusal (the plan's 6.6; the user, 2026-12-10: "Keep the bazel run check").
  The plan's PR 3 removed the other two: the exit-4 check that greened a macOS or Windows job holding only Linux-only
  tests went with the tag filter that caused it (a test's platforms are its own `target_compatible_with`, and Bazel
  skips a test incompatible with the platform, exiting 0 even when it skips every test of a job), and the late shards'
  analysis is a `bazel build --nobuild`, judged by its exit. `tools/ci/bazel-retry.sh` is gone (PR 2): Bazel's own
  flags prevent what infrastructure trouble they can (a test command never retries, which would rewrite its event log; a
  build keeps Bazel's own retry of a lost cache blob, the user, 2026-12-10: "Yes, builds keep Bazel's retry"), and a job
  that still fails on it is rerun whole, once, by `tools/ci/rerun.py`, from facts alone: a test job's `results.json`, a
  failed build's recorded Bazel exit (a build writes no event log), and GitHub's own job and step results, never a log's
  text.
- **The known reds are two test suites**, `//gates:known_red` and `//gates:cloud_bigquery_known_red`, replacing
  `tools/ci/nightly_known_red.txt`. No gating job runs them, so `run-heavy` and `run-cloud` are judged strictly, as
  `run-platforms` was; the nightly runs them in report-only jobs, a job being report-only exactly when it runs one of
  these suites alone (`gates-run.yml`). The user, 2026-12-10: "PR can never tag something as known failure", and "The
  red tag right now is transition tag on nightly only until we fix all the heavy jobs": a PR never adds one, the user
  does by a direct push to `main`. No special guard holds it (the user, 2026-12-10: "Don't we just want some very
  generic rule that PR doesn't have skipped tests?"): the lane guard and `//tools/ci:heavy_groups_test` (every heavy
  test in one group) make any such edit plain, and once the heavy failures are fixed, every test outside those groups
  is in a lane a PR runs (below). The suites stay, normally empty, as the nightly's quarantine (the user, 2026-12-10:
  "I don't think it's a bad idea to have a mechanism to quarantine failed jobs in nightly regardless").
- **The nightly retries a failing test once**, as PRs do (`--flaky_test_attempts=2`), and the night's report lists
  every flaky test with how many of the last 10 nights it flaked. The user, 2026-12-10: "Can do retry but Just always
  report on flaky tests".
- **The heavy correctness tests run on every PR** (the plan's PR 5; the user, 2026-12-10: "For 5, I think all heavy
  tests pass now?"): the server databases' PCT and #TS tests, PCT's other lanes and channels, and the corpora and
  oracles are the lanes `servers`, `pct_more` and `corpora` of `//gates:lanes`, packed into every PR's shards, and
  into Linux x86's night: the other platforms' nights run `//gates:lanes_every_platform`, every lane but those three
  and `browser` (the browser harnesses and the workflows' linter), for now (the user, 2026-12-11: "Yes keep heavy to
  Linux for now"; a suite says what each platform's CI runs, a test's `target_compatible_with` only where it cannot
  run: `tools/ci/platform_suites.bzl`). `run-heavy` now adds only the night's measurements and scale tests
  (`//gates:nightly_extra`: the seam benchmarks, DataCube's measures and tour, the #TS scale measures). Every test is
  in a lane, which every PR runs, but the by-hand ones (`//gates:heavy_dispatch`), the night's measurements and scale
  tests, the cloud databases and the known reds, each in its group of `//gates:heavy` (the lane guard and
  `//tools/ci:heavy_groups_test`); Bazel would still skip a lane test incompatible with Linux x86-64, as it skipped
  `//tools/guards:classpath_test` everywhere until it ran again (2026-12-11).

## Amended (2026-12-10): the merge flow

`merge-flow-2026-12-10.md` (the user, 2026-12-10: "mostly take me out of the merge flow"). "A change lands through a
pull request, merged on the user's word" and "Marking it ready for review, and merging, stay the user's word" become an
agent's for its own PR, once `gates green` holds through the merge queue, an independent audit at the PR's tier passed
for the exact commit, its design is signed off or confirmed unneeded, and no escalation is open (its section 3); someone
else's PR lands on the user's approving review. "The owner merges it by bypass", for a documentation-only PR, becomes
the interim rule of its section 6, until `gates green` reports on every PR. Revert on red becomes: roll forward if the
fix is simple, else a revert PR (section 5). The audit's effort follows the PR's tier, in place of "high effort; xhigh
before a landing" (section 4). Step 6's "every test whose answer moves" is defined, and goes to the user unmerged
(section 2).

*Amended 2026-12-11:* the merge flow's amendment of that day lets the audit pass for an earlier commit and carry to the
one that merges, across Markdown outside the rules and clean merges of `main` (its "an audit carries forward").

## Amended (2026-12-12): a major change no longer takes the heavy run

The user, 2026-12-12: "You don't need heavy anymore we need to fix that in agents.md".

"A major change takes the heavy run once, on its final commit" is withdrawn for `run-heavy`, and with it the labels
table's "when" for that label. It kept two rulings of 2026-11-27 while `run-heavy` held the heavy correctness tests;
every PR runs those since 2026-12-10 ("The heavy correctness tests run on every PR", above), so the lanes do run
always, and no PR needs the label to land. `run-heavy` adds only the night's measurements and scale tests
(`//gates:nightly_extra`), for a session that wants those numbers on a PR. `run-cloud` where a cloud database could
answer differently, `run-platforms` and the by-hand tests are as they were. The merge flow's amendment of the same
day takes the label out of its tier table.
