# CI leg, 2026-09-09 — the chain runs on GitHub Actions, through this script

`.github/workflows/gate.yml` runs **`tools/allgates.sh` itself**, not a
reimplementation of it: gate 1 alone first (fail-fast, the same rule as the
local chain), then gates 4, 5, 6, 7, 9, 8 as parallel jobs, `GATES=2,<n>` each
(gate 8 uses `-am`, so it needs no install). Gate policy — the G7 ceilings, the
G8 rename-goes-red roster, the skipped-is-not-a-pass detector, the tree
tripwire — therefore has exactly one home. **Never encode a gate in YAML.**

The oracle checkouts are cloned by `.github/actions/gate-env` at the commits
pinned in `tools/oracle-pins.env`, shallow and by SHA, into
`$GITHUB_WORKSPACE/oracles/legend-{engine,pure}` — the same sibling layout as a
developer's `~/legend`. `tools/oracle-roots.sh` (sourced by both scripts) then
FAILS the run when a checkout is missing **or sits on a different commit**;
`ORACLE_PIN_CHECK=0` downgrades the drift check for a deliberate pin bump.
Since 2026-09-10 (upstream boundary batch 1) the pins name ONE RELEASE:
`LEGEND_ENGINE_RELEASE` with the pure version derived from that release's own
pom, the SHAs are the release TAGS' commits, root `pom.xml` carries the same
two numbers for every upstream-facing module, and `tools/version-report.sh
--check` (run by `gate-env` right after `oracle_roots_check`) fails the job
when any identity disagrees; `oracle_roots_check` additionally verifies the
pinned SHA is the tag's commit whenever the checkout has the tag. A bump is
docs/UPSTREAM_BOUNDARY_HOMEWORK_2026_09_10.md §5, receipted in §5a.

**Three real defects the CI envelope surfaced**, all invisible on a laptop:

1. **`"${OFF[@]}"` under `set -u` aborted the script whenever `MVN_OFFLINE=0`**
   — i.e. on every CI run, since CI must resolve against a cold `~/.m2`. Bash
   3.2 treats an empty array as unbound. The idiom is `${OFF[@]+"${OFF[@]}"}`,
   which gate 8's `SFLAG` already used.
2. **Six `/Users/neemsandv/...` literal defaults** in core's test sources
   (prelude generator, spec-body census, eager-compile probe). Gate 1 also now
   receives `$R1 $R2`: it reads the spec checkouts, so on a bare runner one
   test failed outright and one assume-skipped. The root pom now owns the
   precedence — `-D` > `LEGEND_*_ROOT` env > `${user.home}/legend/...` — and
   forwards both roots to every test JVM via surefire.
3. **Gate 6 died with `OutOfMemoryError` in the Pure graph loader at 3 GB and
   again at 4 GB.** Cause, measured with GC logs: each PCT suite's Pure graph
   is a **2.0–2.8 GB live set** and a suite does not release it, so five suites
   sharing one fork stacked past 8 GB. It passes locally only because a 32 GB
   laptop hands the fork ~8 GB by default — the gate was one suite away from
   being red on any smaller machine. Fix in `pct/pom.xml`: `reuseForks=false`,
   one JVM per suite. Green at 4 GB, 1110/1110, **+13s (83s → 96s)** — the
   right trade for a lane that was silently sized to one developer's RAM.

CI pins `JAVA_TOOL_OPTIONS=-Xmx4g` (it caps the Maven JVM too, where the Pure
PAR generation plugin peaks around 2.5 GB). **Validate any chain change under
that same cap locally before pushing** — `JAVA_TOOL_OPTIONS=-Xmx4g
MVN_OFFLINE=0 tools/allgates.sh` — or the runner finds what the laptop hides.

**Lint the workflows before pushing them** (added the hard way, same day): the
first version of `gate.yml` filtered the lane matrix with a job-level
`if: ${{ ... matrix.lane.gate ... }}`. A job-level `if` may read only
`github`, `inputs`, `needs` and `vars` — so the FILE was invalid, GitHub ran
**zero jobs**, and the run appeared as a failure named after the file path with
no logs to read. The lane list is now data computed in a `setup` job and
consumed via `fromJSON`. `actionlint` flags exactly this in under a second:

    curl -sL https://github.com/rhysd/actionlint/releases/download/v1.7.7/actionlint_1.7.7_darwin_arm64.tar.gz | tar xz actionlint
    ./actionlint

A `lint workflows` job runs it in CI too, but note what that job CANNOT do: a
workflow whose own file is invalid never starts. The local run is the one that
protects `gate.yml` itself.
