# 2026-10-07 — Build rebuild L1a: the lanes as suites, the product lane, the downloads cached, the heavy targets out of the wildcard

The plan: `docs/REBUILD_PROGRAM_2026_10_06.md` §4 (L1, the first landing, agreed 2026-10-07: the CI work before
Phase 3 lands); the lane set and the reasons: `docs/build-inventory/program/PHASE_8.md` §8; the measurements:
`docs/build-inventory/program/evidence/phase8/CI_LANES_2026_10_07.md`.

What a full run was: 40 to 57 minutes, set by the build lane (`bazel build //...`: 42 minutes on Windows, because it
built the six corpus passes, which lanes 4 and 5 then computed again, and the 2 GB `//pct:ratchets`), then the browser
lane (23 minutes: a shell loop of `bazel run` harnesses, one at a time), with every Linux and Windows lane fetching
everything cold (GitHub's 10 GB cache cap had evicted every cache but macOS's; the cache held build outputs).

What changed:
1. **Every lane is a suite in `gates/BUILD.bazel`** (`//gates:core`, `checks`, `corpus_duckdb`, `corpus_h2`,
   `pct_duckdb`, `pct_h2`, `pct_postgres`, `pct_channel_b`, `parser_equivalence`, `stress`, `warehouse`, `datacube`,
   `ui`, `sdlc`; `browser` until L1b), run as `bazel test //gates:<lane>` on every platform; `lanes` is every lane,
   `heavy` the seven manual tests, `local` a suite of suites (292 tests, was 290: `//datacube:verify_smoke_test` and
   `//tools/guards:workflows_test` join). The old `misc` is gone: `json`, `pure-protocol`, the engine-runner smoke test
   and spec parity are `core`'s; Studio, Query and the query store are `ui`; SDLC and Depot are `sdlc`;
   `//datacube:app` (the native warehouse serving DataCube's site, a product wrapper) is the product job's. Two
   members differ from PHASE_8.md §8's table, to keep the local gate whole: `//core:postgres_arm_test` is in
   `core` (the table said `pct_postgres`), and `//pct:pct_discipline` is in `checks` while `//pct:pct_duckdb`'s own
   suite also holds it, so the `pct_duckdb` lane runs it too (seconds). `//datacube:verify_smoke_test` runs on macOS
   and Windows for the first time (it was the Linux-only browser lane's).
2. **The product job builds the product**: `//:java //:web //:wasm //:native //:sites //datacube:app`, then the two
   analysis checks as before (Bazel 10's flags over `//...`, plus the manual hand targets by name; A25), then **the
   lane guard**: `bazel query 'tests(//...) except tests(//gates:lanes) except tests(//gates:heavy)'` must be empty
   (a query's `//...` includes manual targets; today it names exactly nothing). `bazel build //...` is no longer a lane.
3. **Manual**: `//:update_generated` (so a wildcard build no longer builds `//pct:ratchets`) and the hand tools
   (`//tools/census:render_census`, `:lanes_diff`, `//tools/junit:compare_testcases`, `//wasm:startup`), each with a
   dated reason; the product job analyses them by name. Not the corpus passes or the layer queries: the audit showed
   the tag would change nothing there (the lanes' tests depend on them, so any build reaches them).
4. **The cache is the downloads only** (`~/.cache/bazel-repo`), one entry per platform and pin hash: every lane
   restores it; only the product job saves it, after its analysis of `//...` has fetched everything the build can
   reach (`actions/cache` never adds to an existing key, so a small lane saving first would have kept only its own
   downloads: the audit's blocker); `linux-arm`'s one lane saves for that platform. No build outputs are cached
   (the cap). The second run on a branch is the first that starts warm.
5. **actionlint as a test**: `//tools/guards:workflows_test` (bazel-skylib's `native_test` over the release archive
   pinned per platform in `MODULE.bazel` by the release's own checksums) replaces `gate.yml`'s `curl | tar` job,
   which fetched the binary with no checksum. shellcheck v0.10.0 is pinned the same way and handed to actionlint by
   path (the old job used the runner image's; a test runs nothing from the machine), so the embedded shell is still
   checked; pyflakes is off. A `.git` marker in the runfiles (`tools/guards/workflows.bzl`) makes them a project, so
   the call from `gate.yml` into `gates-run.yml` and its inputs are checked too (without it actionlint skips that
   check silently: the audit's finding, proven with a bogus input before and after). `bazel_skylib` is now a direct
   dependency, at the version the graph already resolved (1.9.0; the lock file did not change). `linux-arm` runs
   `warehouse` (was `native`).
6. **`//warehouse:postgres_live` and `:postgres_live_native` run for the first time**, in `warehouse` (PHASE_8.md
   Test-8): this landing's CI run decides whether they stay.

Not here (L1b, next): the browser harnesses as Bazel tests (the parked `bazel/exec` commits), the Linux-only tests
constrained by `target_compatible_with`, the Chromium install step and the harness loop deleted with the `browser`
suite, the hand tools' build test (their packages are private; L1b edits them). Trial rebase for L1b (PHASE_8.md U-17,
git only, in a scratch worktree): none of the four harness commits (P4-02, P4-03, P4-04, P4-08) applies onto main
without P4-01's shared harness module, so L1b rebases the five, dropping the 7,824-line file P4-01 added and the
audit follow-up removed.

Local gate on this tree: `bazel test --lockfile_mode=error //gates:local` green, 292 of 292. Landed on main as
`fd1b0ba77` (the commit's message has the audit's account).

**The first full run on the branch (37649064300, 2026-10-07 16:03 to 16:34 UTC): green, all 51 jobs.** It paid the
cache fill on every platform (the new key had no entry), so its minutes are the cold ones; the second run (L1b's) is
the first warm one. Minutes, Linux / macOS / Windows (/ Linux arm64): `browser` 22 (the transitional loop, gone in
L1b); `product` 15 / 8 / 15 — of which, on Linux, 4.9 fetching before the first compile, **2.2 the product build**
(652 actions, critical path 107 s: the native image), 3.8 analysing everything (which, cold, fetched every remaining
download: by design, so the saved cache is complete), 0.2 the two checks, 3.7 saving the cache; `checks` 12 / 8 / 18;
`datacube` 12 / 11 / 13; `core` 11 / 6 / 11; `corpus_duckdb` 9 / 3 / 8; `stress` 9 / 7 / 9; `pct_duckdb` 9 / 8 / 6;
`corpus_h2` 9 / 6 / 8; `pct_postgres` 8 / 7 / 5; `pct_channel_b` 7 / 3 / 9; `warehouse` 7 / 4 / 5 / 8; `pct_h2` 7 / 4 / 5;
`ui` 7 / 3 / 5; `parser_equivalence` 6 / 6 / 8; `sdlc` 6 / 3 / 4. Wall clock 30.6 minutes, against 40 to 57 before, with
nothing warm yet. Test-8 answered: `//warehouse:postgres_live` and `:postgres_live_native` passed on every platform;
they stay in `warehouse`.
