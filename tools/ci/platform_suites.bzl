"""THE SUITE EACH CI PLATFORM RUNS (CI where Bazel judges, PR 5, 2026-12-11;
docs/records/ci-bazel-judges-2026-12-10/PLAN.md section 6.8): one table, read by tools/ci/BUILD.bazel
(//tools/ci:shards_test holds each platform's shard map to exactly its suite's tests) and by tools/ci/repack.sh (through
shards.py: the suite a platform's map is packed from). The key is gates-run.yml's `platform`; its map is
tools/ci/shards-<platform>.json, or the PR map (tools/ci/shards.json) where it has none, the rule gates-run.yml and
night_caps.py follow. What each suite holds, and why, is gates/BUILD.bazel's.
"""

PLATFORM_SUITES = {
    # every lane: a PR's CI and Linux x86-64's night
    "linux": "//gates:lanes",
    # every lane but the heavy correctness lanes, and the lanes' parts but the tests CI runs on Linux x86-64 alone
    "linux-arm": "//gates:lanes_every_platform",
    "macos": "//gates:lanes_every_platform",
    "windows": "//gates:lanes_every_platform",
}
