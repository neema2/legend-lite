"""Platform policy, in one place (Bazel workplan P1-19): the platforms the native and DuckDB targets support,
and the selects over them.

Each name below is a config_setting in //tools/platforms. platform_select(mapping, what) turns a mapping from
those names to values into a select, which fails with a clear message on a platform it does not list, and
the matching target_compatible_with, so a target using it is SKIPPED on every other platform instead of
failing analysis.
"""

PLATFORMS = [
    "linux_aarch64",
    "linux_x86_64",
    "macos_arm64",
    "macos_x86_64",
    "windows_aarch64",
    "windows_x86_64",
]

def _setting(name):
    if name not in PLATFORMS:
        fail("%s is not a platform of //tools/platforms (%s)" % (name, ", ".join(PLATFORMS)))
    return "//tools/platforms:" + name

def platform_select(mapping, what):
    """A select over the platforms named in `mapping`, and the target_compatible_with that allows exactly those.

    Args:
      mapping: platform name (PLATFORMS) to the value for it.
      what: what is selected, for the error on an unlisted platform.

    Returns:
      (the select, the target_compatible_with select)
    """
    values = select(
        {_setting(name): value for name, value in mapping.items()},
        no_match_error = "no %s for this platform (//tools/platforms: %s)" % (what, ", ".join(sorted(mapping))),
    )
    compatible = {_setting(name): [] for name in mapping}
    compatible["//conditions:default"] = ["@platforms//:incompatible"]
    return values, select(compatible)

def compatible_with(names):
    """The target_compatible_with that allows exactly the named platforms (PLATFORMS) and skips every other."""
    compatible = {_setting(name): [] for name in names}
    compatible["//conditions:default"] = ["@platforms//:incompatible"]
    return select(compatible)

# Where legend-lite's compiler builds as a native library (//native:compiler: GraalVM's native-image with the host's C
# toolchain), and so where everything that loads it runs: //python's tests, and DataCube's test against Python's engine
# with the engine it starts (2026-10-08: one list, its three users name it). Windows on x86-64 as the warehouse's image
# is; not Windows on Arm (no GraalVM there).
COMPILER_LIBRARY_PLATFORMS = ["linux_aarch64", "linux_x86_64", "macos_arm64", "macos_x86_64", "windows_x86_64"]

# DuckDB's spelling of the platforms its extensions are published for (extensions.duckdb.org/v1.5.5/<name>/), by ours:
# the one mapping behind every extension MODULE.bazel pins as duckdb_*_extension_<name> -- the warehouse's postgres
# extension (warehouse/defs.bzl) and Python's httpfs, iceberg and avro (//python:wheel_duckdb). 2026-10-12: the two
# hand-spelled copies made one. MODULE.bazel cannot load this file, so its pin tables spell the same five DuckDB names
# by hand and must keep listing these. Not the JDBC jar's library names (//warehouse: both macOS builds are
# osx_universal there).
DUCKDB_PLATFORMS = {
    "linux_aarch64": "linux_arm64",
    "linux_x86_64": "linux_amd64",
    "macos_arm64": "osx_arm64",
    "macos_x86_64": "osx_amd64",
    "windows_x86_64": "windows_amd64",
}

# A CONSTRAINT SAYS WHERE A TEST CANNOT RUN; A SUITE SAYS WHERE CI RUNS IT (CI where Bazel judges, PR 5, 2026-12-11;
# docs/records/ci-bazel-judges-2026-12-10/PLAN.md section 6.8). The user, 2026-12-11, of constraints put on tests to
# keep CI from running them elsewhere: "What is the right expert bazel way to do this 'run everything on Linux x86, run
# subset on everything else'? That makes it simple and easy", and of PR 3's: "Why are we not also fixing pr3 browser
# ones?", then "We shouldn't just group these tests as a grouping or something?". So a target_compatible_with here is a
# fact about a test (it cannot pass there): Bazel skips the test there, a desk's run as CI's, when it comes in a suite
# or a wildcard, or with --skip_incompatible_explicit_targets (as CI names a shard's tests), and exits 0 even if it
# skips them all (named alone without that flag, `bazel test` refuses it and exits 1). What each CI platform CHOOSES to
# run is a test suite of gates/BUILD.bazel's lanes, never a constraint: `lanes` on Linux x86-64, `lanes_every_platform`
# on macOS, Windows and Linux arm64. LINUX_X86_64_ONLY, which PR 3 (2026-12-10) put on 17 tests CI ran on Linux x86-64
# alone as a matter of cost (DataCube's browser harnesses, Query's, Studio's, the site's, Query's hand tools' build
# test, the workflows' guard; before it, CI's tag `ci-linux-only`), and #211's first cut on the heavy correctness tests,
# is gone with that: those tests run on any desk they can run on again, and CI keeps them on Linux x86-64 by their lanes
# (the 17 are the lane `browser`; the heavy ones `servers`, `pct_more` and `corpora`).

# THE TESTS THAT CANNOT RUN ON WINDOWS (2026-12-11, the independent audit of CI where Bazel judges, PR 5, #211, finding
# M1: https://github.com/neems2/legend-lite/pull/211#issuecomment-7604772374): Trino's ten PCT targets
# (pct/BUILD.bazel; Trino 483 exits 100 off Linux and macOS). Bazel skips them on Windows, a desk's or a later trial's;
# today CI runs them on Linux x86-64 alone in any case (//gates:servers is no lane of //gates:lanes_every_platform).
LINUX_AND_MACOS = compatible_with(["linux_aarch64", "linux_x86_64", "macos_arm64", "macos_x86_64"])

# THE TESTS THAT CANNOT RUN OFF LINUX, either CPU (2026-12-11, the second audit of #211, finding N1:
# https://github.com/neems2/legend-lite/pull/211#issuecomment-7605593838): the Python lock's re-resolution
# (tools/python/BUILD.bazel), whose check compares the lock's whole text, and the text PyPI's resolution writes on
# Linux, x86-64 and arm64 alike, is not the text it writes on macOS or Windows. Today CI runs it on Linux x86-64 alone
# in any case (//gates:corpora is no lane of //gates:lanes_every_platform).
LINUX_ONLY = compatible_with(["linux_aarch64", "linux_x86_64"])

INCOMPATIBLE_WINDOWS = select({
    "@platforms//os:windows": ["@platforms//:incompatible"],
    "//conditions:default": [],
})
