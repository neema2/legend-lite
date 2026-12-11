"""NO SWIFT TOOLCHAIN (the pauses of PR CI, 2026-12-11): what @build_bazel_rules_swift_local_config is here, in its
place (MODULE.bazel's override_repo).

rules_swift reaches the module graph through aspect_rules_js (`bazel mod explain rules_swift`), and registers the
toolchains of that repository, which its module extension makes by detecting the machine's Swift: where `swiftc` is on
the PATH, as on GitHub's Ubuntu runners, it compiles and links a test program. Bazel loads every registered toolchain
before it resolves any, and the repository is `local = True`, so every Bazel server ran it once, at its first analysis:
in CI, once a job, a median of 17.2 s (58 at most) in 41 of a run's 42 jobs and 13.7 and 15.2 s with the runner to
itself (the profiles of 2026-12-11, docs/records/ci-bazel-judges-2026-12-10/PLAN.md 6.12), during which the analysis
waited. Nothing here builds Swift, so the repository is this one: a BUILD file with no toolchain, which the
registration's `:all` finds empty.
"""

def _no_swift_impl(rctx):
    rctx.file("BUILD.bazel", "# No Swift toolchain: nothing in this repository builds Swift (tools/cc/no_swift.bzl).\n")

no_swift_toolchain = repository_rule(
    implementation = _no_swift_impl,
    doc = "An empty repository in place of rules_swift's detected toolchains.",
)
