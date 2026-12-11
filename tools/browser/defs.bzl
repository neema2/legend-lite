"""browser_test: a Playwright harness as a hermetic js_test against the pinned Chromium (Bazel workplan P1-14)."""

load("//tools/js:defs.bzl", "node_test")
load("//tools/platforms:defs.bzl", "compatible_with")

# The platforms Chrome for Testing builds chromium-headless-shell for (tools/browser/extensions.bzl): the pinned
# browser, its aliases and every browser_test are skipped everywhere else (Bazel workplan P1-19).
CHROMIUM_PLATFORMS = {
    "linux_aarch64": "linux_arm64",
    "linux_x86_64": "linux64",
    "macos_arm64": "mac_arm64",
    "macos_x86_64": "mac_x64",
    "windows_x86_64": "win64",
}

CHROMIUM_COMPATIBLE = compatible_with(CHROMIUM_PLATFORMS.keys())

def browser_test(name, entry_point, data = [], env = {}, tags = [], size = "medium", target_compatible_with = CHROMIUM_COMPATIBLE, **kwargs):
    """A node_test (tools/js/defs.bzl) that drives the Chromium Bazel fetched (tools/browser/extensions.bzl), nothing from $HOME.

    The harness imports //tools/browser:pinned-chromium.mjs before 'playwright' (a harness that loads Playwright
    from anywhere but beside its own script calls `hermetic()` on it: site/verify.mjs), serves on
    127.0.0.1 port 0, writes temp files under TEST_TMPDIR and artifacts under
    TEST_UNDECLARED_OUTPUTS_DIR.

    target_compatible_with: where the test CAN run, every platform the pinned Chromium has by default; a narrower set
    replaces it for a harness that cannot run on some of them. Where CI CHOOSES to run a harness is not this: it is
    its lane in gates/BUILD.bazel (`browser`, which Linux x86-64 alone runs; CI where Bazel judges, PR 5, 2026-12-11).
    """
    node_test(
        name = name,
        entry_point = entry_point,
        data = data + [
            "//tools/browser:chromium_headless_shell",
            "//tools/browser:chromium_headless_shell_executable",
            "//tools/browser:pinned_chromium",
        ],
        env = dict({
            "PINNED_CHROMIUM": "$(rlocationpath //tools/browser:chromium_headless_shell_executable)",
            # belt and braces: if the import were forgotten, Playwright looks HERE, not in $HOME
            "PLAYWRIGHT_BROWSERS_PATH": "/nonexistent-use-pinned-chromium",
        }, **env),
        # the browser is ~200 MB of external files: runfiles symlinks, never copies into bazel-bin
        no_copy_to_bin = [
            "//tools/browser:chromium_headless_shell",
            "//tools/browser:chromium_headless_shell_executable",
        ],
        size = size,
        tags = tags + ["browser"],
        target_compatible_with = target_compatible_with,
        **kwargs
    )
