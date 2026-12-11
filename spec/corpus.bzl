"""The relational corpus lanes (Maven gates 4, 5 and 11): both passes are cached build actions, and the lane is a
cheap test of their verdicts plus the diff tests of what they measure (Bazel workplan P3-01, P2-15)."""

load("@bazel_lib//lib:write_source_files.bzl", "write_source_files")
load("//tools/generators:defs.bzl", "UPSTREAM_ROOTS", "UPSTREAM_TREES", "program_jvm_flags")
load("//tools/java_run:defs.bzl", "java_run")
load("//tools/junit:defs.bzl", "junit_test")

_SELECT = ["--select-class=com.legend.rcorpus.MinimalCorpusTest"]

# (no scan order is imitated beyond the assert boundary's (register S14): the corpus lanes compare the database's own
# order, and a test that depends on an order
# its query does not define fails, a row of the lane's fail roster; the imitation of H2's scan order, its build flag
# and its engine-order register were deleted 2026-11-30, part B's B9 -- the user: "okay lets fail that test - seems
# like a bad test to depend on without ordering")

# what each pass MEASURES (MinimalCorpusTest.MEASURED): generated into its outputs, held to the committed
# spec/src/test/resources/rcorpus/ copies by the lane's diff tests; never edited by hand
_HOST_MEASURED = ["fail-roster", "skipped-roster", "unordered-register", "unwitnessed-roster"]

# THE CORPUS's PLATFORM OVERLAYS (2026-11-26; the user approved an overlay for the macOS corpus lanes that day, "yes
# Macos"): the goldens are Linux's; on macOS DuckDB's acos, asin, atan2 and tan differ from Linux in the last place, so
# a test comparing with its Linux literal FAILS there. Each overlay row names one such test (the test, the lanes, the
# function, the Linux value, that OS's value). Before the diff tests, tools/edgenet's CorpusOverlay puts the golden's
# lines for a row's test back on the row's own OS, only once the recording shows exactly that flip (one failing assert
# naming both values; the test in the fail roster; no unordered-chain line), and on every other OS checks the test
# still passes in the recording -- so a stale row, or any other difference, still fails. New pinned files, for the
# user's word. Kept out of the passes' inputs (spec/BUILD.bazel's _PLATFORM_OVERLAYS): an overlay edit reruns no pass.
CORPUS_OVERLAYS = ["src/test/resources/rcorpus/overlay_macos.tsv"]

# the measured files an overlay row's flip moves (CorpusOverlay.Kind); the other two rosters are diffed as measured
_OVERLAID = ["fail-roster", "unordered-register"]

def corpus_overlay(name, lane, recorded, golden, tags = []):
    """`name`: `recorded` with the corpus's platform overlays applied (CorpusOverlay), for the diff against `golden`.

    Args:
      name: the normalized file, `<dir>/<golden's file name>`: the target's one output.
      lane: the corpus lane (its database), which picks the overlay rows.
      recorded: the measured file, a label.
      golden: the committed golden, a source path (the kind is read from its file name).
      tags: the target's tags.
    """
    java_run(
        name = name.replace("/", "_").removesuffix(".txt").removesuffix(".tsv"),
        testonly = True,
        srcs = [recorded, golden] + CORPUS_OVERLAYS,
        outs = [name],
        arguments = [lane, "$(execpath %s)" % recorded, "$(execpath %s)" % golden, "{OUT}"] +
                    ["$(execpath %s)" % o for o in CORPUS_OVERLAYS],
        main_class = "com.legend.tools.edgenet.CorpusOverlay",
        mnemonic = "CorpusOverlay",
        deps = ["//tools/edgenet"],
        tags = tags,
    )

def _pass_flags(golden):
    return program_jvm_flags("spec") + [
        # the replay referee's H2, legend-engine's own (2.1.214), by path and never on the classpath (the user,
        # 2026-11-05; testbackend/EngineH2Referee)
        "-Dlegend.referee.h2=$(execpath @h2_engine//jar:file)",
        # DuckDB's JDBC driver loads its library: allowed, so the JDK prints no warning on the build's console
        "--enable-native-access=ALL-UNNAMED",
    ] + (["-Drcorpus.measured.out={OUT_DIR}"] if golden else [])

def corpus_lane(
        name,
        rosters,
        memory_mb,
        data,
        runtime_deps,
        jvm_flags = [],
        host_jvm_flags = [],
        host_srcs = [],
        golden = True,
        tags = [],
        target_compatible_with = []):
    """`judge_host_<lane>`, the lane's one pass (HOST only: the database judge left the corpus 2026-11-17 -- it agreed
    with the host on 61% of the corpus's tests, about 95% of the rest compatibility-rule noise), and `name`, the lane.

    The host pass depends on the lane's backend and flags (its registers are per lane and per judge mode), so each
    lane has its own. Each pass's verdict and log are outputs, and a pass succeeds as an action whatever its tests
    say; `name` is the red or green: CorpusVerdictTest over both verdicts, and (golden = True) the diff tests that
    hold the committed rosters to the measured ones.

    Args:
      name: the lane, `corpus_<lane>`: a test_suite.
      rosters: the rosters' prefix, `duckdb` or `h2` (the warehouse lane measures against DuckDB's).
      memory_mb: each pass's heap: one of java_run's sizes.
      data: what both passes read.
      runtime_deps: the corpus and what the lane links.
      jvm_flags: flags both passes take (the backend).
      host_jvm_flags: flags the passes take that name a file ($(execpath) forms).
      host_srcs: files only those flags name.
      golden: whether the lane's measured rosters are committed (generated and diff-tested). A lane without its
        own (the warehouse's) keeps the passes' exact checks, against the committed copies of `rosters`.
      tags: every target's tags.
      target_compatible_with: the lane's tests' (its verdict's and its rosters' diff tests'); not its pass's, which
        every platform's build stage builds (tools/ci/builds.json), so a test skipped on a platform leaves the pass a
        build piece there still (2026-12-11, for the warehouse lane: the user's ruling on #211, spec/BUILD.bazel).
    """
    lane = name.removeprefix("corpus_")
    host = "judge_host_" + lane
    host_measured = ["%s/%s-%s.txt" % (host, rosters, m) for m in _HOST_MEASURED] if golden else []
    committed = [] if golden else [
        "src/test/resources/rcorpus/%s-%s.txt" % (rosters, m)
        for m in _HOST_MEASURED
    ]
    # a lane without its own rosters reads the committed ones, named by one of them (MinimalCorpusTest.readRoster)
    committed_flag = [] if golden else ["-Drcorpus.committed=$(execpath %s)" % committed[0]]
    java_run(
        name = host,
        testonly = True,
        srcs = data + UPSTREAM_TREES + host_srcs + committed + ["@h2_engine//jar:file"],
        roots = UPSTREAM_ROOTS,
        outs = [host + "/judge-host.tsv", host + "/verdict.txt", host + "/host.log", host + "/outcomes.tsv"] + host_measured,
        arguments = ["{OUT_DIR}/verdict.txt", "{OUT_DIR}/host.log", "{OUT_DIR}/judge-host.tsv", "{OUT_DIR}/outcomes.tsv"] +
                    ["{OUT_DIR}/" + f.split("/")[-1] for f in host_measured] + ["--"] +
                    _SELECT + ["--fail-if-no-tests"],
        jvm_flags = _pass_flags(golden) + [
            "-Dlegend.judge.ledger={OUT_DIR}/judge-host.tsv",
            # the edge golden net's per-test outcomes (2026-11-16)
            "-Dlegend.junit.outcomes={OUT_DIR}/outcomes.tsv",
        ] + committed_flag + jvm_flags + host_jvm_flags,
        main_class = "com.legend.tools.junit.JUnitAction",
        memory_mb = memory_mb,
        mnemonic = "CorpusHostPass",
        deps = runtime_deps + ["//tools/junit"],
        tags = tags,
    )
    verdicts = [
        ":%s/verdict.txt" % host,
        ":%s/host.log" % host,
    ]
    junit_test(
        name = name + "_verdict",
        size = "small",
        memory_mb = 256,
        data = verdicts,
        jvm_flags = [
            "-Dlegend.judge.host.verdict=$(rlocationpath :%s/verdict.txt)" % host,
            "-Dlegend.judge.host.log=$(rlocationpath :%s/host.log)" % host,
        ],
        runtime_deps = runtime_deps,
        select = ["--select-class=com.legend.rcorpus.CorpusVerdictTest"],
        tags = tags,
        target_compatible_with = target_compatible_with,
    )
    suite = [":" + name + "_verdict"]
    if golden:
        for m in _OVERLAID:
            corpus_overlay(
                name = "corpus_overlay_%s/%s-%s.txt" % (lane, rosters, m),
                lane = lane,
                recorded = ":%s/%s-%s.txt" % (host, rosters, m),
                golden = "src/test/resources/rcorpus/%s-%s.txt" % (rosters, m),
                tags = tags,
            )
        write_source_files(
            name = "update_rcorpus_" + lane,
            testonly = True,
            diff_test_failure_message = "{{DEFAULT_MESSAGE}}\nA measured corpus roster moved -- bazel run //spec:update_rcorpus_" + lane + ", and give the reason in the commit (a test that newly fails is a regression to fix or a policy row to add, never a roster line to accept silently)",
            files = {
                "src/test/resources/rcorpus/" + f.split("/")[-1]: (
                    ":corpus_overlay_%s/%s" % (lane, f.split("/")[-1]) if [m for m in _OVERLAID if f.endswith("-%s.txt" % m)] else ":" + f
                )
                for f in host_measured
            },
            tags = tags,
            target_compatible_with = target_compatible_with,
            # //:update_generated runs it with every other generated file
            visibility = ["//:__pkg__"],
        )
        suite.append(":update_rcorpus_%s_tests" % lane)
    native.test_suite(
        name = name,
        tests = suite,
        tags = tags,
    )
