// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.Runfile;
import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * EVERY TEST SOURCE OF COMPATIBILITY'S TEST RUNNER IS A TARGET'S (the audit of step 9's S11, 2026-11-30, M1:
 * {@code SystemDanglingStateGuardTest} was written with count 8 and named by no target, so it neither compiled nor ran,
 * and the core's {@link TaggedClassesHaveATargetTest} reads the core's test tree alone). This package names each of its
 * test sources (tests.bzl's {@code COMPAT_TEST_SRCS} and {@code COMPAT_GUARD_SRCS}, and BUILD.bazel's inline
 * {@code srcs}); its build globs none of {@code src/test}. A file under {@code src/test/java} that no list names is
 * named here. The build files are read as text, their comments left out (the core's own reader,
 * {@link TaggedClassesHaveATargetTest#uncommented}). Not read here, a named gap (the final audit of step 9, 2026-12-01,
 * S3): the test runner's tests, which {@code test-runner/runner_tests.bzl} lists by name (TEST_RUNNER_TEST_SRCS), and
 * the harness's, which its targets glob by package.
 */
@Tag("guardrail")
class CompatTestsHaveATargetTest {

    private static final String MODULE = "compatibility/test-runner/";

    private static String read(Path p) {
        try {
            return Files.readString(p);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Each of {@code files} (paths under the module, "src/test/java/...") that {@code build} does not name in quotes. */
    static List<String> unlisted(List<String> files, String build) {
        List<String> out = new ArrayList<>();
        for (String f : files) {
            if (!build.contains("\"" + f + "\"")) {
                out.add(f);
            }
        }
        return out;
    }

    @Test
    void everyTestSourceIsNamedByATarget() {
        String build = TaggedClassesHaveATargetTest.uncommented(read(Runfile.property("legend.compat.tests_bzl")))
                + TaggedClassesHaveATargetTest.uncommented(read(Runfile.property("legend.compat.build_file")));
        List<String> files = new ArrayList<>();
        for (Path p : SourceFiles.under(MODULE + "src/test/java")) {
            String path = SourceFiles.path(p);
            if (path.endsWith(".java")) {
                files.add(path.substring(path.indexOf(MODULE) + MODULE.length()));
            }
        }
        assertTrue(files.size() > 80, "compatibility's test sources are not declared: " + files.size());
        assertEquals(List.of(), unlisted(files, build), "a test source of compatibility's test runner that no target"
                + " names: it neither compiles nor runs -- add it to tests.bzl (COMPAT_TEST_SRCS, or COMPAT_GUARD_SRCS for a"
                + " guard) or to a target's srcs");
    }

    @Test
    void theRuleBites() {
        String build = "COMPAT_GUARD_SRCS = [\n    \"src/test/java/com/legend/ListedTest.java\",\n]\n";
        assertEquals(List.of("src/test/java/com/legend/PlantedOrphanTest.java"),
                unlisted(List.of("src/test/java/com/legend/ListedTest.java",
                        "src/test/java/com/legend/PlantedOrphanTest.java"), build));
        // a name inside a longer one is not a listing
        assertEquals(List.of("src/test/java/com/legend/ListedTest.java"),
                unlisted(List.of("src/test/java/com/legend/ListedTest.java"),
                        "\"src/test/java/com/legend/SystemListedTest.java\""));
    }
}
