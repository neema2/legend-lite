// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.rcorpus;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * One corpus pass on demand, scoped to a test when one is named (Bazel workplan P2-15: the lane's passes are cached
 * build actions, so a scoped run is a program):
 * {@code bazel run //spec:corpus_one -- <duckdb|h2> [<test fqn>]}. It prints the pass's log and exits with JUnit's
 * code. (Its judge argument, {@code host}, the one value accepted, was deleted 2026-12-02 with the
 * {@code legend.judge.mode} property, the one-edition program's L8: the corpus is judged by the host alone.)
 */
public final class CorpusOne {

    private CorpusOne() {}

    public static void main(String[] args) throws Exception {
        if (args.length < 1 || args.length > 2) {
            throw new IllegalArgumentException("corpus_one <lane> [<test fqn>]: the lane a test backend's name"
                    + " (TestBackends.named)");
        }
        if (args.length == 2 && args[1].matches("host|both")) {
            throw new IllegalArgumentException("corpus_one <lane> [<test fqn>]: the judge argument ('" + args[1]
                    + "') went 2026-12-02 (the corpus is judged by the host alone); name the test, or nothing");
        }
        // a lane no backend has is refused, listing those there are
        com.legend.testbackend.TestBackends.named(args[0]);
        System.setProperty("rcorpus.backend", args[0]);
        if (args.length == 2) {
            System.setProperty("rcorpus.test", args[1]);
        }
        if (System.getenv("SPIKE_TESTS") != null) {
            System.setProperty("rcorpus.tests", System.getenv("SPIKE_TESTS"));
        }
        Path dir = Files.createTempDirectory("corpus-one");
        Path verdict = dir.resolve("verdict.txt");
        Path log = dir.resolve("pass.log");
        int code = com.legend.tools.junit.JUnitAction.run(new String[] {verdict.toString(), log.toString(), "--",
                "--select-class=com.legend.rcorpus.MinimalCorpusTest", "--fail-if-no-tests"});
        System.out.write(Files.readAllBytes(log));
        System.out.println("[corpus_one] " + args[0] + (args.length == 2 ? " " + args[1] : "")
                + ": JUnit exit " + code + " (log " + log + ")");
        System.exit(code);
    }
}
