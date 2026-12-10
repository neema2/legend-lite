// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.rcorpus;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compat.Harness;
import com.legend.executionplan.DataStores;
import com.legend.sideparity.SideParity;
import com.legend.test.PureTests;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testexecutionplan.NoEdge;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Runs {@link SideParity} over every body of the relational corpus, on the lane's database.
 *
 * <p>Each body is the one the corpus's door admits, planned with that door's planning options and no edge
 * ({@link NoEdge#NONE}), under the one judge the door allows. The product's query for a side is planned from the same
 * admitted body with the same options, so the two plans differ only by which planner made them. No statement of a
 * body is sent; the corpus itself opens the process's catalog database once, as it is built ({@link MinimalCorpus}).
 * Run it by hand:
 * {@code bazel run //spec:side_parity_corpus_<lane> -- <an existing folder>}; it writes its rows there
 * ({@code side-parity-corpus-<lane>.tsv}) and prints their counts. With
 * {@code -- explain <a part of a test's name>} it prints the two plans of the bodies named instead.
 */
final class SideParityCorpus {

    private SideParityCorpus() {
    }

    /** Every row of every corpus body; a body the door does not admit is one refused row. */
    static List<SideParity.Side> measure() throws IOException {
        List<SideParity.Side> out = new ArrayList<>();
        ExecuteOptions door = door();
        visit("", (test, admitted, refusal) -> out.addAll(refusal != null ? List.of(SideParity.refused(test, refusal))
                : SideParity.measure(test, admitted, MinimalCorpus.RUNTIME, door)));
        return out;
    }

    /** The two plans of every corpus body whose name holds {@code part}, in full. */
    static String explain(String part) throws IOException {
        StringBuilder out = new StringBuilder();
        ExecuteOptions door = door();
        visit(part, (test, admitted, refusal) -> out.append(refusal != null
                ? "== " + test + "\nthe corpus's door refuses it: " + refusal + "\n"
                : SideParity.explain(test, admitted, MinimalCorpus.RUNTIME, door)));
        return out.toString();
    }

    private interface Visitor {
        void body(String test, TypedQuery admitted, RuntimeException refusal);
    }

    private static ExecuteOptions door() {
        return Harness.CORPUS.byDefault().dressed(new ExecuteOptions(NoEdge.NONE,
                DataStores.resources(Corpus.RELATIONAL.getParent().getParent()), Set.of()), Harness.CORPUS);
    }

    private static void visit(String part, Visitor visitor) throws IOException {
        MinimalCorpus corpus = new MinimalCorpus();
        for (PureTests.TestCase test : corpus.tests()) {
            if (!test.fqn().contains(part)) {
                continue;
            }
            TypedQuery admitted;
            try {
                admitted = Harness.CORPUS.byDefault().admittedBody(Compiler.queryResolved(corpus.context(),
                        Compiler.resolveQuery(List.copyOf(test.fn().body()), test.imports(), corpus.context())),
                        Harness.CORPUS);
                admitted.body();
            } catch (RuntimeException e) {
                visitor.body(test.fqn(), null, e);
                continue;
            }
            visitor.body(test.fqn(), admitted, null);
        }
    }

    public static void main(String[] args) throws IOException {
        if (args.length == 2 && args[0].equals("explain")) {
            System.out.print(explain(args[1]));
            return;
        }
        if (args.length != 1 || !Files.isDirectory(Path.of(args[0]))) {
            throw new IllegalStateException("run it with bazel run //spec:side_parity_corpus_<lane> -- <an existing"
                    + " folder>, or -- explain <a part of a test's name>");
        }
        List<SideParity.Side> sides = measure();
        Path file = Path.of(args[0], "side-parity-corpus-"
                + MinimalCorpus.BACKEND.type().name().toLowerCase(Locale.ROOT) + ".tsv");
        Files.write(file, sides.stream().map(SideParity.Side::line).toList());
        System.out.println("== " + file);
        System.out.print(SideParity.summary(sides));
    }
}
