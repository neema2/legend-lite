// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.Compiler;
import com.legend.database.Databases;
import com.legend.sideparity.SideParity;
import com.legend.sideparity.SideParity.Verdict;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testdoor.ExecuteOptions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link SideParity} on bodies written here: which sides it reads, how it classifies a statement it looked for, and
 * that a plain assert under the host judge sends the product's own statement for each side, a side that reads a run
 * at a let included.
 */
class SideParityTest {

    private static List<SideParity.Side> measure(String body) {
        return SideParity.measure("written here", Compiler.query(Compiler.compileModel(
                StorelessRuntime.with("", Databases.PLATFORM)), body), StorelessRuntime.RUNTIME,
                ExecuteOptions.NONE.withJudgeMode(PlanningOptions.JudgeMode.HOST));
    }

    private static final String WITH_A_MAPPING = StorelessRuntime.with("""
            ###Mapping
            Mapping m::M ( )
            """, Databases.PLATFORM);

    private static final String RUN_THEN_ASSERT = "{|let r = meta::pure::router::execute("
            + "|[1, 2, 3]->map(x|$x + 1), m::M, " + StorelessRuntime.RUNTIME + ".runtimeValue, []);"
            + " meta::pure::functions::asserts::assertEquals(3, $r.values->size());}";

    private static List<SideParity.Side> measureWithARun(String body) {
        return SideParity.measure("written here", Compiler.query(Compiler.compileModel(WITH_A_MAPPING), body),
                StorelessRuntime.RUNTIME, ExecuteOptions.NONE.withJudgeMode(PlanningOptions.JudgeMode.HOST));
    }

    private static List<String> places(List<SideParity.Side> sides) {
        return sides.stream().map(s -> s.statement() + " " + s.family() + " " + s.side()).toList();
    }

    @Test
    void eachRootAssertsArgumentsAreItsSidesWithoutItsMessage() {
        assertEquals(List.of("0 assertEquals 0", "0 assertEquals 1", "1 assert 0"), places(measure(
                "{|meta::pure::functions::asserts::assertEquals(3, 1 + 2, 'the sum');"
                        + " meta::pure::functions::asserts::assert(1 + 1 < 3, 'less');}")));
    }

    @Test
    void aStatementThatIsNoAssertHasNoSide() {
        assertEquals(List.of("1 assertEquals 0", "1 assertEquals 1"), places(measure(
                "{|let two = 1 + 1; meta::pure::functions::asserts::assertEquals(4, $two * 2);}")));
    }

    @Test
    void aBodyWithNoSideIsOneRowThatNamesWhatStandsAtItsRoot() {
        List<SideParity.Side> rows = measure("{|let two = 1 + 1; $two * 2;}");
        assertEquals(1, rows.size());
        assertEquals(Verdict.NO_SIDE, rows.get(0).verdict(), rows.get(0).line());
        assertEquals(-1, rows.get(0).statement());
        assertEquals("at its root: plus, times", rows.get(0).note());
    }

    @Test
    void aPlainAssertUnderTheHostJudgeSendsTheProductsStatementForEachSide() {
        for (SideParity.Side side : measure("|meta::pure::functions::asserts::assertEquals(3, 1 + 2)")) {
            assertEquals(Verdict.IDENTICAL, side.verdict(), side.line());
        }
    }

    @Test
    void aLiteralSideIsAConstantTheTestPlanHoldsToo() {
        SideParity.Side literal = measure("|meta::pure::functions::asserts::assertEquals('b', ['a', 'b']->at(1))")
                .get(0);
        assertEquals(Verdict.CONSTANT_IDENTICAL, literal.verdict(), literal.line());
        assertEquals(SideParity.WRITTEN, literal.note());
    }

    @Test
    void aSideTheCompilerFoldsIsAConstantThatNamesWhatWasFolded() {
        SideParity.Side folded = measure("|meta::pure::functions::asserts::assert(3 < 4)").get(0);
        assertEquals(Verdict.CONSTANT_IDENTICAL, folded.verdict(), folded.line());
        assertEquals(SideParity.FOLDED + "lessThan", folded.note());
    }

    @Test
    void aValueTheProductWritesAndTheTestSendsIsADifferentConstant() {
        List<SideParity.Side> sides = SideParity.measure("written here", Compiler.query(Compiler.compileModel(
                StorelessRuntime.with("function m::anything(s: String[1]): Any[1] { $s }", Databases.PLATFORM)),
                "|meta::pure::functions::asserts::assertEq('echo', m::anything('echo'))"), StorelessRuntime.RUNTIME,
                ExecuteOptions.NONE.withJudgeMode(PlanningOptions.JudgeMode.HOST));
        assertEquals(List.of(Verdict.CONSTANT_IDENTICAL, Verdict.CONSTANT_DIFFERENT),
                sides.stream().map(SideParity.Side::verdict).toList(), sides.toString());
    }

    @Test
    void aBodyWhoseTestPlanHoldsNoStatementHasNothingToSend() {
        assertEquals(List.of(true), measure("|meta::pure::functions::asserts::assert(3 < 4)").stream()
                .map(SideParity.Side::nothingToSend).toList());
        assertEquals(List.of(false, false), measure("|meta::pure::functions::asserts::assertEquals(3, 1 + 2)")
                .stream().map(SideParity.Side::nothingToSend).toList());
    }

    @Test
    void aSideThatReadsALetIsPlannedWithIt() {
        for (SideParity.Side side : measure(
                "{|let two = 1 + 1; meta::pure::functions::asserts::assertEquals(4, $two * 2);}")) {
            assertEquals(Verdict.IDENTICAL, side.verdict(), side.line());
        }
    }

    @Test
    void aSideThatReadsARunAtALetIsMarked() {
        List<SideParity.Side> sides = measureWithARun(RUN_THEN_ASSERT);
        assertEquals(List.of("1 assertEquals 0", "1 assertEquals 1"), places(sides));
        assertEquals(List.of(false, true), sides.stream().map(SideParity.Side::readsARun).toList());
    }

    @Test
    void aSideThatReadsARunIsAskedOfTheProductWithTheRunInline() {
        for (SideParity.Side side : measureWithARun(RUN_THEN_ASSERT)) {
            assertEquals(Verdict.IDENTICAL, side.verdict(), side.line());
        }
    }

    @Test
    void theFirstVerdictThatHoldsIsFound() {
        String product = "SELECT {'name': 'a', '__id': 'o1'} AS value";
        assertEquals(Verdict.IDENTICAL, SideParity.found(product, Set.of("SET x", product)));
        assertEquals(Verdict.RENUMBERED, SideParity.found(product,
                Set.of("SELECT {'name': 'a', '__id': 'o3'} AS value")));
        assertEquals(Verdict.CONTAINED, SideParity.found(product, Set.of("SELECT (" + product + ") AS __c0")));
        assertEquals(Verdict.DIFFERENT, SideParity.found(product,
                Set.of("SELECT {'name': 'b', '__id': 'o1'} AS value")));
    }

    @Test
    void renumberingKeepsWhichInstancesAreTheSame() {
        assertEquals(Verdict.RENUMBERED, SideParity.found("SELECT 'o1' = 'o2' AS value",
                Set.of("SELECT 'o4' = 'o7' AS value")));
        assertEquals(Verdict.DIFFERENT, SideParity.found("SELECT 'o1' = 'o2' AS value",
                Set.of("SELECT 'o4' = 'o4' AS value")));
    }

    @Test
    void aRefusedBodyIsOneRowThatNamesTheRefusal() {
        SideParity.Side row = SideParity.refused("written here", new IllegalStateException("no such class\nat x"));
        assertEquals(Verdict.TEST_REFUSES, row.verdict());
        assertEquals(-1, row.statement());
        assertEquals("IllegalStateException: no such class", row.note());
    }
}
