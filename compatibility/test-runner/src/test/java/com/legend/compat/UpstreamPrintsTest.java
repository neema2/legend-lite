// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PrintTail;
import com.legend.edge.PrintedRelations;
import com.legend.edge.PureRelationTextWriter;
import com.legend.edge.PureText;

import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PRINT RULE AT A TEST BODY'S DOOR (AGENTS.md, "the print rule", 2026-11-28): the door takes a print off an
 * assert's argument and leaves its typed record on a node; the test planner plans the operand as any side; the run's
 * edge prints the side's typed rows where the host judge is handed them. Pinned at the door (what is marked, what is
 * left) and end to end through the public test door on the platform's database with the compatibility edge.
 */
class UpstreamPrintsTest {

    private static final String MODEL = "###Pure\nClass t::Marker {}\n";

    private static final String REL = "#TDS\n  id, name\n  1, A\n  2, B\n#";

    /** A table whose row order the program does not define: past a grouping. */
    private static final String GROUPED = "let g = " + REL + "->groupBy(~name, ~n: x | $x.id : y | $y->count());";

    private static com.legend.compiler.element.ModelContext ctx() {
        return com.legend.Compiler.compileModel(com.legend.testbackend.StorelessRuntime.with(MODEL,
                com.legend.database.Databases.PLATFORM));
    }

    /** {@code body} typed as legend-pure's door types it. */
    private static com.legend.TypedQuery typed(com.legend.compiler.element.ModelContext ctx, String body) {
        return com.legend.Compiler.query(ctx, body).comparing(com.legend.testing.Lean.settingOf(PureText.UPSTREAM));
    }

    /** {@code marked} planned and run through the public test door with the compatibility edge: a failing assert
     *  raises. */
    private static void run(com.legend.TypedQuery marked, java.sql.Connection c) {
        run(marked, c, new RawLedger.Recorder());
    }

    /** {@link #run(com.legend.TypedQuery, java.sql.Connection)}, every statement the run sends recorded by
     *  {@code sent}. */
    private static void run(com.legend.TypedQuery marked, java.sql.Connection c, RawLedger.Recorder sent) {
        com.legend.testdoor.TestExecution.runProgram(marked, com.legend.testbackend.StorelessRuntime.RUNTIME,
                com.legend.exec.SessionSource.given(com.legend.testbackend.TestSessions.over(c)), null,
                AppealRun.with(null), options(sent));
    }

    /** The compatibility edge's options, every statement the run sends recorded by {@code sent}. */
    private static com.legend.testdoor.ExecuteOptions options(RawLedger.Recorder sent) {
        return com.legend.testdoor.ExecuteOptions.recording(new CompatEdge(sent, com.legend.executionplan.DataStores.none()),
                com.legend.executionplan.DataStores.none()).withStyle(PureText.UPSTREAM);
    }

    /** The statements a run of {@code body} sends on its session, as {@code SentStatementsAreThePlansTest} witnesses
     *  them (every statement executed on the connection, recorded by it); an assert that does not hold has sent its
     *  statements all the same. (Until G3 of step 8's burn-down list, 2026-12-01, the edge's ledger was counted, which
     *  records the referee's copies of seeds and effects alone.) */
    private static List<String> sent(com.legend.TypedQuery body, java.sql.Connection c) {
        List<String> sent = new java.util.ArrayList<>();
        try {
            run(body, com.legend.testbackend.RecordingConnection.wrap(c, sent), new RawLedger.Recorder());
        } catch (com.legend.error.AssertFailed notHeld) {
            // the count is what is measured, not the verdict: as written the side is lite's own text
        }
        return sent;
    }

    /** {@code plan} run on {@code c} through the public test door with the compatibility edge, every statement the
     *  session sends recorded in {@code sent} and every verdict told to {@code verdicts} as its pass and the assert's
     *  name. */
    private static void runRecorded(com.legend.testexecutionplan.TestPlan plan, java.sql.Connection c,
            List<String> sent, List<String> verdicts) {
        com.legend.testdoor.TestExecution.runBody(plan, com.legend.testbackend.TestSessions.over(
                com.legend.testbackend.RecordingConnection.wrap(c, sent)),
                (name, pass, detail) -> verdicts.add(pass + " " + name), AppealRun.with(null),
                options(new RawLedger.Recorder()), null);
    }

    /** The one statement {@code plan}'s one verdict group reads its host batch by: the assert's batched sides'. */
    private static String batchStatement(com.legend.testexecutionplan.TestPlan plan) {
        List<String> batches = new java.util.ArrayList<>();
        for (com.legend.testexecutionplan.TestPlan.TestStep step : plan.steps()) {
            if (step instanceof com.legend.testexecutionplan.TestPlan.Verdicts v && v.fused() != null) {
                batches.add(v.fused().sql().statement());
            }
        }
        assertEquals(1, batches.size(), "one verdict group reads a host batch: " + batches);
        return batches.get(0);
    }

    /** The statements of {@code sent} that {@code plan}'s verdict groups hold (each statement a group may read: its
     *  batch, a side's own, a message's), in the order they were sent: what the asserts sent. */
    private static List<String> asserts(List<String> sent, com.legend.testexecutionplan.TestPlan plan) {
        java.util.Set<String> groups = new java.util.HashSet<>();
        for (com.legend.testexecutionplan.TestPlan.TestStep step : plan.steps()) {
            if (step instanceof com.legend.testexecutionplan.TestPlan.Verdicts v) {
                for (com.legend.executionplan.ExecutionPlan.Node node
                        : com.legend.testexecutionplan.TestPlan.statements(v)) {
                    if (!(node instanceof com.legend.executionplan.ExecutionPlan.TdsResult t)) {
                        throw new AssertionError("a verdict group of these bodies reads typed rows: " + node);
                    }
                    groups.add(t.sql().statement());
                }
            }
        }
        return sent.stream().filter(groups::contains).toList();
    }

    /** The first printed side in {@code q}'s statements, or null. */
    private static PrintedRelations.Side first(com.legend.TypedQuery q) {
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>(q.body());
        while (!work.isEmpty()) {
            TypedSpec n = work.pop();
            PrintedRelations.Side p = PrintedRelations.side(n);
            if (p != null) {
                return p;
            }
            work.addAll(n.children());
        }
        return null;
    }

    /** The door's prints anywhere in {@code q}'s body. */
    private static List<com.legend.compiler.spec.typed.TypedPrinted> printedNodes(com.legend.TypedQuery q) {
        List<com.legend.compiler.spec.typed.TypedPrinted> out = new java.util.ArrayList<>();
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>(q.body());
        while (!work.isEmpty()) {
            TypedSpec n = work.pop();
            if (n instanceof com.legend.compiler.spec.typed.TypedPrinted p) {
                out.add(p);
            }
            work.addAll(n.children());
        }
        return out;
    }

    /** What a door's print answers, by its type: TEXT, LINES, INTEGER or BOOLEAN. */
    private static String answers(com.legend.compiler.spec.typed.TypedPrinted p) {
        com.legend.compiler.element.type.ExprType t = p.info();
        return t.multiplicity().isMany() ? "LINES"
                : t.type() == com.legend.compiler.element.type.Type.Primitive.STRING ? "TEXT"
                : t.type() == com.legend.compiler.element.type.Type.Primitive.INTEGER ? "INTEGER"
                : t.type() == com.legend.compiler.element.type.Type.Primitive.BOOLEAN ? "BOOLEAN" : t.toString();
    }

    @Test
    @DisplayName("the printed sides: a relation's toString and legend-engine's toCSV, each with the literal replaces"
            + " after it, in order; nothing else")
    void theShapes() {
        com.legend.compiler.element.ModelContext ctx = ctx();
        PrintedRelations.Side p = first(com.legend.Compiler.query(ctx,
                "|let r = " + REL + "; assertEquals('x', $r->toString()->replace('\\n', ',')->replace('A', 'a'));"));
        assertNotNull(p);
        assertEquals(PureRelationTextWriter.Form.TO_STRING, p.form());
        assertEquals(List.of(new PrintTail.Replace("\n", ","), new PrintTail.Replace("A", "a")),
                p.tail());
        // a String's toString, and a replace whose argument is not a literal, are not printed sides
        assertNull(first(com.legend.Compiler.query(ctx, "|assertEquals('x', 'x'->toString());")));
        assertNull(first(com.legend.Compiler.query(ctx,
                "|let s = 'n'; assertEquals('x', 'x'->replace($s, ','));")));
    }

    @Test
    @DisplayName("a print that is an assert's argument is taken off: the argument is the print's operand under the"
            + " door's printed node, typed as the text; the let it reads is left as written and nothing is inlined")
    void theOperandUnderThePrintedNode() {
        com.legend.compiler.element.ModelContext ctx = ctx();
        com.legend.TypedQuery typed = typed(ctx, "|let r = " + REL + "; assertEquals('x', $r->toString());");
        com.legend.TypedQuery marked = UpstreamPrints.marked(typed);
        assertSame(typed.body().get(0), marked.body().get(0), "the let as written");
        List<com.legend.compiler.spec.typed.TypedPrinted> ms = printedNodes(marked);
        assertEquals(1, ms.size());
        com.legend.compiler.spec.typed.TypedPrinted m = ms.get(0);
        assertEquals("TEXT", answers(m));
        assertTrue(m.operand() instanceof com.legend.compiler.spec.typed.TypedVariable v && v.name().equals("r"),
                "the operand read in place: " + m.operand());
        assertTrue(m.print() instanceof PrintedSides.Print, "the edge's typed record of the print");
        assertEquals(com.legend.compiler.element.type.Type.Primitive.STRING, m.info().type());
        assertNull(first(marked), "no print left in the body");
    }

    @Test
    @DisplayName("through a let: the assert's argument is marked over the let's operand; the let itself is left as"
            + " written (another reader of it gets lite's text)")
    void throughALet() {
        com.legend.compiler.element.ModelContext ctx = ctx();
        com.legend.TypedQuery typed = typed(ctx,
                "|let r = " + REL + "; let s = $r->toString(); assertEquals('x', $s);");
        com.legend.TypedQuery marked = UpstreamPrints.marked(typed);
        assertSame(typed.body().get(1), marked.body().get(1), "the printing let as written");
        assertTrue(marked.body().get(1) instanceof TypedLet);
        List<com.legend.compiler.spec.typed.TypedPrinted> ms = printedNodes(marked);
        assertEquals(1, ms.size());
        assertTrue(ms.get(0).operand() instanceof com.legend.compiler.spec.typed.TypedVariable v
                && v.name().equals("r"), "the let's own operand: " + ms.get(0).operand());
    }

    @Test
    @DisplayName("a name bound again between the print and its assert: the print's operand is bound under a name of"
            + " its own where the print stands, so the assert prints the rows the print read, not the later ones")
    void aNameBoundAgainLater() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String body = "|let r = " + REL + "; let s = $r->toString(); let r = $r->filter(x | $x.id == 1);"
                + " assertEquals('#TDS\n   id,name\n   1,A\n   2,B\n#', $s);";
        com.legend.TypedQuery typed = typed(ctx, body);
        com.legend.TypedQuery marked = UpstreamPrints.marked(typed);
        assertEquals(typed.body().size() + 1, marked.body().size(), "one let more: the operand's own name");
        assertTrue(marked.body().get(1) instanceof TypedLet own && own.name().startsWith("printedOperand"),
                "bound right before the print's let: " + marked.body().get(1));
        assertSame(typed.body().get(1), marked.body().get(2), "the print's let as written");
        assertTrue(printedNodes(marked).get(0).operand() instanceof com.legend.compiler.spec.typed.TypedVariable v
                && v.name().startsWith("printedOperand"));
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            // both rows: the table as it was where the print stands, not the one filtered after it
            run(marked, c);
        }
        // no name bound again: the operand is read in place and no let is added
        com.legend.TypedQuery plain = typed(ctx, "|let r = " + REL + "; let s = $r->toString(); let q = 1;"
                + " assertEquals('x', $s);");
        assertEquals(plain.body().size(), UpstreamPrints.marked(plain).body().size());
    }

    @Test
    @DisplayName("only an assert's sides are marked: a print that is the caller's message is left as written")
    void theMessageIsNoSide() {
        com.legend.compiler.element.ModelContext ctx = ctx();
        com.legend.TypedQuery typed = typed(ctx,
                "|let r = " + REL + "; assertEquals('x', 'x', $r->toString());");
        assertSame(typed, UpstreamPrints.marked(typed));
        com.legend.TypedQuery one = typed(ctx, "|let r = " + REL + "; assert(true, $r->toString());");
        assertSame(one, UpstreamPrints.marked(one));
    }

    @Test
    @DisplayName("the printed node by what the side answers: a text; an Integer or a Boolean where the string"
            + " functions after the print end in one; a literal's print is written at the door, no node")
    void thePrintedNodeByItsAnswer() {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String let = "|let r = " + REL + "; ";
        assertEquals("TEXT", answers(printedNodes(UpstreamPrints.marked(typed(ctx,
                let + "assertEquals('x', $r->toString()->replace('\\n', ',')->trim());"))).get(0)
                ));
        assertEquals("INTEGER", answers(printedNodes(UpstreamPrints.marked(typed(ctx,
                let + "assertEquals(3, $r->toString()->length());"))).get(0)));
        assertEquals("BOOLEAN", answers(printedNodes(UpstreamPrints.marked(typed(ctx,
                let + "assert($r->toString()->startsWith('#TDS'));"))).get(0)));
        assertEquals("LINES", answers(printedNodes(UpstreamPrints.marked(typed(ctx,
                let + "assertEquals(['x'], $r->toString()->split('\\n'));"))).get(0)));
        // an assert of an equality with a print on one side: the assertEquals it means, its print marked
        com.legend.TypedQuery meant = UpstreamPrints.marked(typed(ctx, let + "assert($r->toString() == 'x');"));
        assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS, com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(meant.body().get(1))).orElseThrow());
        assertEquals(1, printedNodes(meant).size());
        // ...with the assert's message, which is the assertEquals's as written; and through the let it is bound to
        com.legend.TypedQuery messaged = UpstreamPrints.marked(typed(ctx,
                let + "assert($r->toString() == 'x', 'the table');"));
        TypedNativeCall equals = (TypedNativeCall) messaged.body().get(1);
        assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS, com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(equals)).orElseThrow());
        assertEquals(3, equals.args().size());
        assertTrue(equals.args().get(2) instanceof TypedCString m && m.value().equals("the table"));
        com.legend.TypedQuery bound = UpstreamPrints.marked(typed(ctx,
                let + "let same = $r->toString() == 'x'; assert($same);"));
        assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS, com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(bound.body().get(2))).orElseThrow());
        assertEquals(1, printedNodes(bound).size());
        // a name the comparison reads, bound again before the assert: left as written
        com.legend.TypedQuery rebound = typed(ctx,
                let + "let same = $r->toString() == 'x'; let r = " + REL + "->limit(1); assert($same);");
        assertSame(rebound, UpstreamPrints.marked(rebound));
        // a literal Float's print: legend-pure's text, written here; nothing is fetched for it
        com.legend.TypedQuery literal = UpstreamPrints.marked(typed(ctx, "|assertEquals('x', 1.0E-7->toString());"));
        assertTrue(printedNodes(literal).isEmpty());
        assertTrue(((TypedNativeCall) literal.body().get(0)).args().get(1) instanceof TypedCString s
                && s.value().equals("0.0000001"), String.valueOf(literal.body().get(0)));
    }

    @Test
    @DisplayName("left as written, lite's own text: a print inside a lambda, a print under a function outside the"
            + " closed list, a print that is no assert's argument")
    void leftAsWritten() {
        com.legend.compiler.element.ModelContext ctx = ctx();
        for (String body : List.of(
                "|let r = " + REL + "; assertEquals('x', $r->toString()->toUpper());",
                "|let r = " + REL + "; assertEquals(['x'], [1]->map(i | $r->toString()));",
                "|let r = " + REL + "; assertEquals('x', $r->toString() + $r->toString());",
                "|let r = " + REL + "; $r->toString();")) {
            com.legend.TypedQuery typed = typed(ctx, body);
            assertSame(typed, UpstreamPrints.marked(typed), body);
        }
    }

    @Test
    @DisplayName("an unordered printed table against a literal golden under assertEquals: assertSameElements of the"
            + " golden's lines and the side's lines; under any other assert it is left as written")
    void anUnorderedTableIsItsLines() {
        com.legend.compiler.element.ModelContext ctx = ctx();
        com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx,
                "|" + GROUPED + " assertEquals('#TDS\n   name,n\n   A,1\n   B,1\n#', $g->toString());"));
        assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_SAME_ELEMENTS, com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(marked.body().get(1))).orElseThrow());
        assertEquals("LINES", answers(printedNodes(marked).get(0)));
        // under another assert it is printed as any side is, in the order its own statement returns its rows
        com.legend.TypedQuery eq = UpstreamPrints.marked(typed(ctx, "|" + GROUPED + " assertEq('x', $g->toString());"));
        assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_EQ, com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(eq.body().get(1))).orElseThrow());
        assertEquals("TEXT", answers(printedNodes(eq).get(0)));
        // an assertEquals that carries a message: the same, its message kept (the user, 2026-11-29: "A6 okay")
        com.legend.TypedQuery messaged = UpstreamPrints.marked(typed(ctx,
                "|" + GROUPED + " assertEquals('#TDS\n   name,n\n   A,1\n   B,1\n#', $g->toString(), 'the groups');"));
        TypedNativeCall same = (TypedNativeCall) messaged.body().get(1);
        assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_SAME_ELEMENTS, com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(same)).orElseThrow());
        assertEquals(3, same.args().size());
        assertTrue(same.args().get(2) instanceof TypedCString m && m.value().equals("the groups"));
        // a joined golden the column count does not divide (a cell that holds the separator: A,x is one cell of two
        // columns' rows) cannot be cut back into the table's rows: the assert stays the assertEquals it is, its text
        // in the order the rows arrive -- a failure where the orders differ, never a pass that should not be
        // (recorded: the burn-down list's A7)
        com.legend.TypedQuery uncut = UpstreamPrints.marked(typed(ctx, "|" + GROUPED
                + " assertEquals('#TDS,   name,n,   A,x,1,   B,1,#', $g->toString()->replace('\\n', ','));"));
        assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS, com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(uncut.body().get(1))).orElseThrow());
        assertEquals("TEXT", answers(printedNodes(uncut).get(0)));
    }

    @Test
    @DisplayName("end to end: the side's own statement fetches the table, the edge prints legend-pure's text, the host"
            + " judge judges the assert it was given -- a text, with replaces, a length, a startsWith, through a let")
    void judgedFromTheSidesOwnRows() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String text = "#TDS\n   id,name\n   1,A\n   2,B\n#";
        String let = "|let r = " + REL + "; ";
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            for (String body : List.of(
                    let + "assertEquals('" + text + "', $r->toString());",
                    let + "assertEquals('#TDS,   id;name,   1;A,   2;B,#',"
                            + " $r->toString()->replace('\n', ',')->replace(',A', ';A')->replace(',B', ';B')"
                            + "->replace('id,', 'id;'));",
                    let + "assertEquals(" + text.length() + ", $r->toString()->length());",
                    let + "assert($r->toString()->startsWith('#TDS'));",
                    let + "assertEquals(" + text.indexOf("1,A") + ", $r->toString()->indexOf('1,A'));",
                    let + "let s = $r->toString(); assertEquals('" + text + "', $s);",
                    let + "assertEq('" + text + "', $r->toString());",
                    // the text's pieces: legend-pure's split, in Java
                    let + "assertEquals(['#TDS', '   id,name', '   1,A', '   2,B', '#'], $r->toString()->split('\n'));",
                    // a + with literal Strings around the text: the print rule's item 4, in Java
                    let + "assertEquals('<" + text + ">', '<' + $r->toString() + '>');",
                    let + "assertEquals('<<" + text + "', '<' + ('<' + $r->toString()));",
                    let + "assertEquals(" + (text.length() + 2) + ", ($r->toString() + '..')->length());",
                    // an assert of an equality is the assertEquals it means, either way round
                    let + "assert($r->toString() == '" + text + "');",
                    let + "assert('" + text + "' == $r->toString());",
                    let + "assert($r->toString() == '" + text + "', 'the table');",
                    let + "let same = $r->toString() == '" + text + "'; assert($same);")) {
                run(UpstreamPrints.marked(typed(ctx, body)), c);
            }
            // a golden that is not the text fails, by the assert it is
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    let + "assertEquals('#TDS\n   id,name\n   1,A\n#', $r->toString());")), c));
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    let + "assertEquals(3, $r->toString()->length());")), c));
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    let + "assert($r->toString() == 'not the text');")), c));
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    let + "assertEquals(['#TDS'], $r->toString()->split('\n'));")), c));
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    let + "assertEquals('" + text + "', '<' + $r->toString());")), c));
        }
    }

    @Test
    @DisplayName("end to end: each row printed by the text the test wrote for it -- its values joined, cells and"
            + " literals joined by +, the rows' texts joined into one -- is the edge's, from the side's own typed rows")
    void eachRowsText() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String let = "|let r = " + REL + "; ";
        assertEquals("LINES", answers(printedNodes(UpstreamPrints.marked(typed(ctx,
                let + "assertEquals(['1,A', '2,B'], $r.rows->map(x | $x.values->makeString(',')));"))).get(0)
                ));
        assertEquals("TEXT", answers(printedNodes(UpstreamPrints.marked(typed(ctx,
                let + "assertEquals('1,A~2,B', $r.rows->map(x | $x.values->makeString(','))->makeString('~'));")))
                .get(0)));
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            for (String body : List.of(
                    let + "assertEquals(['1,A', '2,B'], $r.rows->map(x | $x.values->makeString(',')));",
                    let + "assertSameElements(['2|B', '1|A'], $r.rows->map(x | $x.values->makeString('|')));",
                    let + "assertEquals('1,A~2,B', $r.rows->map(x | $x.values->makeString(','))->makeString('~'));",
                    let + "assertEquals('1,A~2,B', $r.rows->map(x | $x.values->makeString(','))->joinStrings('~'));",
                    let + "assertEquals(7, $r.rows->map(x | $x.values->makeString(','))->makeString('~')->length());",
                    let + "assertEquals(['1 A', '2 B'],"
                            + " $r.rows->map(x | $x.get('id')->toString() + ' ' + $x.get('name')->toString()));",
                    let + "assertEquals(['A is 1', 'B is 2'],"
                            + " $r.rows->map(x | $x.getString('name') + ' is ' + $x.getInteger('id')->toString()));")) {
                run(UpstreamPrints.marked(typed(ctx, body)), c);
            }
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    let + "assertEquals(['1,A', '2,X'], $r.rows->map(x | $x.values->makeString(',')));")), c));
        }
        // a row's text that computes (a function of a cell outside the list) is left as written
        com.legend.TypedQuery computed = typed(ctx,
                let + "assertEquals(['A'], $r.rows->map(x | $x.getString('name')->toUpper()));");
        assertSame(computed, UpstreamPrints.marked(computed));
    }

    @Test
    @DisplayName("end to end: a plain sort() of a printed list -- the rows' texts, a split's pieces -- is legend-pure's"
            + " own order of two Strings, in Java where the list is printed; a sort with a comparator is no member")
    void aPrintedListSorted() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String let = "|let r = #TDS\n  id, name\n  2, B\n  1, A\n#; ";
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            for (String body : List.of(
                    let + "assertEquals(['2,B', '1,A'], $r.rows->map(x | $x.values->makeString(',')));",
                    let + "assertEquals(['1,A', '2,B'], $r.rows->map(x | $x.values->makeString(','))->sort());",
                    let + "assertEquals('1,A~2,B', $r.rows->map(x | $x.values->makeString(','))->sort()->makeString('~'));",
                    let + "assertEquals('1,A~2,B', $r.rows->map(x | $x.values->makeString(','))->sort()->joinStrings('~'));",
                    // a split's pieces: a space sorts before '#', as String.compareTo orders them
                    let + "assertEquals(['   1,A', '   2,B', '   id,name', '#', '#TDS'],"
                            + " $r->toString()->split('\n')->sort());")) {
                com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx, body));
                assertEquals(1, printedNodes(marked).size(), body);
                run(marked, c);
            }
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    let + "assertEquals(['2,B', '1,A'], $r.rows->map(x | $x.values->makeString(','))->sort());")), c));
        }
        // a sort with a comparator runs a lambda: no member, the side left as written
        com.legend.TypedQuery compared = typed(ctx, let
                + "assertEquals(['x'], $r.rows->map(x | $x.values->makeString(','))->sort({a, b | $b->compare($a)}));");
        assertSame(compared, UpstreamPrints.marked(compared));
    }

    @Test
    @DisplayName("end to end: rows a sort ties, compared with a written golden that lists them in another order, hold;"
            + " a golden with rows the sort's keys order out of that order does not; a cut after the sort is left as"
            + " written (the burn-down list's A12, 2026-11-30)")
    void aSortsTiesInTheGoldensOrder() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String let = "|let r = #TDS\n  id, name\n  1, B\n  2, A\n  3, A\n#->sort('name'); ";
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            for (String body : List.of(
                    let + "assertEquals(['3,A', '2,A', '1,B'], $r.rows->map(x | $x.values->makeString(',')));",
                    let + "assertEquals(['2,A', '3,A', '1,B'], $r.rows->map(x | $x.values->makeString(',')));",
                    let + "assertEquals('3,A~2,A~1,B', $r.rows->map(x | $x.values->makeString(','))->joinStrings('~'));",
                    let + "assertEquals('2,A~3,A~1,B', $r.rows->map(x | $x.values->makeString(','))->joinStrings('~'));",
                    // a joined text is one value: assertEq compares it whole and reads its ties too
                    let + "assertEq('3,A~2,A~1,B', $r.rows->map(x | $x.values->makeString(','))->joinStrings('~'));",
                    // and a membership: the text is one value, compared whole (the audit of the final audit's fixes)
                    let + "assertContains($r.rows->map(x | $x.values->makeString(','))->joinStrings('~'), '3,A~2,A~1,B');")) {
                com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx, body));
                assertEquals(1, printedNodes(marked).size(), body);
                run(marked, c);
            }
            for (String body : List.of(
                    let + "assertEquals(['1,B', '2,A', '3,A'], $r.rows->map(x | $x.values->makeString(',')));",
                    let + "assertEquals('3,A~1,B~2,A', $r.rows->map(x | $x.values->makeString(','))->joinStrings('~'));",
                    let + "assertEquals(['3,A', '2,A', '1,C'], $r.rows->map(x | $x.values->makeString(',')));",
                    // a tie order the sort allows IS contained, whatever order the database returned the ties in
                    let + "assertNotContains($r.rows->map(x | $x.values->makeString(','))->joinStrings('~'), '2,A~3,A~1,B');")) {
                assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx, body)), c),
                        body);
            }
        }
        // one written text against a listed side is a list of one, printed (a literal, or literals joined by +)
        for (String golden : List.of("'1,B'", "'1,' + 'B'")) {
            com.legend.TypedQuery lone = UpstreamPrints.marked(typed(ctx, "|let r = #TDS\n  id, name\n  1, B\n#"
                    + "->sort('name'); assertEquals(" + golden + ", $r.rows->map(x | $x.values->makeString(',')));"));
            assertEquals(1, printedNodes(lone).size(), golden);
            try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
                run(lone, c);
            }
        }
        // a cut after the sort: WHICH tied rows are kept is the database's choice too, so it is left as written
        com.legend.TypedQuery cut = typed(ctx, "|let r = #TDS\n  id, name\n  1, B\n  2, A\n  3, A\n#->sort('name')"
                + "->limit(2); assertEquals(['2,A', '3,A'], $r.rows->map(x | $x.values->makeString(',')));");
        assertSame(cut, UpstreamPrints.marked(cut));
    }

    @Test
    @DisplayName("the audit of 2026-11-30: a written print a split cuts is its pieces, written as a list; an assert that"
            + " compares in order over a printed list is left as written only where the planner refuses the order it"
            + " reads; a split of one text is an order the program defines, printed")
    void theAuditsTwoDoorCases() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            run(UpstreamPrints.marked(typed(ctx, "|assertEquals(['1', '5'], 1.5->toString()->split('.'));")), c);
        }
        // a split of one text is an order the program defines (the text's own), so the planner refuses neither and
        // the door prints both: one value on the other side, or several (the audit of the audit's fixes, 2026-11-30, 1:
        // the door leaves a side as written only where the planner refuses the order it reads)
        for (String golden : List.of("['x']", "['x', 'y']")) {
            com.legend.TypedQuery notEquals = typed(ctx, "|" + GROUPED + " assertNotEquals(" + golden
                    + ", $g->toString()->split('\n'));");
            assertEquals(1, printedNodes(UpstreamPrints.marked(notEquals)).size(), golden);
        }
    }

    @Test
    @DisplayName("nothing is run in order to print (the print rule): a body whose prints the door took off sends its"
            + " session no more statements than the body as written, each counted where the connection executes it"
            + " (the rule itself is SystemArchitectureTest.thePrintDoorPlansAndRunsNothing; the burn-down list's G3)")
    void aMarkedBodySendsNoMoreStatements() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String let = "|let r = " + REL + "; ";
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            for (String body : List.of(
                    let + "assertEquals('x', $r->toString());",
                    let + "assertEquals('x', $r->toString()->replace('\\n', ','));",
                    let + "assertEquals(3, $r->toString()->length());",
                    let + "assertEquals(['x'], $r.rows->map(x | $x.values->makeString(',')));",
                    let + "let s = $r->toString(); assertEquals('x', $s); assertEquals('y', $s);",
                    "|" + GROUPED + " assertEquals('x', $g->toString());",
                    "|let x = 1.0E-7 * 1.0; assertEquals('x', $x->toString());")) {
                com.legend.TypedQuery written = typed(ctx, body);
                com.legend.TypedQuery marked = UpstreamPrints.marked(written);
                assertFalse(printedNodes(marked).isEmpty(), body);
                List<String> asWritten = sent(written, c);
                List<String> taken = sent(marked, c);
                assertFalse(taken.isEmpty(), body + ": the recording saw the run's statements");
                assertTrue(taken.size() <= asWritten.size(), body + ": " + taken.size() + " statements with its prints"
                        + " taken off, " + asWritten.size() + " as written:\n" + String.join("\n---\n", taken)
                        + "\n=== as written:\n" + String.join("\n---\n", asWritten));
            }
        }
    }

    @Test
    @DisplayName("printed sides are batched as any side is: an assert's two printed sides are read by one batch"
            + " statement, each still printed (the final audit of part A, 2026-11-30, finding 3: the typed carrier had"
            + " left each its own statement)")
    void printedSidesAreBatchedAsAnySideIs() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String let = "|let r = " + REL + "; ";
        // two DIFFERENT printed sides (the audit of the final audit's fixes, 1: a print against itself cannot show a
        // batch read the wrong rows): they differ, so assertNotEquals holds and assertEquals does not
        for (String body : List.of(let + "assertNotEquals($r->toString(), $r->limit(1)->toString());",
                let + "assertEquals($r->toString(), $r->limit(1)->toString());")) {
            com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx, body));
            assertEquals(2, printedNodes(marked).size(), body);
            String json = com.legend.testexecutionplan.TestPlanJson.write(com.legend.testdoor.TestExecution.planBody(marked,
                    com.legend.testbackend.StorelessRuntime.RUNTIME, options(new RawLedger.Recorder())));
            assertEquals(2, count(json, "\"_type\"\\s*:\\s*\"printed\""), json);
            assertEquals(2, count(json, "\"operand\"\\s*:\\s*\\{\\s*\"_type\"\\s*:\\s*\"fusedCell\""), json);
        }
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            // both sides read by the one batch statement, as the session is sent it (the burn-down list's G3: until
            // then the plan's fused cells alone said so, the edge's ledger recording no assert's statement)
            com.legend.testexecutionplan.TestPlan holds = com.legend.testdoor.TestExecution.planBody(
                    UpstreamPrints.marked(typed(ctx, let + "assertNotEquals($r->toString(), $r->limit(1)->toString());")),
                    com.legend.testbackend.StorelessRuntime.RUNTIME, options(new RawLedger.Recorder()));
            List<String> sent = new java.util.ArrayList<>();
            List<String> verdicts = new java.util.ArrayList<>();
            runRecorded(holds, c, sent, verdicts);
            assertEquals(List.of(batchStatement(holds)), asserts(sent, holds), "the assert sent its batch, once, alone");
            assertEquals(1, verdicts.size(), verdicts.toString());
            assertTrue(verdicts.get(0).startsWith("true "), verdicts.toString());
            com.legend.TypedQuery fails = UpstreamPrints.marked(typed(ctx,
                    let + "assertEquals($r->toString(), $r->limit(1)->toString());"));
            assertThrows(com.legend.error.AssertFailed.class, () -> run(fails, c));
        }
    }

    @Test
    @DisplayName("a database error inside a batch whose batched sides are all printed is its assert's failure: the"
            + " batch sent once, nothing retried, the assert reported failed with the database's error (the burn-down"
            + " list's G3; TestRun.hostBatch reads a printed side's batch cell through its print)")
    void aBatchsDatabaseErrorIsItsAssertsFailure() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String let = "|let r = " + REL + "; ";
        // two printed sides, both read by the batch; one of them raises in the database (a name that is no integer)
        com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx, let
                + "assertEquals($r->extend(~p: x | $x.name->parseInteger())->toString(), $r->toString());"));
        assertEquals(2, printedNodes(marked).size());
        com.legend.testexecutionplan.TestPlan plan = com.legend.testdoor.TestExecution.planBody(marked,
                com.legend.testbackend.StorelessRuntime.RUNTIME, options(new RawLedger.Recorder()));
        String json = com.legend.testexecutionplan.TestPlanJson.write(plan);
        assertEquals(2, count(json, "\"operand\"\\s*:\\s*\\{\\s*\"_type\"\\s*:\\s*\"fusedCell\""), json);
        List<String> sent = new java.util.ArrayList<>();
        List<String> verdicts = new java.util.ArrayList<>();
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            com.legend.error.DataError raised = assertThrows(com.legend.error.DataError.class,
                    () -> runRecorded(plan, c, sent, verdicts));
            assertNotNull(raised.getMessage());
        }
        assertEquals(List.of(batchStatement(plan)), asserts(sent, plan), "the batch sent once, nothing retried");
        assertEquals(1, verdicts.size(), "the assert reported, its failure the batch's: " + verdicts);
        assertTrue(verdicts.get(0).startsWith("false "), verdicts.toString());
    }

    private static int count(String text, String regex) {
        return (int) java.util.regex.Pattern.compile(regex).matcher(text).results().count();
    }

    @Test
    @DisplayName("end to end: a computed Float's toString as an assert's argument is legend-pure's text, from the"
            + " double the side's own statement fetched (lite's own text of it is another)")
    void aComputedFloatsPrint() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            run(UpstreamPrints.marked(typed(ctx,
                    "|let x = 1.0E-7 * 1.0; assertEquals('0.0000001', $x->toString());")), c);
            run(UpstreamPrints.marked(typed(ctx,
                    "|let x = 1.0E-7 * 1.0; assertEquals(9, $x->toString()->length());")), c);
        }
    }

    @Test
    @DisplayName("end to end: an unordered printed table holds in either order of its rows; joined on one line by"
            + " replace('\\n', ','), its rows are compared in any order, never its cells")
    void anUnorderedTableInEitherOrder() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            for (String golden : List.of("'#TDS\n   name,n\n   A,1\n   B,1\n#'", "'#TDS\n   name,n\n   B,1\n   A,1\n#'")) {
                run(UpstreamPrints.marked(typed(ctx, "|" + GROUPED + " assertEquals(" + golden + ", $g->toString());")),
                        c);
            }
            run(UpstreamPrints.marked(typed(ctx, "|" + GROUPED
                    + " assertEquals('#TDS,   name,n,   B,1,   A,1,#', $g->toString()->replace('\\n', ','));")), c);
            // a cell moved between rows does not hold
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx, "|" + GROUPED
                    + " assertEquals('#TDS,   name,n,   B,A,   1,1,#', $g->toString()->replace('\\n', ','));")), c));
        }
    }

    @Test
    @DisplayName("a joined golden whose cells hold the separator is never mis-cut by the cell count: a CSV's cells are"
            + " read by its quotes, so its rows are cut exactly and compared in any order; a TDS text's lines must each"
            + " be the indented line a row is, else the assert is left as written, as where the count does not divide"
            + " (the burn-down list's G7: the extra separators, a multiple of the row width, were taken for rows)")
    void aJoinedGoldenWhoseCellsHoldTheSeparator() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        // two rows in no defined order, each label holding the separator: two extra cells, a multiple of the width 2
        String commas = "let g = " + REL + "->extend(~l: x | $x.name + ',' + $x.name)->groupBy(~l, ~n: x | $x.id"
                + " : y | $y->count());";
        // legend-engine's toCSV quotes a cell that holds the separator (escapeCSVString): its quotes keep it whole
        String csv = "->meta::relational::tests::csv::toCSV()->replace('\\n', ',')";
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            for (String golden : List.of("'l,n,\"A,A\",1,\"B,B\",1,'", "'l,n,\"B,B\",1,\"A,A\",1,'")) {
                com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx, "|" + commas + " assertEquals(" + golden
                        + ", $g" + csv + ");"));
                assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_SAME_ELEMENTS,
                        com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(
                                marked.body().get(1))).orElseThrow(), golden);
                run(marked, c);
            }
            // a row that is not the table's does not hold
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx, "|" + commas
                    + " assertEquals('l,n,\"A,A\",1,\"B,C\",1,', $g" + csv + ");")), c));
        }
        // a #TDS text quotes no such cell: the count's cut leaves a line that is no row ('1,   B'), so no cut is made
        // and the assert stays the assertEquals it is, its text in the order the rows arrive
        com.legend.TypedQuery uncut = UpstreamPrints.marked(typed(ctx, "|" + commas
                + " assertEquals('#TDS,   l,n,   A,A,1,   B,B,1,#', $g->toString()->replace('\\n', ','));"));
        assertEquals(com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS, com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(uncut.body().get(1))).orElseThrow());
        assertEquals("TEXT", answers(printedNodes(uncut).get(0)));
    }

    @Test
    @DisplayName("a sort's ties are read only where the row's text prints every key of the sort: where it prints none"
            + " of them, a lite bug that made the keys equal would let any order pass, so the side is left as written"
            + " (the burn-down list's G4)")
    void aSortsTiesAreReadOnlyWhereItsKeysArePrinted() {
        com.legend.compiler.element.ModelContext ctx = ctx();
        String let = "|let r = #TDS\n  id, name\n  1, B\n  2, A\n  3, A\n#->sort('name'); ";
        // the key printed in the row's text: its ties read, in the golden's order
        com.legend.TypedQuery keyed = UpstreamPrints.marked(typed(ctx, let + "assertEquals(['A 3', 'A 2', 'B 1'],"
                + " $r.rows->map(x | $x.get('name')->toString() + ' ' + $x.get('id')->toString()));"));
        assertEquals(1, printedNodes(keyed).size());
        assertEquals(List.of("name"), ((PrintedSides.Print) printedNodes(keyed).get(0).print()).ties().keys());
        // the key printed by none of the row's cells: left as written, lite's own text in the database's order (until
        // G4 these were marked, their ties read from the 'name' cells the text does not show)
        for (String body : List.of(
                let + "assertEquals(['3', '2', '1'], $r.rows->map(x | $x.get('id')->toString()));",
                let + "assertEquals('3~2~1', $r.rows->map(x | $x.get('id')->toString())->joinStrings('~'));")) {
            com.legend.TypedQuery unkeyed = typed(ctx, body);
            assertSame(unkeyed, UpstreamPrints.marked(unkeyed), body);
        }
    }

    @Test
    @DisplayName("a literal's print reached through the spelled list it is picked from ([lit]->toOne(), at, first,"
            + " last, through a let) is written at the door in legend-pure's text, nothing fetched: no printed side is"
            + " left whose operand the compiler answers (the burn-down list's G6)")
    void aLiteralsPrintThroughTheListItIsPickedFrom() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        List<String> bodies = List.of(
                "|assertEquals('1.5', [1.5]->toOne()->toString());",
                "|assertEquals('2.5', [1.5, 2.5]->at(1)->toString());",
                "|assertEquals('1.5', [1.5, 2.5]->first()->toOne()->toString());",
                "|assertEquals('2.5', [1.5, 2.5]->last()->toOne()->toString());",
                "|assertEquals('-1.5', [-1.5]->toOne()->toString());",
                "|let x = [1.5, 2.5]; assertEquals('1.5', $x->at(0)->toString());",
                // legend-pure's text, not lite's: a literal below 10^-3
                "|assertEquals('0.0000001', [1.0E-7]->toOne()->toString());",
                // a Decimal's at the scale it is written (G5)
                "|assertEquals('1.50', [1.50D]->toOne()->toString());");
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            for (String body : bodies) {
                com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx, body));
                assertTrue(printedNodes(marked).isEmpty(), body + ": written at the door, nothing fetched");
                run(marked, c);
            }
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    "|assertEquals('1.50', [1.5]->toOne()->toString());")), c));
        }
    }

    @Test
    @DisplayName("a body that writes is marked like any other: nothing is read twice, so nothing has to be guarded")
    void aBodyThatWritesIsNoException() {
        // (until 2026-11-28 the read before the body skipped a body that writes: its second reading could see what
        // the first wrote. There is no second reading now; the corpus's writing bodies' verdicts did not move.)
        com.legend.compiler.element.ModelContext ctx = ctx();
        assertEquals(1, printedNodes(UpstreamPrints.marked(typed(ctx,
                "|let r = " + REL + "; assertEquals('x', $r->toString());"))).size());
    }

    @Test
    @DisplayName("lite's own run has no edge: a side a door took a print off is refused by name, never printed lite's"
            + " way in its place")
    void theProductRefusesAMarkedSide() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        com.legend.TypedQuery marked = UpstreamPrints.marked(com.legend.Compiler.query(ctx,
                "|let r = " + REL + "; assertEquals('x', $r->toString());"));
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            RuntimeException e = assertThrows(RuntimeException.class, () -> com.legend.testdoor.TestExecution.runProgram(marked,
                    com.legend.testbackend.StorelessRuntime.RUNTIME,
                    com.legend.exec.SessionSource.given(com.legend.testbackend.TestSessions.over(c)), null,
                    com.legend.testexec.NoEdgeRun.NONE, com.legend.testdoor.ExecuteOptions.NONE));
            assertTrue(String.valueOf(e.getMessage()).contains("printed at the compatibility edge"), e.toString());
            // and a printed node that stands where no judge's side stands (here a body's answer) is refused by name
            // where it would be lowered
            TypedSpec node = printedNodes(marked).get(0);
            com.legend.TypedQuery answered = marked.withBody(List.of(marked.body().get(0), node));
            RuntimeException lowered = assertThrows(RuntimeException.class, () -> com.legend.testdoor.TestExecution.runProgram(
                    answered, com.legend.testbackend.StorelessRuntime.RUNTIME,
                    com.legend.exec.SessionSource.given(com.legend.testbackend.TestSessions.over(c)), null,
                    com.legend.testexec.NoEdgeRun.NONE, com.legend.testdoor.ExecuteOptions.NONE,
                    new com.legend.result.Output.Rows(new com.legend.result.ResultSink() {
                        @Override
                        public void columns(List<com.legend.executionplan.ExecutionPlan.Column> columns) {
                        }

                        @Override
                        public void batch(com.legend.result.Batch batch) {
                        }

                        @Override
                        public void end() {
                        }
                    })));
            assertTrue(String.valueOf(lowered.getMessage()).contains("never lowered"), lowered.toString());
        }
    }

    // ---- legend-engine's result JSON read by a walk (part B's B8a, 2026-11-30): edge.JsonWalk

    /** The walk to the result member's value, as legend-engine's tests write it. */
    private static final String RESULT = "->meta::json::parseJSON()->cast(@meta::json::JSONObject).keyValuePairs"
            + "->filter(kv|$kv.key.value == 'result').value->toOne()";

    /** A model with a test's own helper that reads legend-engine's result JSON by a walk, runLegendTest's shape
     *  (testSliceTakeLimitDrop.pure:127-134): each row's values, as texts. */
    private static final String HELPER_MODEL = MODEL
            + "function t::values(f:FunctionDefinition<Any>[1], vars:Pair<String, Any>[*], expected:String[*]):Boolean[1]\n"
            + "{\n"
            + "  let json = meta::legend::executeLegendQuery($f, $vars, []);\n"
            + "  let result = $json" + RESULT + ";\n"
            + "  let rows = $result->cast(@meta::json::JSONObject).keyValuePairs->filter(kv|$kv.key.value == 'rows')"
            + ".value->cast(@meta::json::JSONArray).values->cast(@meta::json::JSONObject);\n"
            + "  let values = $rows.keyValuePairs.value->cast(@meta::json::JSONArray).values"
            + "->cast(@meta::json::JSONString).value;\n"
            + "  assertEquals($expected, $values);\n"
            + "}\n";

    /** The names {@code q}'s lets bind, in order. */
    private static List<String> letNames(com.legend.TypedQuery q) {
        return q.body().stream().filter(com.legend.compiler.spec.typed.TypedLet.class::isInstance)
                .map(l -> ((com.legend.compiler.spec.typed.TypedLet) l).name()).toList();
    }

    @Test
    @DisplayName("legend-engine's result JSON read by a walk is a print: the query planned as lite plans it, its"
            + " parameter a let before the assert, the lets that read the text gone, the JSON written and walked at"
            + " the edge")
    void aWalkOverTheResultJson() throws Exception {
        com.legend.compiler.element.ModelContext ctx = ctx();
        // (the query carries its ->from(), as upstream's string entry requires: every branch its own)
        String let = "|let q = {n:Integer[1] | " + REL + "->filter(r | $r.id > $n)->from("
                + com.legend.testbackend.StorelessRuntime.RUNTIME + ")};"
                + " let json = meta::legend::executeLegendQuery($q, [pair('n', 1)], []);"
                + " let result = $json" + RESULT + "->meta::json::toCompactJSONString();";
        String golden = "{\"columns\":[\"id\",\"name\"],\"rows\":[{\"values\":[2,\"B\"]}]}";
        com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx, let + " assertEquals('" + golden
                + "', $result);"));
        List<com.legend.compiler.spec.typed.TypedPrinted> printed = printedNodes(marked);
        assertEquals(1, printed.size());
        assertEquals("TEXT", answers(printed.get(0)));
        assertEquals(PureRelationTextWriter.Form.ENGINE_RESULT, ((PrintedSides.Print) printed.get(0).print()).form());
        assertEquals(List.of("q", "legendQuery0"), letNames(marked), "the query run by its frame before the assert"
                + " (its parameter a let inside it); the lets that read the result text gone");
        // the record crosses into the plan as the edge's data: the walk's steps and its envelope
        String json = com.legend.testexecutionplan.TestPlanJson.write(com.legend.testdoor.TestExecution.planBody(marked,
                com.legend.testbackend.StorelessRuntime.RUNTIME, options(new RawLedger.Recorder())));
        assertEquals(1, count(json, "\"form\"\\s*:\\s*\"ENGINE_RESULT\""), json);
        assertEquals(1, count(json, "\"key\"\\s*:\\s*\"result\""), json);
        assertEquals(1, count(json, "\"envelope\"\\s*:\\s*\"TDS\""), json);
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            run(marked, c);
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx, let
                    + " assertEquals('{}', $result);")), c));
            // read any other way, the result JSON is refused by name, on every door: nothing composes it in SQL
            com.legend.error.ModelException refused = assertThrows(com.legend.error.ModelException.class,
                    () -> run(typed(ctx, let + " assertEquals('" + golden + "', $result);"), c));
            assertTrue(String.valueOf(refused.getMessage()).startsWith("executeLegendQuery's result is"
                    + " legend-engine's JSON"), refused.toString());
        }
    }

    @Test
    @DisplayName("the door reads through a test's helper by the product's inliner: each call a print of its own,"
            + " its query run by a frame of its own")
    void throughAHelper() throws Exception {
        com.legend.compiler.element.ModelContext ctx = com.legend.Compiler.compileModel(
                com.legend.testbackend.StorelessRuntime.with(HELPER_MODEL, com.legend.database.Databases.PLATFORM));
        String q = "{n:Integer[1] | " + REL + "->filter(r | $r.id > $n)->select(~name)->from("
                + com.legend.testbackend.StorelessRuntime.RUNTIME + ")}";
        com.legend.TypedQuery marked = UpstreamPrints.marked(typed(ctx, "|let q1 = " + q + ";"
                + " t::values($q1, [pair('n', 0)], ['A', 'B']);"
                + " let q2 = " + q + "; t::values($q2, [pair('n', 1)], ['B']);"));
        List<com.legend.compiler.spec.typed.TypedPrinted> printed = printedNodes(marked);
        assertEquals(List.of("LINES", "LINES"), printed.stream().map(UpstreamPrintsTest::answers).toList());
        assertEquals(List.of("q1", "legendQuery0", "q2", "legendQuery1"), letNames(marked),
                "each call's query run by a frame of its own, its parameter a let inside it");
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            run(marked, c);
            assertThrows(com.legend.error.AssertFailed.class, () -> run(UpstreamPrints.marked(typed(ctx,
                    "|let q1 = " + q + "; t::values($q1, [pair('n', 0)], ['B', 'A']);")), c));
        }
        // a helper whose inlined form holds no print the door marks is left as written
        com.legend.TypedQuery plain = typed(ctx, "|assertEquals(1, 1);");
        assertSame(plain, UpstreamPrints.marked(plain));
    }
}
