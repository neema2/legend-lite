// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;

import java.util.List;

/** A MEASUREMENT of the test planner's reading of one test body (the test-is-the-product plan's M10c item 7b/7c): per
 *  statement, the let's element-only and consumed verdicts, the kinds tags, the class; and for every user call at the
 *  body's top level, whether its callee compiles. Deciding nothing. The test runner's own test code, in the test
 *  planner's package: it reads that package's members (step 9's S11, 2026-11-30: until then spec's
 *  {@code ConsumptionProbe} sat in this package from spec's tree, a package split across two modules; spec keeps the
 *  corpus's loading, {@code rcorpus.ConsumptionProbe}, and hands each body here). */
public final class BodyProbe {

    private BodyProbe() {
    }

    /** The value's spine: each node's class, a call's callee and whether the catalog knows it as an effect/handle/routine. */
    private static void describe(TypedSpec n, String indent, int depth, java.io.PrintStream out) {
        if (depth > 3) {
            return;
        }
        String line = indent + n.getClass().getSimpleName();
        if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall nc) {
            var id = nc.callee().id();
            line += " " + nc.callee().qualifiedName() + " id=" + id
                    + " effect=" + com.legend.builtin.NativeFn.Effect.of(id).map(Enum::name).orElse("-")
                    + " planningArgs=" + com.legend.builtin.NativeFn.Effect.readsArgumentsAtPlanning(id)
                    + " handle=" + com.legend.builtin.NativeFn.Handle.of(id).isPresent()
                    + " routine=" + com.legend.builtin.NativeFn.JavaRoutine.of(id).isPresent();
        } else if (n instanceof TypedUserCall uc) {
            line += " user " + uc.callee().qualifiedName() + " id=" + uc.callee().id();
        } else if (n instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            line += " $" + v.name();
        } else if (n instanceof com.legend.compiler.spec.typed.TypedPackageableRef r) {
            line += " ref " + r.fullPath();
        }
        out.println(line);
        for (TypedSpec c : n.children()) {
            describe(c, indent + "  ", depth + 1, out);
        }
    }

    /** Prints the planner's reading of {@code q}'s body, named {@code fqn}, on {@code runtime}, to {@code out}. */
    public static void print(String fqn, TypedQuery q, ModelContext ctx, String runtime, java.io.PrintStream out) {
        List<TypedSpec> body = q.body();
        out.println("#### " + fqn + " statements=" + body.size());
        out.println("  kinds=" + BodyKinds.of(q, runtime, null));
        boolean sr = BodyClass.systemRouted(q, runtime);
        out.println("  systemRouted=" + sr + " class(oneJudge)=" + BodyClass.of(q, runtime, true));
        ElementConsumption a = new ElementConsumption(body, BodyClass.systemClasses(ctx), ctx, q.specs());
        for (int i = 0; i < body.size(); i++) {
            TypedSpec s = body.get(i);
            String head = s.getClass().getSimpleName() + (s instanceof TypedLet l ? " " + l.name() : "");
            if (s instanceof TypedLet) {
                out.println("  [" + i + "] " + head + " elementOnly=" + a.elementOnlyLet(i)
                        + " consumed=" + (i < body.size() - 1 ? a.consumed(i) : "-"));
            } else {
                out.println("  [" + i + "] " + head);
            }
            TypedSpec bare = s instanceof TypedLet l ? l.value() : s;
            java.util.Set<String> systemClasses = BodyClass.systemClasses(ctx);
            com.legend.planner.QueryDoor.Scan scan = new com.legend.planner.QueryDoor.Scan(q, runtime);
            String letKind = s instanceof TypedLet l && i < body.size() - 1 ? String.valueOf(
                    com.legend.planner.LetPlanner.kind(l, body, i, q.specs(), new java.util.HashMap<>(), n -> false)) : "-";
            boolean sideKind = com.legend.compiler.spec.StatementEffects.reaches(
                    BodyClass.framesAndHandlesAsTheirQueries(s), n -> BodyClass.sideKind(n, systemClasses, ctx) != null,
                    q.specs(), new java.util.HashMap<>());
            out.println("      kinds=" + scan.kinds(s) + " letKind=" + letKind
                    + " handle=" + (com.legend.planner.BodyPlanner.handleType(bare, ctx) != null)
                    + " reachesSideKind=" + sideKind
                    + " seedMap=" + BodyClass.seedFormEffectMap(bare, body.subList(0, i))
                    + " plansNoStep=" + BodyClass.plansNoStep(s, body.subList(0, i), ctx));
            describe(bare, "      ", 0, out);
            if (bare instanceof TypedUserCall uc) {
                try {
                    var compiled = q.specs().compile(uc.callee());
                    out.println("      callee " + uc.callee().qualifiedName() + "/" + uc.args().size()
                            + " compiles: " + compiled.body().size() + " statements");
                } catch (RuntimeException e) {
                    out.println("      callee " + uc.callee().qualifiedName() + " FAILS: "
                            + e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()).replace('\n', ' '));
                }
            }
        }
    }
}
