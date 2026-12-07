// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.compiler.spec.AssertConditions;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import com.legend.testexecutionplan.HostJudgment;
import com.legend.testexecutionplan.RootLoop;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * THE DATABASE JUDGE: AN ASSERT AS THE PRODUCT'S OWN STATEMENT (the assert-as-product spike, 2026-12-07; AGENTS.md,
 * "Asserts are a product feature, run by the test runner"). The database judge plans a body as the host judge does
 * ({@link HostAsserts}: the same lets, frames, branches and sides, written into the body's program), with each assert's
 * judgment turned into the condition the assert means ({@link AssertConditions}) -- the last side, a statement of the
 * body's program the product plans ({@code PlanMaker.answer}) and the database computes, one Boolean -- and the values
 * its failure's record names, the sides before it ({@link HostJudgment.Answered}). The runner reads the Boolean and
 * decides; no value is compared in Java, and no statement is composed by the test planner (the verdict row this
 * replaces, {@code VerdictSql} under {@code DatabaseAsserts}, is deleted).
 *
 * <p>A judgment with no product form yet is REFUSED BY NAME ({@link #refused}): never the host's comparison in the
 * database judge's place, never the deleted road (AGENTS.md invariant 4).
 */
final class ProductAnswers {

    private ProductAnswers() {
    }

    /** The words that open every refusal of this planner: a ledger or a log counts its kinds by them. */
    static final String REFUSED = "the database judge plans no ";

    /** {@code a}, the host's planned assert, as the database judge plans it: its check the product's condition first,
     *  then the values its failure names. A planned raise or a verdict decided at planning (no side, nothing compared)
     *  as it is. A judgment with no product form is refused by name. */
    static AssertVerdicts.HostAssert answered(AssertVerdicts.HostAssert a, SpecCompiler specs) {
        HostSides.Check check = a.check();
        if (noComparison(check.judgment())) {
            return a;
        }
        HostSides.Check answered = answered(a.listenerName(), check, specs);
        return new AssertVerdicts.HostAssert(a.listenerName(), a.family(), a.wantEqual(), answered, a.beforeTheArm());
    }

    /** Whether {@code j} compares nothing at run: a raise planned at the assert's turn, a verdict decided at planning
     *  (its sides, if any, read for its record alone), or one of those under a caller's message or negated. */
    private static boolean noComparison(HostJudgment j) {
        return switch (j) {
            case HostJudgment.Raise r -> true;
            case HostJudgment.Decided d -> true;
            case HostJudgment.Negated n -> noComparison(n.inner());
            case HostJudgment.Messaged m -> noComparison(m.inner());
            default -> false;
        };
    }

    private static HostSides.Check answered(String name, HostSides.Check check, SpecCompiler specs) {
        HostJudgment j = check.judgment();
        List<HostSides.Ask> asks = check.asks();
        if (j instanceof HostJudgment.Messaged m) {
            if (m.innerSides() != asks.size() - (m.unplanned() == null ? 1 : 0)) {
                throw refused("caller's message over " + m.innerSides() + " of " + asks.size() + " sides", name);
            }
            HostSides.Check inner = answered(name, new HostSides.Check(asks.subList(0, m.innerSides()), m.inner()),
                    specs);
            List<HostSides.Ask> all = new ArrayList<>(inner.asks());
            all.addAll(asks.subList(m.innerSides(), asks.size()));
            return new HostSides.Check(all, new HostJudgment.Messaged(inner.judgment(), inner.asks().size(),
                    m.unplanned()));
        }
        boolean want = true;
        String negated = null;
        if (j instanceof HostJudgment.Negated n) {
            want = false;
            negated = n.kind();
            j = n.inner();
        }
        return switch (j) {
            case HostJudgment.Condition c -> {
                // the assert's own argument is the condition: the product's statement already
                ensureUnnegated(negated, name, "Condition");
                yield new HostSides.Check(asks, answer(RootLoop.Family.CONDITION, c.wantTrue(), null, null, null));
            }
            case HostJudgment.Equals e -> {
                ensureUnnegated(negated, name, "Equals");
                if (e.gridPair()) {
                    throw refused("assertEquals of a grid against cells (a flat cells compare)", name);
                }
                yield withCondition(asks, sameSides(asks.get(0).arg(), asks.get(1).arg(), specs),
                        answer(RootLoop.Family.EQUALS, e.wantEqual(), e.e(), e.a(), e.keys()), asks);
            }
            case HostJudgment.SameElements e -> {
                ensureUnnegated(negated, name, "SameElements");
                if (e.gridPair()) {
                    throw refused("assertSameElements of a grid against cells (a cell pool)", name);
                }
                yield withCondition(asks, AssertConditions.sameElements(asks.get(0).arg(), asks.get(1).arg(), specs),
                        answer(RootLoop.Family.SAME_ELEMENTS, true, e.e(), e.a(), e.keys()), asks);
            }
            case HostJudgment.GridPair g -> {
                ensureUnnegated(negated, name, "GridPair");
                TypedSpec cond = g.sortedOrder()
                        ? AssertConditions.sameSides(asks.get(0).arg(), asks.get(1).arg(), specs)
                        : AssertConditions.sameElements(asks.get(0).arg(), asks.get(1).arg(), specs);
                yield withCondition(asks, cond, answer(RootLoop.Family.GRIDS, g.wantEqual(), null, null, null),
                        asks);
            }
            case HostJudgment.Size s -> {
                if (s.envelopeValuesRead()) {
                    throw refused("assertSize of a Result envelope's values", name);
                }
                // asks: the size, then the collection; the record names the size and the count the product computed
                TypedSpec count = AssertConditions.sizeOf(asks.get(1).arg(), specs);
                HostSides.Ask countAsk = like(asks.get(1), count);
                yield withCondition(asks, AssertConditions.sameSides(asks.get(0).arg(), count, specs),
                        answer(RootLoop.Family.SIZE, want, null, null, null), List.of(asks.get(0), countAsk));
            }
            case HostJudgment.Empty e -> {
                ensureUnnegated(negated, name, "Empty");
                yield withCondition(asks, AssertConditions.holdsNothing(asks.get(0).arg(), specs),
                        answer(RootLoop.Family.EMPTY, e.wantEmpty(), null, null, null), asks);
            }
            case HostJudgment.Contains c -> withCondition(asks,
                    AssertConditions.containsOf(asks.get(0).arg(), asks.get(1).arg(), specs),
                    answer(RootLoop.Family.CONTAINS, want, c.collection(), c.value(), c.keys()), asks);
            case HostJudgment.Eq e -> {
                RootLoop.Family family = negated == null ? RootLoop.Family.EQ
                        : "IS_NOT".equals(negated) ? RootLoop.Family.IS_NOT
                        : "NOT_EQ".equals(negated) ? RootLoop.Family.NOT_EQ : null;
                if (family == null) {
                    throw refused("Eq negated as " + negated, name);
                }
                if (com.legend.lowering.EqSame.ofTwoExactTypes(asks.get(0).arg(), asks.get(1).arg())) {
                    throw refused("eq of an exact number of another type (the planner's own decided verdict)", name);
                }
                yield withCondition(asks, sameSides(asks.get(0).arg(), asks.get(1).arg(), specs),
                        answer(family, want, e.e(), e.a(), e.keys()), asks);
            }
            case HostJudgment.Tolerance t -> {
                ensureUnnegated(negated, name, "Tolerance");
                TypedSpec e = asks.get(0).arg();
                TypedSpec a = asks.get(1).arg();
                TypedSpec d = asks.get(2).arg();
                TypedSpec template = AssertConditions.withinTolerance(e.info().type(), a.info().type(),
                        d.info().type(), specs);
                TypedSpec cond = bound(template, Map.of(AssertConditions.EXPECTED, e, AssertConditions.ACTUAL, a,
                        AssertConditions.TOLERANCE, d));
                yield withCondition(asks, cond, answer(RootLoop.Family.TOLERANCE, true, null, null, null), asks);
            }
            case HostJudgment.TdsEquivalent t -> throw refused("TdsEquivalent", name);
            case HostJudgment.Json js -> throw refused("Json", name);
            case HostJudgment.InstanceOf i -> throw refused("InstanceOf", name);
            case HostJudgment.Is i -> throw refused("Is", name);
            case HostJudgment.Subset s -> throw refused("Subset (a forAll-contains)", name);
            case HostJudgment.AllRows r -> throw refused("AllRows (a quantified vector)", name);
            case HostJudgment.Rows r -> throw refused("Rows (a quantified row assert)", name);
            case HostJudgment.Unrolled u -> throw refused("Unrolled (a quantified unroll)", name);
            case HostJudgment.AssertError e -> throw refused("AssertError", name);
            case HostJudgment.EdgeJudged e -> throw refused("EdgeJudged (an assert judged at the edge)", name);
            case HostJudgment.Decided d -> throw refused("Decided beside sides", name);
            case HostJudgment.Raise r -> throw refused("Raise beside sides", name);
            case HostJudgment.Answered an -> throw new IllegalStateException(name + ": answered twice");
            case HostJudgment.Messaged m -> throw refused("a caller's message under a negation", name);
            case HostJudgment.Negated n -> throw refused("a negation of a negation", name);
        };
    }

    /** The comparison of two sides an {@code assertEquals} means: the product's {@code ==} of them, or, of two plain
     *  values of two types, the same only where both hold nothing (the equality rule: never compared). */
    private static TypedSpec sameSides(TypedSpec expected, TypedSpec actual, SpecCompiler specs) {
        TypedSpec e = AssertConditions.atMostOne(expected);
        TypedSpec a = AssertConditions.atMostOne(actual);
        boolean twoTypes = com.legend.compiler.spec.EqualityClasses.neverEqual(expected.info().type(),
                actual.info().type(), specs.ctx()).isPresent();
        return twoTypes ? AssertConditions.sameOnlyWhereBothEmpty(e, a, specs) : AssertConditions.sameSides(e, a, specs);
    }

    private static void ensureUnnegated(@Nullable String negated, String name, String what) {
        if (negated != null) {
            throw refused(what + " negated as " + negated, name);
        }
    }

    private static HostJudgment.Answered answer(RootLoop.Family family, boolean want,
            HostJudgment.@Nullable SideFacts e, HostJudgment.@Nullable SideFacts a, HostJudgment.@Nullable Keys keys) {
        return new HostJudgment.Answered(new RootLoop.Report(family, want, e, a, null, -1,
                keys != null && keys.e() == null && keys.a() == null ? null : keys));
    }

    /** {@code values}, then {@code condition} as the check's last side: what the failure names, and the product's
     *  answer. */
    private static HostSides.Check withCondition(List<HostSides.Ask> asks, TypedSpec condition,
            HostJudgment.Answered judgment, List<HostSides.Ask> values) {
        // the values first, the condition last: a side the database cannot compute raises its own error before the
        // condition over it is read, as the host's read of the same side raises it
        List<HostSides.Ask> all = new ArrayList<>(values);
        all.add(new HostSides.Ask(condition, true, HostSides.Fold.TOKENS, asks.get(0).hook()));
        return new HostSides.Check(all, judgment);
    }

    /** An ask of {@code arg} as {@code like} asks its argument. */
    private static HostSides.Ask like(HostSides.Ask like, TypedSpec arg) {
        return new HostSides.Ask(arg, like.identity(), like.fold(), like.hook());
    }

    /** {@code template}, a condition over named values ({@link AssertConditions#withinTolerance}), with each name the
     *  side it stands for: the assert's own arguments, as they are typed. */
    static TypedSpec bound(TypedSpec template, Map<String, TypedSpec> sides) {
        if (template instanceof TypedVariable v && sides.containsKey(v.name())) {
            return sides.get(v.name());
        }
        return template.mapChildren(c -> bound(c, sides));
    }

    /** A judgment with no product form yet, refused by name: the body is not planned (AGENTS.md invariant 4). */
    static com.legend.error.NotImplementedException refused(String kind, String name) {
        return new com.legend.error.NotImplementedException(REFUSED + kind + " assert as the product's own statement"
                + " yet (" + name + "): refused by name");
    }
}
