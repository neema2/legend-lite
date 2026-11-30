// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.ResultEnvelopeSplice;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedGetAll;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.planner.FramePlanner;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;

import java.util.List;
import java.util.function.Function;

/**
 * A FRAME's planned CTE (leg 3.4 step 2, rung 12): a let's chain, run once, planned once, so every side that reads it
 * references the plan instead of pasting the chain -- a relation frame of static schema its plan, a plain class frame
 * its extent rows. The test kinds make it ({@code TestKinds}: a frame on the program road; {@code BodyDriver}: the
 * database judge's eager frame) and hand it to the program road as data ({@code ProgramFrames.Frame}'s
 * {@link FramePlanner.Cte}), which writes it as the CTE its readers reference. Only the test planner makes one, so the
 * making is the test planner's: {@code planner/FramePlanner}'s until step 9's S9 (2026-11-30); the record stays the
 * planner's, the data its program road reads.
 */
public final class FrameCtePlanner {

    private FrameCtePlanner() {
    }

    /** {@code fc}'s planned CTE, or {@link FramePlanner.Cte#NONE} where it stays pasted (planned with no session: the shared
     *  preparation's system route and answered kinds are the planner's since 2026-10-31; the body driver planned it
     *  until then). */
    public static FramePlanner.Cte cte(FramePlanner.FrameChain fc, List<TypedSpec> letPrefix, SpecCompiler specs) {
        return cte(fc, specs, chain -> com.legend.planner.BodyPlanner.bare(chain, letPrefix, specs, fc.env()));
    }

    /** {@link #cte} with the frame's chain planned by {@code lower} (null: answered with no plan, so pasted): the
     *  walk's identity lane ({@code com.legend.planner.BodyPlanner.bare}), or the product's configuration on its program road (the
     *  test-is-the-product plan's M3g, B12 item 9: the CTE lowered once at the let). */
    public static FramePlanner.Cte cte(FramePlanner.FrameChain fc, SpecCompiler specs,
            Function<TypedSpec, com.legend.planner.BodyPlanner.@Nullable Bare> lower) {
        com.legend.planner.PlanEnv env = fc.env();
        // leg 3.4 step 2: a relation-rooted frame of STATIC schema that ran
        // (eager) is also PLANNED once — every assert side that reads it
        // references the plan as a CTE instead of pasting the chain
        if (fc.relationRooted()) {
            var schema = Type.schemaView(
                    fc.chain().info().type());
            if (schema != null && !schema.isLateBound() && schema.dynamicColumns().isEmpty()
                    && !schema.columns().isEmpty()) {
                com.legend.planner.BodyPlanner.Bare b = lower.apply(fc.chain());
                // the PLANNED root's type is the frame's schema as a side sees
                // it (the resolver's view: a validation's key columns are
                // typed here, not in the raw chain); a plan whose width is
                // not that schema's stays pasted
                var planned = b == null ? null
                        : Type.schemaView(b.root().info().type());
                if (b != null && planned != null && !planned.isLateBound()
                        && planned.columns().size() == b.plan().outputs().size()) {
                    // the reference keeps the CHAIN's relation carrier (a
                    // Relation<…> / TDS wrapper — the cast-to-TDS erasure and
                    // the render recognizers read the wrapper), over the
                    // PLANNED columns
                    var chainType = fc.chain().info().type();
                    return new FramePlanner.Cte(b.plan(), chainType instanceof Type.GenericType g
                            && PlatformTypes.RELATION_CARRIERS
                                    .contains(g.rawFqn())
                            ? new ExprType(
                                    new Type.GenericType(g.rawFqn(),
                                            List.of(planned), g.multArguments()),
                                    fc.chain().info().multiplicity())
                            : b.root().info(), null);
                }
            }
            return FramePlanner.Cte.NONE;
        }
        if (fc.chain() instanceof TypedFrom fr
                && ResultEnvelopeSplice.plainExtentRoot(fr.source())
                        instanceof TypedGetAll root
                && com.legend.planner.BodyPlanner.resolver(specs, env, com.legend.resolver.StampedCode.NONE).plainClassPipeline(fr, root)) {
            // rung 12: a PLAIN class-rooted let (Class.all() under filters, the
            // class bound by filters over ONE table) planned ONCE — the fold's
            // root rows (its from / where over the root table's physical
            // columns) as a CTE standing for the class's mapped extent; every
            // reader ranges over that extent. The fold stays the frame's plan
            // of record (activity, the SQL-text replay). Any other chain or
            // pipeline shape stays pasted.
            com.legend.planner.BodyPlanner.Bare b = lower.apply(fc.chain());
            if (b != null) {
                SqlSelect rows = classExtentRows(b.plan());
                if (rows != null) {
                    return new FramePlanner.Cte(b.plan(), fr.info(), rows);
                }
            }
        }
        return FramePlanner.Cte.NONE;
    }

    // (VerdictSql's until step 9's S10, 2026-11-30, then the frame planner's: the frame's CTE, its one caller)
    /** A graph plan's ROOT ROWS (rung 12): the fold's own from / where / caps
     * projecting the root table's PHYSICAL columns ({@code root.*} — the
     * store's declared list can exceed what a seeded table carries; a reader
     * that names an absent column fails exactly as it would over the table).
     * Null when the plan is not a fold over a single root TABLE. */
    private static @Nullable SqlSelect classExtentRows(SqlQuery graphPlan) {
        SqlQuery fold = graphPlan;
        for (int depth = 0; depth < 4 && fold instanceof SqlSelect w
                && !w.projections().isEmpty()
                && w.projections().get(0).expr() instanceof SqlExpr.Column
                && w.from() instanceof SqlSource.Subselect inner; depth++) {
            fold = inner.inner();
        }
        if (!(fold instanceof SqlSelect ps) || ps.projections().size() != 1
                || !ps.groupBy().isEmpty()) {
            return null;
        }
        SqlSource leftmost = ps.from();
        while (leftmost instanceof SqlSource.Join j) {
            leftmost = j.left();
        }
        if (!(leftmost instanceof SqlSource.Table root) || root.outputs().isEmpty()) {
            return null;
        }
        List<SqlSelect.Projection> ps2 = List.of(
                new SqlSelect.Projection(new SqlExpr.Star(root.alias()), null, null));
        return new SqlSelect(ps2, ps.distinct(), ps.from(), ps.where(), ps.groupBy(), ps.having(),
                ps.qualify(), ps.orderBy(), ps.limit(), ps.offset(), root.outputs());
    }
}
