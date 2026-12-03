// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;


/**
 * THE PLAN STYLE'S LOWERING FORMS, AS THE LOWERING'S STATIC HELPERS READ THEM (the separation census's B8, 2026-11-17;
 * the seam agreed with E-Java and E-SQL, the orchestrator's rule: an explicit style from every caller, no implicit
 * default). The Lowerer builds one from the planner's style ({@code PlanEnv.configure}) and hands it to the native
 * rules ({@code Scalars.lower}); a judge's lowering gets the planning environment's ({@code PlanEnv.styled}); the
 * product's own text helpers name {@link #PRODUCT}.
 *
 * @param forms the lowering's two-form choices ({@link LoweringForms}, the audit's K5, 2026-11-17): the product's
 *              {@link ProductLoweringForms}; the edge's legend-engine's. (Which checks are written left them for the
 *              edition's table with the edition program's step 3, 2026-11-26, and are each function's own since L4 of
 *              the one-edition program, 2026-12-02: {@code Scalars.checked}.)
 * (The edition's table, its last component from the edition program's step 2, 2026-11-25, went with L4 of the
 * one-edition program, 2026-12-02: each of its rows is a function the type-checker chooses. The same step took three
 * more: the texts only legend-pure writes, written on every door and refused in lite's edition by the type-checker
 * ({@link PureTexts}, census C08); a DateTime's text and a list's, lite's own on every door (census C11 and C10).)
 */
public record Styled(LoweringForms forms) {

    /** The product's own style: every check of lite's written (no plain raise, {@link ProductLoweringForms}). */
    public static final Styled PRODUCT = new Styled(ProductLoweringForms.INSTANCE);
}
