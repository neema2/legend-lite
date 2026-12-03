// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

/**
 * THE PLAN STYLE'S TEXT FORMS, AS THE LOWERING'S STATIC HELPERS READ THEM (the separation census's B8, 2026-11-17;
 * the seam agreed with E-Java and E-SQL, the orchestrator's rule: an explicit style from every caller, no implicit
 * default). The Lowerer builds one from the planner's style ({@code PlanEnv.configure}) and hands it to the native
 * rules ({@code Scalars.lower}); a judge's lowering gets the planning environment's ({@code PlanEnv.styled}); the
 * product's own text helpers name {@link #PRODUCT}.
 *
 * @param forms     the lowering's two-form choices ({@link LoweringForms}, the audit's K5, 2026-11-17): the product's
 *                  {@link ProductLoweringForms}; the edge's legend-engine's. (Which checks are written left them for
 *                  the edition's table with the edition program's step 3, 2026-11-26, and are each function's own
 *                  since L4 of the one-edition program, 2026-12-02: {@code Scalars.checked}.)
 * @param dateTimes a DateTime's text in a message, a two-form hook ({@link DateTimeTexts}, census B9, 2026-11-17): the
 *                  product's lite text, the edge's legend-pure's (census C11, still to become an edition's function:
 *                  the plan of record's item 8, a mid-calculation text faithful as an edition row)
 * @param lists     a list's text, a two-form kind ({@link ListTexts}, census B8, 2026-11-17): the product's JSON array,
 *                  the edge's {@code [a, b]} (census C10, as {@code dateTimes})
 * (The edition's table, its last component from the edition program's step 2, 2026-11-25, went with L4 of the
 * one-edition program, 2026-12-02: each of its rows is a function the type-checker chooses. The same step took the
 * texts only legend-pure writes, the facet {@code pureOnly}: written on every door, refused in lite's edition by the
 * type-checker, {@link PureTexts}, census C08.)
 */
public record Styled(LoweringForms forms, DateTimeTexts dateTimes, ListTexts lists) {

    /** The product's form of a DateTime's text: lite's canonical text, {@code DATETIME_TO_TEXT}, the value alone. A
     *  literal's written text is the edge's alone (legend-pure prints a literal at its written precision): the product's
     *  node carries no operand only the edge reads (the audit's K15, 2026-11-17). The {@code written} argument is the edge's
     *  form's alone: the product's ignores it by design (the edge audit's J26, 2026-11-17). */
    public static final DateTimeTexts LITE_DATE_TIMES = (x, written) ->
            com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.DATETIME_TO_TEXT, x);

    /** The product's own style: every check of lite's written (no plain raise, {@link ProductLoweringForms}); lite's
     *  text of a DateTime and of a list. */
    public static final Styled PRODUCT = new Styled(ProductLoweringForms.INSTANCE, LITE_DATE_TIMES,
            ProductListTexts.INSTANCE);
}
