// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

/**
 * THE EDITION: whose meaning a piece of code is written for (AGENTS.md, tenet 6's one exception; the user, 2026-11-25:
 * "Edition seems best of all options"; docs/records/edition-design-2026-11-25.md). The one value a door hands the core
 * for meaning (the one-edition program's E-2, 2026-12-01; the user that day: "consolidate every flag or switch that
 * changes behavior between pure/engine/lite to be single consolidated way to pick between the three";
 * docs/records/edition-homework/one-edition-census-2026-12-01.md). Until projects declare one, the door that admits the
 * code sets it, where it types the code ({@code TypedQuery.inEdition}, {@code Compiler.compileErrors}).
 *
 * <p>The type-checker reads it through {@link EditionRules}, which turns each construct whose meaning depends on it
 * into an ordinary typed call that means the same in every edition. No reader after the type-checker remains: the
 * interim check that chose nothing, {@code planner.PlanEnv.refuseAnothersEdition} (a query typed in one edition and
 * planned in another door's style refused), was deleted with the style's edition by build 4 of the one-edition program,
 * 2026-12-04 -- the style is connection data, and a door's admit types its code in its edition
 * ({@code edge.DoorEditionsTest} pins each door's).
 *
 * <p>What an edition means is a row of {@link EditionRules}, or of one of the admit rows beside it that refuse or admit a
 * construct by name ({@link PureOnlyTexts}, {@link PlanHandles}, {@link ExtendedMainTables}; #198's landing audit, N2,
 * 2026-12-10), each an exhaustive switch over these three with a register row; there is no other place a difference
 * between lite, legend-pure and legend-engine is to be written. How an answer is
 * WRITTEN for an audience is the door's presenter, never the edition: meaning follows the code, format follows the
 * door.
 */
public enum Edition {
    /** lite's own meaning: the product's rules (a comparison across types a compile error, the one equality). */
    LITE,
    /** legend-pure's meaning: what legend-pure's definition of a Pure program says (two types never equal). */
    PURE,
    /** legend-engine's meaning: what legend-engine answers (a comparison sent to the database as written). */
    ENGINE
}
