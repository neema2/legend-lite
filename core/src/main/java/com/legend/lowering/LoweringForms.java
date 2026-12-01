// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlSelect;


/**
 * THE LOWERING'S TWO-FORM CHOICES (the audit's K5, 2026-11-17, the orchestrator's ruling: one two-form kind,
 * {@code PlanStyle.twoForm}): what the product writes in its own canonical form and the compatibility edge in
 * upstream's. The product never branches on an upstream flag: it asks its form, and {@link #PRODUCT} answers the
 * product's way; the edge's forms (in {@code com.legend.edge}) answer legend-engine's.
 *
 * <p>Six forms that were identical in both implementations ({@code view}, {@code wireCast}, {@code relations},
 * {@code keyedCounts}, {@code computedPruning}, {@code unionFrame}) were deleted by the edition's E0c, 2026-11-25
 * (docs/records/edition-census-2026-11-25.md).
 *
 * <ul>
 * <li>(a check the plan writes -- {@code raise}, until the edition program's step 3, 2026-11-26: the door's table says
 * which checks its audience writes, by the call's stamp, {@link EditionTable#checks}.)</li>
 * <li>(a serialize's values under legend-engine's cardinality rule, exactly one object bare, was {@code executeValues}
 * here until 2026-12-01: the product answers its array on every door and the edge writes the one object bare in Java
 * where a test reads the values, step 8's round 2, R1 (a), {@code compat.PrintedSides.oneRootBare}.)</li>
 * <li>{@link #existsJoin} (the edge audit's J19, the user's ruling of 2026-11-17, "Yes to the rule"; register S367): a
 * filter's correlated {@code EXISTS} over a to-many join -- legend-engine's SQL writes its "second exists emission", a
 * join to the distinct keys ({@code ExistsJoinForm}), the edge's forms; the product's form the EXISTS as lowered, the
 * leanest SQL, a dialect that cannot correlate one decomposing it at render (ClickHouse, {@code sql.ExistsJoins}).</li>
 * <li>(parseDecimal's fixed {@code DECIMAL(5, 2)} was {@code parsedDecimal} here until 2026-12-01: a row of
 * legend-engine's doors' table since step 8's round 2, R2, {@code NamedRule.TEXT_CAST_TO_DECIMAL_FIVE_TWO}.)</li>
 * <li>(the relational isNumeric was a form here until 2026-11-26: legend-engine's own check on each database is a
 * row of its door's table now, {@code edge.EngineTable}, and the product's one numeric check is the function's own
 * rule.)</li>
 * </ul>
 */
public interface LoweringForms {

    /** An object reference's connection segment (the audit's J12, 2026-11-17): the product's names no connection, the
     *  empty text; legend-engine's its H2 test-connection JSON, whatever the database. */
    String objectReferenceConnection();

    /** A text parsed to JSON ({@code parseJSON}; the audit's J2, RULED by the user 2026-11-17): the product's the text as
     *  written; legend-engine's with its parser's one tolerance, {@code '}{'} read as {@code '},{'}. */
    SqlExpr parsedJson(SqlExpr text);

    /** A filtered select ({@code filtered}) whose {@code EXISTS} conjuncts are kept as lowered, or written as joins to the
     *  distinct keys over the statement's {@code sites} (the lens audit's item 1, 2026-11-18: the lowering hands its
     *  sites, never the rewrite; the edge's form calls the product's building block, sql.ExistsJoins). */
    SqlSelect existsJoin(SqlSelect filtered, ExistsSites sites);

    /** A fresh statement's WHERE merges (L10): the product's appends each predicate and keeps no zones; legend-engine's
     *  orders the conjuncts by zone and keeps each split for its exists form ({@link WhereZones}). */
    WhereZones whereZones();
}
