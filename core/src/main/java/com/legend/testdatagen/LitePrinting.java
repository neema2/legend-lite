// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testdatagen;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlType;

import java.util.List;

/** How the generator's text spells a timestamp cell, a fact of the generator's code's edition: lite's own, in full, as
 *  lite's writers spell a relation's time-bearing cell ({@code result.CellText}): the product's text of a DateTime,
 *  {@code yyyy-MM-ddTHH:mm:ss.ffffffZ} on every database (register S312; W4, 2026-11-16); a NULL stays NULL. A generator
 *  whose code's edition writes it to the second ({@code toCSVString}'s, legend-engine's) is {@link #TO_THE_SECOND} (C13
 *  of the one-edition program, 2026-12-03: the edge's form through the plan style until then).
 *
 * <p>The rest of the text is lite's on every door (census C13's second half, 2026-12-03, the user's ruling that day,
 * plan of record item 35): the tables in the walk's order, the columns by their display names, every relation tree
 * admitted, a starting table with no identifiers refused as the fact {@link TestDataPlanner.NoRowIdentifiers}. Until
 * then this class was the product's form of the generator's {@code Printing}, the door's hook, and legend-engine's
 * routes passed their own; they now run the product's one statement and re-lay out its text by the tables the plan
 * states, in Java ({@code edge.TestDataRoutes}), a timestamp to the second there.
 */
public final class LitePrinting {

    /** The product's form: the product's text of a date-time ({@code DateFmt.ISO_NANO_Z}, register S312). */
    public static final LitePrinting INSTANCE = new LitePrinting(com.legend.sql.DateFmt.ISO_NANO_Z);

    /** The form of a generator whose code's edition writes a timestamp to the second ({@code DateFmt.SECONDS},
     *  legend-engine's: C13, the one-edition program's L7, 2026-12-03 -- the edge's two-form printing until then). */
    public static final LitePrinting TO_THE_SECOND = new LitePrinting(com.legend.sql.DateFmt.SECONDS);

    /** The format a timestamp cell is written in. */
    private final List<com.legend.sql.DateFmt> format;

    private LitePrinting(List<com.legend.sql.DateFmt> format) {
        this.format = List.copyOf(format);
    }

    /** The form a generator's node says ({@code TypedTestDataGen#timestampText}): the format its code's edition means,
     *  used as it is (a boolean read by a branch here until the one-edition program's audit of 2026-12-03). */
    public static LitePrinting of(List<com.legend.sql.DateFmt> format) {
        return new LitePrinting(format);
    }

    /** The text of a timestamp cell {@code x}, written by the database in this form's format; a NULL stays NULL. */
    public SqlExpr timestampText(SqlExpr x) {
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.IS_NULL, x),
                new SqlExpr.Cast(new SqlExpr.NullLit(), SqlType.Scalar.VARCHAR, SqlExpr.Reason.DECLARED))),
                SqlExpr.Call.of(SqlFn.STRFTIME, x, new SqlExpr.FormatLit(format)), SqlExpr.Reason.DECLARED);
    }
}
