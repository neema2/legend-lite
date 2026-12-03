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

    /** The product's form. */
    public static final LitePrinting INSTANCE = new LitePrinting(false);

    /** The form of a generator whose code's edition writes a timestamp to the second (legend-engine's: C13, the
     *  one-edition program's L7, 2026-12-03 -- the edge's two-form printing until then, its STRFTIME moved here). */
    public static final LitePrinting TO_THE_SECOND = new LitePrinting(true);

    /** {@code yyyy-MM-dd HH:mm:ss}: a timestamp's text to the second, as legend-engine's test-data CSV writes it
     *  ({@code toCSVString}'s {@code SimpleDateTimeFormat}, helperFunctions.pure:214-243). One strftime a value. */
    private static final List<com.legend.sql.DateFmt> SECONDS = List.of(
            com.legend.sql.DateFmt.Part.YEAR4, new com.legend.sql.DateFmt.Text("-"), com.legend.sql.DateFmt.Part.MONTH2,
            new com.legend.sql.DateFmt.Text("-"), com.legend.sql.DateFmt.Part.DAY2, new com.legend.sql.DateFmt.Text(" "),
            com.legend.sql.DateFmt.Part.HOUR2, new com.legend.sql.DateFmt.Text(":"), com.legend.sql.DateFmt.Part.MIN2,
            new com.legend.sql.DateFmt.Text(":"), com.legend.sql.DateFmt.Part.SEC2);

    private final boolean toTheSecond;

    private LitePrinting(boolean toTheSecond) {
        this.toTheSecond = toTheSecond;
    }

    /** The form a generator's node says ({@code TypedTestDataGen#timestampsToTheSecond}). */
    public static LitePrinting of(boolean toTheSecond) {
        return toTheSecond ? TO_THE_SECOND : INSTANCE;
    }

    /** The text of a timestamp cell {@code x}, written by the database. */
    public SqlExpr timestampText(SqlExpr x) {
        if (toTheSecond) {
            return SqlExpr.Call.of(SqlFn.STRFTIME, x, new SqlExpr.FormatLit(SECONDS));
        }
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.IS_NULL, x),
                new SqlExpr.Cast(new SqlExpr.NullLit(), SqlType.Scalar.VARCHAR, SqlExpr.Reason.DECLARED))),
                SqlExpr.Call.of(SqlFn.DATETIME_TO_TEXT, x), SqlExpr.Reason.DECLARED);
    }
}
