// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;

import java.util.List;

/**
 * THE TEXT A FUNCTION WRITES OF A LIST AND OF A DATETIME, THE FUNCTION'S OWN (census C10 and C11 of the one-edition
 * program, 2026-12-03; the map's ruled recommendation, plan of record item 35: "in legend-pure's and legend-engine's
 * editions the type-checker writes a different core function"). Lite's {@code toString}, {@code format} and
 * {@code makeString} write {@link #LITE}'s; the functions legend-pure's and legend-engine's editions write for them
 * ({@code toStringAsPure}, {@code formatAsPure}, {@code makeStringWritingEmpty}) and {@code toRepresentation}, which
 * lite's edition refuses where it is typed, write {@link #PURE}'s. Each rule names its form: nothing asks who is
 * asking (until this step the plan style's two-form kinds, {@code ListTexts} and {@code DateTimeTexts}, which the
 * edge's style answered with legend-pure's form for every call of a compatibility door's plan, handed to the rules as
 * {@code Styled}).
 */
enum TextForm {

    /** Lite's own: a list's JSON array (the user's ruling of 2026-11-10, start-here §5.4; D1.3, 2026-11-15), a
     *  DateTime's canonical text, {@link SqlFn#DATETIME_TO_TEXT} (ISO 8601 in UTC, nine fraction digits and {@code Z},
     *  S312; D1.2, 2026-11-15), the value alone, a literal's too. */
    LITE,

    /** legend-pure's: a list as {@code [a, b]}, each element as legend-pure's {@code toString} under Any prints it;
     *  a DateTime literal's written text and {@code +0000}, as legend-pure prints it (the parser already shifted it to
     *  GMT: a constant, no SQL computes it; census B12, 2026-11-17); any other DateTime's lite's own text, the value
     *  alone (the edition program's step 8, 2026-11-26, the user's "go with lite in the middle": a computed DateTime
     *  printed at a last step is the edge's, in Java, {@code edge.PureValueText#dateTime}). */
    PURE;

    /** The text of a list carried as a variant under {@code Any} ({@code x}, known to be a JSON array). */
    SqlExpr anyList(SqlExpr x) {
        return switch (this) {
            case LITE -> new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.TO_VARIANT,
                    new SqlExpr.Cast(x, com.legend.sql.SqlType.Scalar.JSON, SqlExpr.Reason.PRINT)),
                    com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT);
            // the JSON array's elements as root text, joined ', ' in brackets
            case PURE -> bracketed(new SqlExpr.Cast(x, new com.legend.sql.SqlType.Array(
                    com.legend.sql.SqlType.Scalar.VARCHAR), SqlExpr.Reason.CARRIER));
        };
    }

    /** The text of a mixed list {@code tl}: lite's, each element as its kind writes a JSON value, in a JSON array;
     *  legend-pure's, each printed as its kind (legend-pure's {@code toString} under Any), joined {@code ', '} in
     *  brackets. */
    SqlExpr mixedList(SqlExpr.TaggedList tl) {
        return switch (this) {
            case LITE -> TaggedLists.json(this, tl);
            case PURE -> {
                String p = "_tlp";
                yield bracketed(SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, tl.positions(), new SqlExpr.Lambda(List.of(p),
                        Scalars.pureToString(this, new com.legend.compiler.element.type.Type.ClassType(
                                com.legend.compiler.element.type.PlatformTypes.ANY),
                                tl.element(SqlExpr.Column.derived(null, p))))));
            }
        };
    }

    /** The text of the DateTime {@code x}; {@code written}, a literal's written text (the parser already shifted a
     *  zone-carrying literal to GMT), or null for a value read from the store. */
    SqlExpr dateTimeText(SqlExpr x, @com.legend.base.Nullable String written) {
        return switch (this) {
            case LITE -> SqlExpr.Call.of(SqlFn.DATETIME_TO_TEXT, x);
            case PURE -> written != null ? new SqlExpr.StringLit(written + "+0000")
                    : SqlExpr.Call.of(SqlFn.DATETIME_TO_TEXT, x);
        };
    }

    private static SqlExpr bracketed(SqlExpr texts) {
        SqlExpr joined = SqlExpr.Call.of(SqlFn.COALESCE,
                new SqlExpr.ReduceCollection(SqlAgg.Fn.STRING_AGG, texts, List.of(new SqlExpr.StringLit(", "))),
                new SqlExpr.StringLit(""));
        return SqlExpr.Call.of(SqlFn.CONCAT, SqlExpr.Call.of(SqlFn.CONCAT, new SqlExpr.StringLit("["), joined),
                new SqlExpr.StringLit("]"));
    }
}
