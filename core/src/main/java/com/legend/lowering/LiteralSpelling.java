// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlType;

import java.util.List;

/**
 * THE ONE OWNER of pure's value-spelling grammar in SQL (F10 proper
 * slice 1, docs/F10_CARRIER_DESIGN.md §3): every place that writes a
 * pure value AS TEXT inside a query builds its spelling HERE. Before
 * this module the knowledge lived in three divergent copies — the
 * verdict lane's canon leaves ({@code CanonicalRenderSql}), the
 * execution lane's print forms ({@code Scalars.floatRepr} +
 * {@code MixedEncoding} element ids), and the host-side parse.
 *
 * <p>TWO NAMED TABLES, deliberately kept apart (never silently merged):
 *
 * <ul>
 *   <li><b>LITERAL grammar</b> ({@link #literal}, {@link #leaf}) — the
 *       six mutually disjoint source spellings (bare int, pointed
 *       float, D-suffix decimal, quoted string, bare bool, %-prefixed
 *       temporal). The byte-verdict language, and — slice 2 — the
 *       kind-faithful carrier's cell encoding.</li>
 *   <li><b>PRINT forms</b> ({@link #floatPrint},
 *       {@link #decimalPrintD}, {@link #datePrint},
 *       {@link #dateTimePrint}) — pure's toString output as the
 *       execution wire spells it today (dates WITHOUT the % prefix,
 *       DateTime with lite's Z suffix, Decimal with the D the canon
 *       strips back off).</li>
 * </ul>
 *
 * <p>KNOWN DIVERGENCES between the tables (recorded, resolved by later
 * slices — slice 1 is byte-identical by charter):
 * float — {@link #floatValueText} is the database's text of the double,
 * every zero '0.0'; {@link #floatPrint} re-renders through
 * DECIMAL(38,18)/HUGEINT and keeps the exponent beyond that envelope.
 * temporal — the LITERAL grammar prefixes %, print forms do not;
 * {@link #temporalCanon} normalizes both wire spellings through one
 * text pipeline.
 */
public final class LiteralSpelling {

    private LiteralSpelling() {
    }

    // ==================================================================
    // LITERAL grammar (verdict canon; slice-2 carrier)
    // ==================================================================

    /** The canon LEAF print of a scalar kind (no literal framing) —
     * null = unclaimed kind (the caller declines, counted). */
    public static @com.legend.base.Nullable SqlExpr leaf(SqlExpr v, Type t) {
        com.legend.base.RunScope.planning("spell a literal");
        if (t == Type.Primitive.STRING) {
            return v;
        }
        if (t == Type.Primitive.BOOLEAN || t == Type.Primitive.INTEGER
                || t == Type.Primitive.STRICT_DATE) {
            // DuckDB casts: booleans print true/false, integers bare,
            // dates ISO — already the H1 forms
            return new SqlExpr.Cast(v, SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT);
        }
        if (t == Type.Primitive.DECIMAL
                || t instanceof Type.PrecisionDecimal) {
            // PrecisionDecimal IS Decimal with a declared shape — same
            // scale-normalized canonical form (V6 burn)
            return decimalCanon(v);
        }
        if (t instanceof Type.EnumType) {
            // enum values ride the wire as their NAMES (the canonical
            // form per H1: bare member name) — the kind gate already
            // scoped equality to the SAME enumeration
            return v;
        }
        if (t == Type.Primitive.FLOAT) {
            // (NUMERIC CHARTER Rule 2 is applied by the CALLER for a
            // Float-DECLARED side — CanonicalRenderSql.wrapWithCanon —
            // never here: this leaf also spells the FLOAT candidate of
            // an unrefined Number side, whose wire kind is the answer)
            return floatValueText(v);
        }
        if (t == Type.Primitive.DATE_TIME || t == Type.Primitive.DATE) {
            return temporalCanon(v);
        }
        return null;
    }

    /** The full PURE-LITERAL spelling: {@link #leaf} plus the framing
     * that makes the six forms mutually disjoint (quotes + escapes for
     * strings, D suffix for decimals, % prefix for temporals). */
    public static @com.legend.base.Nullable SqlExpr literal(SqlExpr v, Type kind) {
        com.legend.base.RunScope.planning("spell a literal");
        if (kind instanceof Type.EnumType et) {
            if ("meta::pure::metamodel::type::Enum".equals(et.fqn())) {
                // the ABSTRACT Enum declaration (a mapping's toDomainValue,
                // an EnumValueMapping's .enum): the wire holds the NAME and
                // the enumeration is a row fact the metamodel does not
                // carry yet — no spelling (a spelled 'Enum.NAME' would
                // fabricate inequality against a concrete enumeration)
                return null;
            }
            // pure's own enum literal: Enumeration.NAME — the wire carries
            // the NAME (a TypedEnumValue lowers to it; a mapped cell
            // decodes to it); the enumeration is the declaration's,
            // static on every side that is enum-DECLARED. Disjoint from
            // the six primitive spellings (unquoted, carries '::'), so an
            // enum never byte-equals its name string, and two
            // enumerations' same-named values never equal (pure's rule —
            // stricter than the host judge, which compares the names).
            return SqlExpr.Call.of(SqlFn.CONCAT,
                    new SqlExpr.StringLit(et.fqn() + "."), v);
        }
        SqlExpr leaf = leaf(v, kind);
        if (leaf == null) {
            return null;
        }
        if (kind == Type.Primitive.STRING) {
            // pure string literal: backslash then quote escape, quoted
            SqlExpr escaped = SqlExpr.Call.of(SqlFn.REPLACE,
                    SqlExpr.Call.of(SqlFn.REPLACE, leaf,
                            new SqlExpr.StringLit("\\"),
                            new SqlExpr.StringLit("\\\\")),
                    new SqlExpr.StringLit("'"),
                    new SqlExpr.StringLit("\\'"));
            return SqlExpr.Call.of(SqlFn.CONCAT,
                    SqlExpr.Call.of(SqlFn.CONCAT,
                            new SqlExpr.StringLit("'"), escaped),
                    new SqlExpr.StringLit("'"));
        }
        if (kind == Type.Primitive.DECIMAL
                || kind instanceof Type.PrecisionDecimal) {
            // a PrecisionDecimal IS a Decimal with declared shape — its
            // pure literal is D-suffixed the same (grammar hole found
            // by the 2b select carrier: the typed side's candidate
            // spelled '1.0' against the carrier's '1.0D')
            return SqlExpr.Call.of(SqlFn.CONCAT, leaf,
                    new SqlExpr.StringLit("D"));
        }
        if (kind == Type.Primitive.STRICT_DATE
                || kind == Type.Primitive.DATE_TIME
                // the abstract Date stamp (grid schema columns carry
                // it) is a temporal too — pure spells every temporal
                // literal %-prefixed; leaf() already claims DATE, only
                // the prefix was missing (V7 leg-1 alarm, dates family)
                || kind == Type.Primitive.DATE) {
            return SqlExpr.Call.of(SqlFn.CONCAT,
                    new SqlExpr.StringLit("%"), leaf);
        }
        return leaf;   // Integer bare, Float with its point, Boolean bare
    }

    /**
     * VALUE-LANE WIRE-CELL EGRESS CONFORMANCE (disagree-9 burn,
     * user-adjudicated 2026-08-31; receipts VERDICT_DISAGREEMENT_BURN
     * R3/R5/R8): where a DB-computed cell egresses into the pure VALUE
     * domain, the engine's own decode governs the observable —
     * <ul>
     *   <li>TIMESTAMP cells decode at NINE subsecond digits (the
     *       engine's fromSQLTimestamp {@code %09d} — BOTH its
     *       transform paths), spelled here as the precision-faithful
     *       TEMPORAL_TEXT carrier so the byte canon preserves it and
     *       the executor parses it (no new decode arm);</li>
     *   <li>DECIMAL cells decode SCALE-CANONICAL (the store lane
     *       erases wire scale before pure equality ever runs), spelled
     *       as the D-suffixed DECIMAL_TEXT carrier.</li>
     * </ul>
     * LITERAL-rooted expressions are NOT wire cells — written
     * precision/scale is pure-observable and their own carriers
     * (TEMPORAL_TEXT via RootLiterals, DecimalLit scale) already hold
     * it; they pass through untouched. TDS cells never reach this
     * (the raw lane keeps driver spellings — R6). Returns null when no
     * conformance applies (caller keeps the cell as built).
     */
    /** The READ LANE the conformance serves — each pins its own
     * receipts (all measured, 2026-08-31):
     * <ul>
     *   <li>{@code SCALAR_ROOT}: column-rooted cells only — PCT pins
     *       pure-COMPUTED scalars (timeBucket, arithmetic) at
     *       PURE-defined precision, and a bare literal must keep its
     *       TIMESTAMP carrier (the Any-pair literal channel);</li>
     *   <li>{@code MAP_CHANNEL}: as SCALAR_ROOT plus WRITTEN temporal
     *       literals spell their static text (the milestoning
     *       population constants ARE strings in the engine);</li>
     *   <li>{@code GRID_FETCH}: EVERY temporal cell — a grid under a
     *       values-read is one ResultSet read per column, computed
     *       cells included (engine ResultSetValueHandlers keys on the
     *       RESULTSET type; witnesses parseDate/adjustDate re-opened
     *       when the deleted host twin's blanket decode was replaced
     *       by the column-rooted form).</li>
     * </ul> */
    enum ValueLane { SCALAR_ROOT, MAP_CHANNEL, GRID_FETCH }

    static SqlExpr.@com.legend.base.Nullable Cast wireValueEgress(SqlExpr e,
            SqlType declared, ValueLane lane) {
        // the DECLARED egress label (the pure type's SQL mapping) keys
        // the decode — the engine transformer's own key (R8 dispatches
        // by pure property type); a tree-typed expr that KNOWS it is a
        // TEXT CARRIER (literal round-trips, variant/identity text,
        // JSON) overrides and skips — but a MODEL-vs-PHYSICAL temporal
        // skew (store declares DATE, DDL made TIMESTAMP — the
        // jsonDateWrap class) must NOT skip: the runtime typeof
        // dispatch below owns it
        if (e.type() instanceof com.legend.sql.TypeFact.Typed t
                && (t.type() == SqlType.Scalar.VARCHAR
                        || t.type() == SqlType.Scalar.TEMPORAL_TEXT
                        || t.type() == SqlType.Scalar.DECIMAL_TEXT
                        || t.type() == SqlType.Scalar.JSON)) {
            return null;
        }
        if (declared == SqlType.Scalar.TIMESTAMP) {
            // scope per lane (see ValueLane); the decode itself: a
            // physically-DATE cell decodes date-only, everything else
            // at NINE subsecond digits — runtime typeof dispatch (the
            // jsonDateWrap idiom; setup DDL can diverge from the store
            // declaration). NULL propagates by its own arm.
            if (columnRooted(e) || (lane == ValueLane.GRID_FETCH
                    && staticTemporalText(e, true) == null)) {
                SqlExpr nine = SqlExpr.Call.of(SqlFn.STRFTIME, e,
                        new SqlExpr.FormatLit(
                                com.legend.sql.DateFmt.ISO_NANO));
                return new SqlExpr.Cast(new SqlExpr.Case(List.of(
                        new SqlExpr.Case.When(
                                SqlExpr.Call.of(SqlFn.IS_NULL, e),
                                new SqlExpr.NullLit()),
                        new SqlExpr.Case.When(
                                SqlExpr.Call.of(SqlFn.EQUAL,
                                        SqlExpr.Call.of(SqlFn.TYPEOF, e),
                                        new SqlExpr.TypeNameLit(SqlType.Scalar.DATE)),
                                SqlExpr.Call.of(SqlFn.STRFTIME, e,
                                        new SqlExpr.FormatLit(
                                                com.legend.sql.DateFmt
                                                        .DATE)))),
                        nine, SqlExpr.Reason.PRINT),
                        SqlType.Scalar.TEMPORAL_TEXT, SqlExpr.Reason.PRINT);
            }
            // WRITTEN temporal literals spell STATICALLY — the
            // TIMESTAMP round-trip truncates written digits (the same
            // fidelity rule as the scalar RootLiterals swap and the
            // mixed-element static spelling). Collections always; BARE
            // literals only off the scalar root (the population
            // receipt pins the written form on the value lanes; the
            // scalar Any-pair root keeps its TIMESTAMP carrier).
            SqlExpr lit = staticTemporalText(e,
                    lane != ValueLane.SCALAR_ROOT);
            return lit == null ? null
                    : new SqlExpr.Cast(lit, SqlType.Scalar.TEMPORAL_TEXT, SqlExpr.Reason.PRINT);
        }
        if (declared instanceof SqlType.Decimal) {
            // COLUMN-ROOTED cells only: the erasure is a STORE-READ
            // decode (R3) — COMPUTED decimals keep their arithmetic
            // scale (PCT testDecimalTimes pins 19.905D*17774D =
            // 353791.470, scale 3) and WRITTEN literals their written
            // scale. (Computed-over-column values erase in the
            // interpreted lane too — propagated erasure — but no
            // witness demands it at this egress yet; widen with one.)
            if (!columnRooted(e)) {
                return null;
            }
            return decimalText(e);
        }
        return null;
    }

    /** A Decimal (or a whole number) as the canonical text a store-read Decimal is carried in ({@code DECIMAL_TEXT}):
     *  its digits with no fractional trailing zero and no bare point, then {@code D}; NULL of NULL. Two such texts
     *  are the same exactly where the two numbers are, so the product's comparison of two sides reads a typed
     *  Decimal beside a store-read one through it ({@code SideEqualities}). */
    static SqlExpr.Cast decimalText(SqlExpr e) {
        SqlExpr text = new SqlExpr.Cast(e, SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT);
        // strip FRACTIONAL trailing zeros only (a dotless spelling
        // has no wire scale to erase), then a bare trailing dot
        SqlExpr stripped = new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.GREATER,
                                SqlExpr.Call.of(SqlFn.STRPOS, text,
                                        new SqlExpr.StringLit(".")),
                                new SqlExpr.IntLit(0)),
                        SqlExpr.Call.of(SqlFn.RTRIM,
                                SqlExpr.Call.of(SqlFn.RTRIM, text,
                                        new SqlExpr.StringLit("0")),
                                new SqlExpr.StringLit(".")))),
                text, SqlExpr.Reason.PRINT);
        // NULL-preserving by hand: DuckDB concat treats NULL as ''
        // (a NULL cell must egress NULL, not a bare 'D')
        return new SqlExpr.Cast(new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.IS_NULL, e),
                        new SqlExpr.NullLit())),
                SqlExpr.Call.of(SqlFn.CONCAT, stripped,
                        new SqlExpr.StringLit("D")), SqlExpr.Reason.PRINT),
                SqlType.Scalar.DECIMAL_TEXT, SqlExpr.Reason.PRINT);
    }

    /** A column-rooted egress expression (possibly cast-wrapped): a
     * STORE-READ cell — the class the engine's ResultSet decode
     * applies to. */
    private static boolean columnRooted(SqlExpr e) {
        SqlExpr n = e;
        while (n instanceof SqlExpr.Cast c) {
            n = c.value();
        }
        return n instanceof SqlExpr.Column;
    }

    /** THE written-temporal static spelling (one owner — the typed-spec
     * arm {@code MixedEncoding#staticSubsecondSpelling} delegates its
     * text here): a subsecond-written temporal spells its compile-time
     * text because a TIMESTAMP round-trip truncates written digits past
     * the DB's micro storage. */
    static String writtenTemporalText(
            com.legend.values.PureDateLiteral d) {
        return d.canonicalText().replace(' ', 'T');
    }

    /** WRITTEN temporal literals at value egress — a bare
     * {@code TIMESTAMP '...'} or an
     * {@code UNNEST(list_filter([TIMESTAMP '...', ...], λ))} collection
     * — rebuilt with each literal's OWN TEXT (see
     * {@link #writtenTemporalText}). Null = not that shape. */
    /** {@code iso}, a date-time literal's text, refused by name where it has a nonzero digit of a second past the
     *  ninth: no database lite runs on keeps more (S181, never cut; the instances audit's H-A, 2026-11-22: a list's
     *  literal, written as text, reached a host that cut it). */
    private static String keptNine(String iso) {
        int dot = iso.indexOf('.');
        if (dot >= 0) {
            int end = dot + 1;
            while (end < iso.length() && Character.isDigit(iso.charAt(end))) {
                end++;
            }
            if (iso.substring(dot + 1, end).replaceAll("0+$", "").length() > 9) {
                throw new com.legend.sql.DialectCapability("the date-time " + iso + " has more than 9 fraction digits;"
                        + " no database keeps more than 9: refused, never cut (S181)");
            }
        }
        return iso;
    }

    private static @com.legend.base.Nullable SqlExpr staticTemporalText(SqlExpr e,
            boolean bareOk) {
        // NEGATIVE (BC) years stay on the TIMESTAMP path everywhere —
        // the executor's BC-safe fetch owns them; the engine-string
        // parse takes no leading minus (testAdjustByMinutesBigNumber)
        if (bareOk && e instanceof SqlExpr.TimestampLit ts
                && !ts.iso().startsWith("-")) {
            return new SqlExpr.StringLit(keptNine(ts.iso()).replace(' ', 'T'));
        }
        if (e instanceof SqlExpr.Call c
                && (c.fn() == SqlFn.UNNEST || c.fn() == SqlFn.LIST_FILTER)
                && !c.args().isEmpty()) {
            SqlExpr inner = staticTemporalText(c.args().get(0), false);
            if (inner == null) {
                return null;
            }
            List<SqlExpr> args = new java.util.ArrayList<>(c.args());
            args.set(0, inner);
            return new SqlExpr.Call(c.fn(), args);
        }
        if (e instanceof SqlExpr.CompactList cl) {
            SqlExpr inner = staticTemporalText(cl.list(), false);
            return inner == null ? null : new SqlExpr.CompactList(inner);
        }
        if (e instanceof SqlExpr.ArrayLit a && !a.elements().isEmpty()
                && a.elements().stream()
                        .allMatch(x -> x instanceof SqlExpr.TimestampLit t
                                && !t.iso().startsWith("-"))) {
            List<SqlExpr> out = new java.util.ArrayList<>();
            for (SqlExpr x : a.elements()) {
                out.add(new SqlExpr.StringLit(keptNine(((SqlExpr.TimestampLit) x)
                        .iso()).replace(' ', 'T')));
            }
            return new SqlExpr.ArrayLit(out);
        }
        return null;
    }

    /**
     * A WRITTEN LIST OF DATE-TIMES, ITS ELEMENTS IN ONE CARRIER (step 6B part 2, found by the type grid, 2026-11-28):
     * a date-time built to the hour or the minute is carried as its written text (it keeps how it prints), a written
     * one as the TIMESTAMP it is, and a database that types its lists cannot hold the two in one list ({@code
     * [date(2015, 4, 16, 14), %2015-04-16T14:00:00]} was a binder error on DuckDB wherever it stood). Where a list
     * declared DateTime holds both, each WRITTEN date-time is spelled as its written text too ({@link
     * #staticTemporalText}, the carrier a list of written date-times already takes on the value lanes), so the list
     * is one of texts, which the comparisons read by their instants. A date-time the database COMPUTES beside one
     * carried as its text has no written text: refused by name. Any other list is as it was built.
     */
    static SqlExpr dateTimesInOneCarrier(com.legend.compiler.spec.typed.TypedCollection c, SqlExpr built) {
        if (c.info().type() != com.legend.compiler.element.type.Type.Primitive.DATE_TIME
                || !(built instanceof SqlExpr.ArrayLit list)) {
            return built;
        }
        boolean texts = list.elements().stream().anyMatch(e -> carried(e, SqlType.Scalar.TEMPORAL_TEXT));
        boolean held = list.elements().stream().anyMatch(e -> carried(e, SqlType.Scalar.TIMESTAMP));
        if (!texts || !held) {
            return built;
        }
        List<SqlExpr> out = new java.util.ArrayList<>(list.elements().size());
        for (SqlExpr e : list.elements()) {
            if (!carried(e, SqlType.Scalar.TIMESTAMP)) {
                out.add(e);
                continue;
            }
            SqlExpr text = staticTemporalText(e, true);
            if (text == null) {
                throw new com.legend.error.NotImplementedException("a list of date-times that holds one built to the"
                        + " hour or the minute beside one the database computes: the two are carried in two forms,"
                        + " and no list holds both; not supported yet (build both with date(...), or write both)");
            }
            out.add(new SqlExpr.Cast(text, SqlType.Scalar.TEMPORAL_TEXT, SqlExpr.Reason.PRINT));
        }
        return new SqlExpr.ArrayLit(out);
    }

    private static boolean carried(SqlExpr e, SqlType type) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() == type;
    }

    /** {@code text}, a Decimal's text, without the value lane's D-suffixed carrier's mark ({@code 1D} -> {@code 1}; a
     *  database's own text never ends in D): over the value's printed text, {@link #decimalCanon}'s. */
    static SqlExpr withoutDecimalMark(SqlExpr text) {
        return SqlExpr.Call.of(SqlFn.REGEXP_REPLACE, text, new SqlExpr.StringLit("[Dd]$"), new SqlExpr.StringLit(""));
    }

    /** Decimal: SCALE-PRESERVING (X2, VERDICT_RULE_AUDIT — engine
     * Decimal equality is getValue().equals, scale-sensitive; the old
     * scale-normalized canon followed the deleted compareTo grant).
     * CAST already preserves scale ('8.00'); only the wire's 'D'
     * representation suffix (variant/identity VARCHAR channel: 2D,
     * 1.0D) normalizes away. */
    static SqlExpr decimalCanon(SqlExpr v) {
        return withoutDecimalMark(new SqlExpr.Cast(v, SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT));
    }

    /** Rule 2's conversion for a Float-DECLARED cell (docs/JUDGING_TWO_MODES
     * §1): CAST AS DOUBLE unless the tree KNOWS the value is already a
     * DOUBLE or rides a text carrier (VARCHAR / temporal text / decimal
     * text / literal / JSON — a cast there would error the query). An
     * UNKNOWN fact converts: the declared kind is the authority, never
     * the tree's knowledge of the wire (the census §9 lesson — on H2 no
     * fact is known and nothing converted: `35.50000000000`, JSON `68`). */
    static SqlExpr declaredDouble(SqlExpr v) {
        // a wire the platform's typing already knows is a DOUBLE needs no
        // cast; the facts are the platform's and every dialect DELIVERS
        // them (H2 makes its DECFLOAT avg a DOUBLE itself: AggregatesDeliverDouble)
        if (v.type() instanceof com.legend.sql.TypeFact.Typed t
                && (t.type() == SqlType.Scalar.DOUBLE
                        || t.type() == SqlType.Scalar.VARCHAR
                        || t.type() == SqlType.Scalar.TEMPORAL_TEXT
                        || t.type() == SqlType.Scalar.DECIMAL_TEXT
                        || t.type() == SqlType.Scalar.JSON)) {
            return v;
        }
        return new SqlExpr.Cast(v, SqlType.Scalar.DOUBLE, SqlExpr.Reason.PRINT);
    }

    /**
     * A Float's canon for the judges' compare (W10 (b), 2026-11-16): the DATABASE's own text of the value as a double,
     * every zero one text (Pure's {@code -0.0 == 0.0}, as the literal spelling unified them). Within one database
     * two equal doubles have one text, so the compare is the typed one; Pure's literal spelling (the FLOAT_CANON call, deleted 2026-11-16,
     * the unfolded exponent, some 4,000 characters a value on DuckDB) was text no compare needs. A failure's message
     * prints a Float through {@link Repr}, never this.
     */
    static SqlExpr floatValueText(SqlExpr v) {
        // IEEE: -0.0 + 0.0 is +0.0, so every zero has the one text
        SqlExpr zero = new SqlExpr.Cast(new SqlExpr.FloatLit(0.0), SqlType.Scalar.DOUBLE, SqlExpr.Reason.JUDGE);
        return new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.PLUS,
                new SqlExpr.Cast(v, SqlType.Scalar.DOUBLE, SqlExpr.Reason.JUDGE), zero),
                SqlType.Scalar.VARCHAR, SqlExpr.Reason.JUDGE);
    }

    /**
     * Temporal (DateTime/Date stamps): the judges' canon, LITE'S spelling (census C5's step C, 2026-11-17, the
     * orchestrator's ruling: no legend-pure spelling in the product judge, lite's date equality A1 kept exactly) --
     * {@code T}-separated, the subsecond digits as written (a timestamp's trailing zeros stripped), {@code Z} on
     * time-bearing values only. Handles BOTH wire spellings (a TIMESTAMP cell's cast and the precision-faithful
     * VARCHAR convention, either carrying legend-pure's {@code +0000} or lite's {@code Z}) through one text pipeline.
     * Every side of a comparison goes through it, so the spelling is the canon's alone, never a message's.
     */
    static SqlExpr temporalCanon(SqlExpr v) {
        // an ALREADY-SUFFIXED wire text (the variant-identity channel
        // prints pure's +0000 form) normalizes before the pipeline —
        // the suffix re-appends canonically at the end.
        // SUBSECOND PRECISION IS PRESERVED AS WRITTEN (A1, spec §3:
        // .000 != .0 != none are DISTINCT pure values — AbstractPureDate
        // compares the exact subsecond STRING). The old trailing-zero
        // strip was a NO-OP on TIMESTAMP casts (DuckDB already prints
        // minimal subseconds — probed 2026-08-23) and WRONG on the
        // precision-faithful VARCHAR convention, where the text is
        // authoritative.
        SqlExpr bare = SqlExpr.Call.of(SqlFn.REGEXP_REPLACE,
                new SqlExpr.Cast(v, SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT),
                new SqlExpr.StringLit("(\\+0000|Z)$"),
                new SqlExpr.StringLit(""));
        SqlExpr t = SqlExpr.Call.of(SqlFn.REPLACE, bare,
                new SqlExpr.StringLit(" "), new SqlExpr.StringLit("T"));
        SqlExpr timeBearing = has(t, "T");
        if (v.type() instanceof com.legend.sql.TypeFact.Typed tt
                && (tt.type() == SqlType.Scalar.TIMESTAMP || tt.type() == SqlType.Scalar.TIMESTAMPTZ)) {
            // a time-bearing timestamp carries no written precision: its text is the one owner's (dateTimeText: the
            // fraction's trailing zeros trimmed), never the database's own cast, whose digits are the column's
            // (ClickHouse prints a DateTime64(6) with six, a DateTime with none; DuckDB the minimal ones: channel B's
            // date tests on ClickHouse, 2026-10-20). A DATE cell under a timestamp's label (the store declares one
            // where the DDL made the other) is its day, as the cast spells it (the corpus's columnValueDifferenceTest
            // and rowValueDifferenceTest, measured the same day). NULL stays NULL.
            return new SqlExpr.Case(List.of(
                    new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.IS_NULL, v), new SqlExpr.NullLit()),
                    new SqlExpr.Case.When(timeBearing, instantAtItsDigits(v))), t, SqlExpr.Reason.PRINT);
        }
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(timeBearing,
                SqlExpr.Call.of(SqlFn.CONCAT, t, new SqlExpr.StringLit(INSTANT_SUFFIX)))),
                t, SqlExpr.Reason.PRINT);
    }

    /** The canon's suffix of a time-bearing value: lite's UTC designator (census C5's step C, 2026-11-17). */
    private static final String INSTANT_SUFFIX = "Z";

    /** A timestamp's canon text: lite's {@link SqlFn#DATETIME_CANON_TEXT} node, which the base renderer composes
     *  ({@code dialect.DateTimeCanonText}): one node in the plan's tree. */
    private static SqlExpr instantAtItsDigits(SqlExpr x) {
        return SqlExpr.Call.of(SqlFn.DATETIME_CANON_TEXT, x);
    }



    private static SqlExpr has(SqlExpr text, String needle) {
        return SqlExpr.Call.of(SqlFn.GREATER,
                SqlExpr.Call.of(SqlFn.STRPOS, text,
                        new SqlExpr.StringLit(needle)),
                new SqlExpr.IntLit(0));
    }
    // unspell + unspellMarked (the STRUCTURAL INVERSE pair) DELETED
    // (spell-debt burn-down 2026-08-24): their three consumers (the
    // equality unspell-one-side arm, format's decomposition, the
    // Any-conformance re-wrap) were compensation for spellings reaching
    // mid-expression consumers — the probe and the full chain showed no
    // live flow does; when the parked hetero claim lands, consumers
    // conform BY EMISSION (spell the static side / transform spelling to
    // print form / keep the label through casts), never by inverting.

    // ==================================================================
    // PRINT forms (execution wire; pure toString spellings)
    // ==================================================================

    /**
     * A Float's text ({@code toString}, {@code format}'s {@code %f}): one call, {@link SqlFn#FLOAT_TO_TEXT}, which each
     * dialect writes -- the product six decimals trimmed, a whole value keeping one (the user's rulings of 2026-11-10
     * and 2026-11-23), the compatibility edge legend-engine's in-query cast (edge/PurePrintForms; phase D's D1.2,
     * 2026-11-15; until then this was Pure's form, FLOAT_SHORTEST_TEXT, everywhere).
     */
    public static SqlExpr floatPrint(SqlExpr x) {
        // ONE text for every Float, a value the store holds as an integer too (a physical column the store declares
        // integral under a Float property: legend-engine's test tradeTable.quantity INT under the validation
        // showcase's Float): the dialect reads the column as a double, so its whole value prints 2.0 (S311 amended,
        // the user's ruling of 2026-11-23, "I think we do it as 2.0"; B2a, 2026-11-24 -- until then a plain cast wrote
        // its digits, the same text while a whole value printed 2, and both styles shared the cast). The compatibility
        // edge writes legend-engine's in-query cast for this node (edge/PurePrintForms), so its text of such a column
        // is still the integer the database holds ('Quantity not in range: 1000000', measured on the corpus
        // 2026-10-18). The judges' print of such a column at the edge is its digits (edge/EdgePureOnlyTexts).
        return SqlExpr.Call.of(SqlFn.FLOAT_TO_TEXT, x);
    }

    /** Decimal PRINT form: the value's cast text with the {@code D}
     * suffix (the identity-channel wire spelling the canon strips). */
    public static SqlExpr decimalPrintD(SqlExpr x) {
        return SqlExpr.Call.of(SqlFn.CONCAT,
                new SqlExpr.Cast(x, SqlType.Scalar.VARCHAR, SqlExpr.Reason.PRINT),
                new SqlExpr.StringLit("D"));
    }

    /** StrictDate LITERAL from a typed DATE value: % + ISO date. */
    /** The full ISO timestamp text of a TIME-BEARING pure date literal
     * (hour/minute precisions pad to the SQL timestamp shape); null for
     * date-only and partial literals. */
    public static @com.legend.base.Nullable String isoTimestamp(
            com.legend.values.PureDateLiteral d) {
        return switch (d) {
            case com.legend.values.PureDateLiteral.DateWithHour h -> h.canonicalText() + ":00:00";
            case com.legend.values.PureDateLiteral.DateWithMinute mi -> mi.canonicalText() + ":00";
            case com.legend.values.PureDateLiteral.DateWithSecond se -> se.canonicalText();
            case com.legend.values.PureDateLiteral.DateWithSubsecond su -> su.canonicalText();
            default -> null;
        };
    }

    /** A UTC ISO timestamp text re-spelled at the same INSTANT in
     * {@code zone} (the engine's dbTimeZone literal rule — the shape,
     * with its sub-second digits, is kept; batch 86). */
    public static String inZone(String utcIso, String zone) {
        java.time.LocalDateTime ldt = java.time.LocalDateTime.parse(utcIso);
        // the engine's connection zones include the legacy SHORT ids ('EST',
        // the corpus's own test connection) — the same table the engine-text
        // renderer resolved them through (legend-engine's SQL-text printer, deleted with A2, 2026-11-19)
        java.time.LocalDateTime shifted = ldt.atZone(java.time.ZoneOffset.UTC)
                .withZoneSameInstant(java.time.ZoneId.of(zone, java.time.ZoneId.SHORT_IDS))
                .toLocalDateTime();
        String out = shifted.toString();
        return out.length() < utcIso.length()
                ? out + utcIso.substring(out.length()) : out;   // keep :00 / .SSS shape
    }

    public static SqlExpr strictDateLiteral(SqlExpr x) {
        return SqlExpr.Call.of(SqlFn.CONCAT,
                new SqlExpr.StringLit("%"), datePrint(x));
    }

    /** A DateTime's canon at exactly {@code digits} subsecond digits (a tagged slot's kind {@code DateTime(n)}, track
     *  L): the nine-digit text cut to the written digits, lite's {@link #INSTANT_SUFFIX} (census C5's step C,
     *  2026-11-17: legend-pure's {@code +0000} until then); a whole second's at none; NULL stays NULL. */
    public static SqlExpr dateTimeLiteralAt(SqlExpr x, int digits) {
        SqlExpr body = digits == 0
                ? SqlExpr.Call.of(SqlFn.STRFTIME, x, new SqlExpr.FormatLit(com.legend.sql.DateFmt.ISO_LOCAL))
                : SqlExpr.Call.of(SqlFn.LEFT,
                        SqlExpr.Call.of(SqlFn.STRFTIME, x, new SqlExpr.FormatLit(com.legend.sql.DateFmt.ISO_NANO)),
                        new SqlExpr.IntLit(20 + digits));
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.IS_NULL, x),
                new SqlExpr.NullLit())),
                SqlExpr.Call.of(SqlFn.CONCAT, new SqlExpr.StringLit("%"), body, new SqlExpr.StringLit(INSTANT_SUFFIX)), SqlExpr.Reason.PRINT);
    }

    /** PARTIAL-date LITERAL: the string cell IS the body (master's
     * pinned partial-date carrier); % prefixes it. */
    public static SqlExpr partialDateLiteral(SqlExpr text) {
        return SqlExpr.Call.of(SqlFn.CONCAT,
                new SqlExpr.StringLit("%"), text);
    }

    /** StrictDate PRINT form: bare ISO date (no % — print, not literal). */
    public static SqlExpr datePrint(SqlExpr x) {
        return SqlExpr.Call.of(SqlFn.STRFTIME, x,
                new SqlExpr.FormatLit(com.legend.sql.DateFmt.DATE));
    }

    // (dateTimeText, legend-pure's DATETIME_PRINT node for this canon: gone 2026-11-17, census C5's step C -- the
    // canon is lite's own spelling, instantAtItsDigits)



}
