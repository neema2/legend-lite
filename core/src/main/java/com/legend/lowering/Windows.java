package com.legend.lowering;

import com.legend.builtin.Pure;
import com.legend.compiler.element.TypedFunction;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlSelect;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
/**
 * Window-native dispatch: the RESOLVED overload of a window-column body
 * ({@code $p->lag($r)}, {@code rank($p, $w, $r)}) &rarr; its SQL window
 * function and position kind. Identity-keyed like {@link Scalars};
 * unregistered = loud error. The kind decides the {@code SqlAgg} branch:
 * RANKING functions take no column argument; VALUE functions take the column
 * the wrapping property access names.
 */
final class Windows {

    enum Kind { RANKING, VALUE }

    record WindowFn(com.legend.sql.SqlAgg.Fn sqlName, Kind kind) {

        /**
         * Whether it reads its window's frame: an aggregate's and FIRST_VALUE's, LAST_VALUE's and NTH_VALUE's do; a
         * ranking's and LAG's and LEAD's read the whole partition (SQL's, and Pure's: {@code $p->lag($r)} is the
         * partition's), so a frame given them is no part of them and is never written -- SAP IQ and H2 refuse one
         * (2026-10-27, the DataCube library review: a Dickey-Fuller's lag over its framed window).
         */
        boolean readsFrame() {
            return kind == Kind.VALUE && sqlName != com.legend.sql.SqlAgg.Fn.LAG && sqlName != com.legend.sql.SqlAgg.Fn.LEAD;
        }
    }

    private static final com.legend.base.Sealed.SealedMap<com.legend.model.FunctionId, WindowFn> FNS =
            com.legend.base.Sealed.map(new HashMap<>());

    private Windows() {
    }

    private static void family(com.legend.sql.SqlAgg.Fn sqlName, Kind kind, java.util.List<com.legend.model.FunctionId> ids) {
        for (com.legend.model.FunctionId f : ids) {
            FNS.put(f, new WindowFn(sqlName, kind));
        }
    }

    /** SQL reducer names for the 4-arg colToAgg window aggregates. */
    private static final com.legend.base.Sealed.SealedMap<com.legend.model.FunctionId, com.legend.sql.SqlAgg.Fn> AGGREGATES =
            com.legend.base.Sealed.map(new HashMap<>());

    /** The signature keys of the window functions — CLAIMS, kind WINDOW_FN
     *  ({@link com.legend.builtin.Claims}). */
    static java.util.Set<com.legend.model.FunctionId> fnKeys() {
        return java.util.Collections.unmodifiableSet(FNS.keySet());
    }

    /** The signature keys of the window-only aggregates — CLAIMS, kind WINDOW_AGG. */
    static java.util.Set<com.legend.model.FunctionId> aggregateKeys() {
        return java.util.Collections.unmodifiableSet(AGGREGATES.keySet());
    }

    static {
        family(com.legend.sql.SqlAgg.Fn.ROW_NUMBER, Kind.RANKING, Pure.AT_RELATION_ROW_NUMBER);
        family(com.legend.sql.SqlAgg.Fn.RANK, Kind.RANKING, Pure.AT_RELATION_RANK);
        family(com.legend.sql.SqlAgg.Fn.DENSE_RANK, Kind.RANKING, Pure.AT_RELATION_DENSE_RANK);
        family(com.legend.sql.SqlAgg.Fn.PERCENT_RANK, Kind.RANKING, Pure.AT_RELATION_PERCENT_RANK);
        family(com.legend.sql.SqlAgg.Fn.CUME_DIST, Kind.RANKING, Pure.AT_RELATION_CUMULATIVE_DISTRIBUTION);
        family(com.legend.sql.SqlAgg.Fn.NTILE, Kind.RANKING, Pure.AT_RELATION_NTILE);
        family(com.legend.sql.SqlAgg.Fn.LAG, Kind.VALUE, Pure.AT_RELATION_LAG);
        family(com.legend.sql.SqlAgg.Fn.LEAD, Kind.VALUE, Pure.AT_RELATION_LEAD);
        family(com.legend.sql.SqlAgg.Fn.FIRST_VALUE, Kind.VALUE, com.legend.model.FunctionId.all(Pure.AT_RELATION_FIRST, Pure.AT_COLLECTION_FIRST));
        family(com.legend.sql.SqlAgg.Fn.LAST_VALUE, Kind.VALUE, com.legend.model.FunctionId.all(Pure.AT_RELATION_LAST, Pure.AT_COLLECTION_LAST));
        family(com.legend.sql.SqlAgg.Fn.NTH_VALUE, Kind.VALUE, Pure.AT_RELATION_NTH);
        // variance/stdDev window forms exist ONLY in the _Window-bearing
        // overload — the reducer overloads of the same names must stay out.
        windowOnly(com.legend.sql.SqlAgg.Fn.VARIANCE, Kind.VALUE, com.legend.model.FunctionId.ofAll());
        windowOnly(com.legend.sql.SqlAgg.Fn.STDDEV, Kind.VALUE, com.legend.model.FunctionId.ofAll());
        // The 4-arg colToAgg window AGGREGATES — real pure has exactly these
        // (average, stdDevPopulation; everything else windows via the
        // agg-col spelling). Keyed by the _Window-bearing overload only —
        // the REDUCER overloads of the same names are Aggregates' domain.
        aggregate(com.legend.sql.SqlAgg.Fn.AVG, com.legend.model.FunctionId.ofAll(Pure.AVERAGE__RELATION_1__WINDOW_1__T_1__COL_SPEC_1));
        aggregate(com.legend.sql.SqlAgg.Fn.STDDEV_POP, com.legend.model.FunctionId.ofAll(Pure.STD_DEV_POPULATION__RELATION_1__WINDOW_1__T_1__COL_SPEC_1));
    }

    /** Real pure's window-frame class — overload selection is by this
     * EXACT parameter FQN (audit 15: was a contains("_Window") key probe). */
    private static final String WINDOW_CLASS =
            "meta::pure::functions::relation::_Window";

    /** The overloads that take real pure's window-frame class — listed, never
     *  probed by a parameter FQN (audit 15's key probe retired with the name). */
    private static void windowOnly(com.legend.sql.SqlAgg.Fn sqlName, Kind kind, java.util.List<com.legend.model.FunctionId> ids) {
        for (com.legend.model.FunctionId key : ids) {
            FNS.put(key, new WindowFn(sqlName, kind));
        }
    }

    private static void aggregate(com.legend.sql.SqlAgg.Fn sqlName, java.util.List<com.legend.model.FunctionId> ids) {
        for (com.legend.model.FunctionId key : ids) {
            AGGREGATES.put(key, sqlName);
        }
    }

    /** An exponential moving average where its values have no order: a group's, or a window's with none. */
    static com.legend.error.ModelException unordered() {
        return new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.LOWER,
                "ema folds its values in their order, and these have none: an exponential moving average is a"
                        + " window's, ordered (over(~partition, ~key->ascending(), rows(unbounded(), 0)))");
    }

    /** Whether {@code e} holds an exponential moving average outside any window. */
    static boolean holdsEma(SqlExpr e) {
        if (e instanceof SqlAgg.Reducer r && r.fn() == SqlAgg.Fn.EMA) {
            return true;
        }
        if (e instanceof SqlExpr.WindowCall) {
            return false;
        }
        for (SqlExpr c : e.children()) {
            if (holdsEma(c)) {
                return true;
            }
        }
        return false;
    }

    /** The SQL reducer for a 4-arg window-aggregate callee, or null. */
    static com.legend.sql.SqlAgg.@com.legend.base.Nullable Fn aggregate(TypedFunction callee) {
        com.legend.sql.SqlAgg.Fn fn = AGGREGATES.get(callee.id());
        if (fn != null) {
            com.legend.builtin.DecisionProbe.pick(callee.definition(), "WINDOW_AGGREGATE");
        }
        return fn;
    }

    /** The window fn for a resolved overload, or null when it is not a window native. */
    static @com.legend.base.Nullable WindowFn lookup(TypedFunction callee) {
        WindowFn fn = FNS.get(callee.id());
        if (fn != null) {
            com.legend.builtin.DecisionProbe.pick(callee.definition(), "WINDOW");
        }
        return fn;
    }
    /**
     * Window position accepts COMPOSED aggregates (wavg = SUM(v*w)/SUM(w),
     * hashCode = HASH(LIST(x))): every bare reducer inside the value
     * expression gets the SAME window spec.
     */
    static SqlExpr windowize(SqlExpr e, List<SqlExpr> partitionBy,
            List<SqlSelect.SortKey> orderBy,
            SqlExpr.WindowCall.@com.legend.base.Nullable Frame frame) {
        return switch (e) {
            case SqlAgg.Reducer r -> {
                if (r.fn() == SqlAgg.Fn.EMA && orderBy.isEmpty()) {
                    throw unordered();
                }
                yield new SqlExpr.WindowCall(r, partitionBy, orderBy, frame);
            }
            case SqlExpr.Call c -> new SqlExpr.Call(c.fn(), c.args().stream()
                    .map(x -> windowize(x, partitionBy, orderBy, frame)).toList());
            case SqlExpr.Cast c ->
                    new SqlExpr.Cast(windowize(c.value(), partitionBy, orderBy, frame),
                            c.target(), c.reason());
            // A reducer under a CASE arm must window too (audit: the first
            // agg recipe that guards with CASE would render bare).
            case SqlExpr.Case cs -> new SqlExpr.Case(
                    cs.whens().stream().map(w -> new SqlExpr.Case.When(
                            windowize(w.condition(), partitionBy, orderBy, frame),
                            windowize(w.then(), partitionBy, orderBy, frame))).toList(),
                    cs.otherwise() == null ? null
                            : windowize(cs.otherwise(), partitionBy, orderBy, frame), cs.reason());
            // Composite carriers: a reducer anywhere inside must window
            // (audit 15: the open default let these render bare aggregates).
            case SqlExpr.ArrayLit a -> new SqlExpr.ArrayLit(a.elements().stream()
                    .map(x -> windowize(x, partitionBy, orderBy, frame)).toList());
            case SqlExpr.StructLit s -> new SqlExpr.StructLit(s.fields().stream()
                    .map(f -> new SqlExpr.StructLit.Field(f.name(),
                            windowize(f.value(), partitionBy, orderBy, frame),
                            f.declared()))
                    .toList());
            case SqlExpr.StructGet g -> new SqlExpr.StructGet(
                    windowize(g.source(), partitionBy, orderBy, frame), g.field());
            case SqlExpr.JsonObject j -> new SqlExpr.JsonObject(j.kv().stream()
                    .map(x -> windowize(x, partitionBy, orderBy, frame)).toList());
            case SqlExpr.JsonArray j -> new SqlExpr.JsonArray(j.elements().stream()
                    .map(x -> windowize(x, partitionBy, orderBy, frame)).toList());
            case SqlExpr.FoldCall f -> new SqlExpr.FoldCall(
                    windowize(f.source(), partitionBy, orderBy, frame), f.lambda(),
                    windowize(f.init(), partitionBy, orderBy, frame),
                    f.accIsList(), f.homogeneous());
            // Ordered-set / array aggregates are not expressible as OVER()
            // window functions in this IR — bare emission would silently
            // change grouping semantics; the shape stays loud until built.
            case SqlExpr.OrderedListAgg ignored ->
                    throw new com.legend.error.NotImplementedException(
                            "ordered list aggregate in window position");
            case SqlExpr.JsonArrayAgg ignored ->
                    throw new com.legend.error.NotImplementedException(
                            "json array aggregate in window position");
            // Subqueries own their scope: a reducer inside aggregates THERE,
            // never over this window. Already-windowed calls keep their spec.
            case SqlExpr.Exists x -> x;
            case SqlExpr.ScalarSubquery s -> s;
            case SqlExpr.InSubquery i -> i;
            case SqlExpr.Quantified q -> q;
            case SqlExpr.CheckedDefects cd -> cd;
            case SqlExpr.CheckedChildValue cv -> cv;
            case SqlExpr.CheckedOne co -> co;
            case SqlExpr.CompactList cl -> cl;
            case SqlExpr.Tagged tg -> tg;   // no reducer inside: a selection over literal candidates
            // a raise's operands are windowed as the call's arguments are (a reducer among them, its window)
            case SqlExpr.RaiseText rt -> new SqlExpr.RaiseText(rt.kind(), rt.operands().stream()
                    .map(x -> windowize(x, partitionBy, orderBy, frame)).toList());
            case SqlExpr.TaggedList tl -> tl;   // no reducer of this select inside: literal channels, or its own subqueries
            case SqlExpr.WindowCall w -> w;
            case SqlExpr.Lambda l -> l;
            case SqlExpr.Group g -> new SqlExpr.Group(
                    windowize(g.inner(), partitionBy, orderBy, frame));
            // Leaves: no reducer can hide below.
            case SqlExpr.PlanParam ignored -> e;
            case SqlExpr.KeyCell ignored -> e;
            case SqlExpr.Column ignored -> e;
            case SqlExpr.StoredRead ignored -> e;   // a column read: no reducer inside
            case SqlExpr.RowOrder ignored -> e;
            case SqlExpr.ReduceCollection ignored -> e;
            case SqlExpr.Membership ignored -> e;
            case SqlExpr.Star ignored -> e;
            case SqlExpr.StarExcept ignored -> e;
            case SqlExpr.StringLit ignored -> e;
            case SqlExpr.IntLit ignored -> e;
            case SqlExpr.FloatLit ignored -> e;
            case SqlExpr.DecimalLit ignored -> e;
            case SqlExpr.BoolLit ignored -> e;
            case SqlExpr.NullLit ignored -> e;
            case SqlExpr.DateLit ignored -> e;
            case SqlExpr.TimestampLit ignored -> e;
            case SqlExpr.TimeLit ignored -> e;
            case SqlExpr.FormatLit ignored -> e;
            case SqlExpr.DatePartLit ignored -> e;
            case SqlExpr.JsonKindLit ignored -> e;
            case SqlExpr.TypeNameLit ignored -> e;
        };
    }


    /** The checker-classified frame, mapped 1:1 to the SQL IR shape.
     * LITERAL bound validation lives HERE (moved from the checker —
     * the spec observes the error lazily at eval via assertError; a
     * bad frame still never renders). A bound still an expression after
     * inlining ({@code WindowFrame.Bound.Offset}) is the database's to
     * compute: its size lowered by {@code offsets} as any scalar, its
     * direction its shape's, its check written around the window by the
     * dialect (docs/TS_LIBRARY_DEFINES_THE_LANGUAGE_2026_10_31.md §3a). */
    static SqlExpr.WindowCall.Frame sqlFrame(
            com.legend.compiler.spec.typed.WindowFrame f,
            java.util.function.Function<com.legend.compiler.spec.typed.TypedSpec, SqlExpr> offsets) {
        Double from = numericOf(f.from());
        Double to = numericOf(f.to());
        if (from != null && to != null && from > to) {
            // its kind, lite's sentence; legend-pure's rows()/_range() assert text is the edge's (PureMessages; the P2
            // checkpoint audit's M4, 2026-11-16)
            throw new com.legend.error.ModelException(
                    com.legend.error.LegendCompileException.Phase.TYPE,
                    com.legend.error.CompileKind.WINDOW_FRAME_INVERTED, java.util.List.of());
        }
        SqlExpr.WindowCall.Frame.Bound lo = sqlBound(f.from(), offsets);
        SqlExpr.WindowCall.Frame.Bound hi = sqlBound(f.to(), offsets);
        // a computed bound's direction is its shape's: a start written after the current row with an end at or before
        // it (or an end written before it with a start at or after it) is no frame SQL can write, whatever the value
        if (lo instanceof SqlExpr.WindowCall.Frame.Bound.ComputedFollowing && !following(hi)
                || hi instanceof SqlExpr.WindowCall.Frame.Bound.ComputedPreceding && !preceding(lo)) {
            // its kind, lite's sentence; the edge keeps S170's text (PureMessages; the P2 checkpoint audit's M4)
            throw new com.legend.error.ModelException(
                    com.legend.error.LegendCompileException.Phase.TYPE,
                    com.legend.error.CompileKind.WINDOW_FRAME_COMPUTED_INVERTED, java.util.List.of());
        }
        return new SqlExpr.WindowCall.Frame(
                f.kind() == com.legend.compiler.spec.typed.WindowFrame.Kind.ROWS
                        ? SqlExpr.WindowCall.Frame.Kind.ROWS
                        : SqlExpr.WindowCall.Frame.Kind.RANGE,
                lo, hi);
    }

    /** Whether {@code b} lies after the current row. */
    private static boolean following(SqlExpr.WindowCall.Frame.Bound b) {
        return b instanceof SqlExpr.WindowCall.Frame.Bound.Following
                || b instanceof SqlExpr.WindowCall.Frame.Bound.ComputedFollowing
                || b instanceof SqlExpr.WindowCall.Frame.Bound.UnboundedFollowing
                || b instanceof SqlExpr.WindowCall.Frame.Bound.IntervalFollowing;
    }

    /** Whether {@code b} lies before the current row. */
    private static boolean preceding(SqlExpr.WindowCall.Frame.Bound b) {
        return b instanceof SqlExpr.WindowCall.Frame.Bound.Preceding
                || b instanceof SqlExpr.WindowCall.Frame.Bound.ComputedPreceding
                || b instanceof SqlExpr.WindowCall.Frame.Bound.UnboundedPreceding
                || b instanceof SqlExpr.WindowCall.Frame.Bound.IntervalPreceding;
    }

    /** The bound's SIGNED numeric offset (Preceding negative,
     * Following positive, CurrentRow zero); null = unbounded. */
    static @com.legend.base.Nullable Double numericOf(
            com.legend.compiler.spec.typed.WindowFrame.Bound b) {
        return switch (b) {
            case com.legend.compiler.spec.typed.WindowFrame.Bound
                    .Preceding p -> -Math.abs(p.n().doubleValue());
            case com.legend.compiler.spec.typed.WindowFrame.Bound
                    .Following fo -> Math.abs(fo.n().doubleValue());
            case com.legend.compiler.spec.typed.WindowFrame.Bound
                    .CurrentRow ignored -> 0.0;
            default -> null;
        };
    }

    static SqlExpr.WindowCall.Frame.Bound sqlBound(
            com.legend.compiler.spec.typed.WindowFrame.Bound b,
            java.util.function.Function<com.legend.compiler.spec.typed.TypedSpec, SqlExpr> offsets) {
        return switch (b) {
            case com.legend.compiler.spec.typed.WindowFrame.Bound.Offset o -> o.preceding()
                    ? new SqlExpr.WindowCall.Frame.Bound.ComputedPreceding(offsets.apply(o.magnitude()))
                    : new SqlExpr.WindowCall.Frame.Bound.ComputedFollowing(offsets.apply(o.magnitude()));
            case com.legend.compiler.spec.typed.WindowFrame.Bound.UnboundedPreceding ignored ->
                    new SqlExpr.WindowCall.Frame.Bound.UnboundedPreceding();
            case com.legend.compiler.spec.typed.WindowFrame.Bound.Preceding p ->
                    SqlExpr.WindowCall.Frame.Bound.Preceding.of(p.n());
            case com.legend.compiler.spec.typed.WindowFrame.Bound.CurrentRow ignored ->
                    new SqlExpr.WindowCall.Frame.Bound.CurrentRow();
            case com.legend.compiler.spec.typed.WindowFrame.Bound.Following fo ->
                    SqlExpr.WindowCall.Frame.Bound.Following.of(fo.n());
            case com.legend.compiler.spec.typed.WindowFrame.Bound.UnboundedFollowing ignored ->
                    new SqlExpr.WindowCall.Frame.Bound.UnboundedFollowing();
            case com.legend.compiler.spec.typed.WindowFrame.Bound.IntervalPreceding ip ->
                    new SqlExpr.WindowCall.Frame.Bound.IntervalPreceding(ip.n(), ip.unit());
            case com.legend.compiler.spec.typed.WindowFrame.Bound.IntervalFollowing ifo ->
                    new SqlExpr.WindowCall.Frame.Bound.IntervalFollowing(ifo.n(), ifo.unit());
        };
    }

    // the registry is a constant of the process from here on (2026-11-09, base.Sealed: a write after this is refused)
    static {
        FNS.seal();
        AGGREGATES.seal();
    }
}
