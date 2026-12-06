package com.legend.sql;


import java.math.BigDecimal;
import java.util.List;

/**
 * Scalar SQL expressions &mdash; sealed, immutable, data-only. Function calls
 * ({@link Call}) carry SEMANTIC names; the dialect owns the SQL spelling
 * (an unknown semantic name is a loud rendering error, never a fallback).
 */
public sealed interface SqlExpr
        permits SqlExpr.Column, SqlExpr.Star, SqlExpr.StarExcept, SqlExpr.StringLit, SqlExpr.IntLit,
                SqlExpr.FloatLit, SqlExpr.DecimalLit, SqlExpr.BoolLit, SqlExpr.NullLit,
                SqlExpr.DateLit, SqlExpr.TimestampLit, SqlExpr.TimeLit, SqlExpr.FormatLit, SqlExpr.DatePartLit,
                SqlExpr.JsonKindLit, SqlExpr.TypeNameLit, SqlExpr.ArrayLit,
                SqlExpr.OrderedListAgg, SqlExpr.JsonArray,
                SqlExpr.StructLit, SqlExpr.StructGet, SqlExpr.Call,
                SqlExpr.Case, SqlExpr.Exists, SqlExpr.ScalarSubquery, SqlExpr.CheckedOne,
                SqlExpr.CheckedDefects, SqlExpr.CheckedChildValue,
                SqlExpr.InSubquery, SqlExpr.Quantified,
                SqlExpr.CompactList, SqlExpr.Tagged, SqlExpr.TaggedList, SqlExpr.RaiseText,
                SqlExpr.WindowCall,
                SqlExpr.Lambda, SqlExpr.Cast, SqlExpr.FoldCall, SqlExpr.JsonObject,
                SqlExpr.JsonArrayAgg, SqlExpr.PlanParam, SqlExpr.Group, SqlExpr.KeyCell,
                SqlExpr.RowOrder, SqlExpr.ReduceCollection, SqlExpr.Membership,
                SqlExpr.StoredRead,
                SqlAgg.Reducer {

    /**
     * A PRESENT NULL CELL's value on the wire (census C5's step C, C-2, 2026-11-17, the orchestrator's ruling (B);
     * legend-pure's {@code "TDSNull"} sentinel until then): an expected side's {@code ^TDSNull()} is written as it, a
     * marker no expected String is written as (U+2400, the symbol for null), which the judges' canon reads as its bare
     * {@code null} token ({@code lowering.CanonicalRenderSql.NULL_CELL}) and the host judge as the null cell it stands
     * for. An ABSENT element is SQL NULL, a different thing. Here, in the leaf {@code sql} package, so the host judge
     * reads it without reaching the lowering.
     */
    public static final String NULL_CELL_WIRE = "\u2400";

    /** An identity layout's synthetic fields, as a class instance's JSON object carries them: its identity
     *  ({@code __id}) and its class ({@code __type}). The compiler's {@code ClassLayouts.SYNTHETIC_ID} and
     *  {@code SYNTHETIC_TYPE} are these same constants; here so a test's run reads an object by them without the
     *  compiler (the plan-as-data design's slice 5, 2026-11-09). */
    public static final String SYNTHETIC_ID = "__id";
    public static final String SYNTHETIC_TYPE = "__type";

    /** Whether {@code e} is a call that makes a row per element (UNNEST): a projection of it changes its select's rows,
     *  so its value is read from outside the select, never in place (item 3's S4, the judge's typed side rows). */
    static boolean expandsRows(SqlExpr e) {
        return e instanceof Call c && c.fn() == SqlFn.UNNEST;
    }

    /**
     * Whether {@code e}'s value is its operands' alone, evaluating it raises nothing and it keeps its select's rows, so
     * a pass may drop it unread or move where it is evaluated (2026-11-04): no raising function ({@link SqlFn#RAISING}),
     * no UNNEST (a row per element), no checked narrowing or JSON cast, no subquery, no plain aggregate (its select's
     * grouping reads it), no star, deferred text or temp table. A window over such values is one.
     */
    static boolean raisesNothing(SqlExpr e) {
        return switch (e) {
            case Call c -> !SqlFn.RAISING.contains(c.fn()) && c.fn() != SqlFn.UNNEST && allRaiseNothing(e.children());
            case Cast c -> c.target() != SqlType.Scalar.JSON && !mayFailToParse(c) && raisesNothing(c.value());
            case WindowCall w -> allRaiseNothing(w.fn().args())
                    && (!(w.fn() instanceof SqlAgg.Reducer r) || r.orderBy().stream().allMatch(k -> raisesNothing(k.expr())))
                    && allRaiseNothing(w.partitionBy())
                    && w.orderBy().stream().allMatch(k -> raisesNothing(k.expr()))
                    // a bound the database computes is written inside its check, which raises (FrameGuard; the
                    // final review of PR #81, 2026-11-09: such a window had been dropped unread, its check with it)
                    && (w.frame() == null || !w.frame().computed() && allRaiseNothing(w.frame().offsets()));
            case CheckedOne c -> false;
            case CheckedDefects c -> false;
            case CheckedChildValue c -> false;
            case ScalarSubquery q -> false;
            case Exists q -> false;
            case InSubquery q -> false;
            case Quantified q -> false;
            case Star st -> false;
            case StarExcept st -> false;
            // an aggregate of any record (SqlAgg's, OrderedListAgg, JsonArrayAgg: SqlAgg.aggregatesSelect) keeps no row
            // of its own: dropped unread, its select's rows would be its source's (the final review of PR #81)
            default -> !(e instanceof SqlAgg) && !SqlAgg.aggregatesSelect(e) && allRaiseNothing(e.children());
        };
    }

    /**
     * Whether evaluating {@code e} ITSELF -- not its operands -- may raise an error (2026-11-19, track A5, the
     * compatibility owner's (b1)): a raising function ({@link SqlFn#RAISING}), a checked narrowing, a raise's text. The
     * raising half of {@link #raisesNothing}, which counts what changes rows too (a subquery, an aggregate, UNNEST); a
     * caller walks every expression of a statement with it. Casts are left out, measured: the judges' own facts read
     * text as numbers throughout (1988 of the PCT reference lanes' hits were casts to DOUBLE, 180 an interval's
     * addition), and a split at each would grow the judges' statements by half. A literal is never one, though a
     * database may refuse it (a date past its range): the planner knows no database's range.
     */
    static boolean raisesItself(SqlExpr e) {
        return switch (e) {
            case Call c -> SqlFn.RAISING.contains(c.fn());
            case CheckedOne c -> true;
            case CheckedDefects c -> true;
            case CheckedChildValue c -> true;
            case RaiseText r -> true;
            default -> false;
        };
    }

    /** Whether {@code e} or any expression under it raises itself ({@link #raisesItself}): a structural walk of the
     *  typed records, never into a subquery ({@link #children}). Pure's {@code &&} and {@code ||} read their right side
     *  only where the left does not decide (legend-pure's {@code And.java}): an operand that may raise is written so it
     *  is reached only there (the round-3 audit's M1, 2026-12-05). */
    static boolean raisesWithin(SqlExpr e) {
        if (raisesItself(e)) {
            return true;
        }
        for (SqlExpr c : e.children()) {
            if (raisesWithin(c)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code c} reads text as a value that text may not spell -- a number, a decimal, a Boolean, a date, a
     *  time -- and so raises on a text that does not ({@code parseFloat('x')}): its value is text, or of a type not
     *  known (#81's final review, item 14k (5), 2026-11-10: such a cast was counted as raising nothing, so a merge or
     *  a prune could drop it, an error answered as a value). A cast from a value of a known type that is no text (a
     *  number to a number, a date to a timestamp) is not one; a cast to text never is. */
    private static boolean mayFailToParse(Cast c) {
        boolean parsed = switch (c.target()) {
            case SqlType.Scalar s -> switch (s) {
                case BOOLEAN, INTEGER, BIGINT, HUGEINT, DOUBLE, DATE, TIMESTAMP, TIMESTAMPTZ, TIME -> true;
                default -> false;
            };
            case SqlType.Decimal d -> true;
            default -> false;
        };
        if (!parsed) {
            return false;
        }
        return switch (c.value().type()) {
            case TypeFact.Typed t -> t.type() == SqlType.Scalar.VARCHAR || t.type() == SqlType.Scalar.JSON;
            case TypeFact.Bottom b -> false;
            case TypeFact.Raises r -> false;
            case TypeFact.Unknown u -> true;
        };
    }

    private static boolean allRaiseNothing(List<SqlExpr> es) {
        for (SqlExpr x : es) {
            if (!raisesNothing(x)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The DIRECT {@link SqlExpr} children, in rebuild order — the ONE
     * structural-recursion contract every expression walker shares. The
     * switch is EXHAUSTIVE with no default arm: a new variant fails
     * compilation HERE (and in {@link #withChildren}) until it declares
     * its children, and every walker inherits correct traversal.
     * Query-carrying nodes ({@link Exists}, {@link ScalarSubquery}) own
     * their inner traversal — expression walkers do not descend into
     * subqueries through this contract.
     */
    default List<SqlExpr> children() {
        return switch (this) {
            case Column ignored -> List.of();
            case StoredRead r -> List.of(r.column());
            case RowOrder ignored -> List.of();
            case Membership m -> m.rows() == null ? List.of(m.needle(), m.collection())
                    : List.of(m.needle(), m.collection(), m.rows());
            case ReduceCollection rc -> {
                java.util.List<SqlExpr> out = new java.util.ArrayList<>();
                out.add(rc.collection());
                out.addAll(rc.extras());
                yield out;
            }
            case Star ignored -> List.of();
            case StarExcept ignored -> List.of();
            case StringLit ignored -> List.of();
            case IntLit ignored -> List.of();
            case FloatLit ignored -> List.of();
            case DecimalLit ignored -> List.of();
            case BoolLit ignored -> List.of();
            case NullLit ignored -> List.of();
            case DateLit ignored -> List.of();
            case TimestampLit ignored -> List.of();
            case TimeLit ignored -> List.of();
            case FormatLit ignored -> List.of();
            case DatePartLit ignored -> List.of();
            case JsonKindLit ignored -> List.of();
            case RaiseText r -> r.operands();
            case TypeNameLit ignored -> List.of();
            case PlanParam ignored -> List.of();
            case KeyCell ignored -> List.of();
            case Group g -> List.of(g.inner());
            case ArrayLit a -> a.elements();
            case OrderedListAgg o -> List.of(o.value(), o.orderBy());
            case StructLit s -> s.fields().stream()
                    .map(StructLit.Field::value).toList();
            case StructGet g -> List.of(g.source());
            case Call c -> c.args();
            case Case cs -> {
                java.util.List<SqlExpr> out = new java.util.ArrayList<>();
                for (Case.When w : cs.whens()) {
                    out.add(w.condition());
                    out.add(w.then());
                }
                if (cs.otherwise() != null) {
                    out.add(cs.otherwise());
                }
                yield out;
            }
            case Exists ignored -> List.of();
            case ScalarSubquery ignored -> List.of();
            case InSubquery i -> List.of(i.value());
            case Quantified q -> List.of(q.value());
            case CheckedDefects cd -> cd.childList();
            case CheckedChildValue cv -> List.of(cv.envelope());
            case CheckedOne co -> List.of(co.list());   // flags ride
            case CompactList cl -> List.of(cl.list());
            case Tagged t -> {
                java.util.List<SqlExpr> out = new java.util.ArrayList<>();
                out.add(t.tag());
                out.add(t.comparable());
                for (Tagged.Candidate c : t.candidates()) {
                    out.add(c.value());
                }
                yield out;
            }
            case TaggedList tl -> {
                java.util.List<SqlExpr> out = new java.util.ArrayList<>();
                out.add(tl.positions());
                out.add(tl.tags());
                out.add(tl.comparable());
                for (TaggedList.Channel ch : tl.channels()) {
                    out.add(ch.values());
                }
                if (tl.rows() != null) {
                    out.add(tl.rows());
                }
                yield out;
            }
            case WindowCall w -> {
                java.util.List<SqlExpr> out = new java.util.ArrayList<>();
                if (w.fn() instanceof SqlExpr fe) {
                    out.add(fe);
                }
                out.addAll(w.partitionBy());
                for (SqlSelect.SortKey k : w.orderBy()) {
                    out.add(k.expr());
                }
                if (w.frame() != null) {
                    out.addAll(w.frame().offsets());   // the offsets the database computes, last
                }
                yield out;
            }
            case Lambda l -> List.of(l.body());
            case Cast c -> List.of(c.value());
            case FoldCall f -> List.of(f.source(), f.lambda(), f.init());
            case JsonObject j -> j.kv();
            case JsonArray j -> j.elements();
            case JsonArrayAgg j -> {
                java.util.List<SqlExpr> out = new java.util.ArrayList<>();
                out.add(j.value());
                for (JsonArrayAgg.Key k : j.orderKeys()) {
                    out.add(k.expr());
                }
                yield out;
            }
            case SqlAgg.Reducer r -> {
                java.util.List<SqlExpr> out =
                        new java.util.ArrayList<>(r.args());
                for (SqlSelect.SortKey k : r.orderBy()) {
                    out.add(k.expr());
                }
                yield out;
            }
        };
    }

    /**
     * This node with its direct children replaced by {@code cs}
     * ({@code cs.size() == children().size()}, same order). The other
     * half of the recursion contract — see {@link #children()}.
     */
    default SqlExpr withChildren(List<SqlExpr> cs) {
        return switch (this) {
            case Column ignored -> this;
            case StoredRead r -> {
                if (!(cs.get(0) instanceof Column c)) {
                    throw new IllegalStateException("a stored read reads a table column, not " + cs.get(0));
                }
                yield new StoredRead(c, r.stored());
            }
            case RowOrder ignored -> this;
            case ReduceCollection rc -> new ReduceCollection(rc.reducer(),
                    cs.get(0), cs.subList(1, cs.size()));
            case Membership m -> new Membership(cs.get(0), cs.get(1), cs.size() > 2 ? cs.get(2) : null);
            case Star ignored -> this;
            case StarExcept ignored -> this;
            case StringLit ignored -> this;
            case IntLit ignored -> this;
            case FloatLit ignored -> this;
            case DecimalLit ignored -> this;
            case BoolLit ignored -> this;
            case NullLit ignored -> this;
            case DateLit ignored -> this;
            case TimestampLit ignored -> this;
            case TimeLit ignored -> this;
            case FormatLit ignored -> this;
            case DatePartLit ignored -> this;
            case JsonKindLit ignored -> this;
            case RaiseText r -> new RaiseText(r.kind(), cs);
            case TypeNameLit ignored -> this;
            case PlanParam ignored -> this;
            case KeyCell ignored -> this;
            case Exists ignored -> this;
            case ScalarSubquery ignored -> this;
            case InSubquery i -> new InSubquery(cs.get(0), i.subquery());
            case CheckedDefects cd -> cd.withChildList(cs);
            case CheckedChildValue cv -> new CheckedChildValue(cs.get(0), cv.toMany());
            case Quantified q -> new Quantified(cs.get(0), q.comparison(), q.quantifier(), q.subquery());
            case CheckedOne co2 -> co2.withList(cs.get(0));
            case CompactList ignored -> new CompactList(cs.get(0));
            case Tagged t -> {
                java.util.List<Tagged.Candidate> candidates = new java.util.ArrayList<>();
                for (int i = 0; i < t.candidates().size(); i++) {
                    Tagged.Candidate c = t.candidates().get(i);
                    candidates.add(new Tagged.Candidate(c.kind(), c.slot(), cs.get(2 + i)));
                }
                yield new Tagged(cs.get(0), cs.get(1), candidates);
            }
            case TaggedList tl -> {
                java.util.List<TaggedList.Channel> channels = new java.util.ArrayList<>();
                for (int i = 0; i < tl.channels().size(); i++) {
                    TaggedList.Channel ch = tl.channels().get(i);
                    channels.add(new TaggedList.Channel(ch.kind(), ch.slot(), cs.get(3 + i)));
                }
                int n = 3 + tl.channels().size();
                yield new TaggedList(cs.get(0), cs.get(1), cs.get(2), channels, tl.rows() == null ? null : cs.get(n),
                        tl.order(), SqlTyping.UNKNOWN);
            }
            case Group ignored -> new Group(cs.get(0));
            case ArrayLit a -> new ArrayLit(cs, a.type());
            case OrderedListAgg ignored ->
                    new OrderedListAgg(cs.get(0), cs.get(1));
            case StructLit s -> {
                java.util.List<StructLit.Field> fs = new java.util.ArrayList<>();
                for (int i = 0; i < s.fields().size(); i++) {
                    fs.add(new StructLit.Field(s.fields().get(i).name(),
                            cs.get(i), s.fields().get(i).declared()));
                }
                yield new StructLit(fs);
            }
            case StructGet g -> new StructGet(cs.get(0), g.field(), g.type());
            case Call c -> new Call(c.fn(), cs);
            case Case old -> {
                java.util.List<Case.When> ws = new java.util.ArrayList<>();
                int i = 0;
                for (int w = 0; w < old.whens().size(); w++) {
                    ws.add(new Case.When(cs.get(i), cs.get(i + 1)));
                    i += 2;
                }
                yield new Case(ws, old.otherwise() == null ? null : cs.get(i), old.reason());
            }
            case WindowCall w -> {
                int base = w.fn() instanceof SqlExpr ? 1 : 0;
                SqlAgg fn = base == 1 ? (SqlAgg) cs.get(0) : w.fn();
                int np = w.partitionBy().size();
                java.util.List<SqlSelect.SortKey> ks = new java.util.ArrayList<>();
                for (int i = 0; i < w.orderBy().size(); i++) {
                    SqlSelect.SortKey k = w.orderBy().get(i);
                    ks.add(new SqlSelect.SortKey(cs.get(base + np + i),
                            k.ascending(), k.nullOrder(), k.outputName()));
                }
                int nk = w.orderBy().size();
                yield new WindowCall(fn, cs.subList(base, base + np), ks,
                        w.frame() == null || !w.frame().computed() ? w.frame()
                                : w.frame().withOffsets(cs.subList(base + np + nk, cs.size())));
            }
            // supplied-leaf knowledge (the builder's, like Column's
            // type): a body swap keeps it — recomputable by no rule
            case Lambda l -> new Lambda(l.params(), cs.get(0), l.type());
            case Cast c -> new Cast(cs.get(0), c.target(), c.reason());
            case FoldCall f -> new FoldCall(cs.get(0), (Lambda) cs.get(1),
                    cs.get(2), f.accIsList(), f.homogeneous());
            case JsonObject ignored -> new JsonObject(cs);
            case JsonArray ignored -> new JsonArray(cs);
            case JsonArrayAgg j -> {
                java.util.List<JsonArrayAgg.Key> ks = new java.util.ArrayList<>();
                for (int i = 0; i < j.orderKeys().size(); i++) {
                    ks.add(new JsonArrayAgg.Key(cs.get(1 + i),
                            j.orderKeys().get(i).desc()));
                }
                yield new JsonArrayAgg(cs.get(0), ks);
            }
            case SqlAgg.Reducer r -> {
                int na = r.args().size();
                java.util.List<SqlSelect.SortKey> ks = new java.util.ArrayList<>();
                for (int i = 0; i < r.orderBy().size(); i++) {
                    SqlSelect.SortKey k = r.orderBy().get(i);
                    ks.add(new SqlSelect.SortKey(cs.get(na + i), k.ascending(),
                            k.nullOrder(), k.outputName()));
                }
                yield new SqlAgg.Reducer(r.fn(), cs.subList(0, na),
                        r.distinct(), ks);
            }
        };
    }

    /**
     * Identity-preserving one-level rewrite: {@code f} over each direct
     * child, reassembled through {@link #withChildren} only when a child
     * actually changed. Walkers recurse by calling this from their own
     * default arm — a variant they do not special-case still traverses
     * correctly by construction.
     */
    default SqlExpr mapChildren(java.util.function.UnaryOperator<SqlExpr> f) {
        List<SqlExpr> cs = children();
        if (cs.isEmpty()) {
            return this;
        }
        java.util.List<SqlExpr> rw = new java.util.ArrayList<>(cs.size());
        boolean same = true;
        for (SqlExpr c : cs) {
            SqlExpr r = f.apply(c);
            same = same && r == c;
            rw.add(r);
        }
        return same ? this : withChildren(rw);
    }

    /**
     * The expression's TYPE FACT (TYPED_SQL_IR.md §2) — {@code Typed},
     * {@code Bottom} (the NULL value) or {@code Unknown} — STORED as a
     * record component on every node, immutable with the tree.
     * Compositions compute it ONCE in the canonical constructor from
     * their children's stored verdicts via the {@link SqlTyping} rule
     * table (the compact constructor recomputes, so the component
     * cannot lie); leaves are SUPPLIED by the builder (M1: Column and
     * Lambda default UNKNOWN — their stamping is M2, and the UNKNOWN
     * count ratchets down). The prior constructor arities remain as
     * compute-and-delegate doors, so construction sites change zero
     * times; their placeholder argument is overwritten by the compact
     * constructor wherever the type is derivable.
     */
    TypeFact type();

    /** A column reference, optionally qualified by a source alias. */
    /** {@code table} null = unqualified reference (lambda params,
     * pivot args, post-unqualify rewrites). */
    /** The backend's PHYSICAL ROW-ORDER pseudo-column — the determinism
     * key for insertion-ordered aggregation (joinStrings parity). Spelled
     * per dialect (DuckDB {@code rowid}, H2 {@code _ROWID_}); a plain
     * Column would bake one backend's spelling into the IR. */
    record RowOrder(@com.legend.base.Nullable String table,
            TypeFact type) implements SqlExpr {
        public RowOrder {
            type = SqlTyping.T_BIGINT;
        }

        public RowOrder(@com.legend.base.Nullable String table) {
            this(table, SqlTyping.UNKNOWN);
        }
    }

    /** A STORED READ (docs/STORE_TYPES_HOMEWORK_2026_10_02.md, 4.3): a table column read by its
     * DECLARED store type, where the dialect cannot use the value as the database holds it -- a
     * type Pure cannot name ({@code OTHER}) read as text, a Postgres {@code json} read as
     * {@code jsonb}. Built only by the dialect's {@code StoredReads} pass, at every reference to
     * such a column; the dialect spells the read. The value's type is the column's: what the
     * read delivers is what the typing already said the column holds. */
    record StoredRead(Column column, SqlDdl.ColumnType stored, TypeFact type) implements SqlExpr {
        public StoredRead {
            type = column.type();
        }

        public StoredRead(Column column, SqlDdl.ColumnType stored) {
            this(column, stored, column.type());
        }
    }

    /** SEMANTIC collection reduction (CARRIER_REDESIGN.md R1): reduce a
     * collection VALUE with the named ANSI aggregate ({@code string_agg},
     * {@code quantile_cont}, {@code var_samp}, ...); {@code extras} are
     * the aggregate's trailing arguments (separator, quantile). The
     * dialect strategy layer owns the emission — DuckDB's native
     * {@code list_aggregate}, or the portable FUSION into the collecting
     * subselect (the engine's shape). No backend spelling lives here. */
    record ReduceCollection(SqlAgg.Fn reducer, SqlExpr collection,
            java.util.List<SqlExpr> extras,
            TypeFact type) implements SqlExpr {
        public ReduceCollection {
            extras = java.util.List.copyOf(extras);
            type = SqlTyping.reduceCollectionType(reducer, collection);
        }

        public ReduceCollection(SqlAgg.Fn reducer, SqlExpr collection,
                java.util.List<SqlExpr> extras) {
            this(reducer, collection, extras, SqlTyping.UNKNOWN);
        }
    }

    /** SEMANTIC collection membership (CARRIER_REDESIGN.md R2):
     * {@code needle} in the collection VALUE. NULL TRUTH TABLE (probed
     * DuckDB 1.5 list_contains, the reference semantics): NULL needle
     * -> NULL; needle absent (even with NULL elements) -> FALSE; needle
     * present -> TRUE; empty collection -> FALSE. SQL {@code IN}
     * differs ONLY when a NULL element exists and the needle is absent
     * (NULL, not FALSE) — indistinguishable in filter position; the
     * portable rule CASE-wraps in the NULL-element-literal case. The
     * collection may be a PlanParam at bind time (§2). */
    record Membership(SqlExpr needle, SqlExpr collection, @com.legend.base.Nullable SqlExpr rows,
            TypeFact type) implements SqlExpr {
        public Membership {
            type = SqlTyping.membershipType(needle, collection);
        }

        public Membership(SqlExpr needle, SqlExpr collection) {
            this(needle, collection, null, SqlTyping.UNKNOWN);
        }

        /** The membership with the collection's ROWS riding beside its value ({@code rows}, a
         *  {@link ScalarSubquery} of them: its first column the values, no empty slot among them), as the "same
         *  values" instruction's third and fourth arguments ride (step 6B, slice 6): a database with no list
         *  membership reads the rows; one that has writes the list and never the rows. */
        public Membership(SqlExpr needle, SqlExpr collection, @com.legend.base.Nullable SqlExpr rows) {
            this(needle, collection, rows, SqlTyping.UNKNOWN);
        }
    }

    record Column(@com.legend.base.Nullable String table, String name,
            TypeFact type, OutputCol.@com.legend.base.Nullable Origin origin)
            implements SqlExpr {
        /** M1 leaf default — the builder supplies the type in M2. */
        public Column(@com.legend.base.Nullable String table, String name) {
            this(table, name, SqlTyping.UNKNOWN, null);
        }


        /** An UNTYPED reference to a name the query INVENTED (alias,
         * projection label) — origin stamped, type unknown (M1). */
        public static Column derived(@com.legend.base.Nullable String table,
                String name) {
            return new Column(table, name, SqlTyping.UNKNOWN,
                    OutputCol.Origin.DERIVED);
        }

        /** An UNTYPED reference to a name that exists in DDL — origin
         * stamped, type unknown (M1). */
        public static Column physical(@com.legend.base.Nullable String table,
                String name) {
            return new Column(table, name, SqlTyping.UNKNOWN,
                    OutputCol.Origin.PHYSICAL);
        }

        /** An UNTYPED reference to a DDL name, its origin stamped by its
         * declaration: quoted ({@link OutputCol.Origin#PHYSICAL_QUOTED})
         * or bare. */
        public static Column physical(@com.legend.base.Nullable String table,
                String name, boolean declaredQuoted) {
            return declaredQuoted ? new Column(table, name, SqlTyping.UNKNOWN,
                    OutputCol.Origin.PHYSICAL_QUOTED) : physical(table, name);
        }

        /** The STAMPED reference to a source's declared output — the M2
         * leaf-supply door (TYPED_SQL_IR.md §2): the builder always has
         * the {@link OutputCol} in hand, and the reference carries its
         * declared type. A TOLERATED slot's re-read keeps the tag
         * (§4bZ — the engine-compat provenance rides stamped reads up
         * through select layers, so the FINAL plan's outputs still
         * carry it for the wire census). */
        public static Column of(@com.legend.base.Nullable String table,
                OutputCol col) {
            // §E3 M-N1 leaf input: the frame's OWN nullable label —
            // today the pure-multiplicity echo; the DDL/join-pad
            // authority replaces the echo at M-N2 and this door
            // transports it unchanged
            return new Column(table, col.name(), new TypeFact.Typed(
                    col.type(), col.nullable()),
                    col.origin());
        }

        /** Stamped reference by bare name — for the builder's OWN
         * synthetic columns, whose type it just declared. §E3: the
         * caller states the slot's nullability with the same authority
         * it states the type (no default — every site decides). */
        public static Column of(@com.legend.base.Nullable String table,
                String name, SqlType t, boolean nullable,
                OutputCol.Origin origin) {
            return new Column(table, name,
                    new TypeFact.Typed(t, nullable), origin);
        }

        /** Stamped when {@code outs} claims the name, plain (UNKNOWN)
         * otherwise — the lookup door for callers holding a source's
         * declared output list. */
        public static Column of(@com.legend.base.Nullable String table,
                List<OutputCol> outs, String name) {
            return outs.stream().filter(c -> c.name().equals(name))
                    .findFirst().map(oc -> of(table, oc))
                    .orElseGet(() -> new Column(table, name));
        }

        /** {@link #of(String, List, String)} for many names over one
         * output list, the list indexed once (a relation of n columns
         * read whole is n lookups, not n scans of n: Cypher's staged
         * rows carry a column per element a clause creates). */
        public static java.util.function.Function<String, Column> lookup(
                @com.legend.base.Nullable String table, List<OutputCol> outs) {
            java.util.Map<String, OutputCol> byName = new java.util.HashMap<>();
            for (OutputCol oc : outs) {
                byName.putIfAbsent(oc.name(), oc);
            }
            return name -> {
                OutputCol oc = byName.get(name);
                return oc == null ? new Column(table, name) : of(table, oc);
            };
        }

        /** §E3 M-N2 — the JOIN-PAD door: this reference with its fact
         * marked may-be-null (a read resolved from a NULL-padded join
         * side may be NULL regardless of the column's DDL). Identity
         * when the fact already says so or makes no claim. */
        public Column asNullable() {
            if (type instanceof TypeFact.Typed t && !t.nullable()) {
                return new Column(table, name, new TypeFact.Typed(
                        t.type(), true), origin);
            }
            return this;
        }

        /** This reference read as a label the query wrote itself
         * ({@link OutputCol.Origin#DERIVED}), its fact kept: a column a
         * star passed through, once the star is narrowed into
         * projections that label it (SubselectPrune, 2026-12-06).
         * Identity when it already is one. */
        public Column asLabel() {
            return origin == OutputCol.Origin.DERIVED ? this
                    : new Column(table, name, type, OutputCol.Origin.DERIVED);
        }

        /** A LAMBDA-PARAMETER reference, stamped MECHANICALLY as the
         * element of the collection the lambda ranges over (M3 slice 0
         * — the LIST_TRANSFORM/FILTER param-binding knowledge, supplied
         * by the builder that holds the collection). UNKNOWN unless the
         * collection's stored type is a definite array — never a
         * hand-reasoned guess. NOT for fold accumulators (their type is
         * not the element's). */
        public static Column param(String name, SqlExpr collection) {
            // §E3: element PRESENCE is not provable from Array(T) —
            // SqlType carries no element-nullability dimension, and a
            // carrier physically holds SQL NULLs until compaction
            // (CompactList's own reason to exist) — so the param
            // stamps may-be-null, the safe side
            return collection.type() instanceof TypeFact.Typed t
                    && t.type() instanceof SqlType.Array at
                    ? new Column(null, name,
                            new TypeFact.Typed(at.element(), true),
                            OutputCol.Origin.DERIVED)
                    : derived(null, name);
        }
    }

    /** {@code *} or {@code alias.*}. */
    /** {@code alias.* EXCLUDE (a, b)} — the star minus named columns (pivot key synthesis). */
    record StarExcept(@com.legend.base.Nullable String table, List<String> except,
            TypeFact type) implements SqlExpr {
        public StarExcept {
            except = List.copyOf(except);
            type = SqlTyping.UNKNOWN;   // not a scalar value
        }

        public StarExcept(@com.legend.base.Nullable String table,
                List<String> except) {
            this(table, except, SqlTyping.UNKNOWN);
        }
    }

    /** {@code table} null = unqualified {@code *}. */
    record Star(@com.legend.base.Nullable String table,
            TypeFact type) implements SqlExpr {
        public Star {
            type = SqlTyping.UNKNOWN;   // not a scalar value
        }

        public Star(@com.legend.base.Nullable String table) {
            this(table, SqlTyping.UNKNOWN);
        }
    }

    record StringLit(String value, TypeFact type)
            implements SqlExpr {
        public StringLit {
            type = SqlTyping.T_VARCHAR;
        }

        public StringLit(String value) {
            this(value, SqlTyping.UNKNOWN);
        }
    }

    record IntLit(long value, TypeFact type) implements SqlExpr {
        public IntLit {
            type = SqlTyping.T_BIGINT;
        }

        public IntLit(long value) {
            this(value, SqlTyping.UNKNOWN);
        }
    }

    record FloatLit(double value, TypeFact type)
            implements SqlExpr {
        /** How a target's database computes with a Float literal (register S20, built 2026-11-17, Phase 5b): the
         *  target's dialect says ({@code SqlDialect.floatLiteralKind}), the lowering builds the literal with it, and
         *  the dialect writes the literal by it ({@link #isDouble}) -- one source for the fact and the text. */
        public enum Kind {
            /** The double: the product's literal (S20, "IEEE everywhere"). */
            DOUBLE,
            /** The DECIMAL of its digits (the numeric charter's Rule 1): the databases whose DOUBLE literal their
             *  lanes have not measured yet (ClickHouse, BigQuery, Snowflake). Until 2026-11-25 the compatibility edge
             *  wrote it too, as legend-engine's bare literal (register S20). */
            DECIMAL
        }

        public FloatLit {
            // a DOUBLE fact is the target's kind (Kind.DOUBLE); any other is the DECIMAL of the digits' own precision
            // (DuckDB `19.75` is DECIMAL(4,2); H2 NUMERIC), the numeric charter's Rule 1, which a literal the lowering
            // writes for itself (an average's 1.0, a judge's zero) keeps
            type = SqlTyping.T_DOUBLE.equals(type) ? SqlTyping.T_DOUBLE : SqlTyping.decimalLitType(BigDecimal.valueOf(value));
        }

        public FloatLit(double value) {
            this(value, SqlTyping.UNKNOWN);
        }

        /** A user's Float literal on a target that computes with {@code kind}. */
        public static FloatLit of(double value, Kind kind) {
            return new FloatLit(value, switch (kind) {
                case DOUBLE -> SqlTyping.T_DOUBLE;
                case DECIMAL -> SqlTyping.UNKNOWN;
            });
        }

        /** Whether the database computes with this literal as a double: the dialect writes it so. */
        public boolean isDouble() {
            return SqlTyping.T_DOUBLE.equals(type);
        }

        /** The literal negated, of its kind. */
        public FloatLit negated() {
            return new FloatLit(-value, type);
        }
    }

    record DecimalLit(BigDecimal value, TypeFact type)
            implements SqlExpr {
        public DecimalLit {
            type = SqlTyping.decimalLitType(value);
        }

        public DecimalLit(BigDecimal value) {
            this(value, SqlTyping.UNKNOWN);
        }
    }

    record BoolLit(boolean value, TypeFact type)
            implements SqlExpr {
        public BoolLit {
            type = SqlTyping.T_BOOLEAN;
        }

        public BoolLit(boolean value) {
            this(value, SqlTyping.UNKNOWN);
        }
    }

    record NullLit(TypeFact type) implements SqlExpr {
        public NullLit {
            type = SqlTyping.BOTTOM;   // the NULL value — bottom
        }

        public NullLit() {
            this(SqlTyping.UNKNOWN);
        }
    }

    /** ISO {@code yyyy-MM-dd}; renders as a typed DATE literal. */
    record DateLit(String iso, TypeFact type) implements SqlExpr {
        public DateLit {
            type = SqlTyping.T_DATE;
        }

        public DateLit(String iso) {
            this(iso, SqlTyping.UNKNOWN);
        }
    }

    /** ISO timestamp; renders as a typed TIMESTAMP literal. */
    /** An EXPLICIT parenthesization group — the engine's {@code group}
     * dynafunction (extensionDefaults.pure:224, format '(%s)'). Parens
     * are STRUCTURAL, never derived from operator arity: the engine
     * emits group when an and/or nests under the OPPOSITE operator and
     * when a predicate merges with its null-guards under or/not
     * (pureToSQLQuery newAndOrDynaFunctionRelaxedBrackets:5376,
     * moveExtraFilterToFilter:4610). */
    record Group(SqlExpr inner, TypeFact type) implements SqlExpr {
        public Group {
            type = inner.type();   // parens are structural — transport
        }

        public Group(SqlExpr inner) {
            this(inner, SqlTyping.UNKNOWN);
        }
    }

    /** A key's cell, where a statement is written once per key of its plan's keys probe (a dynamic pivot's, on every
     *  database: the plan path program's probe plan, 2026-10-20, docs/PLAN_PATH_PROGRAM_2026_10_17.md §9): the
     *  probe row's {@code cell} (0: the key's text, as the database writes it) of the key a repetition is of, a value
     *  the statement binds. It is written only inside a per-key region (a run of {@link OutputCol.Origin#PER_KEY}
     *  projections), which the runner repeats once per key; anywhere else it is refused by name. */
    record KeyCell(int cell, TypeFact type) implements SqlExpr {
        public KeyCell {
            if (cell < 0) {
                throw new IllegalArgumentException("a key's cell " + cell);
            }
            java.util.Objects.requireNonNull(type, "type");
        }
    }

    /** A query's parameter, where it is used: a value the statement binds (a dialect writes it as a placeholder,
     * typed by {@code type}: what a literal of the parameter's declared type carries,
     * docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §9, step 2's landing 2). The product's bound slot alone (the audit's
     * J31, 2026-11-18): legend-engine's plan-template placeholder ({@code ${name}}, its enumeration-mapping function,
     * the temp-table protocol's bare splice) was the compatibility edge's, never here (deleted with legend-engine's plan
     * text for tests, build 3 of the one-edition program, 2026-12-04); a template parameter's {@code type} is
     * {@code UNKNOWN}. */
    record PlanParam(String name, ValueType valueType, boolean optional,
            TypeFact type, @com.legend.base.Nullable DeclaredKind declared) implements SqlExpr {
        /** The parameter's declared Pure type, as a value class (L-B.PlanParam, the orchestrator's ruling of 2026-11-18:
         *  a product fact; EnumValueTables decides by ENUM, and legend-engine's template spellings of each are the edge's
         *  dialects'): {@code DATE} pure Date, {@code STRICT_DATE} StrictDate, {@code DATETIME} DateTime, {@code OTHER}
         *  exactly the declared types with no value class of their own (lowering.Fold#planValueTypeOf names them). */
        public enum ValueType { STRING, DATE, STRICT_DATE, DATETIME, FLOAT, BOOLEAN, ENUM, OTHER }

        /** {@code declared}: set when each database types the parameter's placeholder by its declared Pure type (a
         *  Float's, a Decimal's, a Number's and a Date's fact is {@code UNKNOWN}; a DateTime's is {@code TIMESTAMP}:
         *  {@link DeclaredKind}, D1); null when its type is the fact's alone. */
        public PlanParam {
            java.util.Objects.requireNonNull(type, "type");
        }
    }

    /** A TYPED date format — a list of {@link DateFmt} parts, never a
     * C-format string a renderer must re-parse (remediation T3.2). Rides
     * as the format argument of STRFTIME/STRPTIME. */
    record FormatLit(List<DateFmt> parts, TypeFact type)
            implements SqlExpr {
        public FormatLit {
            parts = List.copyOf(parts);
            type = SqlTyping.UNKNOWN;   // a format ride-along, not a value
        }

        public FormatLit(List<DateFmt> parts) {
            this(parts, SqlTyping.UNKNOWN);
        }
    }

    /** A date or time part ({@link DatePart}), the first argument of a date call: a ride-along the call's dialect
     *  spells, not a value (until 2026-10-15 a string in DuckDB's spelling). */
    record DatePartLit(DatePart part, TypeFact type)
            implements SqlExpr {
        public DatePartLit {
            type = SqlTyping.UNKNOWN;   // a part ride-along, not a value
        }

        public DatePartLit(DatePart part) {
            this(part, SqlTyping.UNKNOWN);
        }
    }

    /** The name of a JSON kind ({@link JsonKind}) as its dialect's {@link SqlFn#JSON_TYPE} answers it: a string
     *  value, spelled by the dialect (until 2026-10-15 a string in DuckDB's spelling, {@code 'OBJECT'}). */
    record JsonKindLit(JsonKind kind, TypeFact type)
            implements SqlExpr {
        public JsonKindLit {
            type = SqlTyping.T_VARCHAR;
        }

        public JsonKindLit(JsonKind kind) {
            this(kind, SqlTyping.UNKNOWN);
        }
    }

    /** The name of a type as its dialect's {@link SqlFn#TYPEOF} answers it: a string value, spelled by the dialect
     *  (until 2026-10-15 a string in DuckDB's spelling, {@code 'DATE'}). */
    record TypeNameLit(SqlType.Scalar scalar, TypeFact type)
            implements SqlExpr {
        public TypeNameLit {
            type = SqlTyping.T_VARCHAR;
        }

        public TypeNameLit(SqlType.Scalar scalar) {
            this(scalar, SqlTyping.UNKNOWN);
        }
    }

    record TimestampLit(String iso, TypeFact type)
            implements SqlExpr {
        public TimestampLit {
            type = SqlTyping.T_TIMESTAMP;
        }

        public TimestampLit(String iso) {
            this(iso, SqlTyping.UNKNOWN);
        }
    }

    /** A time of day, {@code HH:mm:ss[.ffffff]} (Pure's StrictTime literal, its minute form padded with its
     *  seconds); renders as a typed TIME literal. */
    record TimeLit(String iso, TypeFact type) implements SqlExpr {
        public TimeLit {
            type = SqlTyping.T_TIME;
        }

        public TimeLit(String iso) {
            this(iso, SqlTyping.UNKNOWN);
        }
    }

    /** A list literal, {@code [a, b, c]} in DuckDB. */
    /** {@code list(value ORDER BY key)} — identity-preserving ordered aggregation. */
    record OrderedListAgg(SqlExpr value, SqlExpr orderBy,
            TypeFact type) implements SqlExpr {
        public OrderedListAgg {
            // the LIST reducer's type: a list of the value's (it was
            // VARCHAR whatever it aggregated, 2026-10-12 -- Postgres,
            // which holds a list by its element type, refused it). §E3:
            // an ordered aggregation over ZERO rows is NULL (the reducer
            // node rule — probed string_agg/list empty -> NULL)
            type = SqlTyping.reducerType(SqlAgg.Fn.LIST, value.type());
        }

        public OrderedListAgg(SqlExpr value, SqlExpr orderBy) {
            this(value, orderBy, SqlTyping.UNKNOWN);
        }
    }

    record ArrayLit(List<SqlExpr> elements, TypeFact type)
            implements SqlExpr {
        public ArrayLit {
            // the type its elements prove; where they prove none (an empty list -- the empty side of a one-element
            // concatenation, 2026-10-17 -- or untyped elements), the type it is given
            TypeFact proven = SqlTyping.arrayLitType(elements);
            type = proven instanceof TypeFact.Unknown && type != null ? type : proven;
        }

        public ArrayLit(List<SqlExpr> elements) {
            this(elements, SqlTyping.UNKNOWN);
        }
    }

    /**
     * A named-field composite literal ({@code {'f': v, …}} in DuckDB). Field
     * ORDER is the emitting frontend's declared layout — load-bearing, never
     * inferred from the value set.
     */
    record StructLit(List<Field> fields, TypeFact type)
            implements SqlExpr {
        public StructLit {
            fields = List.copyOf(fields);
            type = SqlTyping.structLitType(fields);
        }

        public StructLit(List<Field> fields) {
            this(fields, SqlTyping.UNKNOWN);
        }

        /** {@code declared}: the field's DECLARED SQL type, supplied by
         * a builder that holds the class layout (§4bZ-U leg 2 — the M2
         * leaf-supply pattern applied to struct fields): a NULL-valued
         * field (an absent optional property) then still contributes
         * its slot type to {@link SqlTyping#structLitType}. Null when
         * the builder has no layout in hand (zip's pair synthesis). */
        public record Field(String name, SqlExpr value,
                @com.legend.base.Nullable SqlType declared) {
            public Field(String name, SqlExpr value) {
                this(name, value, null);
            }
        }
    }

    /** Field extraction from a composite value ({@code struct_extract(x, 'f')} in DuckDB). */
    record StructGet(SqlExpr source, String field,
            TypeFact type) implements SqlExpr {

        /** Construction-time fold: reading a named field off a LITERAL
         * struct is that field's value — extraction scaffolding over a
         * just-built literal erases (and with it the blind-typing hole:
         * a literal pair holding an untyped NULL member made the whole
         * struct — and every extraction from it — UNKNOWN; the folded
         * value keeps its own honest fact). A missing field keeps the
         * StructGet: loud downstream, never a silent null. */
        public static SqlExpr of(SqlExpr source, String field) {
            if (source instanceof StructLit sl) {
                for (StructLit.Field f : sl.fields()) {
                    if (f.name().equals(field)) {
                        return f.value();
                    }
                }
            }
            return new StructGet(source, field);
        }
        public StructGet {
            // the type its source's struct proves; where it proves none (a lambda parameter of an unknown struct), the
            // builder's: the type of the column the field read replaces
            TypeFact proven = SqlTyping.structGetType(source, field);
            type = proven instanceof TypeFact.Unknown && type != null ? type : proven;
        }

        public StructGet(SqlExpr source, String field) {
            this(source, field, SqlTyping.UNKNOWN);
        }
    }

    /** A function application by SEMANTIC vocabulary entry (see {@link SqlFn}). */
    record Call(SqlFn fn, List<SqlExpr> args, TypeFact type)
            implements SqlExpr {
        public Call {
            type = SqlTyping.callType(fn, args);
        }

        public Call(SqlFn fn, List<SqlExpr> args) {
            this(fn, args, SqlTyping.UNKNOWN);
        }

        public static Call of(SqlFn fn, SqlExpr... args) {
            return new Call(fn, List.of(args));
        }
    }

    /**
     * WHY a {@link Cast} or a {@link Case} is in the SQL (E-4 of the total-wall program, the user's cast-and-case rule,
     * ruled 2026-11-12, docs/LEAN_PRODUCT_SQL_DESIGN_2026_11_12.md §5.8). Every one traces to the user's own Pure call
     * or to a NAMED product rule that keeps the answer typed and the same on every database; anything else is a
     * defect. The node that makes it names the reason: there is no constructor without one, and the census
     * ({@code leansql.CastCaseCensusTest}) pins the counts per reason and dialect, shrink-only. {@code code} is its
     * spelling in a plan ({@code executionplan.MirJson}).
     */
    enum Reason {
        /** The user's own Pure call: {@code cast}, {@code to*}, {@code parse*}, {@code if}, {@code match}. */
        USER("user"),
        /** The type the plan DECLARES for a value: a literal's, a NULL's, a parameter's, a store column's, a load's. */
        DECLARED("declared"),
        /** The mapping read's conformance: the engine's decode-side coercion (the engine-text channel elides it). */
        CONFORM("conform"),
        /** A Pure operator's semantics, the same on every database: a floored mod, an integer division, a scale kept,
         *  a date's arithmetic, an instance's equality, a window's frame. */
        OPERATOR("operator"),
        /** A value carried and read back: a list, JSON, tagged or graph carrier's encoding. */
        CARRIER("carrier"),
        /** Pure's printed text of a value: its canon, a Float's spelling, {@code toRepresentation}, a result's text. */
        PRINT("print"),
        /** A raise's carrier: the condition a raise is written under (D's). */
        RAISE("raise"),
        /** A database's own requirement, made by its dialect: an argument type its function needs, its encoding. */
        DIALECT("dialect"),
        /** The test road's verdict statement (the judges'; never a product query's). */
        JUDGE("judge"),
        /** The test road's verdict statement where a compared value carries a digit of a second past the microsecond
         *  (a literal's, read from the plan: VerdictSql.nanos): the judge's instant read to the nanosecond, refused by
         *  name where the database holds no such instant (register S399; S181 and the user's rule of 2026-11-22). */
        JUDGE_NANOS("judge_nanos"),
        /** A value's text AS THE DATABASE WRITES IT, asked for as that: legend-engine's {@code cast(%s as varchar)}
         *  inside a store query, legend-engine's own functions ({@code floatTextOfTheDatabase} and its kind, L4;
         *  the user's ruling of 2026-11-29 on decision D10 of the edition program's step 8: "why can't we just do a
         *  cheap format on each database that matches what engine does?"). The plain cast on every dialect: none
         *  writes its own text for it ({@code AnsiSqlRenderer.databaseText}). Never the product's: the product's
         *  text of a value is one spelling a type (AGENTS.md, the text rule). */
        DATABASE_TEXT("database_text"),
        /** A fused verdict row's UNUSED slot (E-5c; 2026-11-15, ClickHouse's round 53): another member's column, held
         *  by this member's row as a placeholder of that column's type and never read. A NULL where the database can
         *  hold one; the type's own default where it cannot (ClickHouse's Map and Tuple). */
        SLOT("slot");

        private final String code;

        Reason(String code) {
            this.code = code;
        }

        /** Its spelling in a plan. */
        public String code() {
            return code;
        }

        /** The reason a plan spells {@code code}; an unknown spelling is refused by name. */
        public static Reason of(String code) {
            for (Reason r : values()) {
                if (r.code.equals(code)) {
                    return r;
                }
            }
            throw new IllegalArgumentException("no cast-or-case reason is spelled '" + code + "'");
        }
    }

    /** {@code CASE WHEN ... THEN ... [WHEN ...] ELSE ... END}. */
    /** {@code otherwise} null = no ELSE branch (SQL semantics: NULL). {@code reason}: why it is in the SQL. */
    record Case(List<When> whens, @com.legend.base.Nullable SqlExpr otherwise, Reason reason,
            TypeFact type) implements SqlExpr {
        public Case {
            java.util.Objects.requireNonNull(reason, "a CASE without a reason (E-4)");
            type = SqlTyping.caseType(whens, otherwise);
        }

        public Case(List<When> whens,
                @com.legend.base.Nullable SqlExpr otherwise, Reason reason) {
            this(whens, otherwise, reason, SqlTyping.UNKNOWN);
        }

        public record When(SqlExpr condition, SqlExpr then) {
        }
    }

    /** {@code EXISTS (subquery)} &mdash; Boolean-composable association predicate. */
    record Exists(SqlQuery subquery, TypeFact type)
            implements SqlExpr {
        public Exists {
            type = SqlTyping.T_BOOLEAN;
        }

        public Exists(SqlQuery subquery) {
            this(subquery, SqlTyping.UNKNOWN);
        }
    }

    /** {@code value IN (subquery)} &mdash; relation::in: the searched column is
     *  a single-column subquery (its nulls dropped inside it by the lowering, so
     *  the predicate is two-valued, the Pure body's answer). */
    record InSubquery(SqlExpr value, SqlQuery subquery, TypeFact type)
            implements SqlExpr {
        public InSubquery {
            type = SqlTyping.T_BOOLEAN;
        }

        public InSubquery(SqlExpr value, SqlQuery subquery) {
            this(value, subquery, SqlTyping.UNKNOWN);
        }
    }

    /** The CHECKED envelope's defects (dataQuality Checked<T>): the
     *  object's own defect list plus its checked children's, each child's
     *  defects HOISTED with the engine's RelativePathNode prefix — the
     *  path's hops before the last with a null index, the last carrying
     *  the element's 0-based index for a to-many child, null for a to-one.
     *  A SEMANTIC node (CARRIER_REDESIGN tenet #1): list carriers spell it
     *  only in a dialect strategy (CheckedDefectsToLists on DuckDB); a
     *  dialect without list lambdas walls it. Value: a LIST of JSON. */
    record CheckedDefects(SqlExpr own, List<Hoist> hoists, TypeFact type)
            implements SqlExpr {
        /** One checked child: its envelope (per element for a to-many —
         *  a JSON array of {defects, value}; one envelope or NULL for a
         *  to-one) under {@code path} from the parent object. */
        public record Hoist(List<String> path, SqlExpr envelope, boolean toMany) {
            public Hoist {
                path = List.copyOf(path);
            }
        }

        public CheckedDefects {
            hoists = List.copyOf(hoists);
            type = SqlTyping.UNKNOWN;
        }

        public CheckedDefects(SqlExpr own, List<Hoist> hoists) {
            this(own, hoists, SqlTyping.UNKNOWN);
        }

        List<SqlExpr> childList() {
            List<SqlExpr> out = new java.util.ArrayList<>();
            out.add(own);
            hoists.forEach(h -> out.add(h.envelope()));
            return out;
        }

        CheckedDefects withChildList(List<SqlExpr> cs) {
            List<Hoist> hs = new java.util.ArrayList<>();
            for (int i = 0; i < hoists.size(); i++) {
                hs.add(new Hoist(hoists.get(i).path(), cs.get(i + 1), hoists.get(i).toMany()));
            }
            return new CheckedDefects(cs.get(0), hs);
        }
    }

    /** A checked child's VALUE read off its envelope: the element values
     *  of a to-many (a JSON array), the one value or NULL of a to-one.
     *  Semantic like {@link CheckedDefects}; the same dialect strategy
     *  spells it. */
    record CheckedChildValue(SqlExpr envelope, boolean toMany, TypeFact type)
            implements SqlExpr {
        public CheckedChildValue {
            type = SqlTyping.UNKNOWN;
        }

        public CheckedChildValue(SqlExpr envelope, boolean toMany) {
            this(envelope, toMany, SqlTyping.UNKNOWN);
        }
    }

    /** SQL's quantifier over a subquery. */
    enum Quantifier { ANY, ALL }

    /** {@code value <comparison> ANY|ALL (subquery)} &mdash; the ten quantified
     *  comparisons of relation quantification; {@code comparison} is one of the
     *  six infix comparison operators. */
    record Quantified(SqlExpr value, SqlFn comparison, Quantifier quantifier,
            SqlQuery subquery, TypeFact type) implements SqlExpr {
        public Quantified {
            type = SqlTyping.T_BOOLEAN;
        }

        public Quantified(SqlExpr value, SqlFn comparison, Quantifier quantifier, SqlQuery subquery) {
            this(value, comparison, quantifier, subquery, SqlTyping.UNKNOWN);
        }
    }

    /** A single-value subquery in scalar position. */
    record ScalarSubquery(SqlQuery subquery, TypeFact type)
            implements SqlExpr {
        public ScalarSubquery {
            type = SqlTyping.scalarSubqueryType(subquery);
        }

        public ScalarSubquery(SqlQuery subquery) {
            this(subquery, SqlTyping.UNKNOWN);
        }
    }

    /** CHECKED NARROWING over a definite list value — pure's toOne as
     * ONE semantic node with per-dialect spellings (the guard-emission
     * design, STAMP_DISCIPLINE_PROGRAM D1): execution dialects spell
     * the size guard (>1 raises pure's "Cannot cast a collection of
     * size N to multiplicity [1]", 1 yields the element, 0/NULL flows
     * the engine-noOp empty); the engine-TEXT channel renders the
     * INNER value verbatim (the engine's processNoOp view — the
     * NULLS-suppression precedent). {@code statedSize}: the list's size
     * where its typed multiplicity states one number ({@code [2]}),
     * read by the lowering from the frontend's annotation -- the raise's
     * size operand, a literal its site's record carries (stage B's B1,
     * 2026-11-20, H13 section 22); null where only the database knows
     * it (the guard counts in every case). */
    record CheckedOne(SqlExpr list, boolean scalarCarrier,
            boolean atLeastOnly, @com.legend.base.Nullable Integer statedSize,
            TypeFact type) implements SqlExpr {
        public CheckedOne {
            // toOneMany (atLeastOnly) KEEPS the collection — the value
            // is the guarded list itself, so its fact transports; only
            // the exactly-one narrowing yields the ELEMENT (§4bZ-U
            // leg 2: the egress boxing exposed the element-typed fact
            // over a list-shaped wire as a label lie)
            type = atLeastOnly ? list.type()
                    : SqlTyping.checkedOneType(list);
        }

        public CheckedOne(SqlExpr list, boolean scalarCarrier,
                boolean atLeastOnly, @com.legend.base.Nullable Integer statedSize) {
            this(list, scalarCarrier, atLeastOnly, statedSize, SqlTyping.UNKNOWN);
        }

        public CheckedOne(SqlExpr list, boolean scalarCarrier,
                boolean atLeastOnly) {
            this(list, scalarCarrier, atLeastOnly, null);
        }

        /** The original exactly-one LIST form. */
        public CheckedOne(SqlExpr list) {
            this(list, false, false);
        }

        /** This check over {@code other}, its flags and stated size kept. */
        public CheckedOne withList(SqlExpr other) {
            return new CheckedOne(other, scalarCarrier, atLeastOnly, statedSize);
        }
    }

    /** PURE-COLLECTION carrier compaction (shortcut audit §5, value
     * lane): strips SQL NULL elements from a list carrier — a pure
     * collection holds no empties, and a NULL in a value-lane carrier
     * can only MEAN an empty (values of non-variant types are never
     * carried null; a variant/Any JSON null decays to empty). SEMANTIC
     * node: the dialect renderer owns the list-function spelling
     * (carrier purity ratchet — the CheckedOne/D1 precedent). */
    record CompactList(SqlExpr list, TypeFact type)
            implements SqlExpr {
        public CompactList {
            type = list.type();   // compaction is carrier-preserving
        }

        public CompactList(SqlExpr list) {
            this(list, SqlTyping.UNKNOWN);
        }
    }

    /**
     * A RAISE'S MESSAGE (phase D's D1.1, 2026-11-12): the kind of what a guard refuses ({@link RaiseKind}) and its
     * operands -- the values the refusal is about, typed SQL. The product's dialects write the kind's name alone, never
     * an operand (a product error is its kind and where, never the value: no text built in SQL); every door words a raise
     * after the run from its site's record (stage B's B1, 2026-11-20). Only {@link RaiseKind#USER_FAIL}'s one
     * operand, the user's own message, is the product's to write. The message argument of {@code Call(ERROR, ...)}.
     * (Its {@code asData}, a checked graph's defect text carried beside an unread kind and operands: gone 2026-11-25,
     * B2b's S7a, the user's ruling "go with A" -- the defect's sentence is a plain literal, as a violated constraint's
     * is since S3b.) No {@code where}: a raise is its kind and its operands, the facts, and its position in the query (the user's
     * ruling of 2026-11-15, "its kind and where it happened in the query", held by the operands and the position;
     * stage B's BE, 2026-11-21: until then a fixed text beside the operands, which repeated them or was prose).
     */
    record RaiseText(RaiseKind kind, List<SqlExpr> operands) implements SqlExpr {
        public RaiseText {
            java.util.Objects.requireNonNull(kind, "a raise's kind");
            operands = List.copyOf(operands);
        }

        /** A raise of {@code kind} placed by one fixed fact composed at planning, its one operand -- a bound, a
         *  native's name; never a computed value (the D part 1 audit's S4, 2026-11-15). */
        public static RaiseText placed(RaiseKind kind, String fact) {
            return new RaiseText(kind, List.of(new StringLit(fact)));
        }

        @Override
        public TypeFact type() {
            return SqlTyping.T_VARCHAR;
        }
    }

    /**
     * A value whose Pure kind the database decides among statically-kinded candidates: a mixed Number's or Date's
     * {@code max}, {@code min}, {@code greatest}, {@code least} or {@code mode}
     * (docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a, 2026-10-23). {@code tag} is the 1-based position of the winning
     * candidate; {@code comparable} the winner on the channel the candidates were compared on (a DOUBLE, a
     * TIMESTAMP); each candidate its Pure kind, the SQL slot that holds it exactly and its value. No dialect renders
     * it: a query's root projects the tag and one column per slot ({@link SqlType.Tagged}; the Lowerer's egress), and
     * a rule consuming it reads the channel it needs -- a comparison the comparable, a print each candidate's own
     * text. Its type is the tagged type of its distinct slots, nullable where any candidate is.
     */
    record Tagged(SqlExpr tag, SqlExpr comparable, List<Candidate> candidates, TypeFact type) implements SqlExpr {
        public Tagged {
            candidates = List.copyOf(candidates);
            if (candidates.isEmpty()) {
                throw new IllegalArgumentException("a tagged value chooses among candidates; none were given");
            }
            type = SqlTyping.taggedType(candidates);
        }

        public Tagged(SqlExpr tag, SqlExpr comparable, List<Candidate> candidates) {
            this(tag, comparable, candidates, SqlTyping.UNKNOWN);
        }

        /** One candidate: its Pure kind, the SQL slot holding it exactly, its value (typed as the slot). */
        public record Candidate(String kind, SqlType slot, SqlExpr value) {
        }

        /** The distinct slots, in order of first appearance: the tagged type's. */
        public List<SqlType.Tagged.Slot> slots() {
            return ((SqlType.Tagged) ((TypeFact.Typed) type).type()).slots();
        }

        /** The slot index of candidate {@code i}. */
        public int slotOf(int i) {
            Candidate c = candidates.get(i);
            return slots().indexOf(new SqlType.Tagged.Slot(c.kind(), c.slot()));
        }
    }

    /**
     * A list whose elements' Pure kinds are decided per element among statically-kinded channels -- a mixed
     * collection ({@code [1, 'a', true]}, {@code [342, 5.0, -2.0]}) and what a rule builds from one (its sort, its
     * dedup, its filter): docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a's step B, the result boundary program's track
     * L (2026-10-29). Carried as PARALLEL TYPED ARRAYS indexed by POSITION: {@code tags} ({@code ARRAY<INTEGER>}, the
     * 1-based channel index at each position), {@code comparable} (at each position, the element on the channel the
     * elements compare on: the rank struct of an Any list, the number or the instant of a Number or Date list), one
     * {@link Channel} per distinct (kind, slot) holding the element of that kind in the slot's own type and NULL at
     * every other position -- and {@code positions}, {@code ARRAY<INTEGER>}: the positions that ARE the list, in the
     * list's order (a literal's {@code [1..n]}; a sort's, those ordered by the comparable; a dedup's or a filter's,
     * those kept). The arrays other than {@code positions} are never rewritten: an operation reorders or filters the
     * positions. Its type is {@code ARRAY<TAGGED<kind slot, ...>>}. The element at a position is a {@link Tagged}
     * ({@link #element}), so a rule over an element reads the channel it needs, as a mixed selection's consumers do.
     * No dialect renders it: a query's root unnests its positions into rows of a tagged value (the Lowerer's egress),
     * and a rule consuming the list reads its channels; any other consumer refuses by name until designed.
     */
    record TaggedList(SqlExpr positions, SqlExpr tags, SqlExpr comparable, List<Channel> channels,
                      @com.legend.base.Nullable SqlExpr rows, Order order, TypeFact type)
            implements SqlExpr {
        public TaggedList {
            channels = List.copyOf(channels);
            if (channels.isEmpty()) {
                throw new IllegalArgumentException("a tagged list holds its elements in channels; none were given");
            }
            java.util.Objects.requireNonNull(order, "a tagged list's order");
            type = SqlTyping.taggedListType(channels);
        }

        /** A list as built: its positions in their own order (1..n, or a subset kept in order). */
        public TaggedList(SqlExpr positions, SqlExpr tags, SqlExpr comparable, List<Channel> channels) {
            this(positions, tags, comparable, channels, null, Order.POSITION, SqlTyping.UNKNOWN);
        }

        /** The order the list's positions hold, which its root's rows are returned in -- an unnest promises no order
         *  (2026-11-03, round 18: BigQuery and MySQL returned a mixed list's elements out of order): by position
         *  (a list as built, kept by a dedup or a filter), by comparable (a sort; ties by position, a stable sort's),
         *  each either way (a reverse). */
        public enum Order {
            POSITION, POSITION_DESC, COMPARABLE, COMPARABLE_DESC,
            /** By comparable, then by the number's TYPE where two equal numbers are of two types (Integer, Float,
             *  Decimal), then by position: lite's own order of a mixed list (the equality rule's run-time reading;
             *  the edition program's step 6, slice 6.2). {@link #COMPARABLE} keeps equal numbers in the written
             *  order, as a stable sort does. */
            COMPARABLE_THEN_TYPE, COMPARABLE_THEN_TYPE_DESC;

            /** The order of the list reversed. */
            public Order reversed() {
                return switch (this) {
                    case POSITION -> POSITION_DESC;
                    case POSITION_DESC -> POSITION;
                    case COMPARABLE -> COMPARABLE_DESC;
                    case COMPARABLE_DESC -> COMPARABLE;
                    case COMPARABLE_THEN_TYPE -> COMPARABLE_THEN_TYPE_DESC;
                    case COMPARABLE_THEN_TYPE_DESC -> COMPARABLE_THEN_TYPE;
                };
            }
        }

        /** The same list in another order. */
        public TaggedList withOrder(Order newOrder) {
            return new TaggedList(positions, tags, comparable, channels, rows, newOrder, SqlTyping.UNKNOWN);
        }

        /** A list whose arrays are aggregated from {@code rows}: a {@link ScalarSubquery} over its CELLS, one row per
         *  element in the list's order ({@link #ROW_POSITION} 1..n, {@link #ROW_TAG} the channel index,
         *  {@link #ROW_CHANNEL} each channel's value), so a root reads the rows themselves and every array is an
         *  aggregate over them (the row-major flatten of a relation, track L, 2026-10-29). A child like any other
         *  to the rewriters (the children contract); its reader refuses what is not a subquery. */
        public TaggedList(SqlExpr positions, SqlExpr tags, SqlExpr comparable, List<Channel> channels,
                          SqlExpr rows) {
            this(positions, tags, comparable, channels, rows, Order.POSITION, SqlTyping.UNKNOWN);
        }

        /** The cells relation's columns ({@link #rows}): the element's position, its tag, its comparable, its
         *  channel {@code k}'s value. */
        public static final String ROW_POSITION = "__pos";
        public static final String ROW_TAG = "__tag";
        public static final String ROW_COMPARABLE = "__cmp";

        public static String ROW_CHANNEL(int k) {
            return "__ch" + k;
        }

        /** Whether the positions are {@code 1..n} in the list's own order: a literal list as built, or a list over
         *  its rows; false for a list whose positions were reordered or filtered (a sort, a dedup). */
        public boolean identityPositions() {
            if (rows != null) {
                return true;
            }
            if (!(positions instanceof ArrayLit ps)) {
                return false;
            }
            for (int i = 0; i < ps.elements().size(); i++) {
                if (!(ps.elements().get(i) instanceof IntLit p) || p.value() != i + 1) {
                    return false;
                }
            }
            return true;
        }

        /** One channel: the Pure kind it holds, the SQL slot holding it exactly, its values ({@code ARRAY<slot>},
         *  one per position, NULL where the element is of another kind). */
        public record Channel(String kind, SqlType slot, SqlExpr values) {
        }

        /** The channels' (kind, slot) pairs: the tagged element type's slots, in channel order. */
        public List<SqlType.Tagged.Slot> slots() {
            List<SqlType.Tagged.Slot> out = new java.util.ArrayList<>(channels.size());
            for (Channel ch : channels) {
                out.add(new SqlType.Tagged.Slot(ch.kind(), ch.slot()));
            }
            return out;
        }

        /** The tag at {@code position}: a position the list holds, read by {@link SqlFn#LIST_AT} (each array and the
         *  position written once: nested positions multiplied the general read's copies, 2026-11-03). */
        public SqlExpr tagAt(SqlExpr position) {
            return Call.of(SqlFn.LIST_AT, tags, position);
        }

        /** The comparable at {@code position}. */
        public SqlExpr comparableAt(SqlExpr position) {
            return Call.of(SqlFn.LIST_AT, comparable, position);
        }

        /** Channel {@code k}'s value at {@code position}. */
        public SqlExpr channelAt(int k, SqlExpr position) {
            return Call.of(SqlFn.LIST_AT, channels.get(k).values(), position);
        }

        /** The element at {@code position}: a tagged value whose tag is the channel index there, whose comparable
         *  is the comparable there, and whose candidates are each channel's value there. */
        public Tagged element(SqlExpr position) {
            List<Tagged.Candidate> candidates = new java.util.ArrayList<>(channels.size());
            for (int k = 0; k < channels.size(); k++) {
                Channel ch = channels.get(k);
                candidates.add(new Tagged.Candidate(ch.kind(), ch.slot(), channelAt(k, position)));
            }
            return new Tagged(tagAt(position), comparableAt(position), candidates);
        }

        /** The same list over other positions (its rows, if any, no longer describe the order: dropped). */
        public TaggedList withPositions(SqlExpr newPositions) {
            return new TaggedList(newPositions, tags, comparable, channels, null, order, SqlTyping.UNKNOWN);
        }

        /** The list's elements where every array is a literal and the positions are {@code 1..n} in order (a
         *  literal collection as built): each position's (kind, slot, value), else null. */
        public @com.legend.base.Nullable List<Tagged.Candidate> literalElements() {
            if (!(positions instanceof ArrayLit ps) || !(tags instanceof ArrayLit ts)) {
                return null;
            }
            List<ArrayLit> values = new java.util.ArrayList<>(channels.size());
            for (Channel ch : channels) {
                SqlExpr v = ch.values() instanceof Cast c ? c.value() : ch.values();
                if (!(v instanceof ArrayLit a)) {
                    return null;
                }
                values.add(a);
            }
            List<Tagged.Candidate> out = new java.util.ArrayList<>(ps.elements().size());
            for (int i = 0; i < ps.elements().size(); i++) {
                if (!(ps.elements().get(i) instanceof IntLit p) || p.value() != i + 1
                        || !(ts.elements().get(i) instanceof IntLit t)) {
                    return null;
                }
                int k = (int) t.value() - 1;
                Channel ch = channels.get(k);
                out.add(new Tagged.Candidate(ch.kind(), ch.slot(), values.get(k).elements().get(i)));
            }
            return out;
        }
    }

    /**
     * {@code json_object(k1, v1, k2, v2, ...)} &mdash; the graph-serialize
     * envelope's per-row object. {@code kv} alternates string-literal keys
     * with value expressions.
     */
    record JsonObject(List<SqlExpr> kv, TypeFact type)
            implements SqlExpr {
        public JsonObject {
            type = SqlTyping.T_JSON;
        }

        public JsonObject(List<SqlExpr> kv) {
            this(kv, SqlTyping.UNKNOWN);
        }
    }

    /**
     * {@code json_array(e1, e2, ...)} &mdash; a JSON ARRAY of the given
     * values, each keeping its own JSON kind (strings quoted, numbers
     * bare): the result-envelope's cell rows, column lists and activity
     * lists (a semantic node — the dialect spells the constructor).
     */
    record JsonArray(List<SqlExpr> elements, TypeFact type)
            implements SqlExpr {
        public JsonArray {
            elements = List.copyOf(elements);
            type = SqlTyping.T_JSON;
        }

        public JsonArray(List<SqlExpr> elements) {
            this(elements, SqlTyping.UNKNOWN);
        }
    }

    /**
     * {@code coalesce(json_group_array(x), '[]')} &mdash; the SNAPSHOT
     * aggregation of an envelope: all rows into one JSON-array value; an
     * empty rowset is the EMPTY ARRAY, never SQL NULL.
     */
    record JsonArrayAgg(SqlExpr value, List<Key> orderKeys,
            TypeFact type) implements SqlExpr {
        public JsonArrayAgg {
            orderKeys = orderKeys == null ? List.of() : List.copyOf(orderKeys);
            type = SqlTyping.T_JSON;
        }

        public JsonArrayAgg(SqlExpr value, List<Key> orderKeys) {
            this(value, orderKeys, SqlTyping.UNKNOWN);
        }

        /** Unordered aggregation (scan order — the pre-determinism shape). */
        public JsonArrayAgg(SqlExpr value) {
            this(value, List.of());
        }

        /** One ordered-agg key: union WITNESS keys render DESC (the
         * TRUE-first contract), pk determinism keys ASC. */
        public record Key(SqlExpr expr, boolean desc) {
        }
    }

    /**
     * {@code fn(...) OVER (PARTITION BY ... ORDER BY ... frame)}. Any
     * {@link SqlAgg} kind is legal here &mdash; this is the ONLY position that
     * admits the window-only kinds.
     */
    /** {@code frame} null = no explicit frame clause (dialect default). */
    record WindowCall(SqlAgg fn, List<SqlExpr> partitionBy, List<SqlSelect.SortKey> orderBy,
                      @com.legend.base.Nullable Frame frame,
                      TypeFact type) implements SqlExpr {
        public WindowCall {
            type = SqlTyping.windowType(fn);
        }

        public WindowCall(SqlAgg fn, List<SqlExpr> partitionBy,
                List<SqlSelect.SortKey> orderBy,
                @com.legend.base.Nullable Frame frame) {
            this(fn, partitionBy, orderBy, frame, SqlTyping.UNKNOWN);
        }

        /**
         * {@code ROWS|RANGE BETWEEN <from> AND <to>}. {@code checked}: the window is written inside the check of its
         * computed bounds ({@code ComputedPreceding}, {@code ComputedFollowing}) -- set by the renderer that writes the
         * check around it, so the check is written once (docs/TS_LIBRARY_DEFINES_THE_LANGUAGE_2026_10_31.md §3a).
         */
        public record Frame(Kind kind, Bound from, Bound to, boolean checked) {
            public enum Kind { ROWS, RANGE }

            public Frame(Kind kind, Bound from, Bound to) {
                this(kind, from, to, false);
            }

            /** Whether a bound is an offset the database computes. */
            public boolean computed() {
                return from instanceof Bound.ComputedPreceding || from instanceof Bound.ComputedFollowing
                        || to instanceof Bound.ComputedPreceding || to instanceof Bound.ComputedFollowing;
            }

            /** This frame, written inside the check of its computed bounds. */
            public Frame asChecked() {
                return new Frame(kind, from, to, true);
            }

            /** The offsets the database computes, from then to. */
            public java.util.List<SqlExpr> offsets() {
                java.util.List<SqlExpr> out = new java.util.ArrayList<>(2);
                offset(from, out);
                offset(to, out);
                return out;
            }

            /** This frame with its computed offsets replaced, in order, by {@code values}. */
            public Frame withOffsets(java.util.List<SqlExpr> values) {
                int[] i = {0};
                java.util.function.UnaryOperator<Bound> next = b -> switch (b) {
                    case Bound.ComputedPreceding c -> new Bound.ComputedPreceding(values.get(i[0]++));
                    case Bound.ComputedFollowing c -> new Bound.ComputedFollowing(values.get(i[0]++));
                    case Bound.UnboundedPreceding u -> b;
                    case Bound.Preceding p -> b;
                    case Bound.CurrentRow c -> b;
                    case Bound.Following f -> b;
                    case Bound.UnboundedFollowing u -> b;
                    case Bound.IntervalPreceding p -> b;
                    case Bound.IntervalFollowing f -> b;
                };
                Bound f = next.apply(from);
                Bound t = next.apply(to);
                return new Frame(kind, f, t, checked);
            }

            private static void offset(Bound b, java.util.List<SqlExpr> out) {
                if (b instanceof Bound.ComputedPreceding c) {
                    out.add(c.offset());
                } else if (b instanceof Bound.ComputedFollowing c) {
                    out.add(c.offset());
                }
            }

            public sealed interface Bound {
                record UnboundedPreceding() implements Bound {
                }

                record Preceding(Offset offset) implements Bound {
                    /** The bound of offset {@code n} (an integer, a float or a decimal, as the program wrote it). */
                    public static Preceding of(Number n) {
                        return new Preceding(Offset.of(n));
                    }

                    /** The offset as the number it is. */
                    public Number n() {
                        return offset.value();
                    }
                }

                record CurrentRow() implements Bound {
                }

                record Following(Offset offset) implements Bound {
                    /** The bound of offset {@code n} (an integer, a float or a decimal, as the program wrote it). */
                    public static Following of(Number n) {
                        return new Following(Offset.of(n));
                    }

                    /** The offset as the number it is. */
                    public Number n() {
                        return offset.value();
                    }
                }

                /** A ROWS or RANGE frame side's offset, the number the program wrote -- an integer, a float or a decimal
                 *  (the plan-as-data design's step 9, 2026-11-08: guard 1 at zero; an abstract {@code Number} is no type
                 *  a plan holds). */
                sealed interface Offset permits Offset.Int, Offset.Float, Offset.Dec {

                    /** The offset as the Java number it was written as. */
                    Number value();

                    /** {@code n}'s offset: refused by name for a number of another kind. */
                    static Offset of(Number n) {
                        return switch (n) {
                            case Long l -> new Int(l);
                            case Integer i -> new Int(i);
                            case Double d -> new Float(d);
                            case java.math.BigDecimal b -> new Dec(b);
                            default -> throw new IllegalArgumentException("a window frame offset is an integer, a float"
                                    + " or a decimal, not a " + n.getClass().getSimpleName());
                        };
                    }

                    /** An integer offset. */
                    record Int(long n) implements Offset {
                        @Override
                        public Number value() {
                            return n;
                        }
                    }

                    /** A float offset (a RANGE frame's). */
                    record Float(double n) implements Offset {
                        @Override
                        public Number value() {
                            return n;
                        }
                    }

                    /** A decimal offset (a RANGE frame's). */
                    record Dec(java.math.BigDecimal n) implements Offset {
                        @Override
                        public Number value() {
                            return n;
                        }
                    }
                }

                record UnboundedFollowing() implements Bound {
                }

                /** {@code INTERVAL n UNIT PRECEDING} — the _RangeInterval frame side. */
                record IntervalPreceding(long n, String unit) implements Bound {
                }

                record IntervalFollowing(long n, String unit) implements Bound {
                }

                /** {@code (offset) PRECEDING}: an offset the database computes -- a parameter, arithmetic over
                 *  constants -- written as a bound {@code -(offset)} (the typed frame's {@code Offset}). */
                record ComputedPreceding(SqlExpr offset) implements Bound {
                }

                /** {@code (offset) FOLLOWING}: an offset the database computes, written as a bound of any other
                 *  shape. */
                record ComputedFollowing(SqlExpr offset) implements Bound {
                }
            }
        }
    }

    /** A lambda for DuckDB list functions: {@code x -> body} / {@code (a, x) -> body}. */
    record Lambda(List<String> params, SqlExpr body,
            TypeFact type) implements SqlExpr {
        /** M1 leaf default — parameter typing is M2 (a lambda is not a
         * value; consumers read its BODY through the per-function
         * rules). */
        public Lambda(List<String> params, SqlExpr body) {
            this(params, body, SqlTyping.UNKNOWN);
        }

        /** ATTACHMENT-SITE param binding (M3 slice 0): rebuild a
         * single-param lambda's parameter references STAMPED as the
         * collection's element — the builder that joins a lambda to
         * its collection is the one holder of this knowledge (the
         * judge's rebind did this at consumption; this does it once,
         * at construction). Identity when the collection's element is
         * unknown, or the lambda has other than one parameter. */
        public static SqlExpr bind(SqlExpr lam, SqlExpr collection) {
            if (!(lam instanceof Lambda l) || l.params().size() != 1
                    || !(collection.type() instanceof TypeFact.Typed t
                            && t.type() instanceof SqlType.Array)) {
                return lam;
            }
            String p = l.params().get(0);
            SqlExpr body = rebindParam(l.body(), p,
                    Column.param(p, collection));
            return body == l.body() ? l
                    : new Lambda(l.params(), body, l.type());
        }

        /** By-name substitution of unqualified param reads, shadow-
         * stopped at inner lambdas re-binding the same name; walkers
         * enter through bodies (mapChildren), never subqueries. */
        private static SqlExpr rebindParam(SqlExpr e, String p, Column ref) {
            if (e instanceof Column c && c.table() == null
                    && p.equals(c.name())) {
                return ref;
            }
            if (e instanceof Lambda inner && inner.params().contains(p)) {
                return e;
            }
            return e.mapChildren(ch -> rebindParam(ch, p, ref));
        }
    }

    /**
     * {@code CAST(value AS <type>[])} — the target rides as a PURE type; the
     * SQL type name is the dialect's business. {@code array} casts to a list
     * of the target ({@code toMany}). A dialect may render a variant-access
     * value through its text-extraction idiom (DuckDB {@code ->>}) — that
     * swap is RENDERING knowledge, not IR content.
     */
    /** {@code conform} — SYNTH-CONFORMANCE PROVENANCE (T4 leg 1, the
     * typed-level seam the cast-provenance register called for): a
     * cast EMITTED by the mapping-read conformance, semantically the
     * engine's decode-side coercion. Execution dialects render it;
     * the engine-TEXT channel elides it (the goldens pin the engine's
     * own no-cast spelling — the wire-coercion precedent). User casts
     * are never conform. */
    /** {@code reason}: why it is in the SQL ({@link Reason}); {@link Reason#CONFORM} is the conformance cast. */
    record Cast(SqlExpr value, SqlType target, Reason reason,
            TypeFact type) implements SqlExpr {
        public Cast {
            java.util.Objects.requireNonNull(reason, "a CAST without a reason (E-4)");
            type = SqlTyping.castType(value, target);
        }

        public Cast(SqlExpr value, SqlType target, Reason reason) {
            this(value, target, reason, SqlTyping.UNKNOWN);
        }
    }

    /**
     * A FOLD over a collection value, in PURE conventions: the lambda's
     * parameters are {@code (element, accumulator)} — Pure's order — and the
     * dialect owns the encoding (DuckDB: {@code list_reduce} with swapped
     * params, single-item-list wrap/unwrap when {@code accIsList}; a
     * lambda-less backend: recursive CTE or a loud error).
     */
    record FoldCall(SqlExpr source, Lambda lambda, SqlExpr init, boolean accIsList,
                    boolean homogeneous, TypeFact type) implements SqlExpr {
        public FoldCall {
            type = SqlTyping.foldType(source, lambda, init, accIsList);
        }

        public FoldCall(SqlExpr source, Lambda lambda, SqlExpr init,
                boolean accIsList, boolean homogeneous) {
            this(source, lambda, init, accIsList, homogeneous,
                    SqlTyping.UNKNOWN);
        }
    }
}
