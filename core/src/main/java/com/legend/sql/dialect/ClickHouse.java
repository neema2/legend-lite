// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;

import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * The ClickHouse EXECUTION dialect (ClickHouse 25.8, its Memory engine; 2026-10-12, docs/CLOUD_BACKENDS_PCT_2026_10_11.md
 * §19). A sibling of {@link Trino} over {@link AnsiSqlRenderer}: it changes nothing the other dialects render. Every
 * spelling here was measured on the server before it was trusted.
 *
 * <p>ClickHouse has DuckDB's lists (typed {@code Array(T)}, {@code arrayMap}, {@code arrayFilter}, {@code arrayFold},
 * {@code arrayReduce}, a set-returning {@code arrayJoin}), QUALIFY, {@code SELECT * EXCEPT} and a native ASOF JOIN. What
 * differs, measured:
 * <ul>
 *   <li>its SQL semantics are SETTINGS, off by default: an outer join's missing side is its type's default (0, '')
 *       unless {@code join_use_nulls}, an aggregate over no row is 0 unless spelled {@code sumOrNull}, a bare UNION is
 *       refused unless {@code union_default_mode}. The JDBC driver speaks HTTP with no session (a
 *       {@code SET} does not outlive its statement), so every statement carries them, in its own SETTINGS clause
 *       ({@link #query}); a SETTINGS clause reaches every subquery and branch of its statement (measured);</li>
 *   <li>a value is NOT NULL unless its type is {@code Nullable(T)}: every cast names the nullable type, and a list is
 *       never NULL ({@code Nullable(Array)} is refused), so the empty collection is the empty array;</li>
 *   <li>a literal is typed by its magnitude (1 is UInt8, arithmetic widening and wrapping): an integer literal is an
 *       Int64 ({@code toInt64(1)}), a Float literal an exact Decimal (Pure's numeric charter; {@code 1.5} alone is a
 *       Float64);</li>
 *   <li>a string literal reads backslash escapes;</li>
 *   <li>{@code round} on a Float is half-even, Pure's (on a Decimal half away from zero: {@code roundBankers} there);
 *       {@code lag} and {@code lead} answer the type's default past the frame ({@code lagInFrame} of a nullable value
 *       over the whole partition answers NULL);</li>
 *   <li>no raise with a computed message ({@code throwIf} takes a constant one): a failed cast of the message's text
 *       raises it, the platform's U+001F markers around it, verbatim in the server's message.</li>
 * </ul>
 */
// not final: the compatibility edge's dialect of the same database (com.legend.edge.PureText) subclasses it, overriding
// @SpellingArm methods alone (EdgeSpellingHookTest; phase D's D1.0, 2026-11-12; noted 2026-11-15, the D part 1 audit)
public class ClickHouse extends AnsiSqlRenderer {

    @Override
    protected String product() {
        return "ClickHouse";
    }

    /** {@inheritDoc} -- ClickHouse: one assert's statement (up to ~45K characters, measured) parses well
     *  under its AST limit; 1.3M characters fused passed neither the limit nor, raised, the memory (10-12 GB). */
    @Override
    public int statementCharacterBudget() {
        return 100_000;
    }

    /** The settings every statement carries: SQL's NULLs for an outer join's missing side, a bare UNION distinct, a cast
     *  keeping its value's NULL, the zone UTC (the platform's naive-UTC contract). An aggregate's NULL over no row is
     *  each aggregate's own {@code OrNull} form ({@link #reducerIn}): {@code aggregate_functions_null_for_empty}
     *  makes {@code groupArray} a NULLABLE array, which ClickHouse refuses (measured). And a CASE's branch runs only
     *  where its guard holds: the planner's merge of a subquery's expressions into its reader's drops that (a guarded
     *  raise read through an outer {@code if} raised on every row, measured on 25.8), so the merge is off; and so is
     *  the plan's push-down of a filter below a join, which runs a WHERE's guarded branch where the WHERE's own AND
     *  would not (W9, 2026-11-06: a #TS answer's FILTER of dates after latest - 3y, a WHERE over a join once SelectMerge
     *  lifted it there, raised its date guard on four of the timeseries documents' examples; with the push-down off
     *  each answers as without the merge). And a count of a value is never read from its column's null map: the
     *  rewrite that does so ({@code optimize_functions_to_subcolumns}, {@code count(x)} as {@code sum(not(x.null))})
     *  lost the column under a window over a join ("Not found column __table2.close.null in block", measured
     *  2026-11-07 on the gallery's replay: {@code count(close[symbol = 'SPX'], all)}), so it is off. And a join is
     *  planned by the join step 25.8 planned it by: 26.3's new logical join step ran a CASE's guarded raise its guard
     *  held back once its select was a side of a hash join (the PCT's channel B verdict of {@code
     *  testExtendLeadAdjustDerivedOffset} and {@code testProjectExtendNestedIfLeadAdjust}: a lead's date adjusted, its
     *  date guard raised in the join of the expected and actual cells, each side answering alone; measured 2026-11-09
     *  on 26.3.60.2 with {@code clickhouse local}, the lane round on PR #81). */
    static final String SETTINGS = "SETTINGS join_use_nulls = 1, union_default_mode = 'DISTINCT',"
            + " cast_keep_nullable = 1, session_timezone = 'UTC', query_plan_merge_expressions = 0,"
            + " query_plan_filter_push_down = 0, optimize_functions_to_subcolumns = 0,"
            + " query_plan_use_new_logical_join_step = 0";

    /** The setting of correlated subqueries, experimental on 25.8 and ON by default there (measured 2026-10-13): a
     *  correlated EXISTS answers false for an outer row whose correlated column is NULL, whatever the filter (o.v IS
     *  NULL OR true is false for a NULL o.v). So a statement holds one only where every conjunct of its filter is
     *  null-rejecting ({@link #expr}: an EXISTS, IN written as EXISTS, and a quantified comparison), and carries the
     *  setting on; every other statement carries it off, so a correlated subquery written anywhere else is refused by
     *  the server rather than answered wrong (PR #34's review: the default had made that claim false). */
    static final String CORRELATED = ", allow_experimental_correlated_subqueries = 1";
    static final String UNCORRELATED = ", allow_experimental_correlated_subqueries = 0";

    /** A statement that holds a recursion ({@code WITH RECURSIVE}) lifts ClickHouse's depth of one, 1,000 steps by
     *  default ({@code TOO_DEEP_RECURSION} at a 5,040-step one, measured 2026-12-11), to a ceiling past any line's rows
     *  (the #TS library's ewmaRecursive takes a step a value; TS_SCALE's longest lines are 98,280 minute bars):
     *  docs/designs/2026-12-11-ts-exponential-averages-recursive.md. Past it, ClickHouse's own error. */
    static final String RECURSION_DEPTH = ", max_recursive_cte_evaluation_depth = 100000000";

    /** Whether the statement being written holds a recursion ({@link #RECURSION_DEPTH}). */
    private final boolean[] recursion = {false};

    /** Numbers each raise this dialect writes ({@link #error}): no two of a statement are one expression. */
    private final int[] raises = {0};

    /** How deep the writer is in {@link #query}: the root query (depth 0 on entry) writes the SETTINGS clause. */
    private final int[] nesting = {0};

    /** Whether the root statement being written holds a correlated subquery, each checked ({@link #CORRELATED}):
     *  an EXISTS, IN written as EXISTS, or a quantified comparison. */
    private final boolean[] correlatedExists = {false};

    /** How deep the writer is in a lambda's body ({@link #lambda}): there ClickHouse evaluates every branch of a CASE
     *  for every element, short-circuit evaluation or not (measured with {@code clickhouse local} 26.3.60.2, the warm
     *  lane's round of 2026-11-20, with short_circuit_function_evaluation = force_enable), so a branch's raise is
     *  written with its own guard ({@link #raiseGuards}). */
    private final int[] lambdas = {0};

    /** Inside a lambda's body, the conditions under which each CASE branch being written is the one taken, innermost
     *  first: the branch's own condition true, and every earlier condition of its CASE not true ({@link #caseExpr});
     *  a CASE this dialect writes as text pushes its own ({@link #guardedError}). A raise written there raises only
     *  where all hold ({@link #error}). */
    private final java.util.ArrayDeque<SqlWriter.Piece> raiseGuards = new java.util.ArrayDeque<>();

    /** ClickHouse (2026-10-12, docs/CLOUD_BACKENDS_PCT_2026_10_11.md §19): double quotes (case-sensitive names). The
     *  {@code ClickHouse} dialect quotes every identifier, so this list decides no spelling there. */
    public static final Lexicon LEXICON = new Lexicon('"', Set.of(
            "all", "and", "any", "array", "as", "asc", "asof", "between", "by", "case", "cast", "cross", "desc",
            "distinct", "else", "end", "except", "exists", "false", "final", "format", "from", "full", "global",
            "group", "having", "in", "inner", "interval", "into", "is", "join", "left", "like", "limit", "not", "null",
            "offset", "on", "or", "order", "outer", "prewhere", "qualify", "right", "sample", "select", "settings",
            "then", "true", "union", "using", "when", "where", "window", "with"));

    /** ClickHouse (2026-10-12): typed native arrays with lambdas -- the strategies stand aside; FULL OUTER, the
     *  as-of join and QUALIFY are native. */
    public static final CarrierStrategies.Caps CAPS = new CarrierStrategies.Caps(true, true, true, true);

    public ClickHouse() {
        super(LEXICON);
    }

    @Override
    protected boolean spellsErf() {
        return true;
    }

    // ==================================================================
    // Session and structure
    // ==================================================================

    /** {@inheritDoc} 9: a literal of a digit past the microsecond is a {@code DateTime64(9)} ({@link #timestampLit}),
     *  which keeps all nine (round 34, 2026-11-11, the user's rule "refuse if the db cannot handle": ClickHouse can;
     *  measured on 25.8: arithmetic, a time zone, a comparison and a mixed if keep nine; until then 6, and nine PCT tests
     *  refused here). */
    @Override
    protected int literalFractionDigits() {
        return 9;
    }

    /** {@inheritDoc} The payload bound as one parameter, split by the database (the JSON pass, 2026-11-11; until then
     *  the statement's own rows: ClickHouse keeps a TEMPORARY table only in an HTTP session, which the plan cannot name,
     *  probes/ClickHouseDataTable.java.txt). Its driver writes the parameter into the statement's text, bounded by the
     *  connection's {@code max_query_size} (256 KiB by default), a setting the database enforces (its refusal reaches
     *  the caller). */
    @Override
    public SqlSource deliver(SqlDialect.DataPayload payload) {
        return payload.bound();
    }

    /** A {@code data:} payload bound as one parameter, split here (the JSON pass, 2026-11-11, measured on 25.8:
     *  probes/ClickHouseDelivery2.java.txt, 100,000 records in 390 ms at a 16 MiB {@code max_query_size}): each
     *  element its raw JSON text, a frame's record its place as its index from 0 (the payload's order); an empty array
     *  no row. */
    @Override
    protected SqlWriter sourceUrl(SqlWriter writer, SqlSource.SourceUrl u) {
        if (!u.url().startsWith("data:")) {
            return super.sourceUrl(writer, u);
        }
        writer.append("SELECT legend_elements[legend_index] AS ").append(aliasIdent(payloadColumn(u).name()));
        if (u.placed()) {
            com.legend.sql.OutputCol place = placeColumn(u);
            writer.append(", CAST(legend_index - 1 AS ").append(castTypeName(place.type())).append(") AS ")
                    .append(aliasIdent(place.name()));
        }
        writer.append(" FROM (SELECT JSONExtractArrayRaw(");
        return bindPayload(writer, u).append(") AS legend_elements) ARRAY JOIN arrayEnumerate(legend_elements) AS"
                + " legend_index");
    }

    /** {@inheritDoc} 9: its DateTime64(9) keeps nanoseconds (ruling 7, 2026-12-05). */
    @Override
    public int finestTimestampDigits() {
        return 9;
    }

    /** {@inheritDoc} 0: its {@code TIMESTAMP} column is a {@code DateTime}, of whole seconds (S181, A7, 2026-11-10). */
    @Override
    public int timestampColumnDigits() {
        return 0;
    }

    @Override
    public @com.legend.base.Nullable RaiseReadBack raiseReadBack() {
        return null;   // its errors carry a raise's text
    }

    @Override
    public @com.legend.base.Nullable DatabaseSettings databaseSettings() {
        return null;   // none the database must have that a session statement cannot set
    }

    /** This database's name for each scalar type, a refusal where it has none (the dialect program's Phase 1,
     *  2026-10-13: an exhaustive switch, so a new scalar type asks this dialect too). */
    @Override
    protected String scalarTypeName(com.legend.sql.SqlType.Scalar s) {
        return switch (s) {
            case BOOLEAN -> "Nullable(Bool)";
            case INTEGER -> "Nullable(Int32)";
            case BIGINT -> "Nullable(Int64)";
            case HUGEINT -> "Nullable(Int128)";
            case DOUBLE -> "Nullable(Float64)";
            case VARCHAR, JSON, TEMPORAL_TEXT -> "Nullable(String)";
            case DATE -> "Nullable(Date32)";
            case TIMESTAMP, TIMESTAMPTZ -> "Nullable(DateTime64(6, 'UTC'))";
            // ClickHouse's Time type is experimental (25.6, behind a setting): no time of day here yet
            case TIME -> throw new DialectCapability("a time of day: ClickHouse's Time type is experimental");
            case DECIMAL_TEXT -> 
                    throw new IllegalStateException(s + " cast reached a dialect without " + s + " support");
        };
    }

    /** No session: the driver speaks HTTP, statement by statement; the settings ride each statement. */
    @Override
    public List<String> sessionSetup() {
        return List.of();
    }

    /** No native PIVOT: a static pivot is a grouped CASE aggregation, its values discovered first. */
    // the probe plan's facts (2026-10-20): ClickHouse: no transactions across statements; no column limit documented
    @Override
    public KeysSnapshot keysSnapshot() {
        return KeysSnapshot.NONE;
    }

    @Override
    public @com.legend.base.Nullable Integer resultColumnLimit() {
        return null;
    }

    @Override
    public boolean needsStaticPivot() {
        return true;
    }

    /** Native lists (the carrier strategies stand aside); a static pivot as a grouped CASE aggregation; the substring
     *  start clamp; averages delivered as DOUBLE; a constant GROUP BY or ORDER BY key as a typed expression; the root's
     *  DECIMAL(p,s) and HUGEINT columns cast to their declared types (a quantile is a Float64 here). QUALIFY, the star
     *  exclusion and the as-of join are native. */
    @Override
    protected List<com.legend.sql.SqlRewriter> passes() {
        return List.of(new UncorrelatableExistsAsJoins(), new CarrierStrategies(CAPS), new PivotAsGroupBy(),
                new OuterJoinResidualsAsMatches(),
                new ExplosionMarkers.LateralUnnestAsMarker(), new ExplosionMarkers.StarOverExplosionUnwrapped(),
                new ArrayJoinColumnsNamed(), new CheckedDefectsToLists(), new SubstringClamp(),
                new AggregatesDeliverDouble(java.util.Set.of(SqlAgg.Fn.AVG)),
                // a select over one subselect merged into it where the answer is kept, and a chain of windowed levels
                // laid out again, each value once (W9, 2026-11-06, as on the other dialects: the timeseries documents'
                // 26 runnable examples the same answers, most 2-8x faster -- guide-14 22.8 -> 3.6 s, spec-14 23.0 ->
                // 3.9 s -- with the filter push-down off, SETTINGS)
                new SelectMerge(java.util.function.UnaryOperator.identity(), SelectMerge.IN_PLACE), new SelectLayers(java.util.function.UnaryOperator.identity()), new ConstantKeysAsExpressions(), new RootNumericTypes());
    }

    /**
     * A lateral explosion MARKER (ExplosionMarkers; ClickHouse has no LATERAL join) is an {@code ARRAY JOIN} of its
     * lists ({@code LEFT ARRAY JOIN} keeping an empty list's row, its columns NULL), each exploded column named
     * {@code "alias.column"}, which a reference {@code "alias"."column"} reads (measured; a star names them,
     * {@link ArrayJoinColumnsNamed}). Several lists are padded with
     * NULL to the longest: ARRAY JOIN aligns lists of one size only.
     */
    @Override
    protected SqlWriter source(SqlWriter writer, com.legend.sql.SqlSource src, int depth) {
        if (src instanceof com.legend.sql.SqlSource.Join j && j.right() instanceof com.legend.sql.SqlSource.Subselect sub
                && ExplosionMarkers.isMarker(sub.inner())
                && (j.kind() == com.legend.sql.SqlSource.Join.Kind.CROSS_LATERAL
                        || j.kind() == com.legend.sql.SqlSource.Join.Kind.LEFT_LATERAL)) {
            if (j.on() != null && !(j.on() instanceof SqlExpr.BoolLit b && b.value())) {
                throw new DialectCapability("a lateral explosion with a join condition reached ClickHouse");
            }
            List<SqlSelect.Projection> ps = ((SqlSelect) sub.inner()).projections();
            List<SqlExpr> lists = ps.stream().map(p -> ((SqlExpr.Call) p.expr()).args().get(0)).toList();
            source(writer, j.left(), depth);
            nl(writer, depth).append(j.kind() == com.legend.sql.SqlSource.Join.Kind.LEFT_LATERAL ? "LEFT ARRAY JOIN "
                    : "ARRAY JOIN ");
            SqlWriter.Piece n = w -> w.append("greatest(").join(lists, ", ",
                    (v, l) -> v.append("length(").piece(list(l)).append(")")).append(")");
            for (int i = 0; i < ps.size(); i++) {
                SqlExpr l = lists.get(i);
                writer.append(i > 0 ? ", " : "");
                if (lists.size() == 1) {
                    writer.piece(exploded(l, ps.get(i)));
                } else {
                    writer.append("arrayResize(arrayMap(\"__z\" -> toNullable(\"__z\"), ")
                            .piece(exploded(l, ps.get(i))).append("), ").piece(n).append(", NULL)");
                }
                writer.append(" AS ").append(aliasIdent(sub.alias() + "." + ExplosionMarkers.markerColumn(ps.get(i))));
            }
            return writer;
        }
        // an as-of join whose ON is its inequality alone: ClickHouse's ASOF needs an equality besides it, so it gets one
        // that always holds where the inequality can -- each operand's hash times zero (a NULL operand matches nothing
        // either way); a constant key would be folded away, and "needs at least one equi-join column" (measured 25.8)
        if (src instanceof com.legend.sql.SqlSource.Join j && j.kind() == com.legend.sql.SqlSource.Join.Kind.ASOF_LEFT
                && j.on() != null && !conjuncts(j.on()).stream().anyMatch(c -> c instanceof SqlExpr.Call call
                        && call.fn() == SqlFn.EQUAL)) {
            // the inequality whose operands read the two sides, where there is one (an operand of one side only would
            // make the hash key constant on both, which the server refuses)
            SqlExpr.Call ineq = conjuncts(j.on()).stream()
                    .filter(c -> c instanceof SqlExpr.Call call && (call.fn() == SqlFn.LESS
                            || call.fn() == SqlFn.LESS_EQUAL || call.fn() == SqlFn.GREATER
                            || call.fn() == SqlFn.GREATER_EQUAL))
                    .map(SqlExpr.Call.class::cast)
                    .sorted(java.util.Comparator.comparingInt(c -> TablesRead.of(c.args().get(0)).isEmpty()
                            || TablesRead.of(c.args().get(1)).isEmpty()
                            || TablesRead.of(c.args().get(0)).equals(TablesRead.of(c.args().get(1))) ? 1 : 0))
                    .findFirst()
                    .orElseThrow(() -> new DialectCapability("an as-of join with neither an equality nor an"
                            + " inequality reached ClickHouse"));
            source(writer, j.left(), depth);
            nl(writer, depth).append(asOfJoinClause()).append(" ");
            source(writer, j.right(), depth);
            return writer.append(" ON cityHash64(").expr(ineq.args().get(0), 0).append(") * 0 = cityHash64(")
                    .expr(ineq.args().get(1), 0).append(") * 0 AND ").expr(j.on(), 0);
        }
        // an outer join whose ON reads one side only ("cannot determine join keys", measured 25.8; an inner one is
        // filtered, and left alone) is keyed by an equality that holds exactly where the condition does: if(cond, 0, 1)
        // against the other side's column hashed times zero (never NULL, so every row of that side takes part); a NULL
        // condition matches nothing, as SQL's ON
        if (src instanceof com.legend.sql.SqlSource.Join j && j.on() != null
                && (j.kind() == com.legend.sql.SqlSource.Join.Kind.LEFT
                        || j.kind() == com.legend.sql.SqlSource.Join.Kind.RIGHT
                        || j.kind() == com.legend.sql.SqlSource.Join.Kind.FULL)
                && !(j.on() instanceof SqlExpr.BoolLit)) {
            java.util.Set<String> lefts = new java.util.HashSet<>();
            java.util.Set<String> rights = new java.util.HashSet<>();
            aliasesOf(j.left(), lefts);
            aliasesOf(j.right(), rights);
            SqlExpr on = j.on();
            java.util.Set<String> read = TablesRead.of(on);
            boolean leftOnly = !read.isEmpty() && lefts.containsAll(read);
            boolean rightOnly = !read.isEmpty() && rights.containsAll(read);
            if (leftOnly || rightOnly) {
                SqlExpr other = anyColumnOf(leftOnly ? j.right() : j.left());
                SqlWriter.Piece cond = w -> w.append("if(").expr(on, 0).append(", 0, 1)");
                SqlWriter.Piece zero = w -> w.append("coalesce(cityHash64(").expr(other, 0).append("), 0) * 0");
                source(writer, j.left(), depth);
                nl(writer, depth).append(joinKeyword(j.kind())).append(" ");
                source(writer, j.right(), depth);
                return writer.append(" ON ").piece(leftOnly ? cond : zero).append(" = ").piece(leftOnly ? zero : cond);
            }
        }
        // a lateral subquery that only FILTERS its source by the row before it is that source joined on the filter: its
        // correlated conjuncts move to the ON, each inner column read as the subquery's own output of it (ClickHouse
        // has no LATERAL, and its correlated subqueries refuse a sort, measured 25.8); any other lateral is refused
        if (src instanceof com.legend.sql.SqlSource.Join j && (j.kind() == com.legend.sql.SqlSource.Join.Kind.CROSS_LATERAL
                || j.kind() == com.legend.sql.SqlSource.Join.Kind.LEFT_LATERAL)
                && j.right() instanceof com.legend.sql.SqlSource.Subselect sub
                && sub.inner() instanceof SqlSelect s && s.where() != null && filterOnly(s)) {
            java.util.Set<String> inner = new java.util.HashSet<>();
            aliasesOf(s.from(), inner);
            List<SqlExpr> local = new ArrayList<>();
            List<SqlExpr> correlated = new ArrayList<>();
            for (SqlExpr c : conjuncts(s.where())) {
                (TablesRead.of(c).stream().allMatch(inner::contains) ? local : correlated).add(c);
            }
            // its own columns only: an aggregate or a window would be over the source before the filter, and a
            // projection reading the row before is no column of the source
            boolean columns = s.projections().stream().allMatch(p -> p.expr() instanceof SqlExpr.Column c
                    && (c.table() == null || inner.contains(c.table())));
            if (!correlated.isEmpty() && columns) {
                java.util.Map<String, String> outputOf = new java.util.HashMap<>();
                if (s.projections().isEmpty() && inner.size() == 1) {
                    // SELECT * over one source: each of its columns is output under its own name
                    String only = inner.iterator().next();
                    s.outputs().forEach(o -> outputOf.putIfAbsent(only + "." + o.name(), o.name()));
                }
                for (SqlSelect.Projection p : s.projections()) {
                    if (p.expr() instanceof SqlExpr.Column c && c.table() != null) {
                        String name = p.alias() != null ? p.alias()
                                : java.util.Objects.requireNonNull(p.out(), "a projection's output").name();
                        outputOf.putIfAbsent(c.table() + "." + c.name(), name);
                    }
                }
                InnerAsOutput rename = new InnerAsOutput(inner, outputOf, sub.alias());
                List<SqlExpr> on = new ArrayList<>(correlated.stream().map(rename::of).toList());
                if (j.on() != null && !(j.on() instanceof SqlExpr.BoolLit b && b.value())) {
                    on.add(j.on());
                }
                SqlSelect filtered = s.withWhere(local.isEmpty() ? null
                        : local.size() == 1 ? local.get(0) : new SqlExpr.Call(SqlFn.AND, local));
                source(writer, j.left(), depth);
                nl(writer, depth).append(j.kind() == com.legend.sql.SqlSource.Join.Kind.LEFT_LATERAL
                        ? "LEFT OUTER JOIN " : "INNER JOIN ");
                subselectSource(writer, new com.legend.sql.SqlSource.Subselect(filtered, sub.alias(), sub.frameName()),
                        depth);
                return writer.append(" ON ").expr(on.size() == 1 ? on.get(0) : new SqlExpr.Call(SqlFn.AND, on), 0);
            }
        }
        // a null-safe equality between a join's two sides (OuterJoinResidualsAsMatches' re-join) is a join key only as
        // isNotDistinctFrom, which ClickHouse takes in a JOIN's ON alone (its coalesce spelling is a residual filter,
        // and an outer join needs a key: measured 25.8)
        if (src instanceof com.legend.sql.SqlSource.Join j && j.on() != null
                && (j.kind() == com.legend.sql.SqlSource.Join.Kind.INNER
                        || j.kind() == com.legend.sql.SqlSource.Join.Kind.LEFT)
                && conjuncts(j.on()).stream().allMatch(c -> c instanceof SqlExpr.Call call
                        && (call.fn() == SqlFn.NULL_SAFE_EQUAL || call.fn() == SqlFn.EQUAL))
                && conjuncts(j.on()).stream().anyMatch(c -> ((SqlExpr.Call) c).fn() == SqlFn.NULL_SAFE_EQUAL)) {
            source(writer, j.left(), depth);
            nl(writer, depth).append(joinKeyword(j.kind())).append(" ");
            source(writer, j.right(), depth);
            writer.append(" ON ");
            List<SqlExpr> keys = conjuncts(j.on());
            for (int i = 0; i < keys.size(); i++) {
                SqlExpr.Call key = (SqlExpr.Call) keys.get(i);
                writer.append(i > 0 ? " AND " : "");
                if (key.fn() == SqlFn.NULL_SAFE_EQUAL) {
                    writer.append("isNotDistinctFrom(").expr(key.args().get(0), 0).append(", ")
                            .expr(key.args().get(1), 0).append(")");
                } else {
                    writer.append("(").expr(key, 0).append(")");
                }
            }
            return writer;
        }
        if (src instanceof com.legend.sql.SqlSource.Join j && (j.kind() == com.legend.sql.SqlSource.Join.Kind.CROSS_LATERAL
                || j.kind() == com.legend.sql.SqlSource.Join.Kind.LEFT_LATERAL)) {
            throw new DialectCapability("a LATERAL join reached ClickHouse, which has none (a source correlated with"
                    + " the one before it)");
        }
        return super.source(writer, src, depth);
    }

    /**
     * ClickHouse's {@code *} does not include an ARRAY JOIN's columns (measured), so a select over a lateral explosion
     * names them after its star, each labeled with its own name: an enclosing select reads {@code "_pct0"."key"}. (Within
     * the select an exploded column is {@code "t1.key"}, which {@code "t1"."key"} reads, {@link #source}: two
     * explosions in one select may name their columns alike.)
     *
     * <p>The star itself is spelled in the join's order: a star over each source that is not an explosion, and each
     * explosion's columns in its place (round 37, 2026-11-12). A star over the whole FROM means every source's columns,
     * the explosions' included, once the root's columns are labeled ({@code AnsiSqlRenderer#labeled}, 0276a473e), which
     * named an exploded column twice ({@code testVariantMapColumn_values_LateralFlatten}: 4 columns for 3); and an
     * explosion's columns written after every source's star answered a source joined after it out of the plan's order
     * (the B close's audit, SHOULD-FIX 2: rows are read by position).
     */
    static final class ArrayJoinColumnsNamed extends com.legend.sql.SqlRewriter {
        @Override
        protected SqlQuery select(SqlSelect s) {
            java.util.Map<String, List<SqlSelect.Projection>> named = new java.util.LinkedHashMap<>();
            markerAliases(s.from(), named);
            if (named.isEmpty()) {
                return s;
            }
            named.replaceAll((alias, ps) -> ps.stream().map(p -> new SqlSelect.Projection(
                    SqlExpr.Column.derived(alias, ExplosionMarkers.markerColumn(p)), ExplosionMarkers.markerColumn(p),
                    p.out())).toList());
            List<SqlSelect.Projection> inOrder = new ArrayList<>();
            inJoinOrder(s.from(), named, inOrder);
            List<SqlSelect.Projection> ps = new ArrayList<>();
            if (s.projections().isEmpty()) {
                ps.addAll(inOrder);
            }
            for (SqlSelect.Projection p : s.projections()) {
                if (p.expr() instanceof SqlExpr.Star st && st.table() != null && named.containsKey(st.table())) {
                    ps.addAll(named.get(st.table()));
                } else if (p.expr() instanceof SqlExpr.Star st && st.table() == null) {
                    ps.addAll(inOrder);
                } else if (p.expr() instanceof SqlExpr.StarExcept se) {
                    throw new DialectCapability("a star exclusion over a lateral explosion reached ClickHouse: " + se);
                } else {
                    ps.add(p);
                }
            }
            return new SqlSelect(ps, s.distinct(), s.from(), s.where(), s.groupBy(), s.having(), s.qualify(),
                    s.orderBy(), s.limit(), s.offset(), s.outputs());
        }

        private static void markerAliases(SqlSource src, java.util.Map<String, List<SqlSelect.Projection>> into) {
            if (src instanceof SqlSource.Join j) {
                markerAliases(j.left(), into);
                if (explodes(j)) {
                    into.put(j.right().alias(), ((SqlSelect) ((SqlSource.Subselect) j.right()).inner()).projections());
                } else {
                    markerAliases(j.right(), into);
                }
            }
        }

        /** {@code src}'s columns in the join's order: a star over each source that is not an explosion, each
         *  explosion's named columns ({@code named}, by its alias) in its place. */
        private static void inJoinOrder(SqlSource src, java.util.Map<String, List<SqlSelect.Projection>> named,
                List<SqlSelect.Projection> into) {
            if (src instanceof SqlSource.Join j) {
                inJoinOrder(j.left(), named, into);
                if (explodes(j)) {
                    into.addAll(named.get(j.right().alias()));
                } else {
                    inJoinOrder(j.right(), named, into);
                }
                return;
            }
            if (src instanceof SqlSource.Dual) {
                return;
            }
            if (src.alias() == null) {
                throw new DialectCapability("a source with no alias beside a lateral explosion reached ClickHouse: " + src);
            }
            into.add(new SqlSelect.Projection(new SqlExpr.Star(src.alias()), null, null));
        }

        /** Whether {@code j}'s right side is a lateral explosion marker, written as an ARRAY JOIN. */
        private static boolean explodes(SqlSource.Join j) {
            return j.right() instanceof SqlSource.Subselect sub && ExplosionMarkers.isMarker(sub.inner())
                    && (j.kind() == SqlSource.Join.Kind.CROSS_LATERAL || j.kind() == SqlSource.Join.Kind.LEFT_LATERAL);
        }
    }

    /** The root statement closes with its SETTINGS clause (the writer's one statement). */
    @Override
    protected SqlWriter query(SqlWriter writer, SqlQuery q, int depth) {
        boolean root = nesting[0] == 0;
        if (root) {
            correlatedExists[0] = false;
            recursion[0] = false;
        }
        if (q instanceof com.legend.sql.SqlWith w && w.recursive()) {
            recursion[0] = true;
        }
        nesting[0]++;
        try {
            super.query(writer, q, depth);
        } finally {
            nesting[0]--;
        }
        return root ? nl(writer, 0).append(SETTINGS + (correlatedExists[0] ? CORRELATED : UNCORRELATED)
                + (recursion[0] ? RECURSION_DEPTH : "")) : writer;
    }

    @Override
    protected boolean supportsQualify() {
        return true;
    }

    @Override
    protected SqlWriter appendQualify(SqlWriter writer, SqlSelect s, int depth) {
        return nl(writer, depth).append("QUALIFY ").expr(java.util.Objects.requireNonNull(s.qualify(), "qualify"), 0);
    }

    @Override
    protected String starExceptKeyword() {
        return "EXCEPT";
    }

    /** An inline table: the {@code values} table function, its structure the columns' nullable types (ClickHouse has
     *  no {@code VALUES ... AS t(cols)}; a UNION ALL of selects would not keep the rows' order, measured). */
    @Override
    protected SqlWriter valuesSource(SqlWriter writer, com.legend.sql.SqlSource.Values v) {
        if (v.outputs().size() != v.columns().size()) {
            throw new DialectCapability("a VALUES source without a declared type per column reached ClickHouse");
        }
        StringBuilder structure = new StringBuilder();
        for (int i = 0; i < v.columns().size(); i++) {
            structure.append(i > 0 ? ", " : "").append('`').append(v.columns().get(i).replace("`", "\\`"))
                    .append("` ").append(castTypeName(valuesType(v, i)));
        }
        writer.append("values(").append(stringLit(structure.toString()));
        for (List<SqlExpr> row : v.rows()) {
            writer.append(", (").list(row).append(")");
        }
        return writer.append(") AS ").append(aliasIdent(v.alias()));
    }

    /** A VALUES column's type, declared here (DuckDB's VALUES types a column by its rows): a Decimal widened to its
     *  literals' largest scale (a Number column is labeled DECIMAL(38,0) and holds 101.101, which the declared type
     *  would truncate, measured). */
    private static SqlType valuesType(com.legend.sql.SqlSource.Values v, int column) {
        SqlType t = v.outputs().get(column).type();
        if (!(t instanceof SqlType.Decimal d)) {
            return t;
        }
        int scale = d.scale();
        for (List<SqlExpr> row : v.rows()) {
            if (typeOf(row.get(column)) instanceof SqlType.Decimal cell) {
                scale = Math.max(scale, cell.scale());
            }
        }
        return scale == d.scale() ? t : new SqlType.Decimal(38, scale);
    }

    @Override
    protected String rowOrderColumn() {
        throw new DialectCapability("row order reached ClickHouse, which has no row-order column");
    }

    /** A select that only filters its source: no grouping, ordering, limit, distinct or window qualification. */
    private static boolean filterOnly(SqlSelect s) {
        return s.groupBy().isEmpty() && s.having() == null && s.qualify() == null && s.orderBy().isEmpty()
                && s.limit() == null && s.offset() == null
                && !(s instanceof SqlSelect(var ps, boolean distinct, var f, var w, var g, var h, var q, var o, var l,
                        var off, var outs) && distinct);
    }

    /** A column {@code src} defines (its first output; a join's from its left side). */
    private static SqlExpr anyColumnOf(com.legend.sql.SqlSource src) {
        return switch (src) {
            case com.legend.sql.SqlSource.Join j -> anyColumnOf(j.left());
            case com.legend.sql.SqlSource.Values v -> SqlExpr.Column.derived(v.alias(), v.columns().get(0));
            case com.legend.sql.SqlSource.Subselect s when !s.inner().outputs().isEmpty() ->
                    SqlExpr.Column.of(s.alias(), s.inner().outputs().get(0));
            case com.legend.sql.SqlSource.Table t when !t.outputs().isEmpty() ->
                    SqlExpr.Column.of(t.alias(), t.outputs().get(0));
            default -> throw new DialectCapability("a join reading one side only, to a "
                    + src.getClass().getSimpleName() + " of undeclared columns, reached ClickHouse");
        };
    }

    /** Does {@code s} read a column of a source it does not define (a correlated subquery)? */
    private static boolean correlated(SqlSelect s) {
        java.util.Set<String> own = new java.util.HashSet<>();
        aliasesOf(s.from(), own);
        java.util.Set<String> read = new java.util.HashSet<>();
        if (s.where() != null) {
            read.addAll(TablesRead.of(s.where()));
        }
        s.projections().forEach(p -> read.addAll(TablesRead.of(p.expr())));
        return !own.containsAll(read);
    }

    private static final java.util.Set<SqlFn> COMPARISONS = java.util.Set.of(SqlFn.EQUAL, SqlFn.NOT_EQUAL,
            SqlFn.LESS, SqlFn.LESS_EQUAL, SqlFn.GREATER, SqlFn.GREATER_EQUAL);

    /** Whether {@code e} is NULL wherever an outer column it reads is: it reads none ({@code own} are the subquery's
     *  sources), it is that column, or it compares two such operands. */
    private static boolean nullRejecting(SqlExpr e, java.util.Set<String> own) {
        if (own.containsAll(TablesRead.of(e)) || e instanceof SqlExpr.Column) {
            return true;
        }
        return e instanceof SqlExpr.Call c && c.args().size() == 2 && COMPARISONS.contains(c.fn())
                && c.args().stream().allMatch(a -> own.containsAll(TablesRead.of(a)) || a instanceof SqlExpr.Column);
    }

    /** Whether a correlated subquery's answer is right here ({@link #CORRELATED}): it has a filter, and each of its
     *  conjuncts is null-rejecting, so an outer row with a NULL correlated column matches no row, which is what the
     *  server answers for it. */
    private static boolean correlatedRight(SqlSelect s) {
        java.util.Set<String> own = new java.util.HashSet<>();
        aliasesOf(s.from(), own);
        return s.where() != null && conjuncts(s.where()).stream().allMatch(x -> nullRejecting(x, own));
    }

    /** A correlated EXISTS ClickHouse would answer wrong (its filter reads the outer row other than as a comparison's
     *  operand: {@link #CORRELATED}) written as a join to the distinct keys, before every other pass (the edge audit's
     *  J19, 2026-11-18, register S367: the product writes the EXISTS, the leanest SQL with the same answer, and this
     *  dialect decomposes the one it cannot correlate -- AGENTS.md invariant 3). Every other EXISTS is kept. */
    private static final class UncorrelatableExistsAsJoins extends com.legend.sql.SqlRewriter {
        private final java.util.concurrent.atomic.AtomicInteger keys = new java.util.concurrent.atomic.AtomicInteger();

        @Override
        protected com.legend.sql.SqlQuery select(SqlSelect s) {
            return com.legend.sql.ExistsJoins.rewrite(s, () -> "__ej" + keys.incrementAndGet(),
                    ex -> ex.subquery() instanceof SqlSelect q && correlated(q) && !correlatedRight(q));
        }
    }

    /** EXISTS a row of {@code s} under its filter {@code w} and {@code cond} (none: {@code w} alone). */
    private static SqlExpr someRow(SqlSelect s, SqlExpr w, @com.legend.base.Nullable SqlExpr cond) {
        return new SqlExpr.Exists(s.withWhere(cond == null ? w : new SqlExpr.Call(SqlFn.AND, List.of(w, cond)))
                .withProjections(List.of(new SqlSelect.Projection(new SqlExpr.IntLit(1), "__one", null))));
    }

    /** EXISTS. Over a select of constants it answers 0 where its filter keeps a row (ClickHouse 25.8, measured:
     *  EXISTS (SELECT 1 FROM numbers(5) WHERE number > 3) is 0, with the column selected 1): the rows' own columns are
     *  selected instead. */
    private SqlWriter exists(SqlWriter writer, SqlExpr.Exists ex, int parentPrec) {
        if (ex.subquery() instanceof SqlSelect q && q.groupBy().isEmpty() && q.having() == null && !q.distinct()
                && !(q.from() instanceof com.legend.sql.SqlSource.Dual) && !q.projections().isEmpty()
                && q.projections().stream().allMatch(p -> p.expr() instanceof SqlExpr.IntLit
                        || p.expr() instanceof SqlExpr.BoolLit)) {
            writer.append("EXISTS (");
            inline(writer, new SqlSelect(List.of(), false, q.from(), q.where(), q.groupBy(), q.having(), q.qualify(),
                    q.orderBy(), q.limit(), q.offset(), List.of()));
            return writer.append(")");
        }
        return super.expr(writer, ex, parentPrec);
    }

    /** The aliases {@code src} defines: each side of a join, else its own. */
    private static void aliasesOf(com.legend.sql.SqlSource src, java.util.Set<String> into) {
        if (src instanceof com.legend.sql.SqlSource.Join j) {
            aliasesOf(j.left(), into);
            aliasesOf(j.right(), into);
        } else {
            into.add(src.alias());
        }
    }

    /** The table aliases an expression's columns read (an unqualified column reads none). */
    private static final class TablesRead extends com.legend.sql.SqlRewriter {
        private final java.util.Set<String> tables = new java.util.HashSet<>();

        static java.util.Set<String> of(SqlExpr e) {
            TablesRead r = new TablesRead();
            r.rewriteExpr(e);
            return r.tables;
        }

        @Override
        protected SqlExpr expr(SqlExpr e) {
            if (e instanceof SqlExpr.Column c && c.table() != null) {
                tables.add(c.table());
            }
            return e;
        }
    }

    /** An inner column read as the lateral subquery's own output of it; an inner column it does not output is
     *  refused (the join could not read it). */
    private static final class InnerAsOutput extends com.legend.sql.SqlRewriter {
        private final java.util.Set<String> inner;
        private final java.util.Map<String, String> outputOf;
        private final String alias;

        InnerAsOutput(java.util.Set<String> inner, java.util.Map<String, String> outputOf, String alias) {
            this.inner = inner;
            this.outputOf = outputOf;
            this.alias = alias;
        }

        SqlExpr of(SqlExpr e) {
            return rewriteExpr(e);
        }

        @Override
        protected SqlExpr expr(SqlExpr e) {
            if (e instanceof SqlExpr.Column c && c.table() != null && inner.contains(c.table())) {
                String out = outputOf.get(c.table() + "." + c.name());
                if (out == null) {
                    throw new DialectCapability("a lateral filter on a column its subquery does not output reached"
                            + " ClickHouse, which has no LATERAL: " + c.table() + "." + c.name());
                }
                return c.type() instanceof com.legend.sql.TypeFact.Typed t
                        ? SqlExpr.Column.of(alias, out, t.type(), t.nullable(), com.legend.sql.OutputCol.Origin.DERIVED)
                        : SqlExpr.Column.derived(alias, out);
            }
            return e;
        }
    }

    /** {@code e}'s conjuncts: an AND's operands, each flattened; any other expression is its own one. */
    private static List<SqlExpr> conjuncts(SqlExpr e) {
        if (e instanceof SqlExpr.Call c && c.fn() == SqlFn.AND) {
            List<SqlExpr> out = new ArrayList<>();
            c.args().forEach(x -> out.addAll(conjuncts(x)));
            return out;
        }
        return List.of(e);
    }

    /** ClickHouse's own as-of join: the ON's equalities and its one inequality, the right side's key on its right. */
    @Override
    protected String asOfJoinClause() {
        return "ASOF LEFT JOIN";
    }

    @Override
    protected SqlWriter pivotSource(SqlWriter writer, com.legend.sql.SqlSource.Pivot p, int depth) {
        throw new IllegalStateException("a pivot reached ClickHouse's writer: PivotAsGroupBy writes it as a grouped"
                + " aggregation (a dynamic pivot is discovered first)");
    }

    // ==================================================================
    // Lexical: identifiers, literals, types
    // ==================================================================

    /** Every identifier quoted (ClickHouse's are case-sensitive); a double-quoted declaration is its inner name,
     *  re-escaped as ClickHouse reads it (its doubled quotes the name's quotes). */
    @Override
    protected String ident(String name) {
        if (quotedIdentifier(name, '"')) {
            return delimited(name.substring(1, name.length() - 1).replace("\"\"", "\""));
        }
        return delimited(name);
    }

    /** ClickHouse's lexer reads a backslash escape inside a quoted identifier as inside a string (measured, the
     *  pinned build: {@code "a\""} is the identifier {@code a"}, and what follows it the statement's code): a backslash
     *  and the quote each escaped by a backslash (the user's ruling of 2026-11-13; until then only the quote was
     *  doubled, and a name ending {@code \} or holding {@code \"} broke out). */
    @Override
    protected String delimitedBody(String name) {
        return name.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    /** A backslash and a quote escaped by a backslash: a string literal reads backslash escapes (measured). */
    @Override
    protected String stringLit(String value) {
        StringBuilder sb = new StringBuilder("'");
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '\'' -> sb.append("\\'");
                case '\u0000' -> sb.append("\\0");
                default -> sb.append(c);
            }
        }
        return sb.append('\'').toString();
    }

    @Override
    protected String dateLit(String iso) {
        return "toDate32('" + inRange(iso) + "')";
    }

    @Override
    protected String timeLit(String iso) {
        throw new DialectCapability("a time of day: ClickHouse's Time type is experimental");
    }

    private static final java.util.regex.Pattern YEAR = java.util.regex.Pattern.compile("^(-?\\d+)-");

    /** A date's text, refused outside ClickHouse's dates (Date32 and DateTime64 hold 1900 to 2299; a date past either
     *  end is clamped to it, silently, measured). */
    private static String inRange(String iso) {
        java.util.regex.Matcher m = YEAR.matcher(iso);
        if (!m.find()) {
            throw new IllegalStateException("a date literal with no year reached ClickHouse: " + iso);
        }
        int year = Integer.parseInt(m.group(1));
        if (year < 1900 || year > 2299) {
            throw new DialectCapability("the date " + iso + " reached ClickHouse, whose dates are 1900 to 2299 (it"
                    + " clamps a date past either end)");
        }
        return iso;
    }

    /** A Date and a DateTime parameter are lite's own literal's type, a naive UTC {@code DateTime64(6, 'UTC')}, bound
     *  as its text to six digits (the user's ruling, 2026-11-10, "Okay on click": S179). ClickHouse's date-time types
     *  hold 1900 to 2299 and clamp a value outside it in silence (measured: 9999-12-31 reads 2299-12-31), so the
     *  placeholder ({@link #placeholder}) refuses one in the database, as the literal refuses one at planning
     *  ({@link #inRange}). A number is bound bare. */
    @Override
    protected @com.legend.base.Nullable ParameterType parameterType(com.legend.sql.DeclaredKind kind) {
        return switch (kind) {
            case FLOAT, DECIMAL, NUMBER -> null;
            case DATE, DATE_TIME -> new ParameterType("Nullable(DateTime64(6, 'UTC'))",
                    new RenderedStatement.AsText(6));
        };
    }

    /** {@inheritDoc} A Date or DateTime parameter's text read in range or raised by the dialect's error arm
     *  ({@link #error}, the literal's message): {@code CASE WHEN ? IS NULL THEN NULL WHEN toInt32(substring(?, 1, 4))
     *  NOT BETWEEN 1900 AND 2299 THEN CAST(<raise> AS ...) WHEN <a digit past the sixth> THEN CAST(<raise> AS ...)
     *  ELSE toDateTime64(substring(?, 1, 26), 6, 'UTC') END}, the value bound at each of its places. The year first
     *  (the A delta audit's note 8, 2026-11-11): a year outside the range is refused as one, and inside it the text is
     *  fixed-width ('uuuu-MM-dd HH:mm:ss.SSSSSSSSS', a date's 'uuuu-MM-dd'), so its digits past the sixth are its text from
     *  the 27th character and the kept ones its first 26 (the delta audit's MUST-FIX 1: read without the zeros past the
     *  sixth). Measured with {@code clickhouse local} 2026-11-10: 2024, 1900-01-01 and 2299-12-31 23:59:59.999999 read
     *  as the literal reads them; 9999-12-31 and 1800-01-01 raise. */
    @Override
    protected SqlWriter placeholder(SqlWriter writer, SqlExpr.PlanParam p) {
        com.legend.sql.DeclaredKind declared = p.declared();
        if (declared != com.legend.sql.DeclaredKind.DATE && declared != com.legend.sql.DeclaredKind.DATE_TIME) {
            return super.placeholder(writer, p);
        }
        ParameterType type = java.util.Objects.requireNonNull(parameterType(declared), "a date's placeholder type");
        RenderedStatement.AsText asText = java.util.Objects.requireNonNull(type.asText(), "a date bound as its text");
        // a value of a digit past the six kept raises too (S181, A7: never cut). In a lambda each raise carries the
        // condition its branch is taken on (guardedError: a CASE there evaluates every branch); a NULL parameter makes
        // both conditions NULL, which raises neither
        SqlWriter.Piece yearOutside = w -> w.append("toInt32(substring(").bind(textBind(p, asText))
                .append(", 1, 4)) NOT BETWEEN 1900 AND 2299");
        SqlWriter.Piece fractionPast = w -> w.append("substring(").bind(textBind(p, asText))
                .append(", 27) NOT IN ('', '000')");
        return writer.append("CASE WHEN ").bind(textBind(p, asText)).append(" IS NULL THEN NULL WHEN ")
                .piece(yearOutside).append(" THEN CAST(")
                .piece(x -> guardedError(x, raised(com.legend.sql.RaiseKind.DATE_OUTSIDE_YEARS, "1900", "2299", "ClickHouse"), yearOutside))
                .append(" AS " + type.name() + ") WHEN ").piece(fractionPast).append(" THEN CAST(")
                .piece(x -> guardedError(x, SqlExpr.Call.of(SqlFn.ERROR,
                        // the kind, the parameter's name, the database, the digits kept (the BE audit 4's M1,
                        // 2026-11-21: its name was held by the where alone until the where went)
                        new SqlExpr.RaiseText(com.legend.sql.RaiseKind.PARAMETER_FRACTION_NOT_KEPT, java.util.List.of(
                                new SqlExpr.StringLit("DateTime"), new SqlExpr.StringLit(p.name()),
                                new SqlExpr.StringLit("ClickHouse"), new SqlExpr.IntLit(6)))),
                        w -> w.append("NOT coalesce(").piece(yearOutside).append(", false) AND ").piece(fractionPast)))
                .append(" AS " + type.name() + ") ELSE toDateTime64(substring(")
                .bind(textBind(p, asText)).append(", 1, 26), 6, 'UTC') END");
    }

    /** A naive UTC date-time of six digits, or of nine where it has a digit past the microsecond (round 34,
     *  2026-11-11: a {@code DateTime64(9)} keeps them; measured on 25.8); a {@code T} is a space. A nine-digit one holds
     *  only 1900-01-01 to 2262-04-11 23:47:16.854775807 (measured: past it, a DECIMAL_OVERFLOW), so one later is refused
     *  by name. */
    @Override
    protected String timestampLit(String iso) {
        String text = iso.replaceFirst("T", " ");
        int dot = text.lastIndexOf('.');
        String fraction = dot < 0 ? "" : text.substring(dot + 1).replaceAll("\\D.*$", "");
        boolean nanos = fraction.length() > 6 && !fraction.substring(6).matches("0*");
        if (!nanos && fraction.length() > 6) {
            // zeros past the microsecond are no digit of the value: a six-digit literal, written so
            text = text.substring(0, dot + 7) + text.substring(dot + 1 + fraction.length());
        }
        String spelled = inRange(text);
        if (nanos && spelled.compareTo("2262-04-11 23:47:16.854775807") > 0) {
            throw new DialectCapability("the date-time " + iso + " has a digit past the microsecond, which ClickHouse's"
                    + " DateTime64(9) keeps only until 2262-04-11 23:47:16.854775807: refused, never cut (S181)");
        }
        return "toDateTime64('" + spelled + "', " + (nanos ? 9 : 6) + ", 'UTC')";
    }

    /** NUMERIC CHARTER Rule 1: a Float literal is an exact Decimal of its own digits ({@code 1.5} alone is a Float64
     *  here); NaN and the infinities are Float64. */
    @Override
    public com.legend.sql.SqlExpr.FloatLit.Kind floatLiteralKind() {
        // S20's DOUBLE literal waits on this lane's measurement (an F-row of the edge program, 2026-11-17): the DECIMAL
        // of its digits, written below
        return com.legend.sql.SqlExpr.FloatLit.Kind.DECIMAL;
    }

    @Override
    protected String decimalFloatLiteral(double v) {
        // a negative zero keeps its sign, cast from its text (the orchestrator's round 56, 2026-11-15: the digits'
        // BigDecimal has no -0, so -0.0 was written 0.0)
        if (v == 0.0 && Double.doubleToRawLongBits(v) != 0L) {
            return "toFloat64('-0.0')";
        }
        if (Double.isNaN(v)) {
            return "nan";
        }
        if (Double.isInfinite(v)) {
            return v > 0 ? "inf" : "-inf";
        }
        java.math.BigDecimal plain = com.legend.sql.SqlTyping.floatDecimal(v);
        // an extreme magnitude is the NUMBER in exponent form, never its text parsed: ClickHouse's parse of a text is
        // its fast one, a last digit off for some values (measured 2026-11-26 on 26.3 with clickhouse local, the lane
        // on the next batch: toFloat64('1.3421E-8') is 1.3421000000000002e-8, the literal 1.3421e-8 exact)
        return plain != null ? decimal(plain) : "toFloat64(" + Double.toString(v).replace('E', 'e') + ")";
    }

    /** {@code CAST('d' AS Decimal(p, s))} for its own precision and scale (at most 76 digits). */
    private static String decimal(java.math.BigDecimal d) {
        int scale = Math.max(d.scale(), 0);
        int precision = Math.max(d.precision(), scale + 1);
        if (precision > 76) {
            throw new DialectCapability("a decimal literal of " + precision + " digits reached ClickHouse, whose"
                    + " Decimal holds 76");
        }
        return "CAST('" + d.toPlainString() + "' AS Decimal(" + precision + ", " + scale + "))";
    }

    @Override
    protected String hugeIntLiteral(java.math.BigDecimal v) {
        return "toInt128('" + v.toPlainString() + "')";
    }

    @Override
    protected String arrayTypeName(String element) {
        return "Array(" + element + ")";
    }

    /** A map's key is never nullable ({@code Map(Nullable(String), ...)} is refused). */
    @Override
    protected String mapTypeName(String key, String value) {
        return "Map(" + notNullable(key) + ", " + value + ")";
    }

    /** A Tuple; a field that is itself a struct is its {@code Variant}, which holds NULL (an absent instance: a Tuple
     *  is never NULL, measured) and is read through {@link #structGet}. */
    @Override
    protected String structTypeName(com.legend.sql.SqlType.Struct st) {
        List<java.util.Map.Entry<String, String>> fields = structFields(st);
        StringBuilder sb = new StringBuilder("Tuple(");
        for (int i = 0; i < fields.size(); i++) {
            sb.append(i > 0 ? ", " : "").append(fields.get(i).getKey()).append(" ")
                    .append(fieldTypeName(fields.get(i).getValue()));
        }
        return sb.append(")").toString();
    }

    /** A struct field's spelled type: a Tuple's is its Variant, anything else itself. */
    private static String fieldTypeName(String type) {
        return type.startsWith("Tuple(") ? "Variant(" + type + ")" : type;
    }

    private static String notNullable(String type) {
        return type.startsWith("Nullable(") && type.endsWith(")") ? type.substring(9, type.length() - 1) : type;
    }

    /** Alias-less projections label EXPLICITLY from the declared output: ClickHouse labels an expression by its
     *  text. */
    @Override
    protected @com.legend.base.Nullable String implicitLabel(SqlSelect.Projection p) {
        return p.out() != null ? aliasIdent(p.out().name()) : super.implicitLabel(p);
    }

    /** A projection whose declared slot is a Boolean is a Bool (a function's truth is a UInt8 here, measured); one
     *  that can only be NULL, or a raise, is its slot's nullable type. */
    @Override
    protected SqlWriter projection(SqlWriter writer, SqlSelect.Projection p) {
        if (p.out() != null && (p.out().type() == SqlType.Scalar.BOOLEAN && !(p.expr() instanceof SqlExpr.Column)
                || p.expr().type() instanceof com.legend.sql.TypeFact.Bottom || isRaise(p.expr())
                || p.expr() instanceof SqlExpr.NullLit && !(p.out().type() instanceof SqlType.Array))) {
            if (unnestOfUntypedEmpty(p.expr()) && !(p.out().type() instanceof SqlType.Array)) {
                // the empty list of no type, unnested, has no row, and its cast to a Tuple (never NULL) is refused on
                // its type ("Cannot convert NULL to a non-nullable type", measured): the slot type's empty list
                writer.append("arrayJoin(CAST([] AS " + arrayTypeName(castTypeName(p.out().type())) + "))");
            } else {
                writer.append("CAST(").expr(p.expr(), 0).append(" AS ").append(castTypeName(p.out().type()))
                        .append(")");
            }
            String label = p.alias() != null ? aliasIdent(p.alias()) : implicitLabel(p);
            return label == null ? writer : writer.append(" AS ").append(label);
        }
        return super.projection(writer, p);
    }

    private static boolean isRaise(SqlExpr e) {
        return e instanceof SqlExpr.Call c && c.fn() == SqlFn.ERROR;
    }

    /** A branch that IS the raise is cast to the CASE's own type (the raise is an Int64, which a CASE of another type
     *  refuses); and the branches share a type as a list's members do ({@link #unified}: a Float literal, a Decimal by
     *  its digits, beside a computed Float64 is its Float64 -- "There is no supertype for types Decimal(2, 1), Float64"
     *  otherwise, measured on four of the timeseries documents' examples in ClickHouse 25.8, W9 2026-11-06). */
    @Override
    protected SqlWriter caseExpr(SqlWriter writer, SqlExpr.Case c) {
        SqlType slot = typeOf(c);
        List<SqlExpr> members = new ArrayList<>();
        c.whens().forEach(w -> members.add(w.then()));
        if (c.otherwise() != null) {
            members.add(c.otherwise());
        }
        java.util.function.BiConsumer<SqlWriter, SqlExpr> unify = unified(members);
        writer.append("CASE");
        // inside a lambda every branch is evaluated (lambdas): each branch is written under the condition it is taken
        // on, for a raise in it to raise there alone
        boolean guarded = lambdas[0] > 0;
        List<SqlExpr> notTaken = new ArrayList<>();
        for (SqlExpr.Case.When w : c.whens()) {
            writer.append(" WHEN ").expr(w.condition(), 0).append(" THEN ");
            if (guarded) {
                List<SqlExpr> taken = new ArrayList<>(notTaken);
                taken.add(w.condition());
                SqlExpr guard = allOf(taken);
                raiseGuards.push(x -> x.expr(guard, 0));
            }
            try {
                writer.piece(branch(w.then(), slot, unify));
            } finally {
                if (guarded) {
                    raiseGuards.pop();
                }
            }
            // a CASE takes a later branch where this condition is false or NULL
            notTaken.add(SqlExpr.Call.of(SqlFn.NOT, SqlExpr.Call.of(SqlFn.COALESCE, w.condition(),
                    new SqlExpr.BoolLit(false))));
        }
        if (c.otherwise() != null) {
            writer.append(" ELSE ");
            if (guarded) {
                SqlExpr guard = allOf(notTaken);
                raiseGuards.push(x -> x.expr(guard, 0));
            }
            try {
                writer.piece(branch(c.otherwise(), slot, unify));
            } finally {
                if (guarded) {
                    raiseGuards.pop();
                }
            }
        }
        return writer.append(" END");
    }

    /** {@code raise} written in a branch this dialect writes as text, taken where {@code taken} holds: inside a lambda
     *  the raise carries it ({@link #error}), as a CASE of the MIR's branch's raise does. */
    private SqlWriter guardedError(SqlWriter writer, SqlExpr.Call raise, SqlWriter.Piece taken) {
        boolean guarded = lambdas[0] > 0;
        if (guarded) {
            raiseGuards.push(taken);
        }
        try {
            return error(writer, raise);
        } finally {
            if (guarded) {
                raiseGuards.pop();
            }
        }
    }

    /** The conjunction of {@code conditions}, true where there are none. */
    private static SqlExpr allOf(List<SqlExpr> conditions) {
        if (conditions.isEmpty()) {
            return new SqlExpr.BoolLit(true);
        }
        SqlExpr out = conditions.get(0);
        for (int i = 1; i < conditions.size(); i++) {
            out = SqlExpr.Call.of(SqlFn.AND, out, conditions.get(i));
        }
        return out;
    }

    private SqlWriter.Piece branch(SqlExpr e, @com.legend.base.Nullable SqlType slot,
            java.util.function.BiConsumer<SqlWriter, SqlExpr> unify) {
        if (isRaise(e) && slot instanceof SqlType.Array) {
            // a list-typed raise: the raise is the size of an empty list of the slot's type
            String type = castTypeName(slot);
            return w -> w.append("arrayResize(CAST([] AS " + type + "), ").expr(e, 0).append(")");
        }
        if (isRaise(e) && slot != null) {
            String type = castTypeName(slot);
            return w -> w.append("CAST(").expr(e, 0).append(" AS " + type + ")");
        }
        return w -> unify.accept(w, e);
    }

    @Override
    protected SqlWriter expr(SqlWriter writer, SqlExpr e, int parentPrec) {
        return switch (e) {
            // a raise reaches its writer with its site's values, before its text is the site's token ({@link #error}
            // reads them; the base rewrites the call first, raised)
            case SqlExpr.Call c when c.fn() == SqlFn.ERROR -> error(writer, c);
            // an Int64: a bare literal is typed by its magnitude (1 is UInt8)
            case SqlExpr.IntLit i -> writer.append("toInt64(" + i.value() + ")");
            // the empty list whose element type is known is that type's empty array, not one of no type
            case SqlExpr.ArrayLit a when a.elements().isEmpty() && listElement(a) instanceof SqlType t ->
                    writer.append("CAST([] AS " + arrayTypeName(castTypeName(t)) + ")");
            // a correlated subquery is refused as IN's argument (measured 25.8, with the experimental setting too), and
            // accepted under EXISTS ({@link #CORRELATED}): SQL's three-valued IN of v, by EXISTS
            case SqlExpr.InSubquery in when in.subquery() instanceof SqlSelect s && s.projections().size() == 1
                    && correlated(s) -> {
                SqlExpr c = s.projections().get(0).expr();
                SqlExpr v = in.value();
                java.util.Set<String> own = new java.util.HashSet<>();
                aliasesOf(s.from(), own);
                SqlExpr w = s.where();
                if (w == null || !own.containsAll(TablesRead.of(c)) || !nullRejecting(v, own)
                        || !conjuncts(w).stream().allMatch(x -> nullRejecting(x, own))) {
                    throw new DialectCapability("a correlated subquery as IN's argument reached ClickHouse, whose"
                            + " correlated subqueries answer false for an outer row with a NULL (measured 25.8): its"
                            + " filter reads the outer row other than as a comparison's operand");
                }
                // true where a row matches; else NULL where a row is NULL, or v is and a row is there; else false
                SqlExpr threeValued = new SqlExpr.Case(List.of(
                        new SqlExpr.Case.When(someRow(s, w, new SqlExpr.Call(SqlFn.EQUAL, List.of(c, v))),
                                new SqlExpr.BoolLit(true)),
                        new SqlExpr.Case.When(someRow(s, w, new SqlExpr.Call(SqlFn.IS_NULL, List.of(c))),
                                new SqlExpr.NullLit()),
                        new SqlExpr.Case.When(new SqlExpr.Call(SqlFn.AND, List.of(
                                new SqlExpr.Call(SqlFn.IS_NULL, List.of(v)), someRow(s, w, null))),
                                new SqlExpr.NullLit())),
                        new SqlExpr.BoolLit(false), SqlExpr.Reason.DIALECT);
                correlatedExists[0] = true;
                yield expr(writer, threeValued, parentPrec);
            }
            // a quantified comparison over no rows is SQL's ALL true and ANY false; ClickHouse answers NULL there
            // when the subquery's column is Nullable (measured: 100 > ALL (an empty Nullable(Int64)) is NULL), so the
            // empty case is answered first
            case SqlExpr.Quantified q -> {
                // a correlated subquery: right only where its filter is null-rejecting ({@link #CORRELATED})
                if (q.subquery() instanceof SqlSelect s && correlated(s)) {
                    if (!correlatedRight(s)) {
                        throw new DialectCapability("a correlated quantified comparison reached ClickHouse, whose"
                                + " correlated subqueries answer false for an outer row with a NULL (measured 25.8):"
                                + " its filter reads the outer row other than as a comparison's operand");
                    }
                    correlatedExists[0] = true;
                }
                writer.append("(CASE WHEN (SELECT count() FROM (");
                inline(writer, q.subquery());
                writer.append(") AS \"__qa\") = 0 THEN ").append(q.quantifier() == SqlExpr.Quantifier.ALL ? "true"
                        : "false").append(" ELSE ");
                super.expr(writer, q, 0);
                yield writer.append(" END)");
            }
            // a correlated EXISTS: right only where its filter is null-rejecting, and then the statement carries the
            // setting on ({@link #CORRELATED})
            case SqlExpr.Exists ex when ex.subquery() instanceof SqlSelect q && correlated(q) -> {
                if (!correlatedRight(q)) {
                    throw new DialectCapability("a correlated EXISTS reached ClickHouse, whose correlated subqueries"
                            + " answer false for an outer row with a NULL (measured 25.8): its filter reads the outer"
                            + " row other than as a comparison's operand");
                }
                correlatedExists[0] = true;
                yield exists(writer, ex, parentPrec);
            }
            case SqlExpr.Exists ex -> exists(writer, ex, parentPrec);
            case SqlExpr.DecimalLit d when !(d.type() instanceof com.legend.sql.TypeFact.Typed t
                    && t.type() == SqlType.Scalar.HUGEINT) -> writer.append(decimal(d.value()));
            case SqlExpr.OrderedListAgg ola -> writer.piece(collected(w -> w.expr(ola.value(), 0),
                    List.of(new SortKey(w -> w.expr(ola.orderBy(), 0), true, false, typeOf(ola.orderBy())))));
            default -> super.expr(writer, e, parentPrec);
        };
    }

    // ==================================================================
    // Lists: native arrays with lambdas; never NULL
    // ==================================================================

    private static @com.legend.base.Nullable SqlType listElement(SqlExpr e) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() instanceof SqlType.Array a
                ? a.element() : null;
    }

    private static @com.legend.base.Nullable SqlType typeOf(SqlExpr e) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t ? t.type() : null;
    }

    /** A list an ARRAY JOIN explodes: the empty one of no element type is the empty array of the exploded column's
     *  type ({@code column}, its UNNEST's projection), so the column reads as that type (a Tuple's field from a
     *  Nothing is refused: "First argument for function tupleElement must be tuple", measured). */
    private SqlWriter.Piece exploded(SqlExpr xs, SqlSelect.Projection column) {
        boolean untypedEmpty = xs instanceof SqlExpr.ArrayLit a ? a.elements().isEmpty() && listElement(a) == null
                : xs instanceof SqlExpr.NullLit && listElement(xs) == null;
        SqlType t = typeOf(column.expr()) instanceof SqlType u ? u : column.out() != null ? column.out().type() : null;
        if (untypedEmpty && t != null && !(t instanceof SqlType.Array)) {
            String empty = "CAST([] AS " + arrayTypeName(castTypeName(t)) + ")";
            return w -> w.append(empty);
        }
        return list(xs);
    }

    /** An unnest of the empty list of no element type, filtered or not: the list {@link #arrayLit} and {@link #list}
     *  write as {@link #EMPTY_UNTYPED}. */
    private static boolean unnestOfUntypedEmpty(SqlExpr e) {
        if (!(e instanceof SqlExpr.Call u && u.fn() == SqlFn.UNNEST && u.args().size() == 1)) {
            return false;
        }
        SqlExpr xs = u.args().get(0);
        while (xs instanceof SqlExpr.CompactList || xs instanceof SqlExpr.Call f && f.fn() == SqlFn.LIST_FILTER) {
            xs = xs instanceof SqlExpr.CompactList k ? k.list() : ((SqlExpr.Call) xs).args().get(0);
        }
        return xs instanceof SqlExpr.ArrayLit a ? a.elements().isEmpty()
                : xs instanceof SqlExpr.NullLit && listElement(xs) == null;
    }

    /** A list argument: the empty collection (a NULL) as the empty array -- of its element's type when known. */
    /** A printf template's conversions in order ({@code %%} none). */
    private static List<Character> conversions(String format) {
        List<Character> out = new ArrayList<>();
        for (int i = 0; i < format.length(); i++) {
            if (format.charAt(i) != '%') {
                continue;
            }
            int j = i + 1;
            while (j < format.length() && "-+ #0123456789.".indexOf(format.charAt(j)) >= 0) {
                j++;
            }
            if (j < format.length() && format.charAt(j) != '%') {
                out.add(format.charAt(j));
            }
            i = j;
        }
        return out;
    }

    private SqlWriter.Piece list(SqlExpr xs) {
        if (xs instanceof SqlExpr.NullLit) {
            SqlType element = listElement(xs);
            return element == null ? w -> w.append(EMPTY_UNTYPED)
                    : w -> w.append("CAST([] AS " + arrayTypeName(castTypeName(element)) + ")");
        }
        return w -> w.expr(xs, 0);
    }

    /** A list's elements with their places ({@link com.legend.sql.SqlSource.ListElements}): {@code (SELECT element,
     *  ordinal FROM (SELECT xs AS __l) ARRAY JOIN __l AS element, arrayEnumerate(__l) AS ordinal) AS alias} -- the list
     *  written once, its place 1-based (ClickHouse has no WITH ORDINALITY; 2026-12-10, C3). */
    @Override
    protected SqlWriter listElementsSource(SqlWriter writer, com.legend.sql.SqlSource.ListElements le) {
        String e = aliasIdent(le.element().name());
        String o = aliasIdent(le.ordinal().name());
        String l = aliasIdent("__l");
        return writer.append("(SELECT " + e + ", " + o + " FROM (SELECT ").piece(list(le.list())).append(" AS " + l
                + ") ARRAY JOIN " + l + " AS " + e + ", arrayEnumerate(" + l + ") AS " + o + ") AS ")
                .append(aliasIdent(le.alias()));
    }

    /** {@code xs} less its NULL elements. */
    private SqlWriter.Piece present(SqlExpr xs) {
        return w -> w.append("arrayFilter(\"__x\" -> isNotNull(\"__x\"), ").piece(list(xs)).append(")");
    }

    /** A list of no element type (Pure's []): a bare [] is an Array(Nothing), into which no lambda inserts ("Cannot
     *  insert element into Nothing", measured); [NULL]'s type, Array(Nullable(Nothing)), takes one and is still of no
     *  element type. */
    private static final String EMPTY_UNTYPED = "CAST([] AS Array(Nullable(Nothing)))";

    @Override
    protected SqlWriter arrayLit(SqlWriter writer, List<SqlExpr> elements) {
        if (elements.isEmpty()) {
            return writer.append(EMPTY_UNTYPED);
        }
        return writer.append("[").join(elements, ", ", unified(elements)).append("]");
    }

    /**
     * Members written to share a type: a Float literal is a Decimal by its digits (the numeric charter's Rule 1) and a
     * computed Float a Float64, and ClickHouse has no supertype of the two ("There is no supertype for types Float64,
     * Decimal(3, 2)", measured), so where both meet, each Decimal member is its Float64.
     */
    private java.util.function.BiConsumer<SqlWriter, SqlExpr> unified(List<SqlExpr> members) {
        boolean dbl = members.stream().anyMatch(e -> typeOf(e) == SqlType.Scalar.DOUBLE);
        boolean dec = members.stream().anyMatch(e -> typeOf(e) instanceof SqlType.Decimal);
        // an integer beside a Float64 is its Float64, as DuckDB's DOUBLE ("There is no supertype for types Float64,
        // Int64", measured 2026-11-07 on the gallery's replay: CASE WHEN z < -2 THEN -2 ELSE z END, floor-ceil B)
        boolean whole = members.stream().anyMatch(e -> integral(typeOf(e)));
        if (!(dbl && (dec || whole))) {
            return (w, e) -> w.expr(e, 0);
        }
        return (w, e) -> {
            if (typeOf(e) instanceof SqlType.Decimal || integral(typeOf(e))) {
                w.append("toFloat64(").expr(e, 0).append(")");
            } else {
                w.expr(e, 0);
            }
        };
    }

    private static boolean integral(@com.legend.base.Nullable SqlType t) {
        return t == SqlType.Scalar.BIGINT || t == SqlType.Scalar.INTEGER || t == SqlType.Scalar.HUGEINT;
    }

    @Override
    protected SqlWriter structLit(SqlWriter writer, SqlExpr.StructLit st) {
        List<String> types = new ArrayList<>();
        for (SqlExpr.StructLit.Field f : st.fields()) {
            types.add(fieldTypeName(castTypeName(fieldType(f))));
        }
        writer.append("CAST(tuple(");
        for (int i = 0; i < st.fields().size(); i++) {
            SqlExpr.StructLit.Field f = st.fields().get(i);
            writer.append(i > 0 ? ", " : "");
            if (f.value() instanceof SqlExpr.NullLit && fieldType(f) instanceof SqlType.Array) {
                // an absent list is the empty one (a list is never NULL here)
                writer.append("CAST([] AS " + types.get(i) + ")");
            } else if (fieldType(f) instanceof SqlType.Struct) {
                // an instance as its Variant: NULL where it is absent
                writer.append("CAST(").expr(f.value(), 0).append(" AS " + types.get(i) + ")");
            } else {
                writer.expr(f.value(), 0);
            }
        }
        writer.append(") AS Tuple(");
        for (int i = 0; i < st.fields().size(); i++) {
            writer.append(i > 0 ? ", " : "").append(ident(st.fields().get(i).name())).append(" ").append(types.get(i));
        }
        return writer.append("))");
    }

    /** A struct field's type: its value's, or the type its class declares (an unset optional property is a NULL of no
     *  type). */
    private static SqlType fieldType(SqlExpr.StructLit.Field f) {
        SqlType t = typeOf(f.value()) instanceof SqlType v ? v : f.declared();
        if (t == null) {
            throw new DialectCapability("a struct field of unknown type reached ClickHouse: a Tuple's fields are"
                    + " typed");
        }
        return t;
    }

    /** A field by name; a field NUMBER (a zip's pair, read by position) by its index. A struct-typed field is its
     *  Variant (structTypeName), NULL where the instance is absent, and stays one: its value is tested, cast and
     *  delivered as the Variant. Only a read of a field OF it unwraps the Tuple ({@code variantElement}), whose fields
     *  are NULL where it is absent, as Pure's are. (Read as the Tuple everywhere, an absent instance was a present one
     *  of NULL fields, a Tuple never being NULL: isEmpty false, toOne not raising; PR #34's review, 2026-10-13,
     *  measured on 25.8.) */
    @Override
    protected SqlWriter structGet(SqlWriter writer, SqlExpr.StructGet g) {
        String field = g.field().matches("[0-9]+") ? g.field() : stringLit(g.field());
        writer.append("tupleElement(");
        if (variantField(g.source()) && typeOf(g.source()) instanceof SqlType.Struct st) {
            writer.append("variantElement(").expr(g.source(), 0).append(", ").append(stringLit(castTypeName(st)))
                    .append(")");
        } else {
            writer.expr(g.source(), 0);
        }
        return writer.append(", ").append(field).append(")");
    }

    /** Whether {@code e} is a struct-typed field of an instance (by name), held as its Variant; a zip's pair, read by
     *  position, is a plain Tuple. */
    private static boolean variantField(SqlExpr e) {
        return e instanceof SqlExpr.StructGet g && typeOf(g) instanceof SqlType.Struct
                && !g.field().matches("[0-9]+");
    }

    @Override
    protected SqlWriter lambda(SqlWriter writer, SqlExpr.Lambda l) {
        writer.append(l.params().size() == 1 ? param(l.params().get(0))
                : "(" + String.join(", ", l.params().stream().map(this::param).toList()) + ")")
                .append(" -> ");
        lambdas[0]++;
        try {
            return writer.expr(l.body(), 0);
        } finally {
            lambdas[0]--;
        }
    }

    private String param(String name) {
        return columnRef(SqlExpr.Column.derived(null, name));
    }

    /** A lambda's arrays: the list, and its 1-based positions when the lambda takes the index (DuckDB's). */
    private SqlWriter.Piece lambdaArrays(SqlExpr xs, SqlExpr.Lambda l) {
        if (l.params().size() > 1) {
            return w -> w.piece(list(xs)).append(", arrayEnumerate(").piece(list(xs)).append(")");
        }
        return list(xs);
    }

    @Override
    protected SqlWriter listCall(SqlWriter writer, SqlFn fnName, List<SqlExpr> args) {
        SqlExpr xs = args.get(0);
        return switch (fnName) {
            case LIST_FILTER -> writer.append("arrayFilter(").expr(args.get(1), 0).append(", ")
                    .piece(lambdaArrays(xs, (SqlExpr.Lambda) args.get(1))).append(")");
            case LIST_TRANSFORM -> writer.append("arrayMap(").expr(args.get(1), 0).append(", ")
                    .piece(lambdaArrays(xs, (SqlExpr.Lambda) args.get(1))).append(")");
            case LIST_CONCAT -> writer.append("arrayConcat(").join(args, ", ", (w, a) -> w.piece(list(a))).append(")");
            // 1-based, negative from the end, out of range NULL (DuckDB's list_extract; arrayElement answers the
            // type's default there). A Tuple is never NULL: out of range, a struct is its default, every field NULL
            case LIST_GET -> typeOf(xs) instanceof SqlType.Array arr && arr.element() instanceof SqlType.Struct
                    ? writer.append("arrayElement(").piece(list(xs)).append(", ").expr(args.get(1), 0).append(")")
                    : writer.append("(CASE WHEN ").expr(args.get(1), 0).append(" = 0 OR abs(")
                    .expr(args.get(1), 0).append(") > length(").piece(list(xs)).append(") THEN NULL ELSE arrayElement(")
                    .piece(list(xs)).append(", ").expr(args.get(1), 0).append(") END)");
            // LIST_AT: a position the list holds (1-based, positive): its element, the list and the position written once
            case LIST_AT -> writer.append("arrayElement(").piece(list(xs)).append(", ").expr(args.get(1), 0).append(")");
            case LIST_POSITION -> writer.append("nullIf(toInt64(indexOf(").piece(list(xs)).append(", ")
                    .expr(args.get(1), 0).append(")), 0)");
            case LIST_DISTINCT -> writer.append("arrayDistinct(").piece(present(xs)).append(")");
            case LIST_APPEND -> writer.append("arrayPushBack(").piece(list(xs)).append(", ").expr(args.get(1), 0)
                    .append(")");
            case LIST_SUM -> writer.piece(reduced("sum", xs));
            case LIST_MIN -> writer.piece(reduced("min", xs));
            case LIST_MAX -> writer.piece(reduced("max", xs));
            case LIST_AVG -> writer.append("CAST(").piece(reduced("avg", xs)).append(" AS Nullable(Float64))");
            case LIST_MEDIAN -> writer.piece(reduced("quantileExactInclusive(0.5)", xs));
            case LIST_MODE -> writer.piece(modeOf(present(xs)));
            case LIST_BOOL_AND -> writer.append("if(empty(").piece(present(xs)).append("), NULL, arrayAll(\"__x\" -> \"__x\", ")
                    .piece(present(xs)).append("))");
            case LIST_BOOL_OR -> writer.append("if(empty(").piece(present(xs)).append("), NULL, arrayExists(\"__x\" -> \"__x\", ")
                    .piece(present(xs)).append("))");
            case LIST_PRODUCT -> writer.append("arrayProduct(arrayMap(\"__x\" -> coalesce(\"__x\", 1), ").piece(list(xs))
                    .append("))");
            case LIST_SORT -> writer.append("arraySort(").piece(list(xs)).append(")");
            case LIST_SORT_DESC -> writer.append("arrayReverseSort(").piece(list(xs)).append(")");
            case LIST_REVERSE -> writer.append("arrayReverse(").piece(list(xs)).append(")");
            case LIST_TAIL -> writer.append("arraySlice(").piece(list(xs)).append(", 2)");
            case LIST_INIT -> writer.append("arrayPopBack(").piece(list(xs)).append(")");
            // DuckDB's list_slice: 1-based, both ends inclusive
            case LIST_SLICE -> writer.append("arraySlice(").piece(list(xs)).append(", greatest(").expr(args.get(1), 0)
                    .append(", 1), greatest(").expr(args.get(2), 6).append(" - greatest(").expr(args.get(1), 0)
                    .append(", 1) + 1, 0))");
            // DuckDB's list_zip: pairs by position (a tuple read by field number, structGet); arrayZip wants lists of
            // one length, so each is cut to the shorter (truncate) or padded with NULL to the longer
            case LIST_ZIP -> {
                boolean truncate = args.size() > 2 && args.get(args.size() - 1) instanceof SqlExpr.BoolLit b
                        && b.value();
                List<SqlExpr> lists = args.size() > 2 && args.get(args.size() - 1) instanceof SqlExpr.BoolLit
                        ? args.subList(0, args.size() - 1) : args;
                SqlWriter.Piece n = w -> w.append(truncate ? "least(" : "greatest(").join(lists, ", ",
                        (v, l) -> v.append("length(").piece(list(l)).append(")")).append(")");
                yield writer.append("arrayZip(").join(lists, ", ", (w, l) -> w.append("arrayResize(arrayMap(\"__z\" ->")
                        .append(" toNullable(\"__z\"), ").piece(list(l)).append("), ").piece(n).append(", NULL)"))
                        .append(")");
            }
            // DuckDB's list_reduce: the first element is the accumulator's start, the lambda (acc, x) over the rest
            // the accumulator starts as the list's element type spells it: arrayFold refuses a step whose type is not
            // the start's (Array(Int64) against the step's Array(Nullable(Int64)), measured)
            case LIST_REDUCE -> {
                SqlType element = listElement(xs);
                writer.append("arrayFold(").expr(args.get(1), 0).append(", arraySlice(").piece(list(xs)).append(", 2), ");
                if (element == null) {
                    yield writer.append("arrayElement(").piece(list(xs)).append(", 1))");
                }
                yield writer.append("CAST(arrayElement(").piece(list(xs)).append(", 1) AS " + castTypeName(element) + "))");
            }
            // the value's type name, its Nullable wrapper dropped (every scalar is Nullable(T) here), compared only
            // with typeofName's (the judges' grid sides read a declared timestamp's DATE cells by it since the plan
            // path program's step 6: channel B's testExtendLeadAdjustDerivedOffset, 2026-10-20)
            case TYPEOF -> writer.append("replaceRegexpOne(toTypeName(").expr(args.get(0), 0)
                    .append("), '^Nullable\\((.*)\\)$', '\\1')");
            case RANGE_FN, REPEAT_VALUE -> throw new IllegalStateException(fnName + " is rendered by call");
            default -> throw new IllegalStateException("not a list call: " + fnName);
        };
    }

    /** An aggregate over a list's elements ({@code arrayReduce('fn', xs)}): NULLs skipped, NULL over no element. A
     *  quantile reads them as Float64 (an exact quantile takes no Decimal, measured). */
    private SqlWriter.Piece reduced(String fn, SqlExpr xs) {
        // fn, or fn(params): its OrNull form, NULL over no element
        int paren = fn.indexOf('(');
        String orNull = paren < 0 ? fn + "OrNull" : fn.substring(0, paren) + "OrNull" + fn.substring(paren);
        if (fn.startsWith("quantile")) {
            return w -> w.append("arrayReduce(" + stringLit(orNull) + ", arrayMap(\"__x\" -> toFloat64(\"__x\"), ")
                    .piece(list(xs)).append("))");
        }
        return w -> w.append("arrayReduce(" + stringLit(orNull) + ", ").piece(list(xs)).append(")");
    }

    /** The most frequent of the values (DuckDB's mode): by count, a tie by the smaller value; NULL over none. */
    private static SqlWriter.Piece modeOf(SqlWriter.Piece values) {
        return w -> w.append("arrayElement(arraySort(\"__v\" -> (-countEqual(").piece(values)
                .append(", \"__v\"), \"__v\"), arrayDistinct(").piece(values).append(")), 1)");
    }

    @Override
    protected SqlWriter listExists(SqlWriter writer, List<SqlExpr> args) {
        SqlExpr.Lambda l = (SqlExpr.Lambda) args.get(1);
        return writer.append("arrayExists(").expr(l, 0).append(", ").piece(lambdaArrays(args.get(0), l)).append(")");
    }

    @Override
    protected SqlWriter listForAll(SqlWriter writer, List<SqlExpr> args) {
        SqlExpr.Lambda l = (SqlExpr.Lambda) args.get(1);
        return writer.append("arrayAll(").expr(l, 0).append(", ").piece(lambdaArrays(args.get(0), l)).append(")");
    }

    @Override
    protected SqlWriter allDistinct(SqlWriter writer, List<SqlExpr> args) {
        return writer.append("(length(arrayDistinct(").piece(list(args.get(0)))
                .append(")) = length(").piece(list(args.get(0))).append("))");
    }

    @Override
    protected SqlWriter membership(SqlWriter writer, SqlExpr.Membership m) {
        return writer.append("has(").piece(list(m.collection())).append(", ").expr(m.needle(), 0).append(")");
    }

    @Override
    protected SqlWriter reduceCollection(SqlWriter writer, SqlExpr.ReduceCollection rc) {
        SqlWriter.Piece present = present(rc.collection());
        return switch (rc.reducer()) {
            // NULL over no present element, as string_agg over no row
            case STRING_AGG -> {
                if (rc.extras().size() != 1) {
                    throw new DialectCapability("a list's STRING_AGG of " + rc.extras().size() + " extras reached"
                            + " ClickHouse");
                }
                yield writer.append("if(empty(").piece(present).append("), NULL, arrayStringConcat(arrayMap(\"__x\" ->")
                        .append(" toString(\"__x\"), ").piece(present).append("), ").expr(rc.extras().get(0), 0)
                        .append("))");
            }
            case COUNT -> writer.append("toInt64(length(").piece(present).append("))");
            case MIN, MAX, SUM, AVG, BOOL_AND, BOOL_OR -> writer.piece(reduced(switch (rc.reducer()) {
                case MIN -> "min";
                case MAX -> "max";
                case SUM -> "sum";
                case AVG -> "avg";
                case BOOL_AND -> "min";
                case BOOL_OR -> "max";
                // the outer arm admits only the six above (Charter C2.4: an unmatched kind throws)
                default -> throw new IllegalStateException("reducer " + rc.reducer() + " reached the min/max arm");
            }, rc.collection()));
            case STDDEV_SAMP, STDDEV -> writer.piece(reduced("stddevSampStable", rc.collection()));
            case STDDEV_POP -> writer.piece(reduced("stddevPopStable", rc.collection()));
            case VAR_SAMP, VARIANCE -> writer.piece(reduced("varSampStable", rc.collection()));
            case VAR_POP -> writer.piece(reduced("varPopStable", rc.collection()));
            case MEDIAN -> writer.piece(reduced("quantileExactInclusive(0.5)", rc.collection()));
            // a parametric aggregate's level is a constant of its name
            case QUANTILE_CONT -> writer.piece(literalLevel(rc.extras()) != null
                    ? reduced("quantileExactInclusive(" + literalLevel(rc.extras()) + ")", rc.collection())
                    : interpolated(rc.collection(), level(rc.extras())));
            case MODE -> writer.piece(modeOf(present));
            default -> throw new DialectCapability("a list reduced by " + rc.reducer() + " reached ClickHouse");
        };
    }

    /** A quantile's level when it is a literal number (an aggregate's parameter, spelled in its name); else null. */
    private static @com.legend.base.Nullable String literalLevel(List<SqlExpr> extras) {
        if (extras.size() == 1) {
            SqlExpr q = extras.get(0);
            if (q instanceof SqlExpr.FloatLit f) {
                return String.valueOf(f.value());
            }
            if (q instanceof SqlExpr.DecimalLit d) {
                return d.value().toPlainString();
            }
            if (q instanceof SqlExpr.IntLit i) {
                return String.valueOf(i.value());
            }
        }
        return null;
    }

    /** A quantile's one level. */
    private static SqlExpr level(List<SqlExpr> extras) {
        if (extras.size() != 1) {
            throw new DialectCapability("a quantile of " + extras.size() + " levels reached ClickHouse");
        }
        return extras.get(0);
    }

    /**
     * A list's continuous quantile at a level that is no literal (a descending one is 1 - q): the aggregate's
     * parameter is spelled in its name, so it is computed from the sorted present values instead -- the value at
     * (n - 1) q, interpolated between its neighbours (quantileExactInclusive's rule; measured equal on 25.8); NULL
     * over none.
     */
    private SqlWriter.Piece interpolated(SqlExpr xs, SqlExpr q) {
        SqlWriter.Piece s = w -> w.append("arraySort(arrayMap(\"__x\" -> toFloat64(\"__x\"), arrayFilter(\"__x\" ->"
                + " \"__x\" IS NOT NULL, ").piece(list(xs)).append(")))");
        SqlWriter.Piece pos = w -> w.append("((length(").piece(s).append(") - 1) * ").expr(q, 6).append(")");
        java.util.function.Function<String, SqlWriter.Piece> at = round -> w -> w.append("arrayElement(").piece(s)
                .append(", toUInt64(" + round + "(").piece(pos).append(")) + 1)");
        return w -> w.append("if(empty(").piece(s).append("), NULL, ").piece(at.apply("floor")).append(" + (").piece(pos)
                .append(" - floor(").piece(pos).append(")) * (").piece(at.apply("ceil")).append(" - ")
                .piece(at.apply("floor")).append("))");
    }

    /** One list exploded in a select list: {@code arrayJoin}, set-returning as DuckDB's UNNEST (several would cross,
     *  where DuckDB's align: refused by name). */
    @Override
    protected SqlWriter unnestProjection(SqlWriter writer, List<SqlExpr> args) {
        if (args.size() != 1) {
            throw new DialectCapability("an unnest of " + args.size() + " lists reached ClickHouse");
        }
        return writer.append("arrayJoin(").piece(list(args.get(0))).append(")");
    }

    /** Several lists exploded in one select align, as DuckDB's unnests do (arrayJoins would cross): one ARRAY JOIN of
     *  the lists zipped, each padded with NULL to the longest ({@code LIST_ZIP}'s form), every column its position of
     *  the tuple. Only a select of nothing but such explosions, over no source or one, and no other clause. */
    @Override
    protected SqlWriter select(SqlWriter writer, SqlSelect s, int depth) {
        long unnests = s.projections().stream().filter(p -> p.expr() instanceof SqlExpr.Call c
                && c.fn() == SqlFn.UNNEST).count();
        if (unnests > 1) {
            if (unnests != s.projections().size() || s.distinct() || s.where() != null || !s.groupBy().isEmpty()
                    || s.having() != null || s.qualify() != null || !s.orderBy().isEmpty() || s.limit() != null
                    || s.offset() != null) {
                throw new DialectCapability("several unnests in one select, beside other columns or clauses, reached"
                        + " ClickHouse: its arrayJoins cross, where DuckDB's unnests align");
            }
            List<SqlExpr> lists = new ArrayList<>();
            for (SqlSelect.Projection p : s.projections()) {
                List<SqlExpr> args = ((SqlExpr.Call) p.expr()).args();
                if (args.size() != 1) {
                    throw new DialectCapability("an unnest of " + args.size() + " lists reached ClickHouse");
                }
                lists.add(args.get(0));
            }
            writer.append("SELECT ");
            for (int i = 0; i < s.projections().size(); i++) {
                SqlSelect.Projection p = s.projections().get(i);
                String name = p.alias() != null ? p.alias() : p.outputName();
                writer.append(i > 0 ? ", " : "").append("tupleElement(\"__zj\", " + (i + 1) + ")");
                if (name != null) {
                    writer.append(" AS ").append(aliasIdent(name));
                }
            }
            nl(writer, depth).append("FROM ");
            if (s.from() instanceof SqlSource.Dual) {
                writer.append("system.one");
            } else {
                source(writer, s.from(), depth);
            }
            SqlWriter.Piece n = w -> w.append("greatest(").join(lists, ", ",
                    (v, l) -> v.append("length(").piece(list(l)).append(")")).append(")");
            return nl(writer, depth).append("ARRAY JOIN arrayZip(").join(lists, ", ", (w, l) -> w.append(
                    "arrayResize(arrayMap(\"__z\" -> toNullable(\"__z\"), ").piece(list(l)).append("), ").piece(n)
                    .append(", NULL)")).append(") AS \"__zj\"");
        }
        return super.select(writer, s, depth);
    }

    /** Pure's fold, {@code (element, acc)}, as {@code arrayFold((acc, x) -> ..., xs, init)}. */
    @Override
    protected SqlWriter foldCall(SqlWriter writer, SqlExpr.FoldCall f) {
        if (!(f.type() instanceof com.legend.sql.TypeFact.Typed t)) {
            throw new DialectCapability("a fold of unknown type reached ClickHouse");
        }
        String type = castTypeName(t.type());
        String elem = param(f.lambda().params().get(0));
        String acc = param(f.lambda().params().get(1));
        return writer.append("arrayFold((" + acc + ", " + elem + ") -> CAST(").expr(f.lambda().body(), 0)
                .append(" AS " + type + "), ").piece(list(f.source())).append(", CAST(").expr(f.init(), 0)
                .append(" AS " + type + "))");
    }

    @Override
    protected SqlWriter splitPartCall(SqlWriter writer, List<SqlExpr> a) {
        // Pure's splitPart: the non-empty tokens, 1-based, NULL past the end
        // splitByString takes no Nullable text (measured): NULL's tokens are the empty string's, none
        SqlWriter.Piece tokens = w -> w.append("arrayFilter(\"__t\" -> \"__t\" != '', splitByString(").expr(a.get(1), 0)
                .append(", ifNull(").expr(a.get(0), 0).append(", '')))");
        return writer.append("(CASE WHEN ").expr(a.get(2), 0).append(" < 1 OR ").expr(a.get(2), 0).append(" > length(")
                .piece(tokens).append(") THEN NULL ELSE arrayElement(").piece(tokens).append(", ").expr(a.get(2), 0)
                .append(") END)");
    }

    @Override
    protected SqlWriter structInsert(SqlWriter writer, List<SqlExpr> args) {
        // a Tuple of the struct's other fields and the new one, named (Trino's ROW, the same shape)
        if (!(typeOf(args.get(0)) instanceof SqlType.Struct struct) || !(args.get(1) instanceof SqlExpr.StringLit name)) {
            throw new DialectCapability("struct_insert over an untyped struct reached ClickHouse");
        }
        SqlType added = typeOf(args.get(2));
        if (added == null) {
            throw new DialectCapability("struct_insert of a value of unknown type reached ClickHouse");
        }
        List<SqlType.Struct.Field> kept = struct.fields().stream().filter(f -> !f.name().equals(name.value())).toList();
        List<SqlType.Struct.Field> all = new ArrayList<>(kept);
        all.add(new SqlType.Struct.Field(name.value(), added));
        writer.append("CAST(tuple(");
        for (SqlType.Struct.Field f : kept) {
            writer.append("tupleElement(").expr(args.get(0), 0).append(", ").append(stringLit(f.name())).append("), ");
        }
        return writer.expr(args.get(2), 0).append(") AS ").append(castTypeName(new SqlType.Struct(all))).append(")");
    }

    // ==================================================================
    // Variant: a JSON value's text (String)
    // ==================================================================

    @Override
    protected SqlWriter variantConstruct(SqlWriter writer, List<SqlExpr> a) {
        if (a.size() != 1) {
            throw new DialectCapability("toVariant of " + a.size() + " arguments reached ClickHouse");
        }
        // a JSON value is its own (DuckDB's to_json of JSON); a NULL stays SQL's NULL, as DuckDB's to_json
        if (typeOf(a.get(0)) == SqlType.Scalar.JSON) {
            return writer.expr(a.get(0), 0);
        }
        SqlExpr origin = nullOrigin(a.get(0));
        return origin != null ? nullAwareJson(writer, a.get(0), origin)
                : writer.append("toJSONString(").expr(a.get(0), 0).append(")");
    }

    /** The list functions that answer NULL for a NULL list (DuckDB's), each over its first argument. */
    private static final java.util.Set<SqlFn> NULL_STRICT_LISTS = java.util.Set.of(SqlFn.LIST_SLICE, SqlFn.LIST_FILTER,
            SqlFn.LIST_TRANSFORM, SqlFn.LIST_SORT, SqlFn.LIST_SORT_DESC, SqlFn.LIST_REVERSE, SqlFn.LIST_DISTINCT,
            SqlFn.LIST_TAIL, SqlFn.LIST_INIT);

    /**
     * The JSON value a list was read from, when the list is NULL exactly where that value is a JSON null: the
     * value's own list ({@code CAST(json AS Array)}), a NULL-strict list function of such a list, or a CASE whose
     * branches that do not raise are such lists of one value. A list is never NULL here ({@code Nullable(Array)} is
     * refused, measured), so the JSON null became {@code []}, and DuckDB's NULL list is only told from the empty one
     * by the value it came from. Null when the list is no such list.
     */
    private static @com.legend.base.Nullable SqlExpr nullOrigin(SqlExpr e) {
        if (e instanceof SqlExpr.Cast c && c.target() instanceof SqlType.Array
                && typeOf(c.value()) == SqlType.Scalar.JSON) {
            return c.value();
        }
        if (e instanceof SqlExpr.Call c && NULL_STRICT_LISTS.contains(c.fn()) && !c.args().isEmpty()) {
            return nullOrigin(c.args().get(0));
        }
        if (e instanceof SqlExpr.Case c) {
            SqlExpr origin = null;
            List<SqlExpr> branches = new ArrayList<>();
            c.whens().forEach(w -> branches.add(w.then()));
            if (c.otherwise() != null) {
                branches.add(c.otherwise());
            }
            for (SqlExpr b : branches) {
                if (isRaise(b)) {
                    continue;
                }
                SqlExpr o = nullOrigin(b);
                if (o == null || origin != null && !origin.equals(o)) {
                    return null;
                }
                origin = o;
            }
            return origin;
        }
        return null;
    }

    /** {@code x}'s JSON, NULL where its list is DuckDB's NULL list (its JSON value null): inside a CASE, each branch so,
     *  a raising branch kept (a raise is a value of any type: Nullable(String) here). */
    private SqlWriter nullAwareJson(SqlWriter writer, SqlExpr x, SqlExpr origin) {
        if (x instanceof SqlExpr.Case c) {
            writer.append("(CASE");
            for (SqlExpr.Case.When w : c.whens()) {
                writer.append(" WHEN ").expr(w.condition(), 0).append(" THEN ");
                branchJson(writer, w.then(), origin);
            }
            if (c.otherwise() != null) {
                writer.append(" ELSE ");
                branchJson(writer, c.otherwise(), origin);
            }
            return writer.append(" END)");
        }
        return writer.append("if(coalesce(JSONType(").expr(origin, 0).append("), 'Null') = 'Null', NULL, toJSONString(")
                .expr(x, 0).append("))");
    }

    private void branchJson(SqlWriter writer, SqlExpr branch, SqlExpr origin) {
        if (isRaise(branch)) {
            writer.append("CAST(").expr(branch, 0).append(" AS Nullable(String))");
        } else {
            nullAwareJson(writer, branch, origin);
        }
    }

    /** A key (a member, NULL when absent) or a 0-based index (-1 the last, past the end NULL) of a JSON value's text:
     *  the member's raw JSON ({@code JSONExtractRaw} answers '' for none, measured). */
    @Override
    protected SqlWriter variantGet(SqlWriter writer, List<SqlExpr> args) {
        SqlExpr key = args.get(1);
        if (key instanceof SqlExpr.StringLit root && "$".equals(root.value())) {
            return writer.expr(args.get(0), 0);
        }
        writer.append("nullIf(JSONExtractRaw(").expr(args.get(0), 0).append(", ");
        if (typeOf(key) == SqlType.Scalar.VARCHAR || key instanceof SqlExpr.StringLit) {
            writer.expr(key, 0);
        } else {
            // JSON's indexes are 1-based, a negative one from the end (measured)
            writer.append("if(").expr(key, 0).append(" >= 0, ").expr(key, 6).append(" + 1, ").expr(key, 0).append(")");
        }
        return writer.append("), '')");
    }

    @Override
    protected SqlWriter variantElements(SqlWriter writer, List<SqlExpr> args) {
        if (listElement(args.get(0)) != null) {
            return writer.expr(args.get(0), 0);
        }
        // from the JSON null where there is no value: over a Nullable it would be a Nullable(Array), refused (measured)
        return writer.append("JSONExtractArrayRaw(coalesce(").expr(args.get(0), 0).append(", 'null'))");
    }

    /** parseInteger, guarded: multiIf evaluates every branch, so the cast reads '0' where the grammar refuses (as
     *  parseFloat's, {@link #variantAwareCast}) and the text itself where it matches. */
    private SqlWriter parseInteger(SqlWriter writer, SqlExpr x) {
        SqlWriter.Piece matches = w -> w.append("match(").expr(x, 0).append(", '^[+-]?[0-9]+$')");
        return guardedParseInt(writer, x, matches, w -> w.append("CAST(if(").piece(matches).append(", ")
                .expr(x, 0).append(", '0') AS " + castTypeName(SqlType.Scalar.BIGINT) + ")"));
    }

    /** Every cast names the nullable type ({@code CAST(NULL AS Int64)} is refused); a Decimal's too. */
    @Override
    protected SqlWriter variantAwareCast(SqlWriter writer, SqlExpr.Cast c) {
        // parseFloat: ClickHouse's cast read any bad text as NULL, even ' 1 ' (the probe, measured): legend-pure's
        // grammar, the text trimmed and the f stripped before toFloat64 (Phase 8)
        if (isParseFloat(c)) {
            SqlExpr x = c.value();
            // multiIf evaluates every branch (the local probe, 2026-11-16: toFloat64 raised CANNOT_PARSE_TEXT on 'abc'), so
            // the conversion reads '0' where the grammar refuses and the text itself where it matches
            SqlWriter.Piece matches = w -> w.append("match(").expr(x, 0).append(", '" + FLOAT_GRAMMAR + "')");
            return guardedParseFloat(writer, x, matches,
                    w -> w.append("toFloat64(trimBoth(replaceRegexpOne(if(").piece(matches).append(", ").expr(x, 0)
                            .append(", '0'), '[fF][[:space:]]*$', '')))"));
        }
        // an array is never NULL here ("Cannot convert NULL to a non-nullable type", measured): no list is the empty one
        if (c.value() instanceof SqlExpr.NullLit && c.target() instanceof SqlType.Array) {
            return writer.append("CAST([] AS " + castTypeName(c.target()) + ")");
        }
        // an unused slot of a type that is never NULL here (a Map, a Tuple: "Cannot convert NULL to a non-nullable
        // type", measured on round 53's lane, 2026-11-15) holds the type's default: the slot is never read
        if (c.reason() == SqlExpr.Reason.SLOT && c.value() instanceof SqlExpr.NullLit
                && (c.target() instanceof SqlType.Map || c.target() instanceof SqlType.Struct)) {
            return writer.append("defaultValueOfTypeName(" + stringLit(castTypeName(c.target())) + ")");
        }
        // a zoned timestamp from text: ISO 8601's T, Z and offsets, which a cast reads as NULL (measured)
        if (c.target() == SqlType.Scalar.TIMESTAMPTZ && typeOf(c.value()) == SqlType.Scalar.VARCHAR) {
            return writer.append("parseDateTime64BestEffort(").expr(c.value(), 0).append(", 6, 'UTC')");
        }
        // text to a decimal rounds at the scale, as DuckDB's (a cast truncates: '123.126' is 123.12, measured)
        if (c.target() instanceof SqlType.Decimal d && typeOf(c.value()) == SqlType.Scalar.VARCHAR) {
            return writer.append("CAST(round(toDecimal128(").expr(c.value(), 0).append(", 18), " + d.scale()
                    + ") AS Nullable(Decimal(" + d.precision() + ", " + d.scale() + ")))");
        }
        if (c.target() instanceof SqlType.Decimal d) {
            return writer.append("CAST(").expr(c.value(), 0).append(" AS Nullable(Decimal(" + d.precision() + ", "
                    + d.scale() + ")))");
        }
        // (a Float literal is a Decimal by its digits, so before the Decimal's text below)
        if (c.target() == SqlType.Scalar.VARCHAR && c.value() instanceof SqlExpr.FloatLit f
                && com.legend.sql.SqlTyping.floatDecimal(f.value()) instanceof java.math.BigDecimal b) {
            // a Float literal's text: its shortest digits, one fraction digit at least (Pure's 3.0, 0.00000001)
            return writer.append("toDecimalString(").expr(c.value(), 0)
                    .append(", " + Math.max(b.stripTrailingZeros().scale(), 1) + ")");
        }
        // a Decimal's text at its scale (toString drops the trailing zeros: 3.0 is '3', measured): the value's own
        // scale, read from its type name (a constant), which the plan's may undercount (a Number column's DECIMAL(38,0)
        // holds 101.101: its sum printed '101.', measured)
        if (c.target() == SqlType.Scalar.VARCHAR && typeOf(c.value()) instanceof SqlType.Decimal d) {
            if (c.value() instanceof SqlExpr.FloatLit || c.value() instanceof SqlExpr.DecimalLit) {
                // a literal's scale is its own (one of an extreme magnitude is a Float64, whose type has none)
                return writer.append("toDecimalString(").expr(c.value(), 0).append(", " + d.scale() + ")");
            }
            return writer.append("toDecimalString(").expr(c.value(), 0).append(", toUInt8(extract(toTypeName(")
                    .expr(c.value(), 0).append("), ', (\\\\d+)\\\\)')))");
        }
        // a double's text: its shortest digits, and a fraction digit where it has none (DuckDB's -1.0 is ClickHouse's
        // '-1', measured), the value read once
        if (c.target() == SqlType.Scalar.VARCHAR && typeOf(c.value()) == SqlType.Scalar.DOUBLE) {
            return writer.append("replaceRegexpOne(toString(").expr(c.value(), 0).append("), '^(-?[0-9]+)$', '\\\\1.0')");
        }
        // a Variant's member as text: a JSON string unquoted, any other value its JSON; the whole value as text is its
        // JSON (DuckDB's cast, Trino's)
        if (typeOf(c.value()) == SqlType.Scalar.JSON && c.target() == SqlType.Scalar.VARCHAR) {
            if (!(c.value() instanceof SqlExpr.Call call && call.fn() == SqlFn.VARIANT_GET)) {
                return writer.expr(c.value(), 0);
            }
            return writer.append("if(JSONType(").expr(c.value(), 0).append(") = 'String', JSONExtractString(")
                    .expr(c.value(), 0).append("), ").expr(c.value(), 0).append(")");
        }
        // a Variant as a scalar: extracted to the type
        if (typeOf(c.value()) == SqlType.Scalar.JSON && (c.target() == SqlType.Scalar.BIGINT
                || c.target() == SqlType.Scalar.INTEGER || c.target() == SqlType.Scalar.DOUBLE
                || c.target() == SqlType.Scalar.BOOLEAN)) {
            return writer.append("JSONExtract(").expr(c.value(), 0).append(", ").append(stringLit(castTypeName(c.target())))
                    .append(")");
        }
        // a Variant (its JSON text) as a list or a map: extracted to the type, from the JSON null where there is no
        // value (a list or a map is never NULL here: extracting from a NULL would be a Nullable(Array), refused,
        // measured; the empty one is its NULL)
        if (typeOf(c.value()) == SqlType.Scalar.JSON
                && (c.target() instanceof SqlType.Array || c.target() instanceof SqlType.Map)) {
            return writer.append("JSONExtract(coalesce(").expr(c.value(), 0).append(", 'null'), ")
                    .append(stringLit(castTypeName(c.target()))).append(")");
        }
        return super.variantAwareCast(writer, c);
    }

    /**
     * {@code NOT (x)}, its operand bracketed whole. ClickHouse reads {@code NOT (} as its function {@code not(}, so an
     * operand that merely starts with a bracket is cut short: {@code NOT (SELECT ...) = (SELECT ...)} parses as a call
     * whose argument list is a bare SELECT and is refused (PCT round 21, 2026-11-05: 89 tests' verdict statements, the
     * TDS message's {@code CASE WHEN NOT} over two counts). Bracketed whole, the call is the whole negation.
     */
    private SqlWriter notCall(SqlWriter writer, List<SqlExpr> a, int parentPrec) {
        if (3 < parentPrec) {
            writer.append("(");
        }
        writer.append("NOT (").expr(a.get(0), 0).append(")");
        if (3 < parentPrec) {
            writer.append(")");
        }
        return writer;
    }

    // ==================================================================
    // Scalar functions -- every SqlFn decided here
    // ==================================================================

    @Override
    protected SqlWriter call(SqlWriter writer, SqlExpr.Call c, int parentPrec) {
        List<SqlExpr> a = c.args();
        return switch (c.fn()) {
            case NULLIF -> writer.function("nullIf", c.args());
            // census J20 (2026-11-18): the one numeric rule, this dialect's full match (AnsiSqlRenderer.isNumeric)
            case IS_NUMERIC -> isNumeric(writer, c.args().get(0), parentPrec);
            // ---- each function as this dialect spells it, by name (the dialect program's Phase 1, D1, 2026-10-13:
            // an exhaustive switch; a spelling several databases share is a named helper of the base)
            // the ANSI operators
            case AND, OR, LESS, LESS_EQUAL, GREATER, GREATER_EQUAL, PLUS, MINUS, TIMES -> infix(writer, c, parentPrec);
            case EQUAL, NOT_EQUAL -> equalArm(writer, c, parentPrec);
            // the shared spellings (the base's named helpers)
            case NOT -> notCall(writer, c.args(), parentPrec);
            case NEGATE -> negation(writer, c.args());
            case IS_NULL -> isNullTest(writer, c.args());
            case IS_NOT_NULL -> isNotNullTest(writer, c.args());
            case IN -> inList(writer, c.args(), parentPrec);
            // 64-bit parse (PCT Long.MIN/MAX round-trips)
            case PARSE_INT -> parseInteger(writer, c.args().get(0));
            case CAST_INT, CAST_FLOAT -> rawCast(writer, c, parentPrec);
            case PI -> writer.append("pi()");
            case CEILING -> bigintOf(writer, "ceil", c.args());
            case FLOOR -> bigintOf(writer, "floor", c.args());
            case SIGN -> bigintOf(writer, "sign", c.args());
            case LPAD -> padWithSpace(writer, "lpad", c.args());
            case RPAD -> padWithSpace(writer, "rpad", c.args());
            // Pure's divide is a Float division: both operands DOUBLE
            case DIVIDE -> divideAsDoubles(writer, c.args());
            case XOR -> xorAsAndOr(writer, c.args(), parentPrec);
            case FLOAT_TO_TEXT -> floatToText(writer, c.args().get(0));
            // a Float's full-precision text: ClickHouse's own toString (its shortest digits; a NULL stays NULL, where
            // CAST to a non-Nullable String refuses one), never re-spelled
            case FLOAT_FULL_TEXT -> writer.append("toString(").expr(c.args().get(0), 0).append(")");
            case ERF -> writer.append("erf(toFloat64(").expr(a.get(0), 0).append("))");
            case DATETIME_TO_TEXT, DATETIME_CANON_TEXT, CELL_TEXT ->
                    throw expandedFirst(c);
            // the hooks: this dialect's own (or the base's refusal)
            case ROUND -> roundHalfEven(writer, c.args());
            case HASH -> hashSigned(writer, c.args());
            case BIT_AND, BIT_OR, BIT_XOR, BIT_SHIFT_LEFT, BIT_SHIFT_RIGHT -> bitOp(writer, c.fn(), c.args());
            case UNNEST -> unnestProjection(writer, c.args());
            case LIST_FILTER, LIST_TRANSFORM, LIST_CONCAT, LIST_GET, LIST_AT, LIST_POSITION, LIST_ZIP, LIST_DISTINCT,
                 LIST_APPEND, LIST_SUM, LIST_MIN, LIST_MAX, LIST_AVG, LIST_MEDIAN, LIST_MODE, LIST_SORT,
                 LIST_SORT_DESC, LIST_TAIL, LIST_INIT, LIST_PRODUCT, LIST_REDUCE, LIST_SLICE, LIST_BOOL_AND,
                 LIST_BOOL_OR, TYPEOF -> listCall(writer, c.fn(), c.args());
            case STRUCT_INSERT -> structInsert(writer, c.args());
            case PURE_SPLIT_PART -> splitPartCall(writer, c.args());
            case LIST_EXISTS -> listExists(writer, c.args());
            case ALL_DISTINCT -> allDistinct(writer, c.args());
            case LIST_FOR_ALL -> listForAll(writer, c.args());
            case TO_VARIANT -> variantConstruct(writer, c.args());
            case VARIANT_ELEMENTS -> variantElements(writer, c.args());
            case VARIANT_GET -> variantGet(writer, c.args());
            // this database's plain spellings: name(args)
            case ACOS, ACOS_IN_DOMAIN -> writer.function("acos", c.args());
            case ASIN, ASIN_IN_DOMAIN -> writer.function("asin", c.args());
            case ATAN -> writer.function("atan", c.args());
            case ATAN2 -> writer.function("atan2", c.args());
            case CBRT -> writer.function("cbrt", c.args());
            case COALESCE -> writer.function("coalesce", c.args());
            case COS -> writer.function("cos", c.args());
            case COSH -> writer.function("cosh", c.args());
            case DEGREES -> writer.function("degrees", c.args());
            case LOG10 -> writer.function("log10", c.args());
            case POW -> writer.function("pow", c.args());
            case RADIANS -> writer.function("radians", c.args());
            case SIN -> writer.function("sin", c.args());
            case SINH -> writer.function("sinh", c.args());
            case SQRT -> writer.function("sqrt", c.args());
            case TAN -> writer.function("tan", c.args());
            case LIST_FLATTEN -> writer.function("arrayFlatten", c.args());
            case MAP_KEYS -> writer.function("mapKeys", c.args());
            case MAP_VALUES -> writer.function("mapValues", c.args());
            case STARTS_WITH -> writer.function("startsWith", c.args());
            case ENDS_WITH -> writer.function("endsWith", c.args());
            case LIST_REVERSE -> writer.function("arrayReverse", c.args());
            case JARO_WINKLER -> writer.function("jaroWinklerSimilarity", c.args());
            case CHR -> writer.function("char", c.args());
            // refused by name (D1, measured 2026-10-13: ClickHouse cannot run DuckDB's spelling)
            // (ClickHouse's current_date is a function, current_date(): the bare keyword is an unknown identifier)
            case TODAY -> throw new DialectCapability("today() reached ClickHouse, which has no bare current_date");

            // an integer's abs is a UInt64 here: back to an Int64, raising where it does not fit (abs of Int64's least,
            // as DuckDB's overflow)
            case ABS -> typeOf(a.get(0)) == SqlType.Scalar.BIGINT || typeOf(a.get(0)) == SqlType.Scalar.INTEGER
                    ? writer.append("accurateCast(abs(").expr(a.get(0), 0).append("), 'Int64')")
                    : writer.append("abs(").expr(a.get(0), 0).append(")");
            // a raise: no function raises a computed message, so its text cast to an integer raises it, the
            // platform's markers around it, verbatim in the server's message
            // (materialize: a constant one would raise at analysis, in a branch not taken -- measured)
            case ERROR -> error(writer, c);
            case IS_DISTINCT_FROM, NULL_SAFE_NOT_EQUAL -> writer.append("NOT coalesce(").expr(a.get(0), 4).append(" = ")
                    .expr(a.get(1), 4).append(", isNull(").expr(a.get(0), 0).append(") AND isNull(").expr(a.get(1), 0)
                    .append("))");
            case SAME_IN_ORDER, SAME_IN_ANY_ORDER -> sameValues(writer, c);
            case NULL_SAFE_EQUAL -> writer.append("coalesce(").expr(a.get(0), 4).append(" = ").expr(a.get(1), 4)
                    .append(", isNull(").expr(a.get(0), 0).append(") AND isNull(").expr(a.get(1), 0).append("))");
            // NULL-ignoring, as DuckDB's concat
            case CONCAT -> writer.append("concat(").join(flattenConcat(a), ", ", this::asText).append(")");
            case CONCAT_JOIN -> writer.append("concat(").join(a, ", ", this::asText).append(")");
            // the product's join of a row's cells: the parts with their NULLs filtered out, joined (Phase 3). Each part
            // goes into the array as it is (already a text) -- asText's coalesce would turn the NULL the filter drops
            // into '' (lane round 75, 2026-11-17: 'a, , c')
            case CONCAT_WS -> writer.append("arrayStringConcat(arrayFilter(\"__x\" -> \"__x\" IS NOT NULL, [")
                    .list(a.subList(1, a.size())).append("]), ").expr(a.get(0), 0).append(")");
            // the platform guards a zero divisor with its own raise; ClickHouse folds a constant operation in a branch
            // not taken and raises its own (measured), so each is its non-raising form, the guard's message the one
            // a zero divisor raises; unguarded, a zero divisor is NULL, as DuckDB's (the OrZero forms answer 0). Pure's
            // mod takes the divisor's sign: ((a rem b) + b) rem b
            // (moduloOrZero takes no Decimal, measured; a Decimal's is plain modulo, under the same guard)
            case REM -> writer.append("(CASE WHEN ").expr(a.get(1), 0).append(" = 0 THEN NULL ELSE ")
                    .append(modulo(a)).append("(").piece(operand(a, 0)).append(", ").piece(operand(a, 1)).append(") END)");
            case MOD -> writer.append("(CASE WHEN ").expr(a.get(1), 0).append(" = 0 THEN NULL ELSE ").append(modulo(a))
                    .append("(").append(modulo(a)).append("(").piece(operand(a, 0)).append(", ").piece(operand(a, 1))
                    .append(") + ").piece(operand(a, 1)).append(", ").piece(operand(a, 1)).append(") END)");
            case INT_DIVIDE -> writer.append("(CASE WHEN ").expr(a.get(1), 0).append(" = 0 THEN NULL ELSE intDivOrZero(")
                    .expr(a.get(0), 0).append(", ").expr(a.get(1), 0).append(") END)");
            case DECIMAL_TO_TEXT -> writer.expr(varcharCast(c.args().get(0)), parentPrec);
            case BOOL_TO_TEXT -> writer.append("toString(").expr(a.get(0), 0).append(")");
            case BIT_NOT -> writer.append("bitNot(toInt64(").expr(a.get(0), 0).append("))");
            case COT -> writer.append("(1 / tan(").expr(a.get(0), 0).append("))");
            case ROUND_HALF_UP -> roundHalfUp(writer, c);
            // the database's own ROUND over the arguments as given (legend-engine's roundOfTheDatabase, L4)
            case ROUND_RAW, DECIMAL_RAW -> asGiven(writer, c, "round", null);

            // exp and log are approximations here (exp(1) is 2.718281828460626, log(e()) 0.9999999987491066, measured);
            // pow and log2 are exact, DuckDB's bits
            case EXP -> writer.append("pow(e(), toFloat64(").expr(a.get(0), 0).append("))");
            case LN -> writer.append("(log2(toFloat64(").expr(a.get(0), 0).append(")) / log2(e()))");
            // tanh too (tanh(3.14) is 1.2e-8 off, measured): 1 - 2 / (e^2x + 1), +-1 where e^2x overflows
            case TANH -> writer.append("(1 - 2 / (pow(e(), 2 * toFloat64(").expr(a.get(0), 0).append(")) + 1))");
            // a Decimal and a Float64 have no supertype here: unified (arrayLit's rule)
            case GREATEST -> writer.append("greatest(").join(a, ", ", unified(a)).append(")");
            case LEAST -> writer.append("least(").join(a, ", ", unified(a)).append(")");
            // ---- strings (UTF-8: the plain ones count bytes)
            // (an unsigned answer is an Int64: a CASE of UInt64 and Int64 has no common type, measured)
            case LENGTH -> writer.append("toInt64(lengthUTF8(").expr(a.get(0), 0).append("))");
            case LOWER -> writer.append("lowerUTF8(").expr(a.get(0), 0).append(")");
            case UPPER -> writer.append("upperUTF8(").expr(a.get(0), 0).append(")");
            case UC_FIRST -> writer.append("concat(upperUTF8(substringUTF8(").expr(a.get(0), 0)
                    .append(", 1, 1)), substringUTF8(").expr(a.get(0), 0).append(", 2))");
            case LC_FIRST -> writer.append("concat(lowerUTF8(substringUTF8(").expr(a.get(0), 0)
                    .append(", 1, 1)), substringUTF8(").expr(a.get(0), 0).append(", 2))");
            // the binary collation (the B2d.3 audit's M4, 2026-11-12): not measured on ClickHouse, so refused by name
            case BINARY_COLLATE -> throw new com.legend.sql.DialectCapability("a binary collation (texts ordered by their"
                    + " code points) reached ClickHouse, whose binary collation is not measured");
            case SUBSTRING, SUBSTRING_AS_GIVEN -> writer.append("substringUTF8(").list(a).append(")");
            case LEFT -> writer.append("leftUTF8(").list(a).append(")");
            case RIGHT -> writer.append("rightUTF8(").list(a).append(")");
            case STRPOS -> writer.append("toInt64(positionUTF8(").list(a).append("))");
            case REVERSE_STRING -> writer.append("reverseUTF8(").expr(a.get(0), 0).append(")");
            case REPLACE -> writer.append("replaceAll(").list(a).append(")");
            // translate maps ASCII only; translateUTF8 maps any character (both delete past to's end, measured on
            // 25.8, and both take from and to as constants, refusing a column itself)
            case TRANSLATE -> writer.function("translateUTF8", c.args());
            case LEVENSHTEIN -> writer.append("toInt64(editDistanceUTF8(").list(a).append("))");
            case REPEAT_STR -> writer.append("repeat(").expr(a.get(0), 0).append(", toUInt64(greatest(").expr(a.get(1), 0)
                    .append(", 0)))");
            case ASCII_CODE -> writer.append("toInt64(ascii(").expr(a.get(0), 0).append("))");
            // DuckDB's split_part: the empty string past the end
            // a function making a list takes no Nullable text (a list is never NULL, measured): the text past NULL,
            // its answer NULL's (split_part's NULL, a split's or a match list's empty list)
            case SPLIT_PART -> writer.append("if(isNull(").expr(a.get(0), 0).append("), NULL, coalesce(arrayElement(")
                    .append("splitByString(").expr(a.get(1), 0).append(", ifNull(").expr(a.get(0), 0).append(", '')), ")
                    .expr(a.get(2), 0).append("), ''))");
            case MATCHES -> writer.append("match(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0).append(")");
            case REGEXP_FULL_MATCH -> writer.append("match(").expr(a.get(0), 0).append(", ").piece(anchored(a.get(1)))
                    .append(")");
            case REGEXP_EXTRACT -> regexpExtractArm(writer, c);
            // extractAll answers the first group where the pattern has one (measured): the pattern in one group of
            // its own is the whole match, DuckDB's group 0; a numbered group from every match's groups
            case REGEXP_EXTRACT_ALL -> regexpExtractAll(writer, c);
            // DuckDB replaces the first match unless 'g'; its \1 group references are ClickHouse's own
            case REGEXP_REPLACE -> regexpReplace(writer, c);
            case SPLIT -> writer.append("if(isNull(").expr(a.get(0), 0).append("), [], splitByString(").expr(a.get(1), 0)
                    .append(", ifNull(").expr(a.get(0), 0).append(", '')))");
            case TRIM, LTRIM, RTRIM -> trimArm(writer, c);
            case ENCODE_BASE64 -> writer.append("base64Encode(").expr(a.get(0), 0).append(")");
            case DECODE_BASE64 -> writer.append("base64Decode(").expr(a.get(0), 0).append(")");
            case MD5 -> writer.append("lower(hex(MD5(").expr(a.get(0), 0).append(")))");
            case SHA1 -> writer.append("lower(hex(SHA1(").expr(a.get(0), 0).append(")))");
            case SHA256 -> writer.append("lower(hex(SHA256(").expr(a.get(0), 0).append(")))");
            case GUID -> writer.append("toString(generateUUIDv4())");
            case RANDOM -> writer.append("randCanonical()");
            // printf takes native numbers and strings (a Decimal is refused, measured)
            // printf takes a Float64 for %f and only a String for %s: a Float under %s is its Pure text
            case FORMAT -> formatCall(writer, c);
            case CURRENT_USER_FN -> writer.append("currentUser()");

            // ---- temporal (temporal(): call is held to 250 lines)
            case NOW, DATE_TRUNC_DAY, DATE_TRUNC, PARSE_DATE, EXTRACT, MAKE_DATE, MAKE_TIMESTAMP, ADD_INTERVAL,
                 ADD_INTERVAL_TEMPORAL, DATE_DIFF, TIME_BUCKET, TIMEZONE, DATE_AT_TIME, EPOCH_SECONDS, EPOCH_MS, EPOCH_NS, FROM_EPOCH_NS,
                 FROM_EPOCH_SECONDS, FROM_EPOCH_MS, DAYNAME, MONTHNAME, STRFTIME, STRPTIME -> temporal(writer, c, a);
            // ---- lists whose first argument is no list
            case LIST_LENGTH -> writer.append("toInt64(length(").piece(list(a.get(0))).append("))");
            // DuckDB's range: [start, stop) by step, as ClickHouse's
            case RANGE_FN -> rangeFn(writer, c);
            case REPEAT_VALUE -> writer.append("arrayWithConstant(toUInt64(greatest(").expr(a.get(1), 0).append(", 0)), ")
                    .expr(a.get(0), 0).append(")");

            // ---- maps
            case MAP_EMPTY -> writer.append("map()");
            case MAP_FROM_LISTS -> writer.append("mapFromArrays(").list(a).append(")");
            // the entries are (key, value) tuples
            case MAP_FROM_ENTRIES -> writer.append("mapFromArrays(arrayMap(\"__e\" -> tupleElement(\"__e\", 1), ")
                    .expr(a.get(0), 0).append("), arrayMap(\"__e\" -> tupleElement(\"__e\", 2), ").expr(a.get(0), 0)
                    .append("))");
            case MAP_EXTRACT -> writer.append("if(mapContains(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0)
                    .append("), [").expr(a.get(0), 0).append("[").expr(a.get(1), 0).append("]], [])");
            case MAP_CONCAT -> writer.append("mapUpdate(").list(a).append(")");

            // ---- variant
            // in DuckDB's json_type vocabulary, which the lowering compares against
            case JSON_TYPE -> writer.append("multiIf(isNull(").expr(a.get(0), 0).append("), NULL, JSONType(").expr(a.get(0), 0)
                    .append(") = 'Null', 'NULL', JSONType(").expr(a.get(0), 0).append(") = 'String', 'VARCHAR', JSONType(")
                    .expr(a.get(0), 0).append(") = 'Bool', 'BOOLEAN', JSONType(").expr(a.get(0), 0)
                    .append(") IN ('Int64', 'UInt64'), 'BIGINT', JSONType(").expr(a.get(0), 0)
                    .append(") = 'Array', 'ARRAY', JSONType(").expr(a.get(0), 0).append(") = 'Object', 'OBJECT', 'DOUBLE')");
            case JSON_ARRAY_LENGTH -> writer.append("JSONLength(").expr(a.get(0), 0).append(")");
            case JSON_PRETTY -> throw wall(c.fn(), "ClickHouse has no JSON pretty-printer");
            case JSON_MERGE_PATCH -> throw wall(c.fn(), "ClickHouse has no JSON merge patch");
        };
    }

    /** two instances' equality: a Tuple's = answers NULL where a field is NULL on either side ((1, NULL) = (1, NULL)
     * and (1, NULL) = (1, 'x') are NULL, measured), and an array's compares its elements NULL-safe, a nested Tuple
     * too ([(1, NULL)] = [(1, NULL)] is 1, [(1, NULL)] = [(1, 'x')] is 0, measured): each instance in a list */
    private SqlWriter equalArm(SqlWriter writer, SqlExpr.Call c, int parentPrec) {
        List<SqlExpr> a = c.args();
        if (a.size() == 2
                && typeOf(a.get(0)) instanceof SqlType.Struct && typeOf(a.get(1)) instanceof SqlType.Struct) {
            return writer.append("([").expr(a.get(0), 0).append(c.fn() == SqlFn.EQUAL ? "] = [" : "] != [")
                    .expr(a.get(1), 0).append("])");
        }
        return infix(writer, c, parentPrec);
    }

    /** The {@code ERROR} arm of {@link #call}: a parse of the enveloped message as an Int64, which fails with the
     *  message quoted. It ends in an empty text of {@code rand(n)}'s, {@code n} its own in the statement, so the
     *  server neither folds it as a constant nor makes two raises one: 26.3 evaluated a raise its CASE's guard held
     *  back wherever the same raise stood twice in one WHERE (one shared expression, computed eagerly: the documents'
     *  {@code latest - 2y}, its date check nested in its month check, measured 2026-11-07 -- even throwIf raised
     *  there; distinct raises answer, as on 25.8). */
    /** {@inheritDoc} A computed key its select names is written by that name. A raise is written with its own
     *  {@code rand(n)} ({@link #error}), here and in the guards the writing adds (a date's range, {@code ADD_INTERVAL}),
     *  so a key holding one is written two ways, and ClickHouse, which matches a select's values to its keys by their
     *  text, refused the select ("Column 'x' is not under aggregate function and not in GROUP BY keys", measured
     *  2026-11-09 on 26.3.60.2 with {@code clickhouse local}; by the alias it answers, an alias that shadows its own
     *  column too). Found by the final review of PR #81: a date key's range guard (adjust under groupBy). */
    @Override
    protected SqlWriter groupByKeys(SqlWriter writer, SqlSelect s) {
        String separator = "";
        for (SqlExpr key : s.groupBy()) {
            writer.append(separator);
            separator = ", ";
            String alias = key instanceof SqlExpr.Column ? null : s.projections().stream()
                    .filter(p -> p.alias() != null && p.expr().equals(key) && (p.out() == null
                            || p.out().origin() != com.legend.sql.OutputCol.Origin.PER_KEY))
                    .map(SqlSelect.Projection::alias)
                    .findFirst().orElse(null);
            if (alias != null) {
                writer.append(aliasIdent(alias));
            } else {
                writer.expr(key, 0);
            }
        }
        return writer;
    }

    /** Whether the database computes {@code operand} (no literal the statement writes). */
    private static boolean computed(SqlExpr operand) {
        return !(operand instanceof SqlExpr.StringLit || operand instanceof SqlExpr.IntLit
                || operand instanceof SqlExpr.FloatLit || operand instanceof SqlExpr.DecimalLit
                || operand instanceof SqlExpr.BoolLit || operand instanceof SqlExpr.DateLit
                || operand instanceof SqlExpr.TimestampLit);
    }

    private SqlWriter error(SqlWriter writer, SqlExpr.Call c) {
        // a raise's message as this dialect writes it (raised: the product's kind, the edge's sentence; D1.1), in
        // main's unfoldable form (each raise its own rand(n), #81; merged 2026-11-14)
        List<SqlExpr> a = raised(c).args();
        writer.append("toInt64(");
        // inside a lambda's CASE every branch is evaluated (lambdas): the raise carries the condition its branch is
        // taken on, and elsewhere casts '0', which raises nothing (measured: ['o','m','r'] for a guarded substring
        // over ['Doe','Smith','Branche'], the raise kept for ['Doe','S','Branche'])
        boolean guarded = lambdas[0] > 0 && !raiseGuards.isEmpty();
        if (guarded) {
            List<SqlWriter.Piece> outermostFirst = new ArrayList<>(raiseGuards);
            java.util.Collections.reverse(outermostFirst);
            writer.append("if(");
            if (outermostFirst.size() == 1) {
                writer.piece(outermostFirst.get(0));
            } else {
                // a branch inside another's: each condition its own operand of the AND
                writer.join(outermostFirst, " AND ", (w, g) -> w.append("(").piece(g).append(")"));
            }
            writer.append(", ");
        }
        writer.append("concat(char(31), ");
        if (a.size() > 1) {
            writer.expr(a.get(1), 0).append(", char(30), ");
        }
        // the server's error text quotes the message as a string literal, a quote in it escaped (\', measured):
        // each quote travels as the envelope's quote mark (RaisedErrors.QUOTE_MARK), as SQLite's
        writer.append("replaceAll(toString(").expr(a.get(0), 0)
                .append("), '\\'', char(29)), char(31), substring(toString(rand(" + (++raises[0])
                        + ")), 1, 0)");
        // each value the database computes for the raise, read and kept empty, never NULL (a NULL concat raises
        // nothing): a raise that reads no column, in a CASE after an ARRAY JOIN, is evaluated on every row, its
        // guard's false ones too (measured on 26.3.60.2 for PR #130, 2026-11-21: flatten's
        // testFlatten_LateralJoin_Nested_Extend raised its at() check on rows whose collection holds its element;
        // with the read it answers its ten rows. Until B1 the edge's sentence read these values) -- no words, no value
        // in the text
        if (c.args().get(0) instanceof SqlExpr.RaiseText rt) {
            for (SqlExpr operand : rt.operands()) {
                if (computed(operand)) {
                    writer.append(", substring(coalesce(toString(").expr(operand, 0).append("), ''), 1, 0)");
                }
            }
        }
        writer.append(")");
        return writer.append(guarded ? ", '0'))" : ")");
    }

    /** A raise of {@code kind} over {@code facts}, lite's own sentence of them (stage B's BE-P, 2026-11-21: a date
     *  outside ClickHouse's years, which it clamps to the end it passed, a wrong value; until then the sentence was the
     *  operand). */
    private static SqlExpr.Call raised(com.legend.sql.RaiseKind kind, String... facts) {
        return SqlExpr.Call.of(SqlFn.ERROR, new SqlExpr.RaiseText(kind,
                java.util.Arrays.stream(facts).map(f -> (SqlExpr) new SqlExpr.StringLit(f)).toList()));
    }

    /** Whether {@code date} moved by {@code n} of {@code unit} leaves ClickHouse's dates, 1900-01-01 to the last
     *  microsecond of 2299-12-31: a calendar unit by the year it reaches, any other by the microseconds since the
     *  epoch it reaches, each in Int128 (a large count overflows Int64). NULL where either is. */
    private SqlWriter.Piece outsideDates(com.legend.sql.DatePart unit, SqlExpr date, SqlExpr n) {
        long micros = switch (unit) {
            case YEAR, MONTH -> 0;
            case WEEK -> 604_800_000_000L;
            case DAY -> 86_400_000_000L;
            case HOUR -> 3_600_000_000L;
            case MINUTE -> 60_000_000L;
            case SECOND -> 1_000_000L;
            case MILLISECOND -> 1_000L;
            case MICROSECOND -> 1L;
            case QUARTER, NANOSECOND, DAY_OF_YEAR, ISO_DAY_OF_WEEK -> throw new IllegalStateException("the unit " + unit
                    + " reached the date range check: refused before it");
        };
        if (unit == com.legend.sql.DatePart.YEAR) {
            return w -> w.append("(toInt128(toYear(").expr(date, 0).append(")) + toInt128(").expr(n, 0)
                    .append(")) NOT BETWEEN 1900 AND 2299");
        }
        if (unit == com.legend.sql.DatePart.MONTH) {
            return w -> w.append("intDiv(toInt128(toYear(").expr(date, 0).append(")) * 12 + toMonth(").expr(date, 0)
                    .append(") - 1 + toInt128(").expr(n, 0).append("), 12) NOT BETWEEN 1900 AND 2299");
        }
        return w -> w.append("(toInt128(toUnixTimestamp64Micro(toDateTime64(").expr(date, 0).append(", 6, 'UTC'))) +"
                + " toInt128(").expr(n, 0).append(") * " + micros + ") NOT BETWEEN -2208988800000000 AND"
                + " 10413791999999999");
    }

    /** The {@code ROUND_HALF_UP} arm of {@link #call}. */
    private SqlWriter roundHalfUp(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        writer.append("round(toDecimal128(").expr(a.get(0), 0).append(", 18)");
        if (a.size() > 1) {
            writer.append(", ").expr(a.get(1), 0);
        }
        return writer.append(")");
    }

    /** The {@code REGEXP_EXTRACT} arm of {@link #call}. */
    private SqlWriter regexpExtractArm(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        if (a.size() > 2 && !(a.get(2) instanceof SqlExpr.IntLit g && g.value() == 0)) {
            return writer.append("regexpExtract(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0).append(", ")
                    .expr(a.get(2), 0).append(")");
        }
        return writer.append("regexpExtract(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0).append(", 0)");
    }

    /** The {@code REGEXP_EXTRACT_ALL} arm of {@link #call}. */
    private SqlWriter regexpExtractAll(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        writer.append("if(isNull(").expr(a.get(0), 0).append("), [], ");
        SqlWriter.Piece text = w -> w.append("ifNull(").expr(a.get(0), 0).append(", '')");
        return (a.size() > 2 && !(a.get(2) instanceof SqlExpr.IntLit g && g.value() == 0)
                ? writer.append("arrayMap(\"__g\" -> arrayElement(\"__g\", ").expr(a.get(2), 0)
                        .append("), extractAllGroupsVertical(").piece(text).append(", ").expr(a.get(1), 0)
                        .append("))")
                : writer.append("extractAll(").piece(text).append(", concat('(', ").expr(a.get(1), 0)
                        .append(", ')'))")).append(")");
    }

    /** The {@code REGEXP_REPLACE} arm of {@link #call}. */
    private SqlWriter regexpReplace(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        boolean global = a.size() > 3 && a.get(3) instanceof SqlExpr.StringLit o && o.value().contains("g");
        return writer.append(global ? "replaceRegexpAll(" : "replaceRegexpOne(").list(a.subList(0, 3)).append(")");
    }

    /** The {@code TRIM}, {@code LTRIM}, {@code RTRIM} arm of {@link #call}. */
    private SqlWriter trimArm(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        String side = c.fn() == SqlFn.TRIM ? "BOTH" : c.fn() == SqlFn.LTRIM ? "LEADING" : "TRAILING";
        if (a.size() == 1) {
            return writer.append("trim(" + side + " ' ' FROM ").expr(a.get(0), 0).append(")");
        }
        return writer.append("trim(" + side + " ").expr(a.get(1), 0).append(" FROM ").expr(a.get(0), 0).append(")");
    }

    /** The {@code RANGE_FN} arm of {@link #call}. */
    private SqlWriter rangeFn(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        if (a.size() == 1) {
            return writer.append("arrayMap(\"__g\" -> toInt64(\"__g\"), range(toInt64(").expr(a.get(0), 0)
                    .append(")))");
        }
        if (a.size() == 3) {
            // a constant step is folded before its guard runs (range's own error over the guard's, measured)
            return writer.append("arrayMap(\"__g\" -> toInt64(\"__g\"), range(").expr(a.get(0), 0).append(", ")
                    .expr(a.get(1), 0).append(", materialize(").expr(a.get(2), 0).append(")))");
        }
        return writer.append("arrayMap(\"__g\" -> toInt64(\"__g\"), range(").list(a).append("))");
    }

    /** format(template, values...) as printf: each value as printf takes it (the call arm's comment says how). */
    private SqlWriter formatCall(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        List<Character> conversions = a.get(0) instanceof SqlExpr.StringLit f ? conversions(f.value()) : null;
        writer.append("printf(").expr(a.get(0), 0);
        for (int i = 1; i < a.size(); i++) {
            SqlExpr x = a.get(i);
            boolean real = typeOf(x) instanceof SqlType.Decimal || x instanceof SqlExpr.FloatLit
                    || x instanceof SqlExpr.DecimalLit || typeOf(x) == SqlType.Scalar.DOUBLE;
            writer.append(", ");
            boolean asText = conversions != null && i - 1 < conversions.size() && conversions.get(i - 1) == 's';
            if (real && asText) {
                // a Float under %s is its toString: S311's one call (the plan's row 10, 2026-11-16; until then Pure's
                // literal canon, FLOAT_CANON's portable spelling)
                writer.expr(SqlExpr.Call.of(SqlFn.FLOAT_TO_TEXT, new SqlExpr.Cast(x, SqlType.Scalar.DOUBLE, SqlExpr.Reason.DIALECT)), 0);
            } else if (asText && (typeOf(x) == SqlType.Scalar.BOOLEAN || typeOf(x) == SqlType.Scalar.BIGINT
                    || typeOf(x) == SqlType.Scalar.INTEGER)) {
                // %s takes only a String (a Bool or an Int64 is refused, measured): its text
                writer.append("toString(").expr(x, 0).append(")");
            } else if (real && typeOf(x) != SqlType.Scalar.DOUBLE) {
                writer.append("toFloat64(").expr(x, 0).append(")");
            } else {
                writer.expr(x, 0);
            }
        }
        return writer.append(")");
    }

    /**
     * DuckDB's time_bucket: a fixed unit binned from 1970-01-01 (a week from the Monday 1969-12-29) in epoch
     * microseconds, floored in integers; a month or a year by the month index since 1970-01, floored to the bucket's
     * size. {@code toStartOfInterval} counts unsigned units, wrapping before 1970 (1951 bucketed to 2087, measured).
     */
    private SqlWriter.Piece timeBucket(List<SqlExpr> a) {
        com.legend.sql.DatePart unit = part(a.get(0));
        SqlWriter.Piece n = w -> w.append("toInt64(").expr(a.get(1), 0).append(")");
        Long micros = bucketMicros(unit);
        if (micros != null) {
            long origin = unit == com.legend.sql.DatePart.WEEK ? -3L * 86400000000L : 0L;
            SqlWriter.Piece x = w -> w.append("(toUnixTimestamp64Micro(toDateTime64(").expr(a.get(2), 0)
                    .append(", 6, 'UTC')) - (" + origin + "))");
            SqlWriter.Piece u = w -> w.append("(").piece(n).append(" * " + micros + ")");
            return w -> w.append("fromUnixTimestamp64Micro(").piece(x).append(" - ((").piece(x).append(" % ").piece(u)
                    .append(") + ").piece(u).append(") % ").piece(u).append(" + (" + origin + "), 'UTC')");
        }
        Integer months = unit == com.legend.sql.DatePart.MONTH ? Integer.valueOf(1)
                : unit == com.legend.sql.DatePart.YEAR ? Integer.valueOf(12) : null;
        if (months == null) {
            throw new DialectCapability("a " + unit + " time bucket reached ClickHouse");
        }
        SqlWriter.Piece m = w -> w.append("((toYear(").expr(a.get(2), 0).append(") - 1970) * 12 + toMonth(")
                .expr(a.get(2), 0).append(") - 1)");
        SqlWriter.Piece size = w -> w.append("(").piece(n).append(" * " + months + ")");
        return w -> w.append("toDateTime64(addMonths(toDate32('1970-01-01'), ").piece(m).append(" - ((").piece(m)
                .append(" % ").piece(size).append(") + ").piece(size).append(") % ").piece(size).append("), 6, 'UTC')");
    }

    /** A fixed-length bucket's length in microseconds; null for a calendar one. */
    private static @com.legend.base.Nullable Long bucketMicros(com.legend.sql.DatePart unit) {
        return switch (unit) {
            case WEEK -> 7L * 86400000000L;
            case DAY -> 86400000000L;
            case HOUR -> 3600000000L;
            case MINUTE -> 60000000L;
            case SECOND -> 1000000L;
            case MILLISECOND -> 1000L;
            case MICROSECOND -> 1L;
            case YEAR, QUARTER, MONTH, NANOSECOND, DAY_OF_YEAR, ISO_DAY_OF_WEEK -> null;
        };
    }

    /** A unit as ClickHouse's dateDiff names it. */
    private static String diffUnit(com.legend.sql.DatePart unit) {
        return switch (unit) {
            case YEAR -> "year";
            case QUARTER -> "quarter";
            case MONTH -> "month";
            case WEEK -> "week";
            case DAY -> "day";
            case HOUR -> "hour";
            case MINUTE -> "minute";
            case SECOND -> "second";
            case MILLISECOND -> "millisecond";
            case MICROSECOND -> "microsecond";
            case DAY_OF_YEAR, ISO_DAY_OF_WEEK, NANOSECOND -> throw new DialectCapability("dateDiff of " + unit
                    + " has no ClickHouse spelling");
        };
    }

    /** A modulo's operand: beside a Decimal, both are Decimal128s of the larger scale (an Int64 modulo a Decimal is
     *  wrong, 5 % 2.5 is 0.5; and Decimals of two scales too, 5 % 1.5 at scales 18 and 1 is 5e-18, measured). */
    private static SqlWriter.Piece operand(List<SqlExpr> a, int i) {
        Integer s0 = decimalScale(a.get(0));
        Integer s1 = decimalScale(a.get(1));
        if (s0 == null && s1 == null) {
            return w -> w.expr(a.get(i), 0);
        }
        int scale = Math.max(s0 == null ? 0 : s0, s1 == null ? 0 : s1);
        return w -> w.append("toDecimal128(").expr(a.get(i), 0).append(", " + scale + ")");
    }

    /** {@code e}'s scale where it is a Decimal (a Float literal is one by its digits), else null. */
    private static @com.legend.base.Nullable Integer decimalScale(SqlExpr e) {
        if (e instanceof SqlExpr.FloatLit f && com.legend.sql.SqlTyping.floatDecimal(f.value()) instanceof java.math.BigDecimal b) {
            return Math.max(b.stripTrailingZeros().scale(), 0);
        }
        return typeOf(e) instanceof SqlType.Decimal d ? d.scale() : null;
    }

    /** The modulo for these operands: moduloOrZero (no constant-folded raise), plain modulo over a Decimal. */
    private static String modulo(List<SqlExpr> a) {
        return typeOf(a.get(0)) instanceof SqlType.Decimal || typeOf(a.get(1)) instanceof SqlType.Decimal
                || a.get(0) instanceof SqlExpr.FloatLit || a.get(1) instanceof SqlExpr.FloatLit ? "modulo" : "moduloOrZero";
    }

    /** The temporal arms of {@link #call} (held to its 250 lines). */
    private SqlWriter temporal(SqlWriter writer, SqlExpr.Call c, List<SqlExpr> a) {
        return switch (c.fn()) {
            case NOW -> writer.append("now64(6, 'UTC')");
            case DATE_TRUNC_DAY -> writer.append("toDate32(").expr(a.get(0), 0).append(")");
            case DATE_TRUNC -> {
                com.legend.sql.DatePart part = part(a.get(0));
                yield switch (part) {
                    case YEAR -> writer.append("toDate32(toStartOfYear(").expr(a.get(1), 0).append("))");
                    case QUARTER -> writer.append("toDate32(toStartOfQuarter(").expr(a.get(1), 0).append("))");
                    case MONTH -> writer.append("toDate32(toStartOfMonth(").expr(a.get(1), 0).append("))");
                    case WEEK -> writer.append("toDate32(toMonday(").expr(a.get(1), 0).append("))");
                    case DAY -> writer.append("toDateTime64(toDate32(").expr(a.get(1), 0).append("), 6, 'UTC')");
                    case HOUR -> writer.append("toStartOfHour(").expr(a.get(1), 0).append(")");
                    case MINUTE -> writer.append("toStartOfMinute(").expr(a.get(1), 0).append(")");
                    case SECOND -> writer.append("toStartOfSecond(").expr(a.get(1), 0).append(")");
                    case MILLISECOND, MICROSECOND, NANOSECOND, DAY_OF_YEAR, ISO_DAY_OF_WEEK -> throw new DialectCapability(
                            "date_trunc " + part + " has no ClickHouse spelling");
                };
            }
            case PARSE_DATE -> writer.append("parseDateTime64BestEffort(").expr(a.get(0), 0).append(", 6, 'UTC')");
            case EXTRACT -> writer.piece(extract(a));
            case MAKE_DATE -> writer.append("makeDate32(").list(a).append(")");
            case MAKE_TIMESTAMP -> {
                if (a.size() != 6) {
                    throw wall(c.fn(), "make_timestamp of " + a.size() + " arguments");
                }
                yield writer.append("addMicroseconds(toDateTime64(makeDateTime(").list(a.subList(0, 5))
                        .append(", 0, 'UTC'), 6, 'UTC'), toInt64(round(toFloat64(").expr(a.get(5), 0)
                        .append(") * 1000000)))");
            }
            case ADD_INTERVAL, ADD_INTERVAL_TEMPORAL -> {
                com.legend.sql.DatePart unit = part(a.get(0));
                String fn = switch (unit) {
                    case YEAR -> "addYears";
                    case MONTH -> "addMonths";
                    case WEEK -> "addWeeks";
                    case DAY -> "addDays";
                    case HOUR -> "addHours";
                    case MINUTE -> "addMinutes";
                    case SECOND -> "addSeconds";
                    case MILLISECOND -> "addMilliseconds";
                    case MICROSECOND -> "addMicroseconds";
                    case QUARTER, NANOSECOND, DAY_OF_YEAR, ISO_DAY_OF_WEEK -> throw wall(c.fn(), "the unit " + unit);
                };
                // ClickHouse clamps a date past its years 1900 to 2299 to the end it passed (measured: 2407 answered
                // as 2299-12-31), a wrong value: the date the arithmetic reaches, in a wider integer, is checked
                // first and raised outside them (2026-10-20, the parity phase)
                SqlType slot = typeOf(c);
                // in a lambda the raise carries the range check (guardedError: a CASE there evaluates every branch)
                SqlWriter.Piece outside = outsideDates(unit, a.get(2), a.get(1));
                SqlWriter.Piece raise = x -> guardedError(x, raised(com.legend.sql.RaiseKind.DATE_OUTSIDE_YEARS, "1900", "2299", "ClickHouse"),
                        outside);
                yield writer.append("CASE WHEN ").piece(outside).append(" THEN ")
                        .piece(slot == null ? raise : x -> x.append("CAST(").piece(raise)
                                .append(" AS " + castTypeName(slot) + ")"))
                        .append(" ELSE " + fn + "(").expr(a.get(2), 0).append(", ").expr(a.get(1), 0)
                        .append(") END");
            }
            // DuckDB's date_diff counts boundaries crossed, as ClickHouse's dateDiff does
            // the platform's week index counts days from an ancient Sunday (0001-01-07, Scalars.sundayIndex), before
            // Date32's first day (1900-01-01: an earlier date clamps to it, measured); a difference of indices is the
            // same from any Sunday a whole number of weeks away, and 1900-01-07 is one, within the range
            case DATE_DIFF -> {
                writer.append("dateDiff(").append(stringLit(diffUnit(part(a.get(0))))).append(", ");
                if (a.get(1) instanceof SqlExpr.DateLit d && d.iso().equals("0001-01-07")) {
                    writer.append(dateLit("1900-01-07"));
                } else {
                    writer.expr(a.get(1), 0);
                }
                yield writer.append(", ").expr(a.get(2), 0).append(")");
            }
            case TIME_BUCKET -> writer.piece(timeBucket(a));
            // the wall clock in the zone at the instant (DuckDB's of a zoned value, Trino's), as a naive UTC value:
            // toTimeZone keeps the instant and changes only how it prints (measured)
            case DATE_AT_TIME -> throw new DialectCapability("a time of day: ClickHouse's Time type is experimental");
            // a plain value read as a wall time in the zone (instantIn's inner call): its text read in the zone, the
            // instant as the naive UTC value every other arm reads (the correctness audit's S3, A6, 2026-11-10: until
            // then read as a UTC instant, shifted the wrong way). Measured with clickhouse local 25.8 against DuckDB's
            // timezone(): equal, but at a DST change's repeated hour, read in its earlier offset (DuckDB: its later)
            case TIMEZONE -> {
                if (!zonedInstant(a.get(1))) {
                    yield writer.append("toTimeZone(toDateTime64(toString(").expr(a.get(1), 0).append("), 6, ")
                            .expr(a.get(0), 0).append("), 'UTC')");
                }
                yield writer.append("addSeconds(toDateTime64(").expr(a.get(1), 0)
                        .append(", 6, 'UTC'), timeZoneOffset(toTimeZone(toDateTime64(").expr(a.get(1), 0)
                        .append(", 6, 'UTC'), ").expr(a.get(0), 0).append(")))");
            }
            // (of a DateTime64: a Date32 is refused, measured)
            case EPOCH_SECONDS -> writer.append("(toFloat64(toUnixTimestamp64Micro(toDateTime64(").expr(a.get(0), 0)
                    .append(", 6, 'UTC'))) / 1000000)");
            case EPOCH_NS, FROM_EPOCH_NS -> throw new DialectCapability("a nanosecond epoch: ClickHouse keeps"
                    + " microseconds (the Cypher island's nanosecond leg is DuckDB's)");
            case EPOCH_MS -> writer.append("toUnixTimestamp64Milli(toDateTime64(").expr(a.get(0), 0)
                    .append(", 6, 'UTC'))");
            case FROM_EPOCH_SECONDS -> writer.append("fromUnixTimestamp64Micro(toInt64(").expr(a.get(0), 0)
                    .append(" * 1000000), 'UTC')");
            case FROM_EPOCH_MS -> writer.append("fromUnixTimestamp64Milli(toInt64(").expr(a.get(0), 0)
                    .append("), 'UTC')");
            case DAYNAME -> writer.append("dateName('weekday', ").expr(a.get(0), 0).append(")");
            case MONTHNAME -> writer.append("dateName('month', ").expr(a.get(0), 0).append(")");
            case STRFTIME -> {
                if (!(a.get(1) instanceof SqlExpr.FormatLit)) {
                    throw wall(c.fn(), "a date format that is not a format literal: its codes are DuckDB's");
                }
                yield writer.piece(formatted(a.get(0), ((SqlExpr.FormatLit) a.get(1)).parts()));
            }
            case STRPTIME -> {
                if (!(a.get(1) instanceof SqlExpr.FormatLit)) {
                    throw wall(c.fn(), "a date format that is not a format literal: its codes are DuckDB's");
                }
                yield writer.append("toDateTime64(parseDateTime(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0)
                        .append(", 'UTC'), 6, 'UTC')");
            }

            default -> throw new IllegalStateException("not a temporal call: " + c.fn());
        };
    }

    /** A CONCAT argument as text (ClickHouse's concat is NULL if any argument is: a NULL is ''). */
    private void asText(SqlWriter w, SqlExpr e) {
        w.append("coalesce(toString(").expr(e, 0).append("), '')");
    }

    private static DialectCapability wall(SqlFn fn, String why) {
        return new DialectCapability(fn + " reached ClickHouse: " + why);
    }

    private SqlWriter.Piece anchored(SqlExpr p) {
        if (p instanceof SqlExpr.StringLit lit) {
            String s = stringLit("^(?:" + lit.value() + ")$");
            return w -> w.append(s);
        }
        return w -> w.append("concat('^(?:', ").expr(p, 0).append(", ')$')");
    }

    /** A date part as ClickHouse's function of it (toDayOfWeek is Monday 1 .. Sunday 7). */
    private SqlWriter.Piece extract(List<SqlExpr> a) {
        com.legend.sql.DatePart part = part(a.get(0));
        String fn = switch (part) {
            case YEAR -> "toYear";
            case QUARTER -> "toQuarter";
            case MONTH -> "toMonth";
            case WEEK -> "toISOWeek";
            case DAY -> "toDayOfMonth";
            case HOUR -> "toHour";
            case MINUTE -> "toMinute";
            case SECOND -> "toSecond";
            case DAY_OF_YEAR -> "toDayOfYear";
            case ISO_DAY_OF_WEEK -> "toDayOfWeek";
            case MILLISECOND, MICROSECOND, NANOSECOND -> throw new DialectCapability("date part " + part
                    + " has no probed ClickHouse spelling");
        };
        return w -> w.append("toInt64(" + fn + "(").expr(a.get(1), 0).append("))");
    }

    // ==================================================================
    // Hooks of the base
    // ==================================================================

    /** Pure's hashCode is a signed 64-bit integer: cityHash64's bits, read signed. */
    @Override
    protected SqlWriter hashSigned(SqlWriter writer, List<SqlExpr> a) {
        // no value (an empty collection's NULL) still hashes: Pure's hashCode([]) is one
        return writer.append("coalesce(reinterpretAsInt64(cityHash64(").list(a).append(")), toInt64(0))");
    }

    /** Pure round is half-EVEN: ClickHouse's round of a Float is (measured); of a Decimal it is roundBankers. */
    @Override
    protected SqlWriter roundHalfEven(SqlWriter writer, List<SqlExpr> a) {
        boolean dbl = typeOf(a.get(0)) == SqlType.Scalar.DOUBLE;
        writer.append(dbl ? "round(" : "roundBankers(").expr(a.get(0), 0);
        if (a.size() > 1) {
            writer.append(", ").expr(a.get(1), 0);
        }
        return writer.append(")");
    }

    @Override
    protected SqlWriter bitOp(SqlWriter writer, SqlFn fnName, List<SqlExpr> a) {
        String fn = switch (fnName) {
            case BIT_AND -> "bitAnd";
            case BIT_OR -> "bitOr";
            case BIT_XOR -> "bitXor";
            case BIT_SHIFT_LEFT -> "bitShiftLeft";
            case BIT_SHIFT_RIGHT -> "bitShiftRight";
            default -> throw new IllegalStateException("not a bit op: " + fnName);
        };
        return writer.append(fn + "(toInt64(").expr(a.get(0), 0).append("), ").expr(a.get(1), 0).append(")");
    }

    // ==================================================================
    // Aggregates and windows
    // ==================================================================

    private record SortKey(SqlWriter.Piece key, boolean ascending, boolean nullsFirst,
            @com.legend.base.Nullable SqlType type) {
    }

    /** A key in descending order as a key arraySort orders ascending: a number negated; a date or a timestamp its
     *  number negated (negate refuses them, measured), a boolean its 0 or 1; a string its bytes negated, then 1 (arrays
     *  compare element by element, and a longer string sorts first: 'abc' before 'ab', measured). */
    private static String descending(String key, @com.legend.base.Nullable SqlType type) {
        return switch (type) {
            case SqlType.Scalar.BIGINT, SqlType.Scalar.INTEGER, SqlType.Scalar.DOUBLE, SqlType.Scalar.HUGEINT -> "-" + key;
            case SqlType.Decimal d -> "-" + key;
            case SqlType.Scalar.TIMESTAMP, SqlType.Scalar.TIMESTAMPTZ -> "-toUnixTimestamp64Micro(toDateTime64(" + key
                    + ", 6, 'UTC'))";
            case SqlType.Scalar.DATE -> "-toInt32(" + key + ")";
            case SqlType.Scalar.BOOLEAN -> "-toInt8(" + key + ")";
            case SqlType.Scalar.VARCHAR -> "arrayPushBack(arrayMap(\"__i\" -> -toInt16(reinterpretAsUInt8(substring(ifNull("
                    + key + ", ''), \"__i\", 1))), range(1, length(ifNull(" + key + ", '')) + 1)), 1)";
            case null -> throw new DialectCapability("a descending sort key of no type reached ClickHouse");
            case SqlType t -> throw new DialectCapability("a descending sort key of " + t + " reached ClickHouse");
        };
    }

    /** The values collected into a list in the keys' order, NULL values kept (groupArray drops them): each row's value
     *  in a tuple (a tuple is never NULL), sorted by the keys, then read back. */
    private SqlWriter.Piece collected(SqlWriter.Piece value, List<SortKey> keys) {
        return collected(value, keys, null);
    }

    private SqlWriter.Piece collected(SqlWriter.Piece value, List<SortKey> keys,
            SqlExpr.@com.legend.base.Nullable WindowCall win) {
        return w -> {
            w.append("arrayMap(\"__s\" -> tupleElement(\"__s\", 1), ");
            if (!keys.isEmpty()) {
                w.append("arraySort(\"__s\" -> (");
                for (int i = 0; i < keys.size(); i++) {
                    SortKey k = keys.get(i);
                    String key = "tupleElement(\"__s\", " + (i + 2) + ")";
                    // NULLs where the key says: isNull sorts false (0) before true (1)
                    w.append(i > 0 ? ", " : "").append(k.nullsFirst() ? "isNotNull(" + key + "), "
                            : "isNull(" + key + "), ");
                    w.append(k.ascending() ? key : descending(key, k.type()));
                }
                w.append("), ");
            }
            w.append("groupArray(tuple(").piece(value);
            for (SortKey k : keys) {
                w.append(", ").piece(k.key());
            }
            ov(w.append("))"), win);
            if (!keys.isEmpty()) {
                w.append(")");
            }
            w.append(")");
        };
    }

    private SortKey sortKeyOf(SqlSelect.SortKey k) {
        boolean nullsFirst = k.nullOrder() != null
                ? k.nullOrder() == SqlSelect.SortKey.NullOrder.NULLS_FIRST
                : !k.ascending();
        return new SortKey(w -> w.expr(k.expr(), 0), k.ascending(), nullsFirst, typeOf(k.expr()));
    }

    @Override
    protected SqlWriter reducer(SqlWriter writer, SqlAgg.Reducer r) {
        return reducerIn(writer, r, null);
    }

    /** {@code w}'s OVER clause after an aggregate call, when the reducer is windowed: a composite reducer windows each
     *  of its aggregates (ClickHouse refuses a window over its scalar wrapper: "Aggregate function with name 'if' does
     *  not exist", measured). */
    private SqlWriter ov(SqlWriter writer, SqlExpr.@com.legend.base.Nullable WindowCall w) {
        return w == null ? writer : over(writer, w);
    }

    /** A reducer, windowed over {@code win} when it is one. */
    private SqlWriter reducerIn(SqlWriter writer, SqlAgg.Reducer r, SqlExpr.@com.legend.base.Nullable WindowCall win) {
        return switch (r.fn()) {
            case COUNT -> count(writer, r, win);
            // corr takes no Decimal beside an Int64 (measured): Float64 operands
            case CORR -> ov(writer.append("corrOrNull(toFloat64(").expr(r.args().get(0), 0).append("), toFloat64(")
                    .expr(r.args().get(1), 0).append("))"), win);
            // an aggregate over no row is NULL in SQL, its type's default here unless the aggregate is its OrNull form
            case SUM -> ov(aggregate(unordered(writer, r), "sumOrNull", r), win);
            case AVG -> ov(aggregate(unordered(writer, r), "avgOrNull", r), win);
            case MIN -> ov(aggregate(unordered(writer, r), "minOrNull", r), win);
            case MAX -> ov(aggregate(unordered(writer, r), "maxOrNull", r), win);
            // one value's sample deviation and variance are inf here, DuckDB's NULL (measured 25.8, 2026-10-13)
            case STDDEV_SAMP, STDDEV -> sampled(writer, "stddevSampStableOrNull", r, win);
            case STDDEV_POP -> ov(plain(writer, "stddevPopStableOrNull", r), win);
            case VAR_SAMP, VARIANCE -> sampled(writer, "varSampStableOrNull", r, win);
            case VAR_POP -> ov(plain(writer, "varPopStableOrNull", r), win);
            // one row's sample covariance is NaN here, DuckDB's NULL (measured)
            case COVAR_SAMP -> covarSamp(writer, r, win);
            case COVAR_POP -> ov(plain(writer, "covarPopStableOrNull", r), win);
            case BOOL_AND -> ov(plain(writer, "minOrNull", r), win);
            case BOOL_OR -> ov(plain(writer, "maxOrNull", r), win);
            case ANY_VALUE -> ov(plain(writer, "anyOrNull", r), win);
            case STRING_AGG -> stringAgg(writer, r, win);
            case MEDIAN -> ov(writer.append("quantileExactInclusiveOrNull(0.5)(toFloat64(").expr(r.args().get(0), 0)
                    .append("))"), win);
            case QUANTILE_CONT -> quantileCont(writer, r, win);
            case QUANTILE_DISC -> quantileDisc(writer, r, win);
            case MODE -> writer.piece(modeOf(w -> ov(w.append("groupArray(").expr(r.args().get(0), 0).append(")"), win)));
            case LIST -> listOfValues(writer, r, win);
            case ARG_MAX -> argExtreme(writer, "argMax", r, win);
            case ARG_MIN -> argExtreme(writer, "argMin", r, win);
            case WAVG, HASH_LIST, IS_DISTINCT_MARK, UNIQUE_VALUE_ONLY -> throw loweringMarker(r);
            // a window function is a ranking or value function, never an aggregate (windowCall writes it)
            case ROW_NUMBER, RANK, DENSE_RANK, PERCENT_RANK, CUME_DIST, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE,
                 NTH_VALUE -> throw windowFunction(r);
        };
    }

    /** {@code writer}, for an aggregate ClickHouse cannot order: an ordered one is refused. */
    private static SqlWriter unordered(SqlWriter writer, SqlAgg.Reducer r) {
        if (!r.orderBy().isEmpty()) {
            throw new DialectCapability("an ordered " + r.fn() + " reached ClickHouse");
        }
        return writer;
    }

    /** The {@code COUNT} arm of {@link #reducerIn}: an Int64. */
    private SqlWriter count(SqlWriter writer, SqlAgg.Reducer r, SqlExpr.@com.legend.base.Nullable WindowCall win) {
        writer.append("toInt64(");
        aggregate(writer, "count", r);
        return ov(writer, win).append(")");
    }

    /** The {@code COVAR_SAMP} arm of {@link #reducerIn}: one row's sample covariance is NaN here, DuckDB's NULL. */
    private SqlWriter covarSamp(SqlWriter writer, SqlAgg.Reducer r, SqlExpr.@com.legend.base.Nullable WindowCall win) {
        writer.append("if(");
        ov(writer.append("count(").expr(r.args().get(0), 0).append(")"), win).append(" < 2, NULL, ");
        return ov(plain(writer, "covarSampStableOrNull", r), win).append(")");
    }

    /** The {@code STRING_AGG} arm of {@link #reducerIn}. */
    private SqlWriter stringAgg(SqlWriter writer, SqlAgg.Reducer r, SqlExpr.@com.legend.base.Nullable WindowCall win) {
        if (r.args().size() != 2) {
            throw new DialectCapability("a STRING_AGG of " + r.args().size() + " arguments reached ClickHouse");
        }
        SqlExpr v = r.args().get(0);
        SqlWriter.Piece values = r.distinct()
                ? w -> ov(w.append("arrayDistinct(groupArray(").expr(v, 0).append(")"), win).append(")")
                : r.orderBy().isEmpty()
                        ? w -> ov(w.append("groupArray(").expr(v, 0).append(")"), win)
                        : w -> w.append("arrayFilter(\"__x\" -> isNotNull(\"__x\"), ").piece(collected(
                                x -> x.expr(v, 0), r.orderBy().stream().map(this::sortKeyOf).toList(), win))
                                .append(")");
        return writer.append("if(empty(").piece(values).append("), NULL, arrayStringConcat(").piece(values)
                .append(", ").expr(r.args().get(1), 0).append("))");
    }

    /** A percentile's shape here: a value and a level, at most one order key (its direction). */
    private static boolean descendingPercentile(SqlAgg.Reducer r) {
        if (r.args().size() != 2 || r.distinct() || r.orderBy().size() > 1) {
            throw new DialectCapability(r.fn() + " of this shape reached ClickHouse");
        }
        return !r.orderBy().isEmpty() && !r.orderBy().get(0).ascending();
    }

    /** The {@code QUANTILE_CONT} arm of {@link #reducerIn}. */
    private SqlWriter quantileCont(SqlWriter writer, SqlAgg.Reducer r,
            SqlExpr.@com.legend.base.Nullable WindowCall win) {
        boolean desc = descendingPercentile(r);
        writer.append("quantileExactInclusiveOrNull(");
        if (desc) {
            writer.append("1 - ");
        }
        return ov(writer.expr(r.args().get(1), 6).append(")(toFloat64(").expr(r.args().get(0), 0).append("))"),
                win);
    }

    /** The {@code QUANTILE_DISC} arm of {@link #reducerIn}: DuckDB's quantile_disc, the sorted values' element at
     *  max(ceil(n q) - 1, 0), 0-based. */
    private SqlWriter quantileDisc(SqlWriter writer, SqlAgg.Reducer r,
            SqlExpr.@com.legend.base.Nullable WindowCall win) {
        boolean desc = descendingPercentile(r);
        SqlWriter.Piece sorted = w -> ov(w.append("arraySort(groupArray(").expr(r.args().get(0), 0).append(")"),
                win).append(")");
        SqlWriter.Piece q = desc ? w -> w.append("(1 - ").expr(r.args().get(1), 6).append(")")
                : w -> w.expr(r.args().get(1), 6);
        return writer.append("if(empty(").piece(sorted).append("), NULL, arrayElement(").piece(sorted)
                .append(", toInt64(greatest(ceil(length(").piece(sorted).append(") * ").piece(q)
                .append(") - 1, 0)) + 1))");
    }

    /** The {@code LIST} arm of {@link #reducerIn}. */
    private SqlWriter listOfValues(SqlWriter writer, SqlAgg.Reducer r,
            SqlExpr.@com.legend.base.Nullable WindowCall win) {
        if (r.distinct() || r.args().size() != 1) {
            throw new DialectCapability("a distinct LIST aggregate reached ClickHouse");
        }
        return writer.piece(collected(w -> w.expr(r.args().get(0), 0),
                r.orderBy().stream().map(this::sortKeyOf).toList(), win));
    }

    /** {@code argMax(value, key)} / {@code argMin}: the value at the key's greatest (least) row. */
    private SqlWriter argExtreme(SqlWriter writer, String name, SqlAgg.Reducer r,
            SqlExpr.@com.legend.base.Nullable WindowCall win) {
        if (r.args().size() != 2 || r.distinct() || !r.orderBy().isEmpty()) {
            throw new DialectCapability(r.fn() + " of this shape reached ClickHouse");
        }
        return ov(writer.append(name).append("(").list(r.args()).append(")"), win);
    }

    /** A window function's name: lowercase (each aggregate's is {@link #reducerIn}'s). */
    @Override
    protected String aggregateName(SqlAgg.Fn fn) {
        return fn.toString().toLowerCase(java.util.Locale.ROOT);
    }

    /** A sample statistic, NULL under two values (as DuckDB's; ClickHouse answers inf for one). */
    private SqlWriter sampled(SqlWriter writer, String fn, SqlAgg.Reducer r,
            SqlExpr.@com.legend.base.Nullable WindowCall win) {
        writer.append("if(");
        ov(writer.append("count(").append(r.distinct() ? "DISTINCT " : "").expr(r.args().get(0), 0).append(")"), win)
                .append(" < 2, NULL, ");
        return ov(plain(writer, fn, r), win).append(")");
    }

    private SqlWriter plain(SqlWriter writer, String fn, SqlAgg.Reducer r) {
        if (!r.orderBy().isEmpty()) {
            throw new DialectCapability("an ordered " + r.fn() + " reached ClickHouse");
        }
        return writer.append(fn + "(").append(r.distinct() ? "DISTINCT " : "").list(r.args()).append(")");
    }

    private static boolean isInterval(SqlExpr.WindowCall.Frame.Bound b) {
        return b instanceof SqlExpr.WindowCall.Frame.Bound.IntervalPreceding
                || b instanceof SqlExpr.WindowCall.Frame.Bound.IntervalFollowing;
    }

    /**
     * A RANGE frame of interval offsets: ClickHouse takes only a number as a RANGE offset (in days over a Date, and
     * none at all over a DateTime64: "The RANGE OFFSET frame ... is not implemented", measured), so the window is
     * ordered by its key's epoch milliseconds and each offset is its milliseconds -- a unit of fixed length, a week
     * down to a millisecond; a month's or a year's has none, and a microsecond is finer than the key.
     */
    private static SqlExpr.WindowCall epochFramed(SqlExpr.WindowCall w, SqlExpr.WindowCall.Frame frame) {
        if (w.orderBy().size() != 1) {
            throw new DialectCapability("an interval RANGE frame over " + w.orderBy().size() + " order keys reached"
                    + " ClickHouse");
        }
        SqlSelect.SortKey k = w.orderBy().get(0);
        SqlSelect.SortKey epoch = new SqlSelect.SortKey(SqlExpr.Call.of(SqlFn.EPOCH_MS, k.expr()), k.ascending(),
                k.nullOrder(), k.outputName());
        return new SqlExpr.WindowCall(w.fn(), w.partitionBy(), List.of(epoch), new SqlExpr.WindowCall.Frame(
                SqlExpr.WindowCall.Frame.Kind.RANGE, millis(frame.from()), millis(frame.to())), w.type());
    }

    /**
     * A RANGE frame of offsets reaches a NULL order key from any value (measured: {@code ORDER BY o RANGE BETWEEN 1
     * PRECEDING AND 1 FOLLOWING} over 1, 1, NULL sums all three on every row), where the standard's NULL is a peer of
     * NULLs only. So the key is ordered with NULL as its type's extreme on the NULLs' side: a value's frame reaches the
     * NULLs only from within its offset of that extreme (Int64's bound, or an infinity), a NULL's frame is its NULL
     * peers, and an unbounded side still reaches them.
     */
    private static SqlExpr.WindowCall nullsAtEdge(SqlExpr.WindowCall w) {
        if (w.orderBy().size() != 1) {
            return w;   // ClickHouse refuses a RANGE frame of offsets over several keys itself
        }
        SqlSelect.SortKey k = w.orderBy().get(0);
        boolean high = k.ascending() == (k.nullOrder() != SqlSelect.SortKey.NullOrder.NULLS_FIRST);
        SqlExpr edge = switch (typeOf(k.expr())) {
            case SqlType.Scalar.BIGINT, SqlType.Scalar.INTEGER -> new SqlExpr.IntLit(high ? Long.MAX_VALUE : Long.MIN_VALUE);
            // an infinity is no Float literal (a literal is a Decimal of its digits): the text cast
            case SqlType.Scalar.DOUBLE -> new SqlExpr.Cast(new SqlExpr.StringLit(high ? "inf" : "-inf"),
                    SqlType.Scalar.DOUBLE, SqlExpr.Reason.DIALECT);
            case SqlType t -> throw new DialectCapability("a RANGE frame of offsets over a " + t + " key reached"
                    + " ClickHouse, whose frame reaches a NULL key from any value");
            case null -> throw new DialectCapability("a RANGE frame of offsets over an untyped key reached ClickHouse");
        };
        SqlSelect.SortKey keyed = new SqlSelect.SortKey(SqlExpr.Call.of(SqlFn.COALESCE, k.expr(), edge), k.ascending(),
                k.nullOrder(), k.outputName());
        return new SqlExpr.WindowCall(w.fn(), w.partitionBy(), List.of(keyed), w.frame(), w.type());
    }

    private static boolean fractional(SqlExpr.WindowCall.Frame.Bound b) {
        Number n = switch (b) {
            case SqlExpr.WindowCall.Frame.Bound.Preceding p -> p.n();
            case SqlExpr.WindowCall.Frame.Bound.Following f -> f.n();
            default -> null;
        };
        return n != null && new java.math.BigDecimal(n.toString()).stripTrailingZeros().scale() > 0;
    }

    /**
     * A RANGE frame with a fractional offset: ClickHouse takes only a non-negative 32-bit integer ("Frame end offset
     * for 'RANGE' frame must be a nonnegative 32-bit integer, '2.1' of type 'Float64' given", measured 25.8). So the
     * frame is computed over its partition's (value, key) pairs: the pairs whose key lies within the offsets of the
     * row's own key, reduced by the same aggregate ({@code arrayReduce}) -- the key compared as the window compares it,
     * a NULL key at its type's edge ({@link #nullsAtEdge}), a NULL value kept (a tuple is never NULL) for the
     * aggregate to skip. The aggregate is the one {@link #reducerIn} writes (PR #34's review, 2026-10-13: a bare
     * aggregate name gave COUNT as a UInt64, STDDEV without its OrNull form and MEDIAN approximate), and any other is
     * refused. Each row holds its whole partition's pairs, so the memory is the partition's size squared: a large
     * partition fails on the server's memory limit, loudly.
     */
    private SqlWriter fractionalRange(SqlWriter writer, SqlExpr.WindowCall w, SqlExpr.WindowCall.Frame f) {
        if (!(w.fn() instanceof SqlAgg.Reducer r) || r.distinct() || !r.orderBy().isEmpty() || r.args().size() != 1
                || w.orderBy().size() != 1) {
            throw new DialectCapability("a RANGE frame with a fractional offset over " + w.fn() + " reached ClickHouse,"
                    + " whose RANGE offsets are integers");
        }
        SqlSelect.SortKey k = w.orderBy().get(0);
        SqlExpr key = k.expr();
        List<SqlWriter.Piece> conds = new ArrayList<>();
        // the key's side of each bound: ascending, a PRECEDING bound is below the row's key; descending, above it
        java.util.function.BiFunction<SqlExpr.WindowCall.Frame.Bound, Boolean, SqlWriter.Piece> bound = (b, start) -> {
            String sign;
            Number n;
            switch (b) {
                case SqlExpr.WindowCall.Frame.Bound.Preceding p -> {
                    sign = k.ascending() ? " - " : " + ";
                    n = p.n();
                }
                case SqlExpr.WindowCall.Frame.Bound.Following fo -> {
                    sign = k.ascending() ? " + " : " - ";
                    n = fo.n();
                }
                case SqlExpr.WindowCall.Frame.Bound.CurrentRow c -> {
                    sign = null;
                    n = null;
                }
                default -> {
                    return null;   // unbounded: no condition
                }
            }
            String op = start == k.ascending() ? " >= " : " <= ";
            String offset = n == null ? "" : sign + new java.math.BigDecimal(n.toString()).toPlainString();
            return x -> x.append("__p.2").append(op).expr(key, 0).append(offset);
        };
        SqlWriter.Piece lo = bound.apply(f.from(), true);
        SqlWriter.Piece hi = bound.apply(f.to(), false);
        if (lo != null) {
            conds.add(lo);
        }
        if (hi != null) {
            conds.add(hi);
        }
        String agg = switch (r.fn()) {
            case SUM -> "sumOrNull";
            case AVG -> "avgOrNull";
            case MIN -> "minOrNull";
            case MAX -> "maxOrNull";
            case COUNT -> "count";
            case STDDEV_SAMP, STDDEV -> "stddevSampStableOrNull";
            case STDDEV_POP -> "stddevPopStableOrNull";
            case VAR_SAMP, VARIANCE -> "varSampStableOrNull";
            case VAR_POP -> "varPopStableOrNull";
            case MEDIAN -> "quantileExactInclusiveOrNull(0.5)";
            case BOOL_AND -> "minOrNull";
            case BOOL_OR -> "maxOrNull";
            case ANY_VALUE -> "anyOrNull";
            default -> throw new DialectCapability("a RANGE frame with a fractional offset over " + r.fn()
                    + " reached ClickHouse, whose RANGE offsets are integers");
        };
        // the frame's values: the partition's pairs within the bounds, their values
        SqlWriter.Piece values = x -> {
            x.append("arrayMap(__p -> ").append(r.fn() == SqlAgg.Fn.MEDIAN ? "toFloat64(__p.1)" : "__p.1").append(", ");
            if (!conds.isEmpty()) {
                x.append("arrayFilter(__p -> ").join(conds, " AND ", SqlWriter::piece).append(", ");
            }
            x.append("groupArray(tuple(").expr(r.args().get(0), 0).append(", ").expr(key, 0).append(")) OVER (");
            if (!w.partitionBy().isEmpty()) {
                x.append("PARTITION BY ").list(w.partitionBy());
            }
            x.append(")").append(conds.isEmpty() ? ")" : "))");
        };
        boolean sample = switch (r.fn()) {
            case STDDEV_SAMP, STDDEV, VAR_SAMP, VARIANCE -> true;
            default -> false;
        };
        if (sample) {
            // under two values NULL, as the native sample statistic ({@link #sampled})
            writer.append("if(arrayReduce('count', ").piece(values).append(") < 2, NULL, ");
        }
        boolean count = r.fn() == SqlAgg.Fn.COUNT;
        writer.append(count ? "toInt64(" : "").append("arrayReduce('").append(agg).append("', ").piece(values)
                .append(")").append(count ? ")" : "");
        return sample ? writer.append(")") : writer;
    }

    private static boolean isOffset(SqlExpr.WindowCall.Frame.Bound b) {
        return b instanceof SqlExpr.WindowCall.Frame.Bound.Preceding
                || b instanceof SqlExpr.WindowCall.Frame.Bound.Following;
    }

    private static SqlExpr.WindowCall.Frame.Bound millis(SqlExpr.WindowCall.Frame.Bound b) {
        return switch (b) {
            case SqlExpr.WindowCall.Frame.Bound.IntervalPreceding p ->
                    SqlExpr.WindowCall.Frame.Bound.Preceding.of(Math.multiplyExact(p.n(), unitMillis(p.unit())));
            case SqlExpr.WindowCall.Frame.Bound.IntervalFollowing f ->
                    SqlExpr.WindowCall.Frame.Bound.Following.of(Math.multiplyExact(f.n(), unitMillis(f.unit())));
            case SqlExpr.WindowCall.Frame.Bound.UnboundedPreceding u -> b;
            case SqlExpr.WindowCall.Frame.Bound.Preceding p -> b;
            case SqlExpr.WindowCall.Frame.Bound.CurrentRow c -> b;
            case SqlExpr.WindowCall.Frame.Bound.Following f -> b;
            case SqlExpr.WindowCall.Frame.Bound.UnboundedFollowing u -> b;
            // an interval frame keeps literal bounds (Frames.intervalBound): never beside a computed one
            case SqlExpr.WindowCall.Frame.Bound.ComputedPreceding c -> throw new IllegalStateException(
                    "a computed frame offset in an interval RANGE frame");
            case SqlExpr.WindowCall.Frame.Bound.ComputedFollowing c -> throw new IllegalStateException(
                    "a computed frame offset in an interval RANGE frame");
        };
    }

    private static long unitMillis(String unit) {
        String u = unit.toUpperCase(java.util.Locale.ROOT);
        Long ms = UNIT_MILLIS.get(u.endsWith("S") ? u.substring(0, u.length() - 1) : u);
        if (ms == null) {
            throw new DialectCapability("a " + unit + " RANGE frame offset reached ClickHouse: no fixed length in the"
                    + " key's milliseconds");
        }
        return ms;
    }

    /** {@code lagInFrame} ({@code lag}) or {@code leadInFrame} of {@code args}' nullable value over the whole partition,
     *  its offset {@code offset} where given, else {@code args}' own. */
    private SqlWriter inFrame(SqlWriter writer, SqlExpr.WindowCall w, boolean lag, List<SqlExpr> args,
            SqlWriter.@com.legend.base.Nullable Piece offset) {
        writer.append(lag ? "lagInFrame(toNullable(" : "leadInFrame(toNullable(").expr(args.get(0), 0).append(")");
        for (int i = 1; i < args.size(); i++) {
            writer.append(", ");
            if (i == 1 && offset != null) {
                writer.piece(offset);
            } else {
                writer.expr(args.get(i), 0);
            }
        }
        writer.append(") OVER (");
        if (!w.partitionBy().isEmpty()) {
            writer.append("PARTITION BY ").list(w.partitionBy());
        }
        if (!w.orderBy().isEmpty()) {
            writer.append(w.partitionBy().isEmpty() ? "" : " ").append("ORDER BY ").join(w.orderBy(), ", ",
                    this::sortKey);
        }
        return writer.append(" ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)");
    }

    /** Whether {@code e} is an integer literal of 1 or more, under casts. */
    private static boolean positiveLiteral(SqlExpr e) {
        SqlExpr x = e;
        while (x instanceof SqlExpr.Cast c) {
            x = c.value();
        }
        return x instanceof SqlExpr.IntLit i && i.value() >= 1;
    }

    private static final java.util.Map<String, Long> UNIT_MILLIS = java.util.Map.of("WEEK", 604800000L, "DAY",
            86400000L, "HOUR", 3600000L, "MINUTE", 60000L, "SECOND", 1000L, "MILLISECOND", 1L);

    /** {@code lag} and {@code lead} as {@code lagInFrame} and {@code leadInFrame} of the nullable value over the whole
     *  partition (they answer the type's default past it otherwise); an average is a DOUBLE. */
    @Override
    protected SqlWriter windowCall(SqlWriter writer, SqlExpr.WindowCall w) {
        SqlExpr.WindowCall.Frame frame = w.frame();
        if (frame != null && frame.computed() && frame.kind() == SqlExpr.WindowCall.Frame.Kind.RANGE) {
            // a RANGE frame of offsets is rewritten here (nullsAtEdge, fractionalRange) by its numbers; a ROWS frame's
            // computed offset is ClickHouse's own (measured 2026-10-31: an expression and a parameter taken)
            throw new DialectCapability("a RANGE window frame offset the database computes reached ClickHouse,"
                    + " whose RANGE frames of offsets are rewritten by their numbers");
        }
        if (frame != null && frame.kind() == SqlExpr.WindowCall.Frame.Kind.RANGE
                && (isInterval(frame.from()) || isInterval(frame.to()))) {
            w = epochFramed(w, frame);
        }
        if (w.frame() instanceof SqlExpr.WindowCall.Frame f && f.kind() == SqlExpr.WindowCall.Frame.Kind.RANGE
                && (isOffset(f.from()) || isOffset(f.to()))) {
            w = nullsAtEdge(w);
            if (fractional(f.from()) || fractional(f.to())) {
                return fractionalRange(writer, w, f);
            }
        }
        if (w.fn() instanceof SqlAgg.ValueFn v && (v.fn() == SqlAgg.Fn.LAG || v.fn() == SqlAgg.Fn.LEAD)) {
            if (v.args().size() < 2 || positiveLiteral(v.args().get(1))) {
                return inFrame(writer, w, v.fn() == SqlAgg.Fn.LAG, v.args(), null);
            }
            // an offset of any sign (a lag of -1 is a lead of 1, as DuckDB's, Postgres's and Snowflake's LAG read it):
            // ClickHouse takes an offset in (0, max] alone ("The offset for function lagInFrame must be in (0,
            // 9223372036854775807], -1 given", measured 2026-11-07 on the gallery's replay, lead_lag at lag -1), so
            // the database picks the function by the offset's sign, each offset at least 1, and the value itself at 0
            SqlExpr k = v.args().get(1);
            boolean lag = v.fn() == SqlAgg.Fn.LAG;
            writer.append("multiIf((").expr(k, 0).append(") >= 1, ");
            inFrame(writer, w, lag, v.args(), w2 -> w2.append("greatest(").expr(k, 0).append(", 1)"));
            writer.append(", (").expr(k, 0).append(") <= -1, ");
            inFrame(writer, w, !lag, v.args(), w2 -> w2.append("greatest(-(").expr(k, 0).append("), 1)"));
            return writer.append(", toNullable(").expr(v.args().get(0), 0).append("))");
        }
        // cume_dist (ClickHouse has none): the rows up to the current one's value over the partition's rows
        if (w.fn() instanceof SqlAgg.RankingFn r && r.fn() == SqlAgg.Fn.CUME_DIST) {
            writer.append("(toFloat64(count() OVER (");
            if (!w.partitionBy().isEmpty()) {
                writer.append("PARTITION BY ").list(w.partitionBy()).append(" ");
            }
            writer.append("ORDER BY ").join(w.orderBy(), ", ", this::sortKey)
                    .append(" RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) / count() OVER (");
            if (!w.partitionBy().isEmpty()) {
                writer.append("PARTITION BY ").list(w.partitionBy());
            }
            return writer.append("))");
        }
        boolean cast = w.fn() instanceof SqlAgg.Reducer r && r.fn() == SqlAgg.Fn.AVG;
        // a count or a rank is unsigned here: an Int64
        boolean signed = w.fn() instanceof SqlAgg.RankingFn rf && rf.fn() != SqlAgg.Fn.PERCENT_RANK
                || w.fn() instanceof SqlAgg.Reducer rc && rc.fn() == SqlAgg.Fn.COUNT;
        if (cast) {
            writer.append("toFloat64(");
        }
        if (signed) {
            writer.append("toInt64(");
        }
        switch (w.fn()) {
            case SqlAgg.Reducer r -> reducerIn(writer, r, w);
            // ntile's bucket count is unsigned (an Int64 is refused, measured)
            case SqlAgg.RankingFn r -> {
                if (r.fn() == SqlAgg.Fn.NTILE) {
                    writer.append("ntile(toUInt64(").list(r.args()).append("))");
                } else {
                    writer.append(aggregateName(r.fn())).append("(").list(r.args()).append(")");
                }
            }
            // a value function reads the nullable value: past the frame it is NULL, not the type's default
            case SqlAgg.ValueFn v -> {
                writer.append(aggregateName(v.fn())).append("(toNullable(").expr(v.args().get(0), 0).append(")");
                for (SqlExpr e : v.args().subList(1, v.args().size())) {
                    writer.append(", ").expr(e, 0);
                }
                writer.append(")");
            }
        }
        if (!(w.fn() instanceof SqlAgg.Reducer)) {
            over(writer, w);
        }
        if (signed) {
            writer.append(")");
        }
        return cast ? writer.append(")") : writer;
    }

    // ==================================================================
    // JSON constructors
    // ==================================================================

    /** A value's JSON text: a JSON value its own text, any other value toJSONString's (which answers SQL NULL for a
     *  NULL, measured: JSON's null here). */
    private SqlWriter.Piece json(SqlExpr x) {
        if (x instanceof SqlExpr.NullLit) {
            return w -> w.append("'null'");
        }
        if (typeOf(x) == SqlType.Scalar.JSON) {
            return w -> w.append("coalesce(").expr(x, 0).append(", 'null')");
        }
        return w -> w.append("coalesce(toJSONString(").expr(x, 0).append("), 'null')");
    }

    /** A JSON object's text: each key's JSON, a colon, its value's (ClickHouse has no JSON constructor; a value is a
     *  JSON value's text here). */
    @Override
    protected SqlWriter jsonObject(SqlWriter writer, SqlExpr.JsonObject j) {
        List<SqlExpr> kv = j.kv();
        writer.append("concat('{'");
        for (int i = 0; i < kv.size(); i += 2) {
            writer.append(i > 0 ? ", ','" : "").append(", ").piece(json(kv.get(i))).append(", ':', ")
                    .piece(json(kv.get(i + 1)));
        }
        return writer.append(", '}')");
    }

    @Override
    protected SqlWriter jsonArray(SqlWriter writer, SqlExpr.JsonArray j) {
        writer.append("concat('['");
        for (int i = 0; i < j.elements().size(); i++) {
            writer.append(i > 0 ? ", ','" : "").append(", ").piece(json(j.elements().get(i)));
        }
        return writer.append(", ']')");
    }

    /** The group's values' JSON as an array, in the keys' order (an empty group's is {@code []}). */
    @Override
    protected SqlWriter jsonArrayAgg(SqlWriter writer, SqlExpr.JsonArrayAgg j) {
        SqlWriter.Piece values = j.orderKeys().isEmpty()
                ? w -> w.append("groupArray(").piece(json(j.value())).append(")")
                : collected(json(j.value()), j.orderKeys().stream().map(k -> new SortKey(w -> w.expr(k.expr(), 0),
                        !k.desc(), false, typeOf(k.expr()))).toList());
        return writer.append("concat('[', arrayStringConcat(").piece(values).append(", ','), ']')");
    }

    // ==================================================================
    // Date format codes (formatDateTime: MySQL's letters)
    // ==================================================================

    @Override
    protected String formatText(SqlExpr.FormatLit fl) {
        StringBuilder out = new StringBuilder();
        for (com.legend.sql.DateFmt p : fl.parts()) {
            out.append(switch (p) {
                case com.legend.sql.DateFmt.Text t -> t.s().replace("%", "%%");
                case com.legend.sql.DateFmt.Part part -> switch (part) {
                    case YEAR4 -> "%Y";
                    case MONTH2 -> "%m";
                    case DAY2 -> "%d";
                    case HOUR2 -> "%H";
                    case MIN2 -> "%i";
                    case SEC2 -> "%S";
                    case SUBSEC_MICRO -> "%f";
                    case SUBSEC_NANO -> "%f000";
                    case SUBSEC_MIN -> throw new DialectCapability("a millisecond format reached ClickHouse outside a"
                            + " formatted date (formatted())");
                    case MONTH_ABBREV -> "%b";
                    case MONTH_NAME -> "%M";
                    case WEEKDAY_NAME -> "%W";
                    case HOUR12 -> "%I";
                    case HOUR12_NOPAD -> "%l";
                    case AMPM -> "%p";
                };
            });
        }
        return out.toString();
    }

    /**
     * A date formatted: formatDateTime's letters, Joda's for a format with an unpadded 12-hour clock (formatDateTime's
     * {@code %l} pads, measured). Neither has milliseconds (Joda's {@code SSS} drops the fraction's leading zeros: .001
     * prints 100, measured), so a millisecond field is the first three digits of the microseconds, the format around
     * it formatted on its own.
     */
    private SqlWriter.Piece formatted(SqlExpr value, List<com.legend.sql.DateFmt> parts) {
        List<SqlWriter.Piece> pieces = new ArrayList<>();
        List<com.legend.sql.DateFmt> run = new ArrayList<>();
        for (com.legend.sql.DateFmt p : parts) {
            if (p == com.legend.sql.DateFmt.Part.SUBSEC_MIN) {
                if (!run.isEmpty()) {
                    pieces.add(formattedRun(value, List.copyOf(run)));
                    run.clear();
                }
                pieces.add(w -> w.append("substring(formatDateTime(").expr(value, 0).append(", '%f'), 1, 3)"));
            } else {
                run.add(p);
            }
        }
        if (!run.isEmpty()) {
            pieces.add(formattedRun(value, List.copyOf(run)));
        }
        return pieces.size() == 1 ? pieces.get(0) : w -> w.append("concat(").join(pieces, ", ", SqlWriter::piece)
                .append(")");
    }

    private SqlWriter.Piece formattedRun(SqlExpr value, List<com.legend.sql.DateFmt> parts) {
        SqlExpr.FormatLit fl = new SqlExpr.FormatLit(parts);
        if (parts.contains(com.legend.sql.DateFmt.Part.HOUR12_NOPAD)) {
            return w -> w.append("formatDateTimeInJodaSyntax(").expr(value, 0).append(", ").append(stringLit(jodaText(fl)))
                    .append(")");
        }
        return w -> w.append("formatDateTime(").expr(value, 0).append(", ").append(stringLit(formatText(fl))).append(")");
    }

    /** A format in Joda's letters (formatDateTimeInJodaSyntax), its text quoted. */
    private static String jodaText(SqlExpr.FormatLit fl) {
        StringBuilder out = new StringBuilder();
        for (com.legend.sql.DateFmt p : fl.parts()) {
            out.append(switch (p) {
                case com.legend.sql.DateFmt.Text t -> "'" + t.s().replace("'", "''") + "'";
                case com.legend.sql.DateFmt.Part part -> switch (part) {
                    case YEAR4 -> "yyyy";
                    case MONTH2 -> "MM";
                    case DAY2 -> "dd";
                    case HOUR2 -> "HH";
                    case MIN2 -> "mm";
                    case SEC2 -> "ss";
                    case SUBSEC_MICRO -> "SSSSSS";
                    case SUBSEC_NANO, SUBSEC_MIN -> throw new IllegalStateException("a " + part + " field reached a Joda"
                            + " format: formatted() writes it");
                    case MONTH_ABBREV -> "MMM";
                    case MONTH_NAME -> "MMMM";
                    case WEEKDAY_NAME -> "EEEE";
                    case HOUR12 -> "hh";
                    case HOUR12_NOPAD -> "h";
                    case AMPM -> "a";
                };
            });
        }
        return out.toString();
    }

    // ==================================================================
    // Session tables and DDL
    // ==================================================================

    /** {@inheritDoc} ClickHouse's own: {@code CREATE TEMPORARY TABLE t ENGINE = Memory AS <query>}, a table of the HTTP
     *  session (a connection with none makes it and loses it with the request) -- a statement's shared relations
     *  staged (writesEachReadOfAWithAgain), measured 2026-11-07 on the documents' examples on 25.8. */
    @Override
    protected SqlWriter tempTableAs(com.legend.sql.SqlDml.CreateTempTableAs ct) {
        return createTemporaryTableAs(ct, false, "CREATE TEMPORARY TABLE ", " ENGINE = Memory");
    }

    /** {@inheritDoc} Yes: ClickHouse writes a WITH's relation in place at each read, and 25.8 has no materialized CTE
     *  ({@code AS MATERIALIZED} a syntax error, no setting; measured 2026-11-07) -- the documents' spec-15, 111 KB of SQL,
     *  was 2.8 MB written so, a relation's windows computed hundreds of times, and never finished. */
    @Override
    public boolean writesEachReadOfAWithAgain() {
        return true;
    }

    /** {@inheritDoc} {@code DROP TEMPORARY TABLE}: the plain drop of a name the session holds no temporary table of
     *  drops the database's table of that name (measured 2026-11-09 on 26.3.60.2 with {@code clickhouse local}: a
     *  staged table's drop after its session was lost; the final review of PR #81). */
    @Override
    protected String dropTemporaryTable() {
        return "DROP TEMPORARY TABLE IF EXISTS ";
    }

    /** A table of the database's own (not a session's TEMPORARY one, a Memory one without saying so) is legend-engine's
     *  ClickHouse table: {@code ENGINE = MergeTree ORDER BY tuple()} (clickHouseExtension.pure,
     *  translateCreateTableStatementForClickHouse). Without an engine the server's default, MergeTree, refuses a table
     *  with no ORDER BY ("ORDER BY or PRIMARY KEY clause is missing", measured 2026-11-07 on 25.8, the gallery's replay,
     *  docs/TS_DECISIONS_2026_11_07.md item 9). A keyed table sorts by its key: the engine's text is refused for one
     *  ("Primary key must be a prefix of the sorting key", measured that day; register S157, ruled "Sort by its key"). */
    @Override
    protected String ddlTableOptions(com.legend.sql.SqlDdl.CreateTable ct) {
        if (ct.temporary()) {
            return "";
        }
        List<String> keys = ct.columns().stream().filter(com.legend.sql.SqlDdl.Column::primaryKey)
                .map(c -> ddlKeyIdentifier(c.name(), c.declaredQuoted())).toList();
        return " ENGINE = MergeTree ORDER BY " + (keys.isEmpty() ? "tuple()" : "(" + String.join(", ", keys) + ")");
    }

    /** ClickHouse DDL: {@code BIT} is a UInt64 there (measured), so a Pure Boolean column is a {@code Bool}. */
    @Override
    protected String ddlType(com.legend.sql.SqlDdl.ColumnType t) {
        return switch (t) {
            case com.legend.sql.SqlDdl.ColumnType.Plain p -> switch (p.kind()) {
                case BIGINT -> "BIGINT";
                case SMALLINT -> "SMALLINT";
                case TINYINT -> "TINYINT";
                case INTEGER -> "INTEGER";
                case FLOAT -> "FLOAT";
                case DOUBLE -> "DOUBLE";
                case REAL -> "REAL";
                case BIT -> "Bool";
                case TIMESTAMP -> "TIMESTAMP";
                case TIMESTAMP_NS, TIMESTAMP_FINEST -> "DateTime64(9)";
                case DATE -> "DATE";
                case JSON -> "JSON";
                case VARCHAR -> "VARCHAR";
                // a time of day: ClickHouse's Time type is experimental (the TIME scalar's own wall)
                case TIME, OTHER, DISTINCT, ARRAY, OBJECT -> throw DdlSpelling.unspelled(p.kind());
            };
            case com.legend.sql.SqlDdl.ColumnType.Sized z -> DdlSpelling.sized(z);
            case com.legend.sql.SqlDdl.ColumnType.Scaled s -> DdlSpelling.scaled(s);
        };
    }

    /** {@inheritDoc} Its JSON_TYPE answers DuckDB's names (a multiIf over JSONType). */
    @Override
    protected String jsonKindName(com.legend.sql.JsonKind kind) {
        return switch (kind) {
            case OBJECT -> "OBJECT";
            case ARRAY -> "ARRAY";
            case NULL -> "NULL";
            case STRING -> "VARCHAR";
            case INTEGER -> "BIGINT";
            case UNSIGNED_INTEGER -> "UBIGINT";
            case FLOAT -> "DOUBLE";
            case BOOLEAN -> "BOOLEAN";
        };
    }

    /** {@inheritDoc} A DATE is {@code Date32} (its castTypeName's); no other type's name is compared here. */
    @Override
    protected String typeofName(com.legend.sql.SqlType.Scalar type) {
        if (type == SqlType.Scalar.DATE) {
            return "Date32";
        }
        throw new DialectCapability("a TYPEOF compared with " + type + "'s name reached ClickHouse");
    }

    /** {@inheritDoc} Every scalar is Nullable(T); its own names for the same types, a date-time's precision and zone in
     *  its name, a struct a (named) Tuple (2026-10-12). */
    @Override
    public String wireTypeName(@com.legend.base.Nullable String driverTypeName) {
        if (driverTypeName == null) {
            return WireNames.fold(null);
        }
        String n = driverTypeName.trim();
        while (n.startsWith("Nullable(") && n.endsWith(")")) {
            n = n.substring("Nullable(".length(), n.length() - 1).trim();
        }
        if (n.startsWith("Tuple(")) {
            return WireNames.fold("STRUCT");
        }
        if (n.startsWith("DateTime")) {
            return WireNames.fold("TIMESTAMP");
        }
        if (n.startsWith("Decimal")) {
            return WireNames.fold("DECIMAL");
        }
        return WireNames.fold(switch (n) {
            case "Int64", "UInt32" -> "BIGINT";
            case "Int32", "Int16", "Int8", "UInt16", "UInt8" -> "INTEGER";
            case "Int128", "UInt64" -> "HUGEINT";
            case "Float64" -> "DOUBLE";
            case "Float32" -> "FLOAT";
            case "Date32", "Date" -> "DATE";
            case "Nothing" -> "NULL";
            default -> n;
        });
    }

    /** {@inheritDoc} A Variant is its JSON text, a String (2026-10-12, {@link #scalarTypeName}). */
    @Override
    public boolean deliversOwn(com.legend.sql.SqlType label, String wire) {
        return label == com.legend.sql.SqlType.Scalar.JSON && wire.equals("VARCHAR");
    }

    /** {@inheritDoc} {@code printf}'s six decimals, trimmed by the standard's trailing trim; its {@code nan} and {@code inf} by Pure's names (measured on 25.8, 2026-11-15). */
    @Override
    @SpellingArm
    protected SqlWriter floatToText(SqlWriter writer, SqlExpr x) {
        writer.append("replaceAll(replaceAll(");
        trimmedSixStandard(writer, w -> w.append("printf('%.6f', ").expr(asDouble(x), 0).append(")"));
        return writer.append(", 'nan', 'NaN'), 'inf', 'Infinity')");
    }
}
