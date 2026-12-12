package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;

import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlUnion;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The ANSI-standard renderer — the base every dialect extends
 * (PHASE_HIJ_LOWERING.md "Dialect architecture"). The IR carries MEANING with
 * Pure conventions; this class renders everything standard SQL can express
 * and exposes GROUPED extension points for the rest:
 *
 * <ul>
 *   <li><b>Lexical</b> — {@link #reservedWords()}, {@link #quoteChar()},
 *       literal forms, {@link #castTypeName}.</li>
 *   <li><b>Idioms</b> — list operations ({@link #foldCall},
 *       {@link #listExists}, {@link #listCall}), variant access
 *       ({@link #variantGet}, {@link #variantCast}), {@link #lambda}.
 *       The base THROWS for these: there is no ANSI spelling, and a silent
 *       approximation is forbidden (the no-fallback rule per dialect).</li>
 *   <li><b>Structural</b> — {@link #appendQualify} (native clause or
 *       self-wrap), {@link #pivotSource}, {@link #asOfJoinClause},
 *       {@link #valuesSource}.</li>
 * </ul>
 *
 * <p>Every {@code throw} below is a capability statement, not a TODO: a
 * dialect that cannot express a construct fails LOUDLY at render time.
 */
public abstract class AnsiSqlRenderer implements SqlDialect {

    /** A script's statements, one a line, each ended by one {@code ;}: a statement the dialect wrote ends in its own
     *  (render of a DDL or DML statement), a statement split from an author's text in none -- never two (the
     *  setup-SQL build, 2026-12-06: a test's setup text written by the dialect was joined as {@code ;;}). */
    static String terminatedEach(java.util.List<String> statements) {
        StringBuilder sb = new StringBuilder();
        for (String s : statements) {
            sb.append(sb.length() > 0 ? "\n" : "").append(s).append(s.endsWith(";") ? "" : ";");
        }
        return sb.toString();
    }

    /** The database's name, as an error names it ("DuckDB", "Postgres"): a fact of a raise, never a dialect's Java class
     *  (the BE audit 5's L5, 2026-11-21: PARAMETER_FRACTION_NOT_KEPT named "DuckDb", the class). */
    protected abstract String product();

    private final Lexicon lexicon;

    /** A dialect over its own lexicon ({@code LEXICON}, a constant of its class: the dialect program's Phase 1a). */
    protected AnsiSqlRenderer(Lexicon lexicon) {
        this.lexicon = java.util.Objects.requireNonNull(lexicon, "lexicon");
    }

    private static final Pattern PLAIN = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    /** Infix operators: semantic entry → (sql, precedence). Higher binds tighter. */
    protected record Infix(String sql, int prec) {
    }

    private static final Map<SqlFn, Infix> INFIX = Map.ofEntries(
            Map.entry(SqlFn.OR, new Infix("OR", 1)),
            Map.entry(SqlFn.AND, new Infix("AND", 2)),
            Map.entry(SqlFn.EQUAL, new Infix("=", 4)),
            Map.entry(SqlFn.NOT_EQUAL, new Infix("<>", 4)),
            Map.entry(SqlFn.LESS, new Infix("<", 4)),
            Map.entry(SqlFn.LESS_EQUAL, new Infix("<=", 4)),
            Map.entry(SqlFn.GREATER, new Infix(">", 4)),
            Map.entry(SqlFn.GREATER_EQUAL, new Infix(">=", 4)),
            Map.entry(SqlFn.PLUS, new Infix("+", 5)),
            Map.entry(SqlFn.MINUS, new Infix("-", 5)),
            Map.entry(SqlFn.TIMES, new Infix("*", 6)));

    @Override
    public String render(SqlQuery query) {
        // a text a caller reads, never a statement a run sends: its raises numbered as a statement's are, the sites
        // dropped (a run's statement is renderStatement's, which keeps them)
        return collectingSites(() -> write(query).text(), (text, sites) -> text);
    }

    @Override
    public RenderedStatement renderStatement(SqlQuery query) {
        return collectingRaises(() -> write(query).statement());
    }

    /** The raise sites the render under way wrote ({@link #raiseMessage}), numbered as written, or null outside a
     *  statement's render (phase D's Phase 2, raises as SITES, 2026-11-16; until then the kinds alone, the D-P1 audit's
     *  MUST 1). One render at a time per dialect instance, as {@link #renderInline}'s mode is. */
    private java.util.@com.legend.base.Nullable List<RaiseSite> raiseSites;

    /** {@code render}'s statement with the sites of every raise written while it ran: the outermost render collects,
     *  a nested one adds to it. */
    protected final RenderedStatement collectingRaises(java.util.function.Supplier<RenderedStatement> render) {
        return collectingSites(render, RenderedStatement::raising);
    }

    /** {@code render}'s answer given the raise sites written while it ran ({@code attach}): the outermost render
     *  collects and numbers them 1..k, a nested one adds to the outer's. */
    protected final <T> T collectingSites(java.util.function.Supplier<T> render,
            java.util.function.BiFunction<T, List<RaiseSite>, T> attach) {
        if (raiseSites != null) {
            return render.get();
        }
        raiseSites = new java.util.ArrayList<>();
        try {
            T out = render.get();
            return attach.apply(out, List.copyOf(raiseSites));
        } finally {
            raiseSites = null;
        }
    }

    /** {@inheritDoc} This dialect's own {@link #render}, in the single-line mode {@link #inline} writes a subquery
     *  in. */
    @Override
    public final String renderInline(SqlQuery query) {
        boolean previous = inlineMode;
        inlineMode = true;
        try {
            return render(query);
        } finally {
            inlineMode = previous;
        }
    }

    /** The query after this dialect's passes, its result's columns labeled, written. */
    private SqlWriter write(SqlQuery query) {
        com.legend.base.RunScope.planning("render a query");
        return query(newWriter(), labeled(passed(query)), 0);
    }

    /**
     * THE RESULT'S NAMES ARE ITS COLUMNS' PURE NAMES (2026-11-12, the total wall's B: the orchestrator's ruling (a) on the
     * demo's start, whose table the planner made). Each column the statement answers is labeled, so the name a
     * database reports never depends on how it stores an identifier's case:
     * <ul>
     *   <li>a column projected under its own name, unlabeled until now, carries that name as its label;</li>
     *   <li>a star at the root is spelled as the columns it passes through, each labeled.</li>
     * </ul>
     *
     * <p>A table lite's DDL makes from a model declaring lower-case names stores them folded upper (DuckDb.ddlIdentifier,
     * H2: the standard's identity). An unlabeled column then answered that stored spelling ({@code YEAR} for
     * {@code year}), and a host that types its rows by name refused them: engine-client's typedByPlan, Python's
     * typed_by_plan, and the demo's start pivoting on year.
     *
     * <p>Upstream labels every projected column: {@code select "trades_0".region as "region"} in its recorded answer
     * (core/src/test/resources/upstream-api/e9-groupby-sort.json). That is pureToSQLQuery.pure's
     * processRelationStoreAccessor, an Alias per column, printed by dbExtension.pure as {@code <term> as <identifier>}.
     *
     * <p>The label is spelled by this dialect's alias rule ({@link #aliasIdent}): a bare name keeps its case on DuckDB,
     * and H2 quotes every alias.
     *
     * <p>Only the root is labeled: an inner select's labels are read by the query around it, which names them as the
     * database matches them, without regard to case. A star over a source that declares no columns (a person's raw
     * SQL) answers that SQL's own names, and is left as it is.
     */
    private SqlQuery labeled(SqlQuery q) {
        if (!labelsResults()) {
            return q;
        }
        return switch (q) {
            case com.legend.sql.SqlWith w -> new com.legend.sql.SqlWith(w.ctes(), labeled(w.body()), w.recursive());
            case SqlUnion u -> new SqlUnion(u.branches().stream().map(this::labeled).toList(), u.all(), u.outputs());
            case SqlSelect s -> labeledSelect(s);
        };
    }

    /** Whether this printer labels its result's columns ({@link #labeled}): every SQL dialect does. An engine-text printer
     *  writes legend-engine's own text, whose labels are its own, and MongoDB's text is a pipeline, whose fields are its
     *  projections' names. */
    protected boolean labelsResults() {
        return true;
    }

    /** {@code s}, each column it answers labeled ({@link #labeled}); itself when every one already is. */
    private static SqlSelect labeledSelect(SqlSelect s) {
        List<SqlSelect.Projection> ps = s.projections().isEmpty()
                ? List.of(new SqlSelect.Projection(new SqlExpr.Star(null), null, null)) : s.projections();
        List<SqlSelect.Projection> out = new java.util.ArrayList<>(ps.size());
        boolean changed = false;
        for (SqlSelect.Projection p : ps) {
            List<SqlSelect.Projection> spelled = new java.util.ArrayList<>();
            boolean whole = p.expr() instanceof SqlExpr.Star st
                    ? starred(s.from(), st.table(), List.of(), false, spelled)
                    : p.expr() instanceof SqlExpr.StarExcept se
                            && starred(s.from(), se.table(), se.except(), false, spelled);
            if (p.expr() instanceof SqlExpr.Star || p.expr() instanceof SqlExpr.StarExcept) {
                // a star over a source that declares no columns (a person's raw SQL) answers that source's own names:
                // it is kept whole, never spelled as the other sources' columns alone, and the select's other columns
                // are still labeled (the B close's audit, SHOULD-FIX 1, 2026-11-12: until then such a source's columns
                // dropped out of the spelled star, and a star that spelled nothing left the whole select unlabeled)
                if (whole && !spelled.isEmpty()) {
                    out.addAll(spelled);
                    changed = true;
                } else {
                    out.add(p);
                }
            } else if (p.alias() == null && !perKey(p) && p.outputName() != null) {
                out.add(new SqlSelect.Projection(p.expr(), p.outputName(), p.out()));
                changed = true;
            } else {
                out.add(p);
            }
        }
        return changed ? s.withProjections(out) : s;
    }

    /** The columns a star over {@code table} (null: every source) passes through from {@code src}, each a labeled
     *  projection, but those named in {@code except}: a join's sides in turn, a padded side's columns nullable (as the
     *  select's own outputs expand a star: SqlSelect.expandStar). False when a source it reads declares no columns,
     *  whose names only the database knows. */
    static boolean starred(SqlSource src, @com.legend.base.Nullable String table, List<String> except,
            boolean padded, List<SqlSelect.Projection> into) {
        if (src instanceof SqlSource.Join j) {
            boolean left = starred(j.left(), table, except, padded || j.kind().padsLeft(), into);
            return starred(j.right(), table, except, padded || j.kind().padsRight(), into) && left;
        }
        if (src instanceof SqlSource.Dual || (table != null && !table.equals(src.alias()))) {
            return true;
        }
        if (src.outputs().isEmpty()) {
            return false;
        }
        for (com.legend.sql.OutputCol c : src.outputs()) {
            if (except.contains(c.name())) {
                continue;
            }
            com.legend.sql.OutputCol slot = padded && !c.nullable()
                    ? new com.legend.sql.OutputCol(c.name(), c.type(), true, c.origin()) : c;
            into.add(new SqlSelect.Projection(SqlExpr.Column.of(src.alias(), slot), c.name(), slot));
        }
        return true;
    }

    /** The query after this dialect's passes (package-private for the cast-and-case census's test-side reader,
     *  E-4, 2026-11-12: it counts the nodes this dialect's passes made too). */
    SqlQuery passed(SqlQuery query) {
        SqlQuery q = query;
        for (com.legend.sql.SqlRewriter pass : renderPasses()) {
            q = pass.rewriteRoot(q);
        }
        return q;
    }

    /**
     * This dialect's MIR passes, run at {@code render()} entry — IR
     * rewrites live HERE as named passes, never inside render methods
     * (remediation T3.2; {@code SubselectPrune} is the common-pass model
     * at the lowering exit). The CARRIER STRATEGY pass runs FIRST on
     * every dialect (CARRIER_REDESIGN.md §1): semantic collection nodes
     * become this dialect's emission before any other rewrite sees them,
     * over the dialect's own capabilities ({@code CAPS}).
     */
    protected abstract java.util.List<com.legend.sql.SqlRewriter> passes();

    /** What {@code render()} runs: this dialect's {@link #passes()}, then the STORED READS LAST
     *  (docs/STORE_TYPES_HOMEWORK_2026_10_02.md, 4.3) -- every source the passes introduced is in
     *  scope, and every reference they built reads what the store holds. One owner, so no
     *  dialect's pass list can leave the reads out. */
    protected final java.util.List<com.legend.sql.SqlRewriter> renderPasses() {
        java.util.List<com.legend.sql.SqlRewriter> ps = new java.util.ArrayList<>();
        // (the compatibility edge's spelling passes, a hook run before every other pass: gone 2026-11-28, the edition
        // program's step 8 -- its last pass, legend-engine's TDSNull, is a row of the doors' tables written at
        // lowering of the editions' cellTextWritingEmpty; no dialect rewrites the tree for an audience)
        // a DateTime's text (phase D's D1.2, 2026-11-15): the product's, a STRFTIME, at the compatibility edge too
        // (until 2026-11-26 the edge's spelling passes rewrote the node to legend-pure's print form first)
        ps.add(new DateTimeText.Expansion());
        // the judges' canon of a timestamp, lite's spelling (census C5's step C, 2026-11-17)
        ps.add(new DateTimeCanonText.Expansion());
        // (DateTimePrintText, legend-pure's DateTime print form: gone 2026-11-17, census B12 -- the edge composes it)
        // a joined element's text (phase D's D1.3, 2026-11-15): the product's join skips an empty element
        ps.add(new CellTexts.Expansion());
        ps.add(new CellTexts.Rest());
        // (TextForms.Product and PureOnlyText.Refusal: gone 2026-11-17 with B8 -- a list's text was then the style's
        // two-form kind, one text since 2026-12-03, census C10; every text only legend-pure writes is refused in lite's
        // edition by the type-checker since L4, 2026-12-02)
        // (FloatShortestText.Expansion: gone 2026-11-26, the edition program's step 8 -- legend-pure's print of a Float
        // is Java's at a last step, at the edge; no SQL composes it)
        ps.addAll(passes());
        ps.add(new StoredReads(this::readsStored));
        return java.util.List.copyOf(ps);
    }

    /** A HUGEINT-fact integer literal (past a signed BIGINT): bare, the database types it by its magnitude. */
    protected String hugeIntLiteral(java.math.BigDecimal v) {
        return v.toPlainString();
    }

    // (raw, a raw statement as written, the spelling arm the tests' harness's dialects overrode: deleted by the setup-SQL
    // build, 2026-12-05, with SqlDialect.raw)

    /** Whether this dialect reads a column STORED as {@code t} other than as the database holds
     *  it ({@link SqlExpr.StoredRead}). Base: a type Pure cannot name ({@code OTHER},
     *  {@code DISTINCT}) is a Pure String, read as text; every other type is read as held -- a
     *  nested value ({@code JSON}, {@code ARRAY}, {@code OBJECT}) included, as the database
     *  holds it (ruled 2026-10-02). */
    protected boolean readsStored(com.legend.sql.SqlDdl.ColumnType t) {
        return readsAsText(t);
    }

    /** The read of a column whose stored type {@link #readsStored} names: base, as text. The
     *  column renders as any reference does here (the dialect's aliasing and quoting). */
    protected SqlWriter storedRead(SqlWriter writer, SqlExpr.StoredRead r) {
        if (readsAsText(r.stored())) {
            return writer.append("CAST(").expr(r.column(), 0).append(" AS ")
                    .append(castTypeName(com.legend.sql.SqlType.Scalar.VARCHAR)).append(")");
        }
        throw new DialectCapability("this dialect reads a column stored as " + r.stored()
                + " as the database holds it: a stored read of it is a pass defect");
    }

    /** {@code s}'s projections with each star over {@code alias} spelled as {@code source}'s own columns (an empty
     *  projection list is a star), for a dialect that puts helper columns beside a source under its alias: a counted
     *  MODE's counts, or a quantile's ranks (MariaDB's, MySQL's and BigQuery's). A star there would answer the helpers
     *  too, and a typed-rows statement answers its plan's columns alone (2026-10-27, the result boundary program:
     *  measured on the MariaDB, MySQL and BigQuery lanes, the window mode, median and percentile). A star with
     *  exceptions over that source is refused by name. */
    protected static List<SqlSelect.Projection> starsAsSourceColumns(SqlSelect s, SqlSource source, String alias,
            String product) {
        List<SqlSelect.Projection> spelled = new java.util.ArrayList<>();
        List<SqlSelect.Projection> projections = s.projections().isEmpty()
                ? List.of(new SqlSelect.Projection(new SqlExpr.Star(null), null, null)) : s.projections();
        for (SqlSelect.Projection p : projections) {
            if (p.expr() instanceof SqlExpr.Star st && (st.table() == null || st.table().equals(alias))) {
                for (com.legend.sql.OutputCol oc : source.outputs()) {
                    spelled.add(new SqlSelect.Projection(SqlExpr.Column.of(alias, oc), oc.name(), oc));
                }
            } else if (p.expr() instanceof SqlExpr.StarExcept se && (se.table() == null || se.table().equals(alias))) {
                throw new DialectCapability("a star with exceptions over a source with helper columns beside it"
                        + " reached " + product);
            } else {
                spelled.add(p);
            }
        }
        return spelled;
    }

    /** A type Pure cannot name: a Pure String, read as text on every dialect. */
    protected static boolean readsAsText(com.legend.sql.SqlDdl.ColumnType t) {
        return switch (t) {
            case com.legend.sql.SqlDdl.ColumnType.Plain p -> switch (p.kind()) {
                case OTHER, DISTINCT -> true;
                case BIGINT, SMALLINT, TINYINT, INTEGER, FLOAT, DOUBLE, REAL, BIT, TIMESTAMP, DATE, TIME,
                        TIMESTAMP_NS, TIMESTAMP_FINEST, JSON, VARCHAR, ARRAY, OBJECT -> false;
            };
            case com.legend.sql.SqlDdl.ColumnType.Sized ignored -> false;
            case com.legend.sql.SqlDdl.ColumnType.Scaled ignored -> false;
        };
    }

    // ==================================================================
    // Queries and clause assembly
    // ==================================================================

    protected SqlWriter query(SqlWriter writer, SqlQuery q, int depth) {
        return switch (q) {
            case com.legend.sql.SqlWith w -> {
                writer.append(w.recursive() ? "WITH RECURSIVE " : "WITH ");
                for (int i = 0; i < w.ctes().size(); i++) {
                    if (i > 0) {
                        writer.append(", ");
                    }
                    writer.append(cteName(w.ctes().get(i).name())).append(cteAs(w.ctes().get(i)));
                    query(writer, w.ctes().get(i).query(), depth + 1);
                    writer.append(')');
                }
                nl(writer, depth);
                yield query(writer, w.body(), depth);
            }
            case SqlSelect s -> select(writer, s, depth);
            case SqlUnion u -> {
                String op = u.all() ? "UNION ALL" : "UNION";
                for (int i = 0; i < u.branches().size(); i++) {
                    if (i > 0) {
                        nl(writer, depth).append(op);
                        nl(writer, depth);
                    }
                    query(writer, u.branches().get(i), depth);
                }
                yield writer;
            }
        };
    }

    protected SqlWriter select(SqlWriter writer, SqlSelect s, int depth) {
        if (s.qualify() != null && !supportsQualify()) {
            // The QualifyToSubselect PASS owns this rewrite — a QUALIFY
            // reaching the writer means the pass did not run: our bug.
            throw new IllegalStateException("QUALIFY reached a writer without"
                    + " QUALIFY support — the QualifyToSubselect pass must run");
        }
        writer.append("SELECT ");
        if (s.distinct()) {
            writer.append("DISTINCT ");
        }
        if (s.projections().isEmpty()) {
            writer.append("*");
        } else {
            // each projection CARRIES its declared output (outputs-from-
            // projections, SQL-IR slice 2) — the old positional
            // projection↔outputs pairing and its star guard are gone
            projections(writer, s.projections());
        }
        if (!(s.from() instanceof SqlSource.Dual)) {
            nl(writer, depth).append("FROM ");
            source(writer, s.from(), depth);
        }
        if (s.where() != null) {
            nl(writer, depth).append("WHERE ");
            condition(writer, s.where());
        }
        if (!s.groupBy().isEmpty()) {
            nl(writer, depth).append("GROUP BY ");
            groupByKeys(writer, s);
        }
        if (s.having() != null) {
            nl(writer, depth).append("HAVING ");
            condition(writer, s.having());
        }
        if (s.qualify() != null) {
            appendQualify(writer, s, depth);
        }
        if (!s.orderBy().isEmpty()) {
            orderByKeys(nl(writer, depth).append("ORDER BY "), s);
        }
        if (s.limit() != null) {
            nl(writer, depth).append("LIMIT ").append(s.limit());
        }
        if (s.offset() != null) {
            nl(writer, depth).append("OFFSET ").append(s.offset());
        }
        return writer;
    }

    /**
     * Write a {@code sourceUrl} as a complete SELECT (scheme-dispatched) into {@code writer}: a live source's location
     * is a bound pointer, never the statement's text (L6, 2026-11-10). No ANSI spelling exists -- the base is a
     * capability statement.
     */
    protected SqlWriter sourceUrl(SqlWriter writer, String url) {
        throw new DialectCapability("sourceUrl reached a dialect without"
                + " an external-source encoding: " + url);
    }

    /** {@code u} as a complete SELECT: a {@code data:} payload only where this dialect reads it itself (its
     *  {@code deliver} answered {@link SqlDialect.DataPayload#bound}: an override), refused as unread everywhere else;
     *  any other location by its scheme ({@link #sourceUrl(SqlWriter, String)}). */
    protected SqlWriter sourceUrl(SqlWriter writer, SqlSource.SourceUrl u) {
        refuseUnread(u.url());
        return sourceUrl(writer, u.url());
    }

    /** {@code u}'s element column (each element's JSON). */
    protected static com.legend.sql.OutputCol payloadColumn(SqlSource.SourceUrl u) {
        return u.outputs().stream().filter(o -> !o.name().equals(SqlSource.SourceUrl.PLACE)).findFirst()
                .orElseThrow(() -> new IllegalStateException("a data: source with no element column: " + u.outputs()));
    }

    /** {@code u}'s place column (a frame's record's place, RECORDS form). */
    protected static com.legend.sql.OutputCol placeColumn(SqlSource.SourceUrl u) {
        return u.outputs().stream().filter(o -> o.name().equals(SqlSource.SourceUrl.PLACE)).findFirst()
                .orElseThrow(() -> new IllegalStateException("a frame's data: source with no place column: "
                        + u.outputs()));
    }

    /** {@code u}'s payload -- one JSON array, {@link SqlDialect.DataPayload#array} -- as the placeholder's bound value: a
     *  plan value the runner binds as its text, never written into the statement. */
    protected static SqlWriter bindPayload(SqlWriter writer, SqlSource.SourceUrl u) {
        int comma = u.url().indexOf(',');
        if (!u.url().startsWith("data:") || comma < 0) {
            throw new IllegalStateException("a bound payload is a data: source's: " + u.url());
        }
        if (SqlSource.SourceUrl.namesByDigest(u.url())) {
            throw new IllegalStateException("a payload named by its digest reached a render (" + u.url() + "): a"
                    + " plan's typed tree is carried, never rendered again; its statement was written at planning");
        }
        return writer.bind(new RenderedStatement.Bind("", new RenderedStatement.Binding.Payload(
                u.url().substring(comma + 1))));
    }

    /** A {@code data:} source is the source its dialect delivers it as (planner.DataSources: a bound parameter this
     *  dialect renders, or the statement's own rows):
     *  every road reads it so -- a query's, a program's, a test body's judges (B2a, 2026-11-11) -- so one that reaches a
     *  render is a planner defect, refused by name the same on every database (the B2a audit's note: DuckDB raised one
     *  type, H2 and SQLite another). */
    static void refuseUnread(String url) {
        if (url.startsWith("data:")) {
            String shown = url.length() > 120 ? url.substring(0, 120) + "..." : url;
            throw new IllegalStateException("the data: source '" + shown + "' reached a render unread: a planned"
                    + " statement reads it as its dialect delivers it (planner.DataSources)");
        }
    }

    /** Whether this dialect has a native QUALIFY clause. ANSI does not. */
    protected boolean supportsQualify() {
        return false;
    }

    /** Emit the native QUALIFY clause (only called when {@link #supportsQualify()}). */
    protected SqlWriter appendQualify(SqlWriter writer, SqlSelect s, int depth) {
        throw new DialectCapability("QUALIFY reached a dialect without native support");
    }

    /** The base renders the projection's own spelling — an alias-less
     * projection keeps its implicit label (correct where labels fold
     * case-insensitively). A case-sensitive dialect reads the
     * projection's DECLARED output ({@code p.out()}) and labels
     * explicitly — the engine's own convention (every golden aliases
     * every projection). */
    /** A column reference, qualified by its source's alias when it has one. */
    protected String columnRef(SqlExpr.Column c) {
        return c.table() == null ? columnName(c) : aliasIdent(c.table()) + "." + columnName(c);
    }

    /** {@code s}'s GROUP BY keys, written: each its expression here (a dialect whose one expression is written two
     *  ways in a statement, ClickHouse's numbered raises, writes a key its select names by that name). */
    protected SqlWriter groupByKeys(SqlWriter writer, SqlSelect s) {
        return writer.list(s.groupBy());
    }

    protected SqlWriter projection(SqlWriter writer, SqlSelect.Projection p) {
        // the synthetic scalar-map marker (PlatformTypes.SYNTH_MAP_COL)
        // stays IN the execution alias — downstream references are built
        // from the (prefixed) row type; engine-TEXT renderers drop it
        projectionValue(writer, p);
        if (p.out() != null && p.out().origin() == com.legend.sql.OutputCol.Origin.PER_KEY) {
            return perKeyName(writer.append(" AS "), p.out().name());
        }
        if (p.alias() != null) {
            return writer.append(" AS ").append(aliasIdent(p.alias()));
        }
        String label = implicitLabel(p);
        return label == null ? writer : writer.append(" AS ").append(label);
    }

    /** A projection's value, before its label. */
    protected SqlWriter projectionValue(SqlWriter writer, SqlSelect.Projection p) {
        if (p.expr() instanceof SqlExpr.NullLit && p.out() != null && typedNullSlot(p.out().type())) {
            // THE SLOT IS THE WIRE: a NULL projected under a typed slot
            // spells its type — a bare NULL is typed by its use when the
            // select is inlined and INTEGER by default when it is
            // materialized (leg 3.4 step 2: a frame CTE's NULL column)
            return writer.append("CAST(NULL AS ").append(castTypeName(p.out().type())).append(")");
        }
        return writer.expr(p.expr(), 0);
    }

    /**
     * A select's projections, comma-separated; a run of PER-KEY projections ({@link com.legend.sql.OutputCol.Origin#PER_KEY},
     * a dynamic pivot's generated columns on its probe plan, 2026-10-20) is one per-key region the runner writes once
     * per key, after the select's other projections: led by a comma when one precedes it, and with no key nothing in
     * its place (a select with no other projection has no column without a key, which the runner refuses by name).
     */
    protected SqlWriter projections(SqlWriter writer, List<SqlSelect.Projection> ps) {
        return projections(writer, ps, (w, i) -> projection(w, ps.get(i)));
    }

    /** {@link #projections(SqlWriter, List)}, each projection written by {@code each} from its position: a dialect
     *  that writes some projections its own way writes them here, so its per-key run is still one region (Snowflake's
     *  select wrote its projections one by one, and its dynamic pivots were refused a per-key name outside a region,
     *  measured on its lane 2026-10-21). */
    protected SqlWriter projections(SqlWriter writer, List<SqlSelect.Projection> ps,
            java.util.function.BiConsumer<SqlWriter, Integer> each) {
        int run = -1;
        for (int i = 0; i < ps.size(); i++) {
            if (perKey(ps.get(i))) {
                run = i;
                break;
            }
        }
        List<Integer> at = java.util.stream.IntStream.range(0, ps.size()).boxed().toList();
        if (run < 0) {
            return writer.join(at, ", ", each);
        }
        for (int i = run; i < ps.size(); i++) {
            if (!perKey(ps.get(i))) {
                throw new IllegalStateException("a per-key projection run is followed by '" + ps.get(i).alias()
                        + "': the run is written last, after the select's other projections");
            }
        }
        List<Integer> fixed = at.subList(0, run);
        List<Integer> perKey = at.subList(run, ps.size());
        writer.join(fixed, ", ", each);
        return writer.region(fixed.isEmpty() ? "" : ", ", ", ", fixed.isEmpty() ? null : "",
                w -> w.join(perKey, ", ", each));
    }

    private static boolean perKey(SqlSelect.Projection p) {
        return p.out() != null && p.out().origin() == com.legend.sql.OutputCol.Origin.PER_KEY;
    }

    /** What every per-key name starts with ({@link #perKeyName}); a dialect that asks whether a label could be one
     *  reads it here (DuckDB's ORDER BY by name, the re-audit of lean SQL on DuckDB, 2026-12-05). */
    static final String PER_KEY_PREFIX = "_pk";

    /** A per-key name ({@link com.legend.sql.OutputCol.Origin#PER_KEY}): delimited, the key's position written into it by
     *  the runner after its {@link #PER_KEY_PREFIX} ({@code "_pk3__u0"} for {@code _u0}); the dialect's quote
     *  doubled inside. Refused outside a per-key region. */
    protected SqlWriter perKeyName(SqlWriter writer, String stem) {
        String q = String.valueOf(quoteChar());
        return writer.append(q + PER_KEY_PREFIX).counter().append(delimitedBody("_" + stem) + q);
    }

    /** The label an alias-less projection spells, or null for none. Base: a STORED READ keeps
     *  its column's own label, spelled as the reference is -- the name the bare column labeled
     *  itself with before the read wrapped it, on every database's identifier folding. */
    protected @com.legend.base.Nullable String implicitLabel(SqlSelect.Projection p) {
        return p.expr() instanceof SqlExpr.StoredRead r ? columnName(r.column()) : null;
    }

    /** The scalar slot types a typed NULL spells; the label carriers
     * (LITERAL, TEMPORAL_TEXT, DECIMAL_TEXT, JSON) keep a bare NULL. */
    private static boolean typedNullSlot(com.legend.sql.SqlType t) {
        return t == com.legend.sql.SqlType.Scalar.BOOLEAN || t == com.legend.sql.SqlType.Scalar.INTEGER
                || t == com.legend.sql.SqlType.Scalar.BIGINT || t == com.legend.sql.SqlType.Scalar.HUGEINT
                || t == com.legend.sql.SqlType.Scalar.DOUBLE || t == com.legend.sql.SqlType.Scalar.VARCHAR
                || t == com.legend.sql.SqlType.Scalar.DATE || t == com.legend.sql.SqlType.Scalar.TIMESTAMP
                || t == com.legend.sql.SqlType.Scalar.TIMESTAMPTZ;
    }

    /** {@code s}'s ORDER BY keys, written: each its expression here (a dialect whose database reads an ORDER BY name as
     *  one of its select's outputs writes a key its select projects by that projection's name, DuckDB: lean SQL,
     *  2026-12-05; as {@link #groupByKeys} is ClickHouse's). */
    protected SqlWriter orderByKeys(SqlWriter writer, SqlSelect s) {
        return writer.join(s.orderBy(), ", ", this::sortKey);
    }

    protected SqlWriter sortKey(SqlWriter writer, SqlSelect.SortKey k) {
        writer.expr(k.expr(), 0).append(k.ascending() ? "" : " DESC");
        if (k.nullOrder() != null) {
            return writer.append(k.nullOrder() == SqlSelect.SortKey.NullOrder.NULLS_FIRST
                    ? " NULLS FIRST" : " NULLS LAST");
        } else {
            // BARE key = engine relational sort semantics. Since 4.145.0
            // (batch 8) the engine's printer has ONE canonical null
            // placement for a sort without an explicit NullOrder —
            // dbExtension.pure NullOrderingSupport.processSortItem:
            // DESC -> NULLS FIRST, ASC -> NULLS LAST, i.e. NULL IS LARGEST
            // — spelled as a clause wherever the dialect's native order
            // differs, and left bare where it matches (H2 2.x is
            // nullsHighWithClauseSupport, so the corpus goldens still spell
            // none while their row asserts moved: testGroupBy.pure's eleven
            // desc sorts now put the null group FIRST). That is the same
            // placement the Pure-language sorts stamp (Fold.sortNulls): the
            // two-spec split of §7 slice-2 (2026-09-01) closed UPSTREAM.
            // Until 4.138.2 the bare key rode H2 1.4's nulls-low default
            // (ASC nulls first, DESC nulls last) and the execution dialects
            // pinned that explicitly; the engine-TEXT channel spelled
            // no clause (legend-engine's SQL-text printer, deleted with A2, 2026-11-19).
            return writer.append(k.ascending() ? " NULLS LAST" : " NULLS FIRST");
        }
    }

    // ==================================================================
    // Sources
    // ==================================================================

    protected SqlWriter source(SqlWriter writer, SqlSource src, int depth) {
        return switch (src) {
            case SqlSource.Dual d -> throw new IllegalStateException(
                    "Dual renders as FROM-clause omission — caller bug");
            case SqlSource.Table t -> {
                // a tabular function is CALLED (upstream: schema.fn())
                writer.append(tableName(t.name(), t.quoting())).append(t.call() ? "()" : "");
                if (t.alias() != null) {
                    writer.append(" AS ").append(aliasIdent(t.alias()));
                }
                yield writer;
            }
            case SqlSource.Cte c -> writer.append(cteName(c.name())).append(" AS ").append(aliasIdent(c.alias()));
            case SqlSource.Subselect sub -> subselectSource(writer, sub, depth);
            // a cross-store plan variable is legend-engine's plan text (its VarSetPlaceHolder, a FreeMarker splice at its
            // execution): written by the compatibility edge's engine-text dialect until A2 (2026-11-19, CP-4), refused
            // by name by the product's (J6 of the edge audit, 2026-11-17: the base renderer wrote the FreeMarker)
            case SqlSource.Values v -> valuesSource(writer, v);
            case SqlSource.ListElements le -> listElementsSource(writer, le);
            // authored raw SQL as a relation source (the typed executeInDb grid) — carried text, parenthesized, in
            // this session's language (raw: the engine's H2 text translated, any other as written)
            // a raw read as written, on every database (Phase 6's B4 (ii); its column labels each database's own, S447)
            case SqlSource.RawSql r -> writer.append("(").append(r.sql())
                    .append(") AS ").append(aliasIdent(r.alias()));
            // a catalog grid of the session's database: where it keeps its catalog is the dialect's
            case SqlSource.GridReport g -> gridReport(writer.append("("), g).append(") AS ").append(aliasIdent(g.alias()));
            case SqlSource.Catalog c -> catalog(writer.append("("), c).append(") AS ").append(aliasIdent(c.alias()));
            case SqlSource.SourceUrl u -> {
                writer.append("(");
                sourceUrl(nl(writer, depth + 1), u);
                yield nl(writer, depth).append(") AS ").append(aliasIdent(u.alias()));
            }
            case SqlSource.Pivot p -> pivotSource(writer, p, depth);
            case SqlSource.Join j -> {
                source(writer, j.left(), depth);
                nl(writer, depth);
                writer.append(joinKeyword(j.kind())).append(" ");
                source(writer, j.right(), depth);
                SqlExpr on = j.on();
                if (on != null) {
                    writer.append(" ON ");
                    condition(writer, joinCondition(j.kind(), on));
                }
                yield writer;
            }
        };
    }

    /** A CTE's name, at its head and wherever a {@link SqlSource.Cte} reads it: as written. A dialect whose unquoted
     *  names fold spells it as it spells a table's, so a reference written as a table ({@code VerdictSql}'s) is the
     *  same name (Snowflake, 2026-10-21). */
    protected String cteName(String name) {
        return name;
    }

    /** A join's ON as the dialect writes it: as it is; a dialect whose planner a form of it defeats writes an
     *  equivalent one (DuckDB). */
    protected SqlExpr joinCondition(SqlSource.Join.Kind kind, SqlExpr on) {
        return on;
    }

    /** ANSI row-constructor VALUES with column aliases; SQLite overrides (UNION ALL). */
    /** The {@code AS (} of a CTE head; a dialect with an evaluate-once
     * keyword spells it for a materialized CTE (DuckDB); the default has
     * none (H2 re-evaluates a CTE per reference). */
    protected String cteAs(com.legend.sql.SqlWith.Cte c) {
        return " AS (";
    }

    protected SqlWriter subselectSource(SqlWriter writer,
            SqlSource.Subselect sub, int depth) {
        writer.append("(");
        nl(writer, depth + 1);
        query(writer, sub.inner(), depth + 1);
        return nl(writer, depth).append(") AS ").append(aliasIdent(sub.alias()));
    }

    /** A list's elements with their places ({@link SqlSource.ListElements}): each dialect writes its own form, none
     *  inherited (the landing audit of C3: an inherited form is a default); one that has none refuses by name. */
    protected SqlWriter listElementsSource(SqlWriter writer, SqlSource.ListElements le) {
        throw new DialectCapability("a list's elements with their places reached " + getClass().getSimpleName()
                + ", which writes no form of them");
    }

    /** A list LITERAL's elements with their places as a UNION ALL of one-row selects, each the element under the
     *  element's column and its place -- the explosion a literal's unnest was, with the place: each element written as
     *  the dialect writes a value, exactly (a dialect that reads a list's elements through a typed column of its own
     *  would clip a value the column cannot hold: MariaDB's DECIMAL(38,18), the landing audit of C3). A list that is no
     *  literal, or the empty one, is refused by name. */
    protected final SqlWriter literalRowsSource(SqlWriter writer, SqlSource.ListElements le) {
        if (!(le.list() instanceof SqlExpr.ArrayLit a)) {
            throw new DialectCapability("a list's places over a list that is no literal reached "
                    + getClass().getSimpleName() + ", which writes a literal's places alone here");
        }
        if (a.elements().isEmpty()) {
            throw new DialectCapability("a list's places over the empty literal reached " + getClass().getSimpleName()
                    + ": no rows, no places");
        }
        List<com.legend.sql.OutputCol> outs = le.outputs();
        List<SqlQuery> rows = new java.util.ArrayList<>();
        for (int r = 0; r < a.elements().size(); r++) {
            rows.add(new SqlSelect(List.of(new SqlSelect.Projection(a.elements().get(r), le.element().name(),
                    le.element()), new SqlSelect.Projection(new SqlExpr.IntLit(r + 1), le.ordinal().name(),
                    le.ordinal())), false, new SqlSource.Dual(), null, List.of(), null, null, List.of(), null, null,
                    outs));
        }
        SqlQuery union = rows.size() == 1 ? rows.get(0) : new SqlUnion(rows, true, outs);
        return subselectSource(writer, new SqlSource.Subselect(union, le.alias(), null), 1);
    }

    /** The standard's {@code UNNEST(list) WITH ORDINALITY AS alias(element, ordinal)}, its ordinal 1-based (SQL:2003),
     *  over {@code list} as the dialect writes it: the form a dialect that has it names ({@link #listElementsSource}). */
    protected final SqlWriter unnestWithOrdinality(SqlWriter writer, SqlSource.ListElements le, SqlWriter.Piece list) {
        return writer.append("UNNEST(").piece(list).append(") WITH ORDINALITY AS ").append(aliasIdent(le.alias()))
                .append("(").append(aliasIdent(le.element().name())).append(", ")
                .append(aliasIdent(le.ordinal().name())).append(")");
    }

    protected SqlWriter valuesSource(SqlWriter writer, SqlSource.Values v) {
        writer.append("(VALUES ");
        for (int r = 0; r < v.rows().size(); r++) {
            if (r > 0) {
                writer.append(", ");
            }
            writer.append("(").list(v.rows().get(r)).append(")");
        }
        return writer.append(") AS ").append(aliasIdent(v.alias())).append("(")
                .append(java.util.stream.IntStream.range(0, v.columns().size()).mapToObj(i -> valuesColumn(v, i))
                        .collect(Collectors.joining(", "))).append(")");
    }

    /** The name of {@code v}'s column {@code i} in its alias list: a label ({@link #aliasIdent}). */
    protected String valuesColumn(SqlSource.Values v, int i) {
        return aliasIdent(v.columns().get(i));
    }

    /** Native PIVOT or a CASE-WHEN aggregation rewrite — no ANSI form exists. */
    protected SqlWriter pivotSource(SqlWriter writer, SqlSource.Pivot p, int depth) {
        throw new DialectCapability("pivot reached a dialect without a PIVOT strategy");
    }

    /** A join's keywords (the dialect program's Phase 2, 2026-10-15: until then the IR's join kind carried its SQL):
     *  the ANSI forms, and an AS-OF join's own ({@link #asOfJoinClause}). */
    protected String joinKeyword(SqlSource.Join.Kind kind) {
        return switch (kind) {
            case INNER -> "JOIN";
            case LEFT -> "LEFT OUTER JOIN";
            case RIGHT -> "RIGHT OUTER JOIN";
            case FULL -> "FULL OUTER JOIN";
            case CROSS -> "CROSS JOIN";
            case CROSS_LATERAL -> "CROSS JOIN LATERAL";
            case ASOF_LEFT -> asOfJoinClause();
            case LEFT_LATERAL -> "LEFT JOIN LATERAL";
        };
    }

    /** The AS-OF join clause keyword(s); no ANSI form exists. */
    protected String asOfJoinClause() {
        throw new DialectCapability("asOfJoin reached a dialect without an AS-OF strategy");
    }

    // ==================================================================
    // Expressions
    // ==================================================================

    /** A tagged value (docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a): its root projects it as its tag and slots, and
     *  a rule consuming it reads a channel, so no execution dialect writes it. The engine-TEXT renderers override:
     *  legend-engine has no tags, and its text of a mixed selection is the plain selection over the comparables
     *  (2026-10-26: the corpus's {@code sqlstring::testGreatestLeast}, {@code greatest([$t.quantity, 1, 3])} in a
     *  project column, whose expected text is {@code greatest("root".quantity, 1, 3)}). */
    protected SqlWriter tagged(SqlWriter writer, SqlExpr.Tagged t, int parentPrec) {
        // a refusal, never a defect: lite lowers no other consumer of a mixed selection, a gap no dialect spells. The
        // sql layer's one refusal is DialectCapability (it depends on nothing, ArchitectureTest's sqlLayerIsStandalone),
        // which the planner, D and lite's API treat as NotImplementedException (unsupported); the TaggedList arm
        // likewise (the BE lane round's heavy mirror, 2026-11-21: as an IllegalStateException it escaped a corpus body's
        // planning, testGreatestLeast; the BE audit 5's L1)
        throw new com.legend.sql.DialectCapability("a tagged value reached the renderer: a mixed"
                + " max, min, greatest, least or mode is returned, compared or printed, and any other consumer"
                + " of it is not lowered (" + t.candidates().size() + " candidates of kinds "
                + t.slots().stream().map(com.legend.sql.SqlType.Tagged.Slot::kind).toList() + ")");
    }

    /** The CHECKED-NARROWING spelling (D1, the one semantic node):
     * execution dialects emit pure's toOne size guard; the engine-TEXT
     * subclasses override to the verbatim inner value (processNoOp). */
    protected SqlWriter checkedOne(SqlWriter writer, SqlExpr.CheckedOne co, int parentPrec) {
        String bound = co.atLeastOnly() ? "[1..*]" : "[1]";
        if (co.scalarCarrier()) {
            // a SCALAR ([0..1]) carrier: NULL is the empty collection —
            // pure raises "Cannot cast a collection of size 0 ..."
            // (multiplicity audit slice 3: the lower bound enforced)
            return writer.expr(new SqlExpr.Case(
                    java.util.List.of(new SqlExpr.Case.When(
                            SqlExpr.Call.of(com.legend.sql.SqlFn.IS_NULL,
                                    co.list()),
                            SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR, SqlExpr.RaiseText.placed(
                                    com.legend.sql.RaiseKind.SIZE_NOT_MULTIPLICITY, bound)))),
                    co.list(), SqlExpr.Reason.RAISE), parentPrec);
        }
        SqlExpr len = SqlExpr.Call.of(com.legend.sql.SqlFn.LIST_LENGTH,
                co.list());
        // placed by the bound, a fixed text known at planning (2026-11-15, the orchestrator under the user's ruling of
        // 2026-11-10); its operands the bound and the size: the size the typed multiplicity states where it states one
        // (a literal the site's record carries: stage B's B1, 2026-11-20), else the database's count; the guard
        // counts in every case
        SqlExpr sizeErr = SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR, new SqlExpr.RaiseText(
                com.legend.sql.RaiseKind.SIZE_NOT_MULTIPLICITY, java.util.List.of(new SqlExpr.StringLit(bound),
                        co.statedSize() != null ? new SqlExpr.IntLit(co.statedSize())
                                : SqlExpr.Call.of(com.legend.sql.SqlFn.COALESCE, len, new SqlExpr.IntLit(0)))));
        if (co.atLeastOnly()) {
            // toOneMany: at least one — the LIST rides through intact
            return writer.expr(new SqlExpr.Case(
                    java.util.List.of(new SqlExpr.Case.When(
                            SqlExpr.Call.of(com.legend.sql.SqlFn.OR,
                                    SqlExpr.Call.of(com.legend.sql
                                            .SqlFn.IS_NULL, co.list()),
                                    SqlExpr.Call.of(com.legend.sql
                                                    .SqlFn.EQUAL, len,
                                            new SqlExpr.IntLit(0))),
                            sizeErr)),
                    co.list(), SqlExpr.Reason.DIALECT), parentPrec);
        }
        // exactly one: size != 1 raises (audit slice 3 — the old guard
        // tested only >1 and let the empty flow), 1 extracts
        return writer.expr(new SqlExpr.Case(
                java.util.List.of(new SqlExpr.Case.When(
                        SqlExpr.Call.of(com.legend.sql.SqlFn.OR,
                                SqlExpr.Call.of(com.legend.sql.SqlFn.IS_NULL,
                                        co.list()),
                                SqlExpr.Call.of(com.legend.sql.SqlFn.NOT_EQUAL,
                                        len, new SqlExpr.IntLit(1))),
                        sizeErr)),
                SqlExpr.Call.of(com.legend.sql.SqlFn.LIST_GET,
                        co.list(), new SqlExpr.IntLit(1)), SqlExpr.Reason.DIALECT), parentPrec);
    }

    /** PURE-COLLECTION carrier compaction (semantic node, audit §5
     * value lane): execution dialects strip SQL NULL elements with
     * their list-filter spelling — a pure collection holds no empties,
     * so a NULL in the carrier can only MEAN empty. Engine-TEXT
     * subclasses override to the verbatim inner value (the engine's
     * textual view has no compaction — it drops host-side; the
     * checkedOne/processNoOp precedent). */
    protected SqlWriter compactList(SqlWriter writer, SqlExpr.CompactList cl, int parentPrec) {
        return writer.expr(SqlExpr.Call.of(
                com.legend.sql.SqlFn.LIST_FILTER, cl.list(),
                new SqlExpr.Lambda(java.util.List.of("x"),
                        SqlExpr.Call.of(com.legend.sql.SqlFn.IS_NOT_NULL,
                                SqlExpr.Column.derived(null, "x")))),
                parentPrec);
    }

    /** Whether {@code c} carries a Float as text to be read back (a carrier's cast, never a print): its text must
     *  read back as the same double ({@link #exactFloatText}). */
    private static boolean carriesFloatAsText(SqlExpr.Cast c) {
        return c.reason() == SqlExpr.Reason.CARRIER && c.target() == com.legend.sql.SqlType.Scalar.VARCHAR
                && c.value().type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() == com.legend.sql.SqlType.Scalar.DOUBLE;
    }

    /**
     * A VALUE'S TEXT AS THE DATABASE WRITES IT ({@link SqlExpr.Reason#DATABASE_TEXT}): the plain cast to this
     * database's text type, as legend-engine writes {@code cast(%s as varchar)} inside a store query. Final: a dialect
     * that wrote its own text here (Snowflake's and BigQuery's formatted date-time, their Float text) would answer
     * lite's text where legend-engine's door promises the database's (measured on the lanes, 2026-11-28:
     * docs/records/edition-homework/step8/probe-engine-date-time-cast-on-a-lane.md).
     */
    protected final SqlWriter databaseText(SqlWriter writer, SqlExpr.Cast c) {
        if (c.target() != com.legend.sql.SqlType.Scalar.VARCHAR) {
            throw new IllegalStateException("a value's text as the database writes it is a cast to text, not to "
                    + c.target());
        }
        return writer.append("CAST(").expr(c.value(), 0).append(" AS ").append(castTypeName(c.target())).append(")");
    }

    /**
     * THE FLOAT CARRIER (Phase 8, 2026-11-16, the edge program's §7): a Float carried as text that must read back as
     * the same double -- a carrier's cast, never a print (a print is the edge's, in Java). A database whose own cast of
     * a double to text reads back writes that cast (the default: DuckDB's and Postgres's, measured); a database whose
     * cast does not (SQLite 3.47's fifteen digits, Snowflake's ten) overrides with an exact form, one per database,
     * measured on its lane (FloatCarrierExactTest). NULL stays NULL.
     */
    protected SqlWriter exactFloatText(SqlWriter writer, SqlExpr.Cast c) {
        return variantAwareCast(writer, c);
    }

    /** legend-pure's parseFloat as one rule on every database (Phase 8, 2026-11-16): an optional sign, digits with an
     *  optional point, an optional exponent, one trailing f, surrounding whitespace, NaN and Infinity as spelled -- in
     *  the POSIX pattern {@link #FLOAT_GRAMMAR} each dialect matches in its own spelling, {@code matches} -- else
     *  TEXT_NOT_FLOAT by name. NULL stays NULL. */
    protected SqlWriter guardedParseFloat(SqlWriter writer, SqlExpr s, SqlWriter.Piece matches, SqlWriter.Piece cast) {
        return writer.append("(CASE WHEN ").expr(s, 4).append(" IS NULL THEN NULL WHEN ").piece(matches)
                .append(" THEN ").piece(cast).append(" ELSE ")
                .piece(w -> raiseAs(w, SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR,
                        new SqlExpr.RaiseText(com.legend.sql.RaiseKind.TEXT_NOT_FLOAT, java.util.List.of(s))),
                        com.legend.sql.SqlType.Scalar.DOUBLE))
                .append(" END)");
    }

    /** A raise written as a CASE's branch whose other branches are {@code slot}: the raise itself here; a database
     *  whose raise has a type of its own (Postgres: text) types it as the slot, so the branches unify. */
    protected SqlWriter raiseAs(SqlWriter writer, SqlExpr raise, com.legend.sql.SqlType slot) {
        return writer.expr(raise, 0);
    }

    /** The parseFloat grammar ({@link #guardedParseFloat}) as a POSIX pattern, anchored. */
    protected static final String FLOAT_GRAMMAR = "^[[:space:]]*[+-]?(NaN|Infinity|([0-9]+[.]?[0-9]*|[.][0-9]+)"
            + "([eE][+-]?[0-9]+)?[fF]?)[[:space:]]*$";

    /** Whether {@code c} is a parseFloat: a user's cast of text to a Float. */
    /** Whether {@code v} is already a whole number though of a double's type: a rounding to no places (ROUND or
     *  ROUND_HALF_UP or the database's own ROUND of one operand, or of a literal 0 places), a floor or a ceiling. A cast of it to an integer needs no
     *  rounding of its own (S20's waste look, 2026-11-17: a Float rounded to an Integer was rounded twice once the
     *  Float literal became a double). */
    protected static boolean alreadyWhole(SqlExpr v) {
        if (!(v instanceof SqlExpr.Call c)) {
            return false;
        }
        return switch (c.fn()) {
            case ROUND, ROUND_HALF_UP, ROUND_RAW -> c.args().size() == 1
                    || (c.args().size() == 2 && c.args().get(1) instanceof SqlExpr.IntLit i && i.value() == 0);
            case FLOOR, CEILING -> c.args().size() == 1;
            default -> false;
        };
    }

    protected static boolean isParseFloat(SqlExpr.Cast c) {
        return c.target() == com.legend.sql.SqlType.Scalar.DOUBLE && c.reason() == SqlExpr.Reason.USER
                && c.value().type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() == com.legend.sql.SqlType.Scalar.VARCHAR;
    }

    /** legend-pure's parseInteger (Long.valueOf / Long.parseLong in its two modes): an optional sign and digits, no
     *  whitespace -- in each dialect's own pattern spelling, {@code matches} -- else TEXT_NOT_INTEGER by name, where a
     *  database's CAST read hex, an exponent, surrounding whitespace or anything else as a number or NULL (Phase 8,
     *  2026-11-16, the probe's parse cases). NULL stays NULL. */
    protected SqlWriter guardedParseInt(SqlWriter writer, SqlExpr s, SqlWriter.Piece matches, SqlWriter.Piece cast) {
        return writer.append("(CASE WHEN ").expr(s, 4).append(" IS NULL THEN NULL WHEN ").piece(matches)
                .append(" THEN ").piece(cast).append(" ELSE ")
                .piece(w -> raiseAs(w, SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR,
                        new SqlExpr.RaiseText(com.legend.sql.RaiseKind.TEXT_NOT_INTEGER, java.util.List.of(s))),
                        com.legend.sql.SqlType.Scalar.BIGINT))
                .append(" END)");
    }

    /** An expression, written: a leaf is spelled as text; a sub-expression is written into the same writer, so a
     *  parameter anywhere below is bound where its placeholder is written. */
    protected SqlWriter expr(SqlWriter writer, SqlExpr e, int parentPrec) {
        return switch (e) {
            case SqlExpr.Group g -> writer.append("(").expr(g.inner(), 0).append(")");
            // a plan parameter is BOUND where it is written: a statement (renderStatement) lists it; text
            // (render) refuses it
            case SqlExpr.PlanParam p -> placeholder(writer, oneValue(p));
            case SqlExpr.KeyCell k -> writer.bindKey(k.cell());
            case SqlExpr.RowOrder r -> writer.append((r.table() == null ? ""
                    : aliasIdent(r.table()) + ".") + rowOrderColumn());
            // the QUALIFIER is structurally always a source ALIAS (the
            // lowerer aliases every FROM source) — it spells with the
            // alias rule; the NAME spells by its ORIGIN (columnName)
            case SqlExpr.Column c when c.origin() == com.legend.sql.OutputCol.Origin.PER_KEY ->
                    perKeyName(c.table() == null ? writer : writer.append(aliasIdent(c.table()) + "."), c.name());
            case SqlExpr.Column c -> writer.append(columnRef(c));
            case SqlExpr.StoredRead r -> storedRead(writer, r);
            case SqlExpr.Star s -> writer.append(s.table() == null ? "*" : aliasIdent(s.table()) + ".*");
            // DuckDB's EXCLUDE spelling (the one PIVOT backend); the dropped
            // names quote UNCONDITIONALLY — the corpus pins the quoted form.
            case SqlExpr.StarExcept se -> writer.append((se.table() == null ? "*" : aliasIdent(se.table()) + ".*")
                    + " " + starExceptKeyword() + " (" + se.except().stream()
                            .map(this::starExceptName)
                            .collect(java.util.stream.Collectors.joining(", ")) + ")");
            case SqlExpr.StringLit s -> writer.append(stringLit(s.value()));
            case SqlExpr.FormatLit fl -> writer.append(stringLit(formatText(fl)));
            case SqlExpr.DatePartLit p -> throw new IllegalStateException("a date part (" + p.part()
                    + ") reached the expression writer: the arm of its call spells it");
            case SqlExpr.JsonKindLit k -> writer.append(stringLit(jsonKindName(k.kind())));
            case SqlExpr.TypeNameLit t -> writer.append(stringLit(typeofName(t.scalar())));
            case SqlExpr.IntLit i -> writer.append(String.valueOf(i.value()));
            // NUMERIC CHARTER Rule 1 (docs/NUMERIC_CHARTER_2026_09_17.md): a
            // Float literal renders BARE in the plain Float spelling — the
            // engine's own literal processor (extensionDefaults.pure:134,
            // format '%s'); the database types it DECIMAL and every
            // expression over it stays in the database's own kind; the
            // declared kind converts ONCE at the root select (Rule 2).
            // (Retired: `CAST(x AS DOUBLE)`, 6975118a6 — double arithmetic
            // everywhere: 55.00000000000001 for 55.0.)
            case SqlExpr.FloatLit f -> writer.append(f.isDouble() ? floatLiteral(f.value()) : decimalFloatLiteral(f.value()));
            // a scale-0 DECIMAL-fact literal (a pure d-suffixed integer:
            // 17774d) CASTS so the wire reads DECIMAL — bare digits read
            // INTEGER by magnitude (probed 1.5.0; the (10,3)<>(15,3)
            // times family). HUGEINT-fact big integers and fractional
            // decimals render bare; engine-TEXT renderers intercept
            // upstream with the goldens' own spelling.
            case SqlExpr.DecimalLit d ->
                    writer.append(d.type() instanceof com.legend.sql.TypeFact.Typed t
                            && t.type() instanceof com.legend.sql.SqlType
                                    .Decimal dd && dd.scale() == 0
                    ? "CAST(" + d.value().toPlainString() + " AS DECIMAL("
                            + dd.precision() + ",0))"
                    : d.type() instanceof com.legend.sql.TypeFact.Typed h
                            && h.type() == com.legend.sql.SqlType.Scalar.HUGEINT
                    ? hugeIntLiteral(d.value())
                    : d.value().toPlainString());
            case SqlExpr.BoolLit b -> writer.append(boolLit(b.value()));
            case SqlExpr.NullLit n -> writer.append("NULL");
            case SqlExpr.DateLit d -> writer.append(dateLit(d.iso()));
            case SqlExpr.TimestampLit t -> writer.append(timestampLit(keptFraction(t.iso())));
            case SqlExpr.TimeLit t -> writer.append(timeLit(t.iso()));
            case SqlExpr.OrderedListAgg ola -> writer.append("list(").expr(ola.value(), 0).append(" ORDER BY ")
                    .expr(ola.orderBy(), 0).append(")");
            case SqlExpr.ArrayLit a -> arrayLit(writer, a.elements());
            case SqlExpr.StructLit s -> structLit(writer, s);
            case SqlExpr.StructGet g -> structGet(writer, g);
            case SqlExpr.Call c -> call(writer, raised(c), parentPrec);
            case SqlExpr.Case c -> caseExpr(writer, c);
            case SqlExpr.Exists ex -> {
                writer.append("EXISTS (");
                inline(writer, ex.subquery());
                yield writer.append(")");
            }
            case SqlExpr.InSubquery i -> {
                writer.expr(i.value(), 5).append(" IN (");
                inline(writer, i.subquery());
                yield writer.append(")");
            }
            case SqlExpr.CheckedDefects ignored -> throw new DialectCapability(
                    "nested checked defects reached a dialect without list lambdas");
            case SqlExpr.CheckedChildValue ignored -> throw new DialectCapability(
                    "a checked child's value reached a dialect without list lambdas");
            case SqlExpr.Quantified q -> {
                writer.expr(q.value(), 4);
                writer.append(" ").append(java.util.Objects.requireNonNull(INFIX.get(q.comparison()),
                        "quantified comparison must be an infix operator: " + q.comparison()).sql())
                        .append(" ").append(q.quantifier().toString()).append(" (");
                inline(writer, q.subquery());
                yield writer.append(")");
            }
            case SqlExpr.ScalarSubquery sq -> {
                writer.append("(");
                inline(writer, sq.subquery());
                yield writer.append(")");
            }
            // CHECKED NARROWING (the ONE semantic node, D1): execution
            // dialects spell pure's toOne size guard — >1 raises pure's
            // message, 1 extracts, 0/NULL flows the engine-noOp empty.
            // Engine-TEXT renderers override with the verbatim inner
            // value (processNoOp view).
            case SqlExpr.CheckedOne co -> checkedOne(writer, co, parentPrec);
            case SqlExpr.CompactList cl -> compactList(writer, cl, parentPrec);
            // a value whose kind the database decides (docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a): its root
            // projects it as its tag and slots, and a rule consuming it reads a channel; no dialect writes it
            case SqlExpr.Tagged t -> tagged(writer, t, parentPrec);
            // a raise's message where a raise is not, written as a raise's is (raiseMessage)
            case SqlExpr.RaiseText r -> writer.expr(raiseMessage(r), parentPrec);
            // a list of such values (§5a's step B, track L): its root unnests its channels into rows, and a rule
            // consuming it reads its channels; no dialect writes it
            case SqlExpr.TaggedList tl -> throw new com.legend.sql.DialectCapability("a tagged list reached the renderer: a"
                    + " mixed list is returned, sorted, deduplicated, searched, indexed, mapped or printed, and any"
                    + " other consumer of it is not lowered (channels of kinds "
                    + tl.slots().stream().map(com.legend.sql.SqlType.Tagged.Slot::kind).toList() + ")");
            // a window with a computed frame offset is written inside its check (FrameGuard), by this dialect's CASE
            case SqlExpr.WindowCall w -> FrameGuard.guarded(w) instanceof SqlExpr.Case check
                    ? caseExpr(writer, check) : windowCall(writer, w);
            case SqlExpr.Lambda l -> lambda(writer, l);
            // a cast to the tagged carrier is the identity: the column holds the tag, an index, and the label says
            // what it indexes (docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a), as a LITERAL label rides on text
            case SqlExpr.Cast c -> c.target() instanceof com.legend.sql.SqlType.Tagged
                    ? writer.expr(c.value(), parentPrec)
                    : judgesAsHeld(c) ? writer.append("(").expr(c.value(), 0).append(")")
                    : c.reason() == SqlExpr.Reason.DATABASE_TEXT ? databaseText(writer, c)
                    : carriesFloatAsText(c) ? exactFloatText(writer, c) : variantAwareCast(writer, c);
            case SqlExpr.FoldCall f -> foldCall(writer, f);
            case SqlExpr.JsonObject j -> jsonObject(writer, j);
            case SqlExpr.JsonArray j -> jsonArray(writer, j);
            case SqlExpr.JsonArrayAgg j -> jsonArrayAgg(writer, j);
            case SqlExpr.ReduceCollection rc -> reduceCollection(writer, rc);
            case SqlExpr.Membership m -> m.collection() instanceof SqlExpr.PlanParam p
                    ? anyOf(writer, m.needle(), p, parentPrec) : membership(writer, m);
            case SqlAgg.Reducer r -> reducer(writer, r);
        };
    }

    /** The star-exclusion keyword: DuckDB spells EXCLUDE, the SQL
     * dialects with the standard-ish form spell EXCEPT. */
    protected String starExceptKeyword() {
        return "EXCLUDE";
    }

    /** The backend's physical row-order pseudo-column spelling. */
    protected String rowOrderColumn() {
        return "rowid";
    }

    /** Collection membership — backend data-model capability; the
     * portable route is the CarrierStrategies IN-rewrite. */
    protected SqlWriter membership(SqlWriter writer, SqlExpr.Membership m) {
        throw new DialectCapability("collection membership reached a"
                + " dialect without a list encoding [collection: "
                + m.collection().getClass().getSimpleName()
                + (m.collection() instanceof SqlExpr.Call c ? " " + c.fn() : "") + "]");
    }

    /** Reduce a collection VALUE with a named aggregate — a backend
     * DATA-MODEL capability; the ANSI base has no collection values.
     * The portable route is the CarrierStrategies FUSION into the
     * collecting subselect; a node that survives to rendering here is
     * an honest budget-counted wall. */
    protected SqlWriter reduceCollection(SqlWriter writer, SqlExpr.ReduceCollection rc) {
        throw new DialectCapability("collection reduction '" + rc.reducer()
                + "' reached a dialect without a list encoding");
    }

    /** DuckDB reference JSON-object constructor: alternating key/value
     * arguments. Dialects with the SQL-standard {@code KEY: VALUE} form
     * override. */
    protected SqlWriter jsonObject(SqlWriter writer, SqlExpr.JsonObject j) {
        return writer.append("json_object(").list(j.kv()).append(")");
    }

    /** DuckDB reference JSON-array constructor; the SQL-standard
     * {@code JSON_ARRAY} spelling is an override. */
    protected SqlWriter jsonArray(SqlWriter writer, SqlExpr.JsonArray j) {
        return writer.append("json_array(").list(j.elements()).append(")");
    }

    /**
     * COALESCE: an aggregate over ZERO rows is SQL NULL; the graph
     * contract says empty collection = the EMPTY ARRAY.
     * ordered form: json_group_array is a DuckDB MACRO (no ORDER
     * BY) — list() is a real aggregate that takes one, and to_json
     * over the JSON list yields the same array value
     */
    protected SqlWriter jsonArrayAgg(SqlWriter writer, SqlExpr.JsonArrayAgg j) {
        return j.orderKeys().isEmpty()
                ? writer.append("coalesce(json_group_array(").expr(j.value(), 0).append("), '[]')")
                : writer.append("coalesce(to_json(list(").expr(j.value(), 0).append(" ORDER BY ")
                        .join(j.orderKeys(), ", ", (w, k) -> w.expr(k.expr(), 0)
                                .append(k.desc() ? " DESC" : " ASC").append(" NULLS LAST"))
                        .append(")), '[]')");
    }

    /**
     * A function call. Each concrete dialect decides every {@link SqlFn} in its own exhaustive switch, its whole table:
     * each function's spelling, the named helper that writes it, or its refusal (DialectVocabularyTest; the dialect
     * program's Phase 1, 2026-10-13). The base spells none: the method is abstract, so a dialect that does not decide
     * is a compile error.
     */
    protected abstract SqlWriter call(SqlWriter writer, SqlExpr.Call c, int parentPrec);

    /** {@link SqlFn#IS_NUMERIC}: the dialect's own full match of {@link SqlFn#NUMERIC_TEXT} (census J20, 2026-11-18), the
     *  same rule on every database; a dialect whose full match cannot say it overrides this. */
    protected SqlWriter isNumeric(SqlWriter writer, SqlExpr s, int parentPrec) {
        return call(writer, SqlExpr.Call.of(SqlFn.REGEXP_FULL_MATCH, s, new SqlExpr.StringLit(SqlFn.NUMERIC_TEXT)),
                parentPrec);
    }

    // ---- the helpers a dialect's switch calls by name: a spelling several databases share, written once (helpers
    // implement, the switch decides; none is reached unless a dialect names it)

    /** An infix operator (OR, AND, the comparisons, {@code + - *}), ANSI-spelled, parenthesized by precedence. */
    protected final SqlWriter infix(SqlWriter writer, SqlExpr.Call c, int parentPrec) {
        Infix infix = java.util.Objects.requireNonNull(INFIX.get(c.fn()), () -> c.fn() + " is no infix operator");
        // NON-COMMUTATIVE ops (-): trailing SAME-precedence operands
        // must parenthesize — 6 - (4 - 5) is not 6 - 4 - 5 (a real
        // wrong-answer bug PCT caught on the minus composition tests).
        // COMPARISONS (prec 4) are NON-ASSOCIATIVE: a nested
        // comparison operand always parenthesizes — bare
        // a = b = TRUE is a type error, (a = b) = TRUE is the value.
        // + and * too (IQ island, 2026-10-17, the differential fuzzer's fifth round): a trailing operand of the same
        // precedence is its own value -- w + (2000 - 2020) is not w + 2000 - 2020, which overflows a BIGINT w that the
        // sum fits, and a DOUBLE's sum rounds by its order; a run's operands (one call's) stay in their written order
        boolean trailingOwnValue = c.fn() == SqlFn.MINUS || c.fn() == SqlFn.PLUS || c.fn() == SqlFn.TIMES;
        boolean nonAssociative = infix.prec() == 4;
        boolean wrap = infix.prec() < parentPrec;
        String pad = infixPad(c.fn());
        if (wrap) {
            writer.append("(");
        }
        for (int i = 0; i < c.args().size(); i++) {
            if (i > 0) {
                writer.append(pad).append(infix.sql()).append(pad);
            }
            int prec = (i > 0 && trailingOwnValue) || nonAssociative ? infix.prec() + 1 : infix.prec();
            if (c.fn() == SqlFn.AND || c.fn() == SqlFn.OR) {
                // a logical operand, where the database requires a boolean (condition's rule)
                booleanOperand(writer, c.args().get(i), prec);
            } else {
                writer.expr(c.args().get(i), prec);
            }
        }
        if (wrap) {
            writer.append(")");
        }
        return writer;
    }

    /**
     * {@code c}, a raise's message ({@link SqlExpr.RaiseText}) made the text this dialect writes
     * ({@link #raiseMessage}); any other call as it is. Every dialect's raise ({@code ERROR}) then writes that text
     * through its own mechanism, unchanged (phase D's D1.1).
     */
    protected final SqlExpr.Call raised(SqlExpr.Call c) {
        if (c.fn() != com.legend.sql.SqlFn.ERROR || !(c.args().get(0) instanceof SqlExpr.RaiseText r)) {
            return c;
        }
        List<SqlExpr> args = new java.util.ArrayList<>(c.args());
        args.set(0, raiseMessage(r));
        return new SqlExpr.Call(c.fn(), args);
    }

    /** A raise's arguments as a dialect's own raise helper takes them: {@code r}'s text as this dialect writes it
     *  ({@link #raiseMessage}). For a raise a dialect writes itself, outside a planned {@code ERROR} call. */
    protected final List<SqlExpr> raiseArgs(SqlExpr.RaiseText r) {
        return List.of(raiseMessage(r));
    }

    /**
     * THE PRODUCT'S RAISE TEXT (phase D's D1.1; the user's ruling of 2026-11-10: "a product error is its kind plus where
     * it happened ... never the value"; phase D's Phase 2, raises as SITES, 2026-11-16): the bare token of the raise's
     * site ({@link #site}), its kind and its operands the statement's site table's, never its text -- no
     * value cast to text, no concatenation, no parameter bound for one -- except {@link com.legend.sql.RaiseKind#USER_FAIL}'s,
     * the user's own message. exec reads the token back through the plan's table ({@code exec.RaisedErrors}). Every
     * dialect, the compatibility edge's too, writes the site's token (stage B's B1, 2026-11-20); a checked graph's defect
     * cell is the one catalog's sentence, as data, on every door (stage B's B2b S3, 2026-11-24: until then the edge's
     * dialects wrote legend-engine's, byte-identical to the catalog's).
     */
    @SpellingArm
    protected SqlExpr raiseMessage(SqlExpr.RaiseText r) {
        return site(r);
    }

    /**
     * {@code r}'s text as a SITE of the statement under way: the user's own message where it is a {@code fail}, else the token
     * {@code LG#<n>} of its site -- the next one, or the one an identical raise of the statement already holds -- recorded
     * with its kind and its operands (no words: each audience words a site after the run from its record;
     * stage B's B1, 2026-11-20). A raise written outside a statement's
     * render has no table to declare it, refused by name.
     */
    protected final SqlExpr site(SqlExpr.RaiseText r) {
        if (r.kind() == com.legend.sql.RaiseKind.USER_FAIL) {
            return r.operands().get(0);
        }
        if (raiseSites == null) {
            throw new IllegalStateException("a raise of " + r.kind() + " written outside a statement's render: no"
                    + " statement's site table declares it (" + getClass().getSimpleName() + ")");
        }
        RaiseSite written = new RaiseSite(raiseSites.size() + 1, r.kind(), r.operands());
        for (RaiseSite held : raiseSites) {
            // the same raise written again in the statement (a guard a dialect writes twice, a CASE copied): its one
            // site, said once -- the copies' text stays identical, so the database and the lean measure see one repeat
            if (held.kind() == written.kind()
                    && held.operands().equals(written.operands())) {
                return new SqlExpr.StringLit(com.legend.sql.RaiseKind.token(held.n()));
            }
        }
        raiseSites.add(written);
        return new SqlExpr.StringLit(com.legend.sql.RaiseKind.token(written.n()));
    }

    /**
     * B7 (RaisedErrors): a raise through the function {@code fn}, its message enveloped. A message WE raise carries
     * the U+001F provenance sentinel at BOTH ends — the Executor funnel extracts between them, removing the driver's
     * transport envelope from OUR OWN text only; native errors never match. An optional SECOND arg is the raising
     * call's source span ('line:col', a literal — PureSql.raise): it rides INSIDE the envelope behind a U+001E divider
     * so RaisedErrors can hand assertError the position and production text stays clean (the funnel strips the whole
     * envelope).
     */
    protected final SqlWriter raiseEnvelope(SqlWriter writer, List<SqlExpr> a, String fn) {
        writer.append(fn + "(chr(31) || ");
        if (a.size() > 1) {
            writer.expr(a.get(1), 0).append(" || chr(30) || ");
        }
        return writer.append("(").expr(a.get(0), 0).append(") || chr(31))");
    }

    /**
     * NULL-IGNORING flat concat, where the database's {@code concat} skips NULL arguments (H2 CONCAT and DuckDB concat
     * both do): a LEFT-JOIN-missed operand yields the other side, never NULL. The '||' spelling propagates NULL — a
     * row-value divergence on join misses (testQualifierWithVariableArg). Nested concats splice into one call.
     */
    protected final SqlWriter concatFlat(SqlWriter writer, List<SqlExpr> a) {
        return concatOf(writer, flattenConcat(a));
    }

    /** {@code concat} of the arguments, at most {@link #maxFunctionArguments} to one call: past them, a concat of
     *  the concats of runs of them (the database's concat never yields NULL, so the nesting keeps its value). */
    private SqlWriter concatOf(SqlWriter writer, List<SqlExpr> args) {
        int max = maxFunctionArguments();
        if (args.size() <= max) {
            return writer.append("concat(").list(args).append(")");
        }
        int run = (args.size() + max - 1) / max;
        writer.append("concat(");
        for (int from = 0; from < args.size(); from += run) {
            if (from > 0) {
                writer.append(", ");
            }
            concatOf(writer, args.subList(from, Math.min(args.size(), from + run)));
        }
        return writer.append(")");
    }

    /** The most arguments one function call takes on this database: no limit in the base; Postgres's
     *  is 100 ({@code FUNC_MAX_ARGS}). */
    protected int maxFunctionArguments() {
        return Integer.MAX_VALUE;
    }

    /** {@code NOT x}, parenthesized under an operator that binds tighter. */
    protected final SqlWriter notPrefix(SqlWriter writer, List<SqlExpr> a, int parentPrec) {
        if (3 < parentPrec) {
            writer.append("(");
        }
        writer.append("NOT ");
        booleanOperand(writer, a.get(0), 3);
        if (3 < parentPrec) {
            writer.append(")");
        }
        return writer;
    }

    /** {@code -x}; {@code -(x)} when x's text starts with a minus, which after this one would write {@code --}, a
     *  comment (B3 step 1b's review, 2026-11-24). */
    protected final SqlWriter negation(SqlWriter writer, List<SqlExpr> a) {
        SqlExpr x = a.get(0);
        return writesLeadingMinus(x) ? writer.append("-(").expr(x, 0).append(")") : writer.append("-").expr(x, 7);
    }

    /** Whether {@code x}'s text starts with a minus: a negative number literal, written bare, a negation, or a cast
     *  written as its value alone (to the tagged carrier) over one of those. Every other node's text starts with a
     *  name, a keyword, a quote or a parenthesis (a predicate over the written text, not a render arm: the review of
     *  B3 step 3's L3, 2026-11-24). */
    protected boolean writesLeadingMinus(SqlExpr x) {
        return switch (x) {
            case SqlExpr.IntLit i -> i.value() < 0;
            case SqlExpr.FloatLit f -> Math.copySign(1.0, f.value()) < 0;
            case SqlExpr.DecimalLit d -> d.value().signum() < 0;
            case SqlExpr.Call c -> c.fn() == SqlFn.NEGATE;
            case SqlExpr.Cast c when c.target() instanceof com.legend.sql.SqlType.Tagged -> writesLeadingMinus(c.value());
            default -> false;
        };
    }

    /** {@code x IS NULL}, parenthesized under an operator that binds tighter ({@link #nullTest}). */
    protected final SqlWriter isNullTest(SqlWriter writer, List<SqlExpr> a, int parentPrec) {
        return nullTest(writer, a.get(0), " IS NULL", parentPrec);
    }

    /** {@code x IS NOT NULL}, parenthesized under an operator that binds tighter ({@link #nullTest}). */
    protected final SqlWriter isNotNullTest(SqlWriter writer, List<SqlExpr> a, int parentPrec) {
        return nullTest(writer, a.get(0), " IS NOT NULL", parentPrec);
    }

    /** A null test is parenthesized as an operand of a comparison, of {@code IS [NOT] DISTINCT FROM} or of IN; under
     *  AND, OR and NOT it is bare. No database here reads the bare text as the tree means: {@code a = b IS NULL} is
     *  {@code (a = b) IS NULL} where {@code IS} binds looser than a comparison (Postgres, DuckDB, H2) or beside it,
     *  left to right (SQLite, MySQL), which answered wrong rows with no error (2026-11-24, measured on DuckDB and
     *  SQLite); Trino's and BigQuery's grammars take no second predicate there (read, not run).
     *
     *  <p>A null test of a null test stays bare, as it was: H2's null guard writes {@code x IS NOT NULL IS NULL} (21
     *  statements of the corpus), which H2, DuckDB and SQLite read the one way (measured). A database whose grammar
     *  takes no second predicate would refuse that text, as it would before this. */
    private SqlWriter nullTest(SqlWriter writer, SqlExpr x, String test, int parentPrec) {
        boolean wrap = 3 < parentPrec;
        if (wrap) {
            writer.append("(");
        }
        boolean nested = x instanceof SqlExpr.Call c && (c.fn() == SqlFn.IS_NULL || c.fn() == SqlFn.IS_NOT_NULL);
        writer.expr(x, nested ? 3 : 4).append(test);
        if (wrap) {
            writer.append(")");
        }
        return writer;
    }

    /** {@code x IN (a, b, ...)}; a plan parameter as the WHOLE list is one array, bound once ({@link #anyOf}). */
    protected final SqlWriter inList(SqlWriter writer, List<SqlExpr> a, int parentPrec) {
        if (a.size() == 2 && a.get(1) instanceof SqlExpr.PlanParam p) {
            return anyOf(writer, a.get(0), p, parentPrec);
        }
        // (IN binds tighter than a comparison: `1.0 < 1.5 IN (TRUE)` is read as 1.0 < (1.5 IN (TRUE)), so a
        // comparison as the value sought is parenthesised -- the grid's order rows, 2026-11-28)
        return writer.expr(a.get(0), 5).append(" IN (").list(a.subList(1, a.size())).append(")");
    }

    /** {@code (x IS DISTINCT FROM y)}: the null-safe inequality (the engine's nullSafeNotEqual DynaFunction). */
    protected final SqlWriter distinctFrom(SqlWriter writer, List<SqlExpr> a) {
        return writer.append("(").expr(a.get(0), 4).append(" IS DISTINCT FROM ").expr(a.get(1), 4).append(")");
    }

    /** The null-safe comparisons as ANSI spells them, one arm for the dialects that do (item 3's S4, 2026-11-22):
     *  {@code IS [NOT] DISTINCT FROM}, and two sides' values the same in the portable form ({@link #sameValues}). */
    protected final SqlWriter nullSafe(SqlWriter writer, SqlExpr.Call c) {
        if (c.fn() == SqlFn.SAME_IN_ORDER || c.fn() == SqlFn.SAME_IN_ANY_ORDER) {
            return sameValues(writer, c);
        }
        if (c.fn() == SqlFn.NULL_SAFE_EQUAL) {
            return notDistinctFrom(writer, c.args());
        }
        if (c.fn() == SqlFn.IS_DISTINCT_FROM || c.fn() == SqlFn.NULL_SAFE_NOT_EQUAL) {
            return distinctFrom(writer, c.args());
        }
        throw new IllegalStateException("not a null-safe comparison: " + c.fn());
    }

    /** {@link SqlFn#SAME_IN_ORDER} / {@link SqlFn#SAME_IN_ANY_ORDER} in the PORTABLE form: the Boolean select over the
     *  two sides' rows (its third and fourth arguments), as a scalar subquery ({@link SameValuesForm}). */
    protected final SqlWriter sameValues(SqlWriter writer, SqlExpr.Call c) {
        if (c.args().size() == 2 && c.fn() == SqlFn.SAME_IN_ORDER) {
            // the two side VALUES alone (step 6B, slice 1: a side reads the row it stands in, so no rows of its own
            // ride with it): this database's own comparison of the two values, as it was written before the slice
            return writer.append("(").expr(new SqlExpr.Call(SqlFn.EQUAL, c.args()), 0).append(")");
        }
        if (c.args().size() == 2) {
            // in ANY order, the two values alone (a side reads the row or the element it stands in): this database
            // compares rows, and such a side has none of its own
            throw new DialectCapability("hasSameElements over values of the row or element it stands in reached a"
                    + " dialect that compares two lists by their rows: compute the two sides with let, outside the"
                    + " lambda, then compare them");
        }
        if (c.args().size() != 4) {
            throw new IllegalStateException(c.fn() + ": two side values, or two side values and the two sides' rows");
        }
        if (!(c.args().get(2) instanceof SqlExpr.ScalarSubquery e) || !(c.args().get(3) instanceof SqlExpr.ScalarSubquery a)) {
            throw new IllegalStateException(c.fn() + ": its third and fourth arguments are the sides' rows");
        }
        writer.append("(");
        inline(writer, SameValuesForm.boundOnce(e.subquery(), a.subquery(), c.fn() == SqlFn.SAME_IN_ORDER));
        return writer.append(")");
    }

    /** {@link SqlFn#SAME_IN_ORDER} / {@link SqlFn#SAME_IN_ANY_ORDER} over two LISTS a database compares itself:
     *  {@code (e IS NOT DISTINCT FROM a)}, in any order each list sorted by {@code sort} (its name for a list's sort). */
    protected final SqlWriter sameLists(SqlWriter writer, SqlExpr.Call c, String sort) {
        boolean ordered = c.fn() == SqlFn.SAME_IN_ORDER;
        writer.append("(");
        if (ordered) {
            writer.expr(c.args().get(0), 4);
        } else {
            writer.append(sort).append("(").expr(c.args().get(0), 0).append(")");
        }
        writer.append(" IS NOT DISTINCT FROM ");
        if (ordered) {
            writer.expr(c.args().get(1), 4);
        } else {
            writer.append(sort).append("(").expr(c.args().get(1), 0).append(")");
        }
        return writer.append(")");
    }

    /** {@code (x IS NOT DISTINCT FROM y)}: the null-safe equality (the engine's nullSafeEqual DynaFunction). */
    protected final SqlWriter notDistinctFrom(SqlWriter writer, List<SqlExpr> a) {
        return writer.append("(").expr(a.get(0), 4).append(" IS NOT DISTINCT FROM ").expr(a.get(1), 4).append(")");
    }

    /**
     * MUST-honor semantics (PHASE_HIJ_LOWERING.md): Pure's divide(Number, Number) IS a Float — the division itself is
     * a DOUBLE division, so both operands cast BEFORE it (a cast after would keep the operands' arithmetic: integers
     * truncate, decimals divide exactly on H2 — 36-digit NUMERIC — and round to a double the engine's double division
     * need not reach; stress corpus 2026-09-16: 936 notionalPerRiskPoint rows). The former `1.0 *` promotion only
     * dodged integer truncation.
     */
    protected final SqlWriter divideAsDoubles(SqlWriter writer, List<SqlExpr> a) {
        return writer.append("(").piece(dividedAsDouble(a.get(0))).append(" / ").piece(dividedAsDouble(a.get(1))).append(")");
    }

    /** A Float literal of the DECIMAL kind as a double where an operator needs one: {@code CAST(x AS DOUBLE)}; a
     *  dialect whose decimal-to-double cast is not correctly rounded writes the double itself (DuckDB: B3 step 1b's
     *  review, 2026-11-24). */
    protected SqlWriter.Piece floatLiteralAsDouble(SqlExpr.FloatLit f) {
        return w -> w.append("CAST(").expr(f, 0).append(" AS DOUBLE)");
    }

    /** {@code x} as a double: a double's Float literal as it is (the dialect writes it as its double: S20's DOUBLE kind),
     *  any other operand cast (S20's waste look, 2026-11-17: H2 wrote CAST(CAST(1.75 AS DOUBLE PRECISION) AS DOUBLE)). */
    private SqlWriter.Piece dividedAsDouble(SqlExpr x) {
        if (x instanceof SqlExpr.FloatLit f && Double.isFinite(f.value())) {
            return f.isDouble() ? w -> w.expr(x, 0) : floatLiteralAsDouble(f);
        }
        return w -> w.append("CAST(").expr(x, 0).append(" AS DOUBLE)");
    }

    /** Pure's mod: the remainder with the divisor's sign, {@code MOD(MOD(x, y) + y, y)}. */
    protected final SqlWriter modFloored(SqlWriter writer, List<SqlExpr> a) {
        return writer.append("MOD(MOD(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0).append(") + ")
                .expr(a.get(1), 0).append(", ").expr(a.get(1), 0).append(")");
    }

    /** Pure's rem: the remainder with the dividend's sign, {@code MOD(x, y)}. */
    protected final SqlWriter modTruncated(SqlWriter writer, List<SqlExpr> a) {
        return writer.append("MOD(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0).append(")");
    }

    /** {@code CAST(fn(x) AS BIGINT)}: ceiling, floor and sign are Integers in Pure. */
    protected final SqlWriter bigintOf(SqlWriter writer, String fn, List<SqlExpr> a) {
        return writer.append("CAST(").append(fn).append("(").expr(a.get(0), 0).append(") AS BIGINT)");
    }

    /** The {@code ROUND_RAW} and {@code DECIMAL_RAW} arm of a dialect's {@code call}: the database's own functions
     *  as given (legend-engine's roundOfTheDatabase and bareDecimalOfTheDatabase) -- its plain ROUND
     *  by the name this dialect spells it, and a cast to its DECIMAL with no precision written where
     *  {@code bareDecimal} names one; null where that default is not measured on this database, refused by name. */
    protected final SqlWriter asGiven(SqlWriter writer, SqlExpr.Call c, String round,
            @com.legend.base.Nullable String bareDecimal) {
        if (c.fn() == com.legend.sql.SqlFn.ROUND_RAW) {
            return writer.function(round, c.args());
        }
        if (bareDecimal == null) {
            throw new com.legend.sql.DialectCapability("a cast to the database's own DECIMAL with no precision"
                    + " written (DECIMAL_RAW) is not written on " + getClass().getSimpleName()
                    + ": its default precision is not measured there");
        }
        return castAs(writer, c.args().get(0), bareDecimal);
    }

    /** The {@code CAST_INT} and {@code CAST_FLOAT} arm of every dialect's {@code call}: the database's own cast of a
     *  text, as given (legend-engine's integerCastOfTheDatabase and floatCastOfTheDatabase) -- this
     *  dialect's plain cast to its 64-bit integer or its double, which no parse guard reads. */
    protected final SqlWriter rawCast(SqlWriter writer, SqlExpr.Call c, int parentPrec) {
        return writer.expr(new SqlExpr.Cast(c.args().get(0), c.fn() == com.legend.sql.SqlFn.CAST_INT
                ? com.legend.sql.SqlType.Scalar.BIGINT : com.legend.sql.SqlType.Scalar.DOUBLE,
                SqlExpr.Reason.DIALECT), parentPrec);
    }

    /** {@code CAST(x AS type)}, the type as the calling dialect spells it. */
    protected final SqlWriter castAs(SqlWriter writer, SqlExpr x, String type) {
        return writer.append("CAST(").expr(x, 0).append(" AS ").append(type).append(")");
    }

    /**
     * Boolean xor as {@code (x AND NOT y) OR (NOT x AND y)}: the OR-chain misbinds under an enclosing AND — the WALK
     * wraps it ({@link #op}), never this helper by hand; each operand is WRITTEN twice.
     */
    protected final SqlWriter xorAsAndOr(SqlWriter writer, List<SqlExpr> a, int parentPrec) {
        return op(writer, parentPrec, () -> writer.append("(").expr(a.get(0), 3).append(" AND NOT ")
                .expr(a.get(1), 3).append(") OR (NOT ").expr(a.get(0), 3).append(" AND ").expr(a.get(1), 3)
                .append(")"));
    }

    /** {@code lpad}/{@code rpad}: the PAD CHAR is optional in Pure; SQL requires it — ' '. */
    protected final SqlWriter padWithSpace(SqlWriter writer, String fn, List<SqlExpr> a) {
        return writer.append(fn).append("(").list(a.size() == 2
                ? List.of(a.get(0), a.get(1), new SqlExpr.StringLit(" ")) : a).append(")");
    }

    /** {@code lpad}/{@code rpad} where the length is a 32-bit INTEGER (DuckDB's, Postgres's), which neither narrows from a
     *  BIGINT implicitly: a length that is no literal, a computed Pure Integer (a BIGINT), cast to INTEGER (IQ island,
     *  2026-10-15: a CHAR(n) padded to n UTF-8 bytes, rpad(s, length(s) + n - bytes(s))). */
    protected final SqlWriter padWithSpaceToInteger(SqlWriter writer, String fn, List<SqlExpr> a) {
        if (a.get(1) instanceof SqlExpr.IntLit) {
            return padWithSpace(writer, fn, a);
        }
        writer.append(fn).append("(").expr(a.get(0), 0).append(", CAST(").expr(a.get(1), 0).append(" AS INTEGER), ");
        return writer.expr(a.size() == 2 ? new SqlExpr.StringLit(" ") : a.get(2), 0).append(")");
    }

    /** toUpperFirstCharacter / toLowerFirstCharacter: {@code fn(substr(x, 1, 1)) || substr(x, 2)}; the {@code ||}
     *  concat misbinds under +/comparison — walk-wrapped. */
    protected final SqlWriter firstCharCased(SqlWriter writer, String fn, List<SqlExpr> a, int parentPrec) {
        return op(writer, parentPrec, () -> writer.append(fn).append("(substr(").expr(a.get(0), 0)
                .append(", 1, 1)) || substr(").expr(a.get(0), 0).append(", 2)"));
    }

    /**
     * DAY-GRAINED truncation delivers a DATE (§8.3a carrier burn, dialect-owned per the single-compiler tenet: the
     * SEMANTIC fact is pure's firstDayOf*(Date):Date; whether a cast is needed to honor it is the backend's idiom —
     * DuckDB's date_trunc returns TIMESTAMP). The engine-TEXT channel spells its own.
     */
    protected final SqlWriter dateTruncDateGrained(SqlWriter writer, List<SqlExpr> a, String spelledPart) {
        SqlWriter.Piece trunc = w -> w.append("date_trunc(").append(spelledPart).append(", ").expr(a.get(1), 0)
                .append(")");
        return switch (part(a.get(0))) {
            case MONTH, YEAR, WEEK, QUARTER -> writer.append("CAST(").piece(trunc).append(" AS DATE)");
            case DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, NANOSECOND, DAY_OF_YEAR, ISO_DAY_OF_WEEK ->
                    writer.piece(trunc);
        };
    }

    /** A JSON kind's name as this dialect's {@code JSON_TYPE} answers it (the dialect program's Phase 2: until
     *  2026-10-15 the IR carried DuckDB's names). */
    protected abstract String jsonKindName(com.legend.sql.JsonKind kind);

    /** A type's name as this dialect's {@code TYPEOF} answers it. */
    protected abstract String typeofName(com.legend.sql.SqlType.Scalar type);

    /** The part a date call's first argument names ({@link SqlExpr.DatePartLit}): the call's arm spells it. */
    protected static com.legend.sql.DatePart part(SqlExpr e) {
        if (e instanceof SqlExpr.DatePartLit p) {
            return p.part();
        }
        throw new IllegalStateException("a date call's first argument is its part, not " + e
                + ": the lowering's bug");
    }

    /** A call the base renderer's first passes expand or refuse ({@link com.legend.sql.SqlFn#DATETIME_TO_TEXT},
     *  {@link com.legend.sql.SqlFn#CELL_TEXT},
     *  {@link DateTimeText}, {@link CellTexts}): one reaching a dialect's arm is a renderer
     *  bug, refused by name. */
    protected static IllegalStateException expandedFirst(SqlExpr.Call c) {
        return new IllegalStateException("renderer bug: " + c.fn() + " is expanded before any dialect reads it");
    }

    /**
     * A Float's text ({@link com.legend.sql.SqlFn#FLOAT_TO_TEXT}; the user's ruling of 2026-11-10, D_BRIEF §1, phase
     * D's D1.2, 2026-11-15): six decimals, the trailing zeros trimmed, a whole value keeping one ({@code 1.5},
     * {@code 2.0}, {@code 0.333333}; S311 amended by the user's ruling of 2026-11-23), NaN and the infinities by
     * name ({@code NaN}, {@code Infinity},
     * {@code -Infinity}). Each dialect writes it in one format call (measured on each database: register S311); inside a
     * store query at legend-engine's door a row of its table writes legend-engine's cast instead
     * (legend-engine's {@code floatTextOfTheDatabase}). A function-call form: no
     * parenthesis is needed.
     */
    @SpellingArm
    protected abstract SqlWriter floatToText(SqlWriter writer, SqlExpr x);

    /** {@code x} as a double: itself where its fact is one (a column, a computed double), else cast -- a format call's
     *  {@code %f} reads no integer and no decimal, and a six-decimal text is trimmed only where it has its six
     *  digits (a literal is cast too: DuckDB reads {@code 1.5} as a DECIMAL). */
    protected static SqlExpr asDouble(SqlExpr x) {
        return !(x instanceof SqlExpr.FloatLit) && x.type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() == com.legend.sql.SqlType.Scalar.DOUBLE ? x
                : new SqlExpr.Cast(x, com.legend.sql.SqlType.Scalar.DOUBLE, SqlExpr.Reason.PRINT);
    }

    /** {@code text} -- a value's fixed-point text with six fraction digits -- with its trailing zeros dropped by the
     *  trailing trim {@code trim} names ({@code rtrim}, {@code RTRIM}), a whole value keeping one: {@code 2.000000} is
     *  {@code 2.0}, {@code 0.300000} is {@code 0.3} (S311 amended, the user's rulings of 2026-11-19 ~18:05 and
     *  2026-11-23, "I think we do it as 2.0": a whole value's {@code .000000} is marked {@code .#} before the trim and
     *  the mark written {@code 0} after it, the value still read once). Six digits always follow the point, so no
     *  digit before it is cut. A negative value that rounds to zero ({@code -0.000000}: -1e-7, -0.0) is {@code 0.0},
     *  its sign dropped -- one form on
     *  every database (the orchestrator's round 56, 2026-11-15: DuckDB, SQLite, ClickHouse, Trino, MySQL, MongoDB and
     *  Databricks printed {@code -0}, MariaDB, Postgres and H2 {@code 0}); the whole six-digit text alone matches. */
    protected static SqlWriter trimmedSix(SqlWriter writer, String trim, java.util.function.Consumer<SqlWriter> text) {
        writer.append("REPLACE(").append(trim).append("(REPLACE(");
        unsignedZero(writer, text);
        return writer.append(", '.000000', '.#'), '0'), '#', '0')");
    }

    /** {@code text}, a six-digit fixed-point text, with {@code -0.000000} written {@code 0.000000} ({@link #trimmedSix}):
     *  no other text holds that run ({@code -10.000000} holds {@code 10.000000}, its sign before a 1). */
    private static void unsignedZero(SqlWriter writer, java.util.function.Consumer<SqlWriter> text) {
        writer.append("REPLACE(");
        text.accept(writer);
        writer.append(", '-0.000000', '0.000000')");
    }

    /** {@link #trimmedSix} spelled by the SQL standard's trailing trim ({@code TRIM(TRAILING '0' FROM ...)}), for a
     *  database whose {@code RTRIM} takes no character. */
    protected static SqlWriter trimmedSixStandard(SqlWriter writer, java.util.function.Consumer<SqlWriter> text) {
        writer.append("REPLACE(TRIM(TRAILING '0' FROM REPLACE(");
        unsignedZero(writer, text);
        return writer.append(", '.000000', '.#')), '#', '0')");
    }

    // ---- idiom extension points (base = capability statement, loud) ----

    /** Pure hashCode is Integer[1] — SIGNED 64-bit. A dialect whose
     * native hash is unsigned (DuckDB UBIGINT) conforms by
     * reinterpreting cast; the value stays bijective. */
    protected SqlWriter hashSigned(SqlWriter writer, List<SqlExpr> a) {
        throw new DialectCapability("signed 64-bit hashCode reached a dialect without a spelling");
    }

    /** Pure ROUND is HALF-EVEN (banker's) — every dialect must honor it. */
    protected SqlWriter roundHalfEven(SqlWriter writer, List<SqlExpr> a) {
        throw new DialectCapability("banker's ROUND reached a dialect without a spelling");
    }

    protected SqlWriter bitOp(SqlWriter writer, SqlFn fnName, List<SqlExpr> a) {
        throw new DialectCapability(fnName + " reached a dialect without bit-op support");
    }

    /** Construct a variant (JSON) value from any value. */
    protected SqlWriter variantConstruct(SqlWriter writer, List<SqlExpr> a) {
        throw new DialectCapability("toVariant reached a dialect without JSON support");
    }

    /** Fold with PURE (element, accumulator) lambda; the encoding is the dialect's. */
    protected SqlWriter foldCall(SqlWriter writer, SqlExpr.FoldCall f) {
        throw new DialectCapability("fold reached a dialect without a fold encoding");
    }

    /**
     * exists/forAll over a collection value. The expansion MUST honor Pure's
     * empty-collection semantics: {@code exists([]) = false},
     * {@code forAll([]) = true}.
     */
    protected SqlWriter listExists(SqlWriter writer, List<SqlExpr> args) {
        throw new DialectCapability("collection exists reached a dialect"
                + " without a list-predicate encoding");
    }

    /** 1-arg collection isDistinct (D6): true iff no duplicate
     * elements; empty and singleton are trivially true. */
    protected SqlWriter allDistinct(SqlWriter writer, List<SqlExpr> args) {
        throw new DialectCapability("collection isDistinct reached a"
                + " dialect without a list encoding");
    }

    /** Contract includes Pure's empty-collection semantics: {@code forAll([]) = true}. */
    protected SqlWriter listForAll(SqlWriter writer, List<SqlExpr> args) {
        throw new DialectCapability("collection forAll reached a dialect"
                + " without a list-predicate encoding");
    }

    /** map/filter/concat/contains over list values. */
    protected SqlWriter listCall(SqlWriter writer, SqlFn fn, List<SqlExpr> args) {
        throw new DialectCapability(fn + " reached a dialect without a list encoding");
    }

    /** Pure's splitPart (non-empty tokens, 1-based, NULL past the end). */
    protected SqlWriter splitPartCall(SqlWriter writer, List<SqlExpr> args) {
        throw new DialectCapability("PURE_SPLIT_PART reached a dialect without a spelling");
    }

    /** Explode a collection into rows, aligned with sibling projections. */
    protected SqlWriter unnestProjection(SqlWriter writer, List<SqlExpr> args) {
        throw new DialectCapability("UNNEST reached a dialect without an unnest placement");
    }

    /** The elements of a variant (JSON) array value. */
    protected SqlWriter variantElements(SqlWriter writer, List<SqlExpr> args) {
        throw new DialectCapability("variant navigation reached a dialect without JSON support");
    }

    /** JSON access ({@code v -> key}). */
    protected SqlWriter variantGet(SqlWriter writer, List<SqlExpr> args) {
        throw new DialectCapability("variant navigation reached a dialect without JSON support");
    }

    /** struct_insert(s, 'name', v) — a struct with one field appended;
     * only struct-capable dialects render it. */
    protected SqlWriter structInsert(SqlWriter writer, List<SqlExpr> args) {
        throw new DialectCapability("struct_insert reached a dialect without struct support");
    }

    /** Lambda expression — only dialects with lambda-capable functions render these. */
    protected SqlWriter lambda(SqlWriter writer, SqlExpr.Lambda l) {
        throw new DialectCapability("a lambda reached a dialect without lambda support");
    }

    /**
     * CAST rendering; a dialect may route a variant-access value through its
     * text-extraction idiom first (DuckDB {@code ->>}). Base: plain CAST.
     */
    protected SqlWriter variantAwareCast(SqlWriter writer, SqlExpr.Cast c) {
        // The temporal-text marker cast is a LABEL device (§4bZ-V B3):
        // the value is already the precision-faithful text — the cast
        // exists to carry the fact and NEVER renders, on any dialect
        if (c.target() == com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT
                || c.target() == com.legend.sql.SqlType.Scalar.DECIMAL_TEXT) {
            return writer.expr(c.value(), 0);
        }
        return writer.append("CAST(").expr(c.value(), 0).append(" AS ").append(castTypeName(c.target())).append(")");
    }

    /** Whether {@code c} is the judge's instant of a value the database already types as a date-time (register S399;
     *  S181 and the user's rule of 2026-11-22, "if something has nanos we either compare properly or refuse if cannot;
     *  otherwise compare with micro fidelity"): it is compared as the database holds it, every digit it holds, never
     *  cast -- a cast would cut or round one (DuckDB's TIMESTAMP_NS literal, H2's literal of nine digits, ClickHouse's
     *  DateTime64(9)), and each database compares its date-times of two precisions exactly. A date-time the database
     *  holds as text (SQLite) is read by its dialect's own arm, and one written as its text by {@link #judgedText}. */
    protected boolean judgesAsHeld(SqlExpr.Cast c) {
        return c.target() == com.legend.sql.SqlType.Scalar.TIMESTAMP && judged(c)
                && c.value().type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() == com.legend.sql.SqlType.Scalar.TIMESTAMP;
    }

    /** Whether {@code c} is the judge's ({@code JUDGE}, or {@code JUDGE_NANOS} where a compared value carries a
     *  digit past the microsecond: the same reading wherever the database's date-time holds nine digits). */
    protected static boolean judged(SqlExpr.Cast c) {
        return c.reason() == SqlExpr.Reason.JUDGE || c.reason() == SqlExpr.Reason.JUDGE_NANOS;
    }

    /** The judge's instant of a date-time written as its text {@code v} (register S399; S181 and the user's rule of
     *  2026-11-22): {@code read}, the database's date-time of it, which holds {@code kept} digits of a second -- a
     *  text with a nonzero digit past them refused by the database by name, JUDGED_INSTANT_NOT_HELD ({@code past}:
     *  this dialect's match of {@link #digitPast}), never cut, never rounded. NULL stays NULL. */
    protected final SqlWriter judgedText(SqlWriter writer, SqlExpr v, int kept, SqlWriter.Piece past,
            SqlWriter.Piece read) {
        return writer.append("(CASE WHEN ").expr(v, 4).append(" IS NULL THEN NULL WHEN ").piece(past).append(" THEN ")
                .piece(judgedRaise(kept)).append(" ELSE ").piece(read).append(" END)");
    }

    /** The raise of a date-time's text with a nonzero digit past the {@code kept} ones the database reads ({@link
     *  #judgedText}): JUDGED_INSTANT_NOT_HELD, its facts the database and the digits, typed as the instant. */
    protected final SqlWriter.Piece judgedRaise(int kept) {
        return w -> raiseAs(w, SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR, new SqlExpr.RaiseText(
                com.legend.sql.RaiseKind.JUDGED_INSTANT_NOT_HELD, java.util.List.of(new SqlExpr.StringLit(product()),
                        new SqlExpr.IntLit(kept)))), com.legend.sql.SqlType.Scalar.TIMESTAMP);
    }

    /** The raise of a date-time compared to the nanosecond outside the days {@code first} to {@code last} the
     *  database holds to the nanosecond: JUDGED_INSTANT_NOT_HELD, its facts the database and the two days. */
    protected final SqlWriter.Piece judgedRangeRaise(String first, String last) {
        return w -> raiseAs(w, SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR, new SqlExpr.RaiseText(
                com.legend.sql.RaiseKind.JUDGED_INSTANT_NOT_HELD, java.util.List.of(new SqlExpr.StringLit(product()),
                        new SqlExpr.StringLit(first), new SqlExpr.StringLit(last)))),
                com.legend.sql.SqlType.Scalar.TIMESTAMP);
    }

    /** The pattern of a date-time's text with a nonzero digit of a second past its {@code kept}th ({@link
     *  #judgedText}): a point, the kept digits, then any digits ending in a nonzero one -- the date's and the time's
     *  separators are never a point, and a zone's digits never follow the fraction's without one. */
    protected static String digitPast(int kept) {
        return "[.][0-9]{" + kept + "}[0-9]*[1-9]";
    }

    /** A statement's condition -- its WHERE, its HAVING, a join's ON -- where the database requires a boolean: the
     *  expression as any other unless the dialect writes one there otherwise (Postgres's raise: {@code
     *  Postgres#condition}). */
    protected SqlWriter condition(SqlWriter writer, SqlExpr e) {
        return booleanOperand(writer, e, 0);
    }

    /** A value where a boolean is required -- a condition ({@link #condition}), an operand of AND or OR -- at precedence
     *  {@code prec}: the expression as any other unless the dialect writes one there otherwise. */
    protected SqlWriter booleanOperand(SqlWriter writer, SqlExpr e, int prec) {
        return writer.expr(e, prec);
    }

    // ---- window / aggregate / case (ANSI) ----

    protected SqlWriter caseExpr(SqlWriter writer, SqlExpr.Case c) {
        writer.append("CASE");
        for (SqlExpr.Case.When w : c.whens()) {
            writer.append(" WHEN ");
            condition(writer, w.condition()).append(" THEN ").expr(w.then(), 0);
        }
        if (c.otherwise() != null) {
            writer.append(" ELSE ").expr(c.otherwise(), 0);
        }
        return writer.append(" END");
    }

    protected SqlWriter windowCall(SqlWriter writer, SqlExpr.WindowCall w) {
        switch (w.fn()) {
            case SqlAgg.Reducer r -> reducer(writer, r);
            case SqlAgg.RankingFn r -> writer.append(aggregateName(r.fn())).append("(").list(r.args()).append(")");
            case SqlAgg.ValueFn v -> writer.append(aggregateName(v.fn())).append("(").list(v.args()).append(")");
        }
        return over(writer, w);
    }

    /** A window's {@code OVER (...)}: its partition, order and frame. */
    protected final SqlWriter over(SqlWriter writer, SqlExpr.WindowCall w) {
        writer.append(" ").append(keyword("OVER")).append(" (");
        if (!w.partitionBy().isEmpty()) {
            writer.append(keyword("PARTITION BY")).append(" ").list(w.partitionBy());
        }
        if (!w.orderBy().isEmpty()) {
            if (!w.partitionBy().isEmpty()) {
                writer.append(" ");
            }
            writer.append(keyword("ORDER BY")).append(" ").join(w.orderBy(), ", ", this::sortKey);
        }
        if (w.frame() != null) {
            writer.append(" ").append(keyword(w.frame().kind().toString())).append(" ").append(keyword("BETWEEN"))
                    .append(" ");
            writeBound(writer, w.frame().from()).append(" ").append(keyword("AND")).append(" ");
            writeBound(writer, w.frame().to());
        }
        return writer.append(")");
    }

    /** A frame bound into the writer: an offset the database computes as its expression, parenthesized, so a bound
     *  parameter is written at its place ({@code (? - 1) PRECEDING}); any other as {@link #bound}'s text. */
    protected final SqlWriter writeBound(SqlWriter writer, SqlExpr.WindowCall.Frame.Bound b) {
        return switch (b) {
            case SqlExpr.WindowCall.Frame.Bound.ComputedPreceding c ->
                    writer.append("(").expr(c.offset(), 0).append(") ").append(keyword("PRECEDING"));
            case SqlExpr.WindowCall.Frame.Bound.ComputedFollowing c ->
                    writer.append("(").expr(c.offset(), 0).append(") ").append(keyword("FOLLOWING"));
            case SqlExpr.WindowCall.Frame.Bound.UnboundedPreceding u -> writer.append(bound(b));
            case SqlExpr.WindowCall.Frame.Bound.Preceding p -> writer.append(bound(b));
            case SqlExpr.WindowCall.Frame.Bound.CurrentRow c -> writer.append(bound(b));
            case SqlExpr.WindowCall.Frame.Bound.Following f -> writer.append(bound(b));
            case SqlExpr.WindowCall.Frame.Bound.UnboundedFollowing u -> writer.append(bound(b));
            case SqlExpr.WindowCall.Frame.Bound.IntervalPreceding p -> writer.append(bound(b));
            case SqlExpr.WindowCall.Frame.Bound.IntervalFollowing f -> writer.append(bound(b));
        };
    }

    /** A keyword of the window and aggregate syntax ({@code OVER}, {@code ORDER BY}, {@code DISTINCT} ...) as this
     *  dialect writes it: as written here. The legacy engine-text printer writes legend-engine's lowercase (its
     *  SQL dialect translation's {@code keyword()}, upper-case keywords off). */
    protected String keyword(String keyword) {
        return keyword;
    }

    /** An aggregate, ranking or value function's name as this dialect writes it: its {@link SqlAgg.Fn} name here.
     *  The legacy engine-text printer writes legend-engine's H2 names. */
    protected String aggregateName(SqlAgg.Fn fn) {
        return fn.toString();
    }

    protected String bound(SqlExpr.WindowCall.Frame.Bound b) {
        return switch (b) {
            case SqlExpr.WindowCall.Frame.Bound.UnboundedPreceding u -> keyword("UNBOUNDED PRECEDING");
            case SqlExpr.WindowCall.Frame.Bound.Preceding p -> p.n() + " " + keyword("PRECEDING");
            case SqlExpr.WindowCall.Frame.Bound.CurrentRow c -> keyword("CURRENT ROW");
            case SqlExpr.WindowCall.Frame.Bound.Following f -> f.n() + " " + keyword("FOLLOWING");
            case SqlExpr.WindowCall.Frame.Bound.UnboundedFollowing u -> keyword("UNBOUNDED FOLLOWING");
            // DuckDB interval spelling; DurationUnit names (DAYS, MONTHS...)
            // are valid interval units as-is.
            case SqlExpr.WindowCall.Frame.Bound.IntervalPreceding p ->
                    keyword("INTERVAL") + " " + p.n() + " " + p.unit() + " " + keyword("PRECEDING");
            case SqlExpr.WindowCall.Frame.Bound.IntervalFollowing f ->
                    keyword("INTERVAL") + " " + f.n() + " " + f.unit() + " " + keyword("FOLLOWING");
            // an offset the database computes is an expression: written into the writer (writeBound), never as text
            case SqlExpr.WindowCall.Frame.Bound.ComputedPreceding c -> throw new IllegalStateException(
                    "a computed frame offset is written by writeBound, into the writer");
            case SqlExpr.WindowCall.Frame.Bound.ComputedFollowing c -> throw new IllegalStateException(
                    "a computed frame offset is written by writeBound, into the writer");
        };
    }

    /** Each dialect names every aggregate itself (the dialect program's Phase 1b step 3, 2026-10-13): the base spells
     *  none. */
    protected abstract SqlWriter reducer(SqlWriter writer, SqlAgg.Reducer r);

    /** An aggregate as most databases write it, by the name its dialect gives it:
     *  {@code name([DISTINCT ]args[ ORDER BY keys])}, {@code *} for no argument. */
    protected final SqlWriter aggregate(SqlWriter writer, String name, SqlAgg.Reducer r) {
        writer.append(name).append("(").append(r.distinct() ? keyword("DISTINCT") + " " : "");
        if (r.args().isEmpty()) {
            writer.append("*");
        } else {
            writer.list(r.args());
        }
        // ORDER-SENSITIVE aggregation (SQL standard <sort specification
        // list> inside the aggregate: string_agg(x, sep ORDER BY k))
        if (!r.orderBy().isEmpty()) {
            writer.append(" ").append(keyword("ORDER BY")).append(" ")
                    .join(r.orderBy(), ", ", this::aggregateOrderKey);
        }
        return writer.append(")");
    }

    /**
     * A raw grid's report ({@link SqlSource.GridReport}, the planner-driver seam program's S3c, 2026-10-30), written
     * with a REGION per column the grid's result reports (its keyed plan reads them first): {@code COLUMNS} one row per
     * column, its label bound from the key and its position; {@code CELLS} and {@code TEXTS} one row per cell, the
     * grid numbered once ({@code ROW_NUMBER() OVER ()}, the result's order), its columns renamed by position in a
     * derived column list ({@code lc_<k>}), crossed with the positions, each row's cell picked by position and carried
     * as this database's JSON ({@link #variantOf}) or as its text; {@code ROWS} one row per grid row, its cells one list
     * ({@link #arrayOfCells}). Measured on H2 2.1.214 and DuckDB 1.5.6.0
     * (2026-10-30): a CTE's column list is not applied inside a derived table on H2, a derived table's is.
     */
    protected SqlWriter gridReport(SqlWriter writer, SqlSource.GridReport g) {
        if (!writesGridReports()) {
            throw new DialectCapability("a raw grid's report (its column names, cells, texts or rows) reached a dialect"
                    + " it is not measured on (a column list on a derived table, a JSON value per cell)");
        }
        // the report's columns spelled as any projected alias is (H2 quotes those always), so the statement around
        // it reads them by the same spelling
        String value = aliasIdent(SqlSource.GridReport.VALUE);
        String ord = aliasIdent(SqlSource.GridReport.ORD);
        String row = aliasIdent(SqlSource.GridReport.ROW);
        String text = castTypeName(com.legend.sql.SqlType.Scalar.VARCHAR);
        return switch (g.part()) {
            case COLUMNS -> writer.region("", " UNION ALL ",
                    "SELECT CAST(NULL AS " + text + ") AS " + value + ", 0 AS " + ord + " WHERE 1 = 0",
                    w -> w.append("SELECT CAST(").bindKey(0).append(" AS " + text + ") AS " + value + ", ")
                            .counter().append(" AS " + ord));
            case CELLS, TEXTS -> {
                writer.append("SELECT g." + row + " AS " + row + ", o." + ord + " AS " + ord + ", CASE o." + ord);
                writer.region(" ", " ", " WHEN 0 THEN NULL", w -> {
                    w.append("WHEN ").counter().append(" THEN ");
                    SqlWriter.Piece cell = c -> c.append("g.lc_").counter();
                    if (g.part() == SqlSource.GridReport.Part.CELLS) {
                        variantOf(w, cell);
                    } else {
                        w.append("CAST(").piece(cell).append(" AS " + text + ")");
                    }
                });
                writer.append(" END AS " + value + " FROM (SELECT ROW_NUMBER() OVER () AS " + row + ", g0.* FROM (");
                query(writer, g.grid(), 0);
                writer.append(") AS g0) AS g(" + row);
                writer.region(", ", ", ", "", w -> w.append("lc_").counter());
                writer.append(") CROSS JOIN (");
                writer.region("", " UNION ALL ", "SELECT 0 AS " + ord + " WHERE 1 = 0",
                        w -> w.append("SELECT ").counter().append(" AS " + ord));
                yield writer.append(") AS o");
            }
            case ROWS -> {
                // one row per grid row, in the grid's own order (nothing renumbers it), its cells one list
                writer.append("SELECT ");
                arrayOfCells(writer, w -> variantOf(w, c -> c.append("g.lc_").counter()));
                writer.append(" AS " + aliasIdent(SqlSource.GridReport.ROW_CELLS) + " FROM (");
                query(writer, g.grid(), 0);
                writer.append(") AS g(");
                writer.region("", ", ", null, w -> w.append("lc_").counter());
                yield writer.append(")");
            }
        };
    }

    /** A list of {@code cell}, one copy per column of the grid's report (a per-key region), in this database's list
     *  spelling ({@link SqlSource.GridReport.Part#ROWS}): a dialect proven to write one writes it; any other refuses by
     *  name. */
    protected SqlWriter arrayOfCells(SqlWriter writer, SqlWriter.Piece cell) {
        throw new DialectCapability("a raw grid's rows as lists of their cells reached a dialect without a list of"
                + " JSON values");
    }

    /** Whether this dialect writes a raw grid's report ({@link #gridReport}): one whose database is measured to answer
     *  it (a derived table's column list, the JSON hooks below); every other refuses it by name. */
    protected boolean writesGridReports() {
        return false;
    }

    /** {@code value} carried as this database's JSON, its kind the JSON's (a raw grid's cell, {@link #gridReport}): a
     *  dialect proven to write one writes it; any other refuses by name. */
    protected SqlWriter variantOf(SqlWriter writer, SqlWriter.Piece value) {
        throw new DialectCapability("a raw grid's cells as values reached a dialect without a JSON carrier for them");
    }

    /** A catalog grid's query ({@link SqlSource.Catalog}): where this database keeps its catalog and how it is read,
     *  its columns named by the source's outputs. A dialect whose database is proven to answer it writes it; any other
     *  refuses it (the dialect program's Phase 3, 2026-10-16). */
    protected SqlWriter catalog(SqlWriter writer, SqlSource.Catalog c) {
        throw new DialectCapability("a " + c.grid() + " catalog grid (fetchDb*MetaData) reached a dialect without a"
                + " catalog reading");
    }

    /** A lowering-internal pseudo-aggregate ({@link SqlAgg.Fn#marker}) reached a renderer: the lowering's bug. */
    protected static IllegalStateException loweringMarker(SqlAgg.Reducer r) {
        return new IllegalStateException("lowering marker " + r.fn() + " reached the renderer");
    }

    /** A window function as an aggregate: it is a ranking or value function, which {@code windowCall} writes. */
    protected static IllegalStateException windowFunction(SqlAgg.Reducer r) {
        return new IllegalStateException(r.fn() + " is a window function: windowCall writes it");
    }

    /** A key of an aggregate's own ordering: the expression, its direction, its declared null placement. */
    protected final SqlWriter aggregateOrderKey(SqlWriter writer, SqlSelect.SortKey k) {
        return writer.expr(k.expr(), 0).append(" ").append(keyword(k.ascending() ? "ASC" : "DESC"))
                .append(aggOrderNullPlacement(k));
    }

    /** A key with DECLARED null placement keeps it inside the aggregate
     * (pure null-largest sorts hoisted into toString — witness PCT
     * testRange_..._WithOrderByDESC: DESC NULLS FIRST died here and
     * nulls sank to the backend default); legacy keys carry none. The
     * ENGINE-TEXT channel overrides to suppress: the engine spells a NULLS
     * clause only for a query's explicit emptyFirst()/emptyLast(), which
     * the IR cannot yet tell from pure's own null order (PARK-18; the
     * sortKey suppression's aggregate-internal twin). */
    protected String aggOrderNullPlacement(SqlSelect.SortKey k) {
        return k.nullOrder() == null ? ""
                : k.nullOrder() == SqlSelect.SortKey.NullOrder.NULLS_FIRST
                        ? " NULLS FIRST" : " NULLS LAST";
    }

    // ==================================================================
    // Lexical extension points
    // ==================================================================

    /** Reserved words forcing quotes even when plainly spelled (lowercase). */
    protected final Set<String> reservedWords() {
        return lexicon.reservedWords();
    }

    protected final char quoteChar() {
        return lexicon.quoteChar();
    }

    protected String stringLit(String value) {
        // a raw NUL byte in the STATEMENT TEXT kills the SQL lexer
        // ("unterminated quoted string") even though the VARCHAR value
        // domain holds NUL fine (user-verified 2026-08-22: chr(0)
        // concatenates, lengths, and compares exactly) — the spelling
        // splices chr(0) between quoted segments. -1 keeps trailing
        // empty segments so 'a\0' round-trips.
        if (value.indexOf('\u0000') >= 0) {
            String[] parts = value.split("\u0000", -1);
            StringBuilder sb = new StringBuilder("(");
            for (int i = 0; i < parts.length; i++) {
                if (i > 0) {
                    sb.append(" || chr(0) || ");
                }
                sb.append('\'').append(parts[i].replace("'", "''"))
                        .append('\'');
            }
            return sb.append(')').toString();
        }
        return "'" + value.replace("'", "''") + "'";
    }

    protected String boolLit(boolean value) {
        return value ? "TRUE" : "FALSE";
    }

    protected String dateLit(String iso) {
        return "DATE '" + iso + "'";
    }

    protected String timestampLit(String iso) {
        return "TIMESTAMP '" + iso + "'";
    }

    /**
     * The digits of a second this database's date-time LITERAL keeps ({@link #timestampLit}): a literal with more is
     * refused at planning ({@link #keptFraction}). Each dialect states its own, measured, never inherited (S181, the
     * user's ruling of 2026-11-10; the re-audit's B-1 rule: a dialect that has not written its own is not given
     * another's).
     */
    protected abstract int literalFractionDigits();

    /**
     * {@code iso}, a date-time literal's text, with no fraction digit past the {@link #literalFractionDigits} this
     * database's literal keeps: zeros past them dropped (they are no digit of the value), any other digit past them
     * REFUSED by name -- the value, its digits and the digits kept (S181, the user's ruling of 2026-11-10: a date-time
     * with more fraction digits than its target keeps is refused, never cut and never sent for the database to round;
     * until A7 Postgres, BigQuery and ClickHouse cut the digits, and MariaDB and Databricks sent them to be rounded).
     */
    protected final String keptFraction(String iso) {
        int dot = iso.lastIndexOf('.');
        if (dot < 0) {
            return iso;
        }
        int end = dot + 1;
        while (end < iso.length() && Character.isDigit(iso.charAt(end))) {
            end++;
        }
        int written = end - dot - 1;
        int significant = written;
        while (significant > 0 && iso.charAt(dot + significant) == '0') {
            significant--;
        }
        int kept = literalFractionDigits();
        if (significant > kept) {
            throw new DialectCapability("the date-time " + iso + " has " + significant + " fraction digits; "
                    + getClass().getSimpleName() + " keeps " + kept + ": refused, never cut (S181)");
        }
        if (written <= kept) {
            return iso;
        }
        return (kept == 0 ? iso.substring(0, dot) : iso.substring(0, dot + 1 + kept)) + iso.substring(end);
    }

    /** A time of day, {@code TIME 'HH:mm:ss[.ffffff]'} (DuckDB, Postgres, H2, MariaDB, Trino, Snowflake, BigQuery
     *  spell it so); a dialect without the type refuses. */
    protected String timeLit(String iso) {
        return "TIME '" + iso + "'";
    }

    protected SqlWriter arrayLit(SqlWriter writer, List<SqlExpr> elements) {
        throw new DialectCapability("an array literal reached a dialect without array support");
    }

    protected SqlWriter structLit(SqlWriter writer, SqlExpr.StructLit s) {
        throw new DialectCapability("a struct literal reached a dialect without struct support");
    }

    protected SqlWriter structGet(SqlWriter writer, SqlExpr.StructGet g) {
        throw new DialectCapability("a struct extraction reached a dialect without struct support");
    }

    /** A scalar type's name: each concrete dialect decides every scalar in its own switch, a name or a refusal (the
     *  dialect program's Phase 1, 2026-10-13; DialectVocabularyTest). */
    protected abstract String scalarTypeName(com.legend.sql.SqlType.Scalar s);

    /** SQL type → CAST spelling: the scalar leaves the dialect's, the composite rules structural and shared. */

    protected final String castTypeName(com.legend.sql.SqlType t) {
        return switch (t) {
            case com.legend.sql.SqlType.Scalar s -> scalarTypeName(s);
            case com.legend.sql.SqlType.Decimal d ->
                    "DECIMAL(" + d.precision() + ", " + d.scale() + ")";
            case com.legend.sql.SqlType.Array a -> arrayTypeName(castTypeName(a.element()));
            case com.legend.sql.SqlType.Map m -> mapTypeName(castTypeName(m.key()), castTypeName(m.value()));
            case com.legend.sql.SqlType.Struct st -> structTypeName(st);
            case com.legend.sql.SqlType.Tagged tg -> throw new IllegalStateException("a tagged value is never cast"
                    + " or stored: its tag and slots are its query's columns"
                    + " (docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a)");
        };
    }

    /** A list type's spelling, its element spelled: {@code T[]} (DuckDB, Postgres); a dialect with the
     *  {@code ARRAY<T>} form overrides (Databricks, 2026-10-11). */
    protected String arrayTypeName(String element) {
        return element + "[]";
    }

    /** A map type's spelling: {@code MAP(K, V)}; the {@code MAP<K, V>} form is an override. */
    protected String mapTypeName(String key, String value) {
        return "MAP(" + key + ", " + value + ")";
    }

    /** A struct type's spelling, or its refusal where the database has none: each dialect decides. */
    protected abstract String structTypeName(com.legend.sql.SqlType.Struct st);

    /** A struct type's fields, each its name (spelled) and its type (spelled), for a dialect's {@link
     *  #structTypeName}. */
    protected final List<java.util.Map.Entry<String, String>> structFields(com.legend.sql.SqlType.Struct st) {
        return st.fields().stream()
                .map(fl -> java.util.Map.entry(ident(fl.name()), castTypeName(fl.type()))).toList();
    }

    /** The DATE-FORMAT spelling: each dialect writes its own vocabulary (or consumes {@link SqlExpr.FormatLit} parts
     *  in its call arms and never lets one reach here). */
    protected abstract String formatText(SqlExpr.FormatLit fl);

    /** A Java-style date pattern (DateTimeFormatter's, Joda's): each part as {@code letters} spells it, a nanosecond
     *  part's micro letters then {@code 000}, and each run of text quoted ONCE, a quote inside it doubled -- adjacent
     *  texts merged, since two quoted runs that touch read as one escaped quote (the audit of 2026-11-22: a nanosecond's
     *  quoted {@code 000} beside the zone's {@code 'Z'} printed a stray apostrophe). */
    protected static String javaPattern(List<com.legend.sql.DateFmt> parts,
            java.util.function.Function<com.legend.sql.DateFmt.Part, String> letters) {
        StringBuilder out = new StringBuilder();
        StringBuilder text = new StringBuilder();
        for (com.legend.sql.DateFmt p : parts) {
            if (p instanceof com.legend.sql.DateFmt.Text t) {
                text.append(t.s());
                continue;
            }
            com.legend.sql.DateFmt.Part part = (com.legend.sql.DateFmt.Part) p;
            quoted(out, text);
            out.append(letters.apply(part));
            if (part == com.legend.sql.DateFmt.Part.SUBSEC_NANO) {
                text.append("000");
            }
        }
        quoted(out, text);
        return out.toString();
    }

    private static void quoted(StringBuilder out, StringBuilder text) {
        if (!text.isEmpty()) {
            out.append('\'').append(text.toString().replace("'", "''")).append('\'');
            text.setLength(0);
        }
    }

    /** A date format in strftime codes (DuckDB's; SQLite's and MariaDB's strftime helpers read them too), for a
     *  dialect's {@link #formatText}. EXHAUSTIVE: a new part is a compile error. */
    protected final String strftimeText(SqlExpr.FormatLit fl) {
        StringBuilder out = new StringBuilder();
        for (com.legend.sql.DateFmt p : fl.parts()) {
            out.append(switch (p) {
                case com.legend.sql.DateFmt.Text t -> t.s();
                case com.legend.sql.DateFmt.Part part -> switch (part) {
                    case YEAR4 -> "%Y";
                    case MONTH2 -> "%m";
                    case DAY2 -> "%d";
                    case HOUR2 -> "%H";
                    case MIN2 -> "%M";
                    case SEC2 -> "%S";
                    case SUBSEC_MICRO -> "%f";
                    case SUBSEC_NANO -> "%n";
                    case SUBSEC_MIN -> "%g";
                    case MONTH_ABBREV -> "%b";
                    case MONTH_NAME -> "%B";
                    case WEEKDAY_NAME -> "%A";
                    case HOUR12 -> "%I";
                    case HOUR12_NOPAD -> "%-I";
                    case AMPM -> "%p";
                };
            });
        }
        return out.toString();
    }

    /** Spacing around an infix operator — dialect texts differ (the
     * engine's DB2 dynafunction templates print arithmetic TIGHT). */
    protected String infixPad(com.legend.sql.SqlFn fn) {
        return " ";
    }

    /**
     * A plan parameter's placeholder (D1, ruled 2026-11-07; P4, 2026-11-09): typed by its DECLARED Pure type, as
     * upstream's database extension writes its template, never by the value -- the statement's text is the same on every
     * call. A parameter of a declared kind this dialect types ({@link #parameterType}) is cast to it, a date or date-time
     * bound as its text; any other is bound bare, the database typing it from the value (DuckDB and Postgres do, a number
     * answering as its literal does: docs/execution-plan-boundary-2026-10-05/probes/literal-results.txt).
     */
    protected SqlWriter placeholder(SqlWriter writer, SqlExpr.PlanParam p) {
        com.legend.sql.DeclaredKind declared = p.declared();
        ParameterType type = declared == null ? null : parameterType(declared);
        if (type == null) {
            return writer.bind(scalarBind(p));
        }
        RenderedStatement.AsText asText = type.asText();
        Integer kept = asText == null ? null : asText.fraction();
        if (asText == null || kept == null || kept >= 9) {
            return writer.append("CAST(").bind(asText == null ? scalarBind(p) : textBind(p, asText))
                    .append(" AS ").append(type.name()).append(")");
        }
        // S181 (the user's ruling of 2026-11-10): a value with more digits of a second than the slot keeps is refused
        // by the database, by the statement's own raise -- never cut by the runner, never rounded by the database. A
        // date-time's text ends in its nine digits of a second whatever its year's width (PlanRunner.dateTimeText:
        // 'uuuu-MM-dd HH:mm:ss.SSSSSSSSS', the year -0001 or +10000 as it is: the A delta audit's note 8, 2026-11-11), a
        // Date's ('uuuu-MM-dd') has no time and is read as it is: so the digits past the kept ones are the text's last
        // 9 - kept, which must be zeros, and once they are the database reads the text WITHOUT them -- the kept digits
        // alone, which every database's type of that precision parses (the A delta audit's MUST-FIX 1: BigQuery's
        // DATETIME refuses a text of nine). The CASE is of the text, cast after, so every database types its branches
        // alike (a raise typed as text: BigQuery's DATETIME refuses a raise beside it, BigQuery.projectionValue)
        String text = castTypeName(com.legend.sql.SqlType.Scalar.VARCHAR);
        int past = 9 - kept;
        String kind = declared == com.legend.sql.DeclaredKind.DATE ? "Date" : "DateTime";
        // PARAMETER_FRACTION_NOT_KEPT: lite's own sentence, its facts the operands -- the kind, the parameter's name,
        // the database, the digits it keeps -- its where the parameter (stage B's BE-P, 2026-11-21: until then the
        // sentence itself was the operand)
        SqlExpr raise = SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR, new SqlExpr.RaiseText(
                com.legend.sql.RaiseKind.PARAMETER_FRACTION_NOT_KEPT, java.util.List.of(new SqlExpr.StringLit(kind),
                        new SqlExpr.StringLit(p.name()), new SqlExpr.StringLit(product()),
                        new SqlExpr.IntLit(kept))));
        java.util.function.UnaryOperator<SqlWriter> value = w -> w.append("CAST(").bind(textBind(p, asText))
                .append(" AS " + text + ")");
        java.util.function.UnaryOperator<SqlWriter> length = w -> value.apply(w.append("LENGTH(")).append(")");
        // the text has a time where it is longer than a date's (at most 12: a sign and five digits of a year)
        value.apply(length.apply(writer.append("CAST(CASE WHEN ")).append(" > 19 AND SUBSTRING("))
                .append(", ");
        length.apply(writer).append(" - " + (past - 1) + ") <> '" + "0".repeat(past) + "' THEN ").expr(raise, 0)
                .append(" WHEN ");
        length.apply(writer).append(" > 19 THEN SUBSTRING(");
        value.apply(writer).append(", 1, ");
        // the kept digits, and the point with them where none is kept
        length.apply(writer).append(" - " + (kept == 0 ? past + 1 : past) + ") ELSE ");
        return value.apply(writer).append(" END AS ").append(type.name()).append(")");
    }

    /** The SQL type a placeholder of a parameter declared {@code kind} is cast to, and whether its value is bound as its
     *  text; null where the value is bound bare. Here: a number bare; a Date and a DateTime REFUSED by name -- each
     *  dialect writes its own, read from upstream's literal processor for the type (D1), and a dialect that has not is
     *  refused, never given another's spelling (the re-audit's B-1, 2026-11-09: until then a base {@code TIMESTAMP}
     *  every dialect without its own inherited -- Trino's of three digits, ClickHouse's of seconds). */
    protected @com.legend.base.Nullable ParameterType parameterType(com.legend.sql.DeclaredKind kind) {
        return switch (kind) {
            case FLOAT, DECIMAL, NUMBER -> null;
            case DATE, DATE_TIME -> throw new DialectCapability("a " + kind + " parameter: " + getClass().getSimpleName()
                    + " writes no placeholder for its declared type");
        };
    }

    /**
     * Whether {@code e} is an INSTANT for {@link com.legend.sql.SqlFn#TIMEZONE}'s two meanings, DuckDB's
     * {@code timezone(zone, t)}: a plain {@code t} read as a wall time in the zone is an instant, and an instant becomes
     * the zone's wall time, a plain value. An operand is an instant by its type (a zoned timestamp) or as a
     * {@code timezone()} of a plain one -- every lowering nests the two so ({@code localIn}, {@code instantIn}, a zoned
     * parameter, a format's zone shift), and the inner call is typed plain though it is an instant. The one rule of every
     * dialect that spells the two apart (the correctness audit's S3, A6, 2026-11-10: BigQuery's and Snowflake's own until
     * then; H2's, Trino's, ClickHouse's and Databricks' take it here).
     */
    protected static boolean zonedInstant(SqlExpr e) {
        if (e instanceof SqlExpr.Call c && c.fn() == com.legend.sql.SqlFn.TIMEZONE && c.args().size() == 2) {
            return !zonedInstant(c.args().get(1));
        }
        return e.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() == com.legend.sql.SqlType.Scalar.TIMESTAMPTZ;
    }

    /** {@code x} as the VARCHAR cast a dialect wrote for a Decimal's or a Number's text until the Lowerer marked it
     *  ({@code SqlFn.DECIMAL_TO_TEXT}, A6, the tenets audit's M-6): every dialect's spelling of it but H2's. */
    protected static SqlExpr varcharCast(SqlExpr x) {
        return new SqlExpr.Cast(x, com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.DIALECT);
    }

    /** A placeholder's declared cast: the SQL type's name, and how the value is bound as text (null: as it is). */
    public record ParameterType(String name, RenderedStatement.@com.legend.base.Nullable AsText asText) {
        public ParameterType {
            java.util.Objects.requireNonNull(name, "name");
        }
    }

    /**
     * A plan parameter bound as ONE value — an optional one's absence a null, an enumeration's its name (compared with a
     * mapped column through a value table, {@code EnumValueTables}). A list is bound whole, as one array, by {@link #anyOf}
     * (docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §9, step 2's landing 2).
     */
    protected static RenderedStatement.Bind scalarBind(SqlExpr.PlanParam p) {
        return new RenderedStatement.Bind(p.name(), new RenderedStatement.Binding.One(nullType(p), null));
    }

    /** {@link #scalarBind} of a date or date-time bound as its text ({@code asText}). */
    protected static RenderedStatement.Bind textBind(SqlExpr.PlanParam p, RenderedStatement.AsText asText) {
        RenderedStatement.Bind one = scalarBind(p);
        return new RenderedStatement.Bind(one.parameter(), new RenderedStatement.Binding.One(
                ((RenderedStatement.Binding.One) one.binding()).nullType(), asText));
    }

    /** The JDBC type an absent value of {@code p} is bound as: its type's; for a parameter of a declared kind, that
     *  kind's. Refused by name for a parameter of neither (a legacy plan's template parameter). */
    protected static String nullType(SqlExpr.PlanParam p) {
        if (p.type() instanceof com.legend.sql.TypeFact.Typed t) {
            return jdbcType(t.type(), p.name());
        }
        com.legend.sql.DeclaredKind declared = p.declared();
        if (declared == null) {
            throw new DialectCapability("plan parameter '" + p.name() + "' has no type and no declared kind: not"
                    + " bound");
        }
        return switch (declared) {
            case FLOAT, DECIMAL, NUMBER -> "DECIMAL";
            case DATE -> "DATE";
            case DATE_TIME -> "TIMESTAMP";
        };
    }

    /** {@code t}'s JDBC type name (a {@code java.sql.JDBCType}'s), for a parameter's null. */
    private static String jdbcType(com.legend.sql.SqlType t, String parameter) {
        return switch (t) {
            case com.legend.sql.SqlType.Scalar scalar -> switch (scalar) {
                case BOOLEAN -> "BOOLEAN";
                case INTEGER -> "INTEGER";
                case BIGINT -> "BIGINT";
                case DOUBLE -> "DOUBLE";
                case VARCHAR -> "VARCHAR";
                case DATE -> "DATE";
                case TIMESTAMP -> "TIMESTAMP";
                case TIME -> "TIME";
                case HUGEINT, TIMESTAMPTZ, JSON, TEMPORAL_TEXT, DECIMAL_TEXT -> throw new DialectCapability(
                        "plan parameter '" + parameter + "' is typed " + scalar + ", which no parameter is bound as");
            };
            case com.legend.sql.SqlType.Decimal d -> "DECIMAL";
            case com.legend.sql.SqlType.Array a -> throw new DialectCapability("plan parameter '" + parameter
                    + "' is a list: bound as one array, never as one value");
            case com.legend.sql.SqlType.Map m -> throw new DialectCapability("plan parameter '" + parameter
                    + "' is a map, which no parameter is bound as");
            case com.legend.sql.SqlType.Struct st -> throw new DialectCapability("plan parameter '" + parameter
                    + "' is a struct, which no parameter is bound as");
            case com.legend.sql.SqlType.Tagged tg -> throw new DialectCapability("plan parameter '" + parameter
                    + "' is a tagged value, which no parameter is bound as");
        };
    }

    /**
     * {@code needle = ANY(?)}: a list parameter bound as ONE array of its element type, written bare on every database —
     * each answers it as the literal {@code IN (...)} a let writes, the empty list included, and H2 reads a CAST inside
     * {@code ANY(...)} as its boolean aggregate (docs/execution-plan-boundary-2026-10-05/probes/list-results.txt) — and
     * parenthesized under an operator that binds tighter ({@code =} does not chain). A parameter that is not a list of
     * a named element type (a scalar's, a plan template's) is refused by name.
     */
    private SqlWriter anyOf(SqlWriter writer, SqlExpr needle, SqlExpr.PlanParam list, int parentPrec) {
        if (!(list.type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() instanceof com.legend.sql.SqlType.Array array
                && array.element() instanceof com.legend.sql.SqlType.Scalar element)) {
            throw new DialectCapability("plan parameter '" + list.name() + "' is not a list parameter (an array of a"
                    + " named element type): it is not bound as a whole list");
        }
        boolean wrap = 4 < parentPrec;
        if (wrap) {
            writer.append("(");
        }
        // a date's or a date-time's elements are the driver's timestamps, which no statement's raise reads: the digits of
        // a second its database keeps of one, the plan's, which the runner holds each element to (S181; the A delta
        // audit's 2, 2026-11-11: measured on DuckDB 1.5.5, an element of nine digits cut to six; H2 keeps nine)
        Integer fraction = null;
        if (element == com.legend.sql.SqlType.Scalar.TIMESTAMP || element == com.legend.sql.SqlType.Scalar.DATE) {
            ParameterType type = parameterType(com.legend.sql.DeclaredKind.DATE_TIME);
            Integer kept = type == null || type.asText() == null ? null : type.asText().fraction();
            fraction = kept == null || kept >= 9 ? null : kept;
        }
        writer.expr(needle, 5).append(" = ANY(").bind(new RenderedStatement.Bind(list.name(),
                        new RenderedStatement.Binding.Array(element.name(), fraction)))
                .append(")");
        return wrap ? writer.append(")") : writer;
    }

    /** A parameter written where ONE value goes: a list parameter is bound only as a whole list ({@code in},
     *  {@code contains}: {@link #anyOf}); any other use of it is refused by name, never bound as something it is not. */
    private static SqlExpr.PlanParam oneValue(SqlExpr.PlanParam p) {
        if (p.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() instanceof com.legend.sql.SqlType.Array) {
            throw new DialectCapability("list parameter '" + p.name() + "' is bound only as a whole list (in,"
                    + " contains); written where one value goes, it is not bound");
        }
        return p;
    }

    /** A writer for this dialect: its {@link SqlWriter#expr} writes a sub-expression in this dialect's spelling. */
    protected final SqlWriter newWriter() {
        com.legend.base.RunScope.planning("render a statement");
        return new SqlWriter(this::expr);
    }

    /**
     * A composite arm whose SPELLING expands to operator text: the WALK
     * decides the parens — the expansion is declared WEAKEST-binding, so
     * any enclosing operator wraps it and no arm ever hand-parenthesizes
     * (remediation T1.6/T3.2: the misbind class is dead structurally, and
     * a new composite arm cannot reintroduce it by forgetting parens).
     * Writes {@code body}, parenthesized when an enclosing operator binds tighter.
     */
    protected final SqlWriter op(SqlWriter writer, int parentPrec, Runnable body) {
        if (parentPrec > 0) {
            writer.append("(");
        }
        body.run();
        if (parentPrec > 0) {
            writer.append(")");
        }
        return writer;
    }

    /**
     * A subquery written inline (EXISTS / scalar position), a parameter inside it bound in place: SINGLE-LINE mode
     * — {@link #nl} emits a space instead of a newline while set. Structural,
     * never text post-processing (collapsing rendered text would corrupt
     * whitespace inside string LITERALS).
     */
    protected final SqlWriter inline(SqlWriter writer, SqlQuery q) {
        boolean previous = inlineMode;
        inlineMode = true;
        try {
            query(writer, q, 0);
        } finally {
            inlineMode = previous;
        }
        return writer;
    }

    /** When set, clause separators render as single spaces (see {@link #inline}). */
    private boolean inlineMode;

    /** Quote ONLY when necessary (the lean tenet), per this dialect's rules. */
    /**
     * A table name may be schema-qualified (hr.EMPLOYEES): each part quotes
     * UNCONDITIONALLY — the engine's emission for schema tables, pinned by
     * the corpus ("hr"."EMPLOYEES").
     */
    protected String tableName(String name, com.legend.sql.NameQuoting quoting) {
        int dot = name.indexOf('.');
        if (dot <= 0) {
            // a name the store declared quoted ({@code Table "Orders"}) keeps its case: delimited
            return quoting.table() ? delimited(name) : ident(name);
        }
        return delimited(name.substring(0, dot)) + "." + delimited(name.substring(dot + 1));
    }

    /** COLUMN-NAME spelling at a reference — DIALECT-owned. The base
     * spells every name via {@link #ident} (correct for
     * case-insensitive engines). A case-sensitive dialect dispatches
     * on the reference's ORIGIN: a DERIVED name (the query invented
     * it) quotes like its alias definition; a PHYSICAL name spells as
     * the DDL spelled it; an origin-less reference WALLS rather than
     * guess. */
    protected String columnName(SqlExpr.Column c) {
        return c.origin() == com.legend.sql.OutputCol.Origin.PHYSICAL_QUOTED
                ? delimited(c.name())
                : ident(c.name());
    }

    /** {@code name} as a DELIMITED identifier: always quoted, its body escaped as the database's own lexer reads a
     *  delimited identifier ({@link #delimitedBody}). */
    protected String delimited(String name) {
        String q = String.valueOf(quoteChar());
        return q + delimitedBody(name) + q;
    }

    /** Whether {@code name} is ALREADY a delimited identifier in {@code quote} -- a quoted store declaration
     *  ({@code "date"}) a writer may pass through as its own spelling: it starts and ends with the quote, and its
     *  interior holds that quote only doubled (each {@code ""} one quote of the name), so the database's lexer reads one
     *  identifier and nothing after it. A name that starts and ends with the quote but holds a lone one inside is not:
     *  passed through, the lone quote ends the identifier and what follows is read as the statement's code (the C4
     *  audit, 2026-11-13: H2's alias and stored-name writers passed {@code "a", FILE_READ(..) AS "b"} through unasked).
     *  The ONE check every pre-quoted shortcut asks (the user's ruling M1); a name it refuses is delimited whole. */
    static boolean quotedIdentifier(String name, char quote) {
        if (name.length() < 2 || name.charAt(0) != quote || name.charAt(name.length() - 1) != quote) {
            return false;
        }
        String q = String.valueOf(quote);
        return !name.substring(1, name.length() - 1).replace(q + q, "").contains(q);
    }

    /** {@code name} escaped for the inside of a delimited identifier, as this database's LEXER reads one (the user's
     *  ruling of 2026-11-13, the ClickHouse identifier breakout: every dialect's identifier writer escapes what its own
     *  lexer reads inside a delimited identifier). Base: the quote character doubled ({@code a"b} spells
     *  {@code "a""b"}) -- every database whose lexer reads no backslash escape there. A dialect whose lexer does
     *  overrides it (ClickHouse, BigQuery). */
    protected String delimitedBody(String name) {
        String q = String.valueOf(quoteChar());
        return name.replace(q, q + q);
    }

    /** EXCEPT/EXCLUDE-list name spelling — DIALECT-owned: the base
     * keeps the UNCONDITIONAL quote (DuckDB's EXCLUDE form, corpus-
     * pinned); the H2 dialect spells via {@link #ident} so the names
     * match every other reference in the same statement on a
     * case-sensitive session (PCT witness: EXCEPT ("country") vs bare
     * _tds0.country in one SELECT). */
    protected String starExceptName(String name) {
        return delimited(name);
    }

    /** ALIAS/label positions ({@code AS x}, VALUES column lists) —
     * default = {@link #ident}. The H2 dialect quotes these
     * UNCONDITIONALLY, the engine's own convention (every golden
     * spells {@code as "root"}, {@code as "legalName"}): on a
     * case-sensitive session a bare alias uppercases in result-set
     * LABELS, breaking every label-reading consumer (witness: PCT
     * dynamic-pivot minted-name decode saw 'ID' for 'id'). */
    protected String aliasIdent(String name) {
        return ident(name);
    }

    // ---- DDL (2026-09-16): the store's declared shape, rendered here like
    // a query. ONE identifier rule per dialect (the query rule, ident()),
    // ONE type spelling (ddlType); the engine-text renderer overrides the
    // deltas its goldens pin. Keys and nullability are the STORE's
    // declarations and always render.

    @Override
    public String render(com.legend.sql.SqlDdl ddl) {
        com.legend.base.RunScope.planning("render a statement");
        return switch (ddl) {
            case com.legend.sql.SqlDdl.CreateTable ct -> {
                // a TEMPORARY table: the one ANSI spelling every target here accepts
                // (H2: CREATE [LOCAL] TEMPORARY TABLE; DuckDB: CREATE TEMPORARY TABLE)
                StringBuilder sb = new StringBuilder(ct.temporary() ? "Create Temporary Table " : "Create Table ")
                        .append(ddlQualified(ct.schema(), ct.table(), ct.quoting())).append("(")
                        .append(ddlColumns(ct.columns()));
                java.util.List<String> pks = ct.columns().stream()
                        .filter(com.legend.sql.SqlDdl.Column::primaryKey)
                        .map(col -> ddlKeyIdentifier(col.name(), col.declaredQuoted()))
                        .toList();
                if (!pks.isEmpty()) {
                    // the engine joins the pk names with a bare comma
                    // (translateCreateTableStatementDefault)
                    sb.append(", PRIMARY KEY(").append(String.join(",", pks)).append(')');
                }
                yield sb.append(")").append(ddlTableOptions(ct)).append(";").toString();
            }
            case com.legend.sql.SqlDdl.DropTable dt -> (dt.temporary() ? dropTemporaryTable() : "Drop table if exists ")
                    + ddlQualified(dt.schema(), dt.table(), dt.quoting()) + ";";
            case com.legend.sql.SqlDdl.CreateSchema cs -> createSchema(cs);
            case com.legend.sql.SqlDdl.DropSchema ds -> dropSchema(ds);
        };
    }

    /** A schema's drop with what it holds ({@link com.legend.sql.SqlDdl.DropSchema}): the ANSI statement here; a
     *  database whose schema is dropped whole without the word writes its own (MariaDB's, a schema being a database). */
    protected String dropSchema(com.legend.sql.SqlDdl.DropSchema ds) {
        return "Drop schema if exists " + storedName(ds.schema(), ds.quoted()) + " cascade;";
    }

    /** A schema's creation ({@link com.legend.sql.SqlDdl.CreateSchema}): the ANSI statement here; a database whose
     *  creation does more than create writes its own (Snowflake's moves the session into the new schema). */
    protected String createSchema(com.legend.sql.SqlDdl.CreateSchema cs) {
        return "Create Schema " + (cs.ifNotExists() ? "if not exists " : "") + storedName(cs.schema(), cs.quoted()) + ";";
    }

    /** What a CREATE TABLE writes after its columns, before its ';': nothing here (a dialect whose database needs a
     *  table's engine or storage said, ClickHouse's, writes it). */
    protected String ddlTableOptions(com.legend.sql.SqlDdl.CreateTable ct) {
        return "";
    }

    /** The words that drop a session's own table ({@link com.legend.sql.SqlDdl.DropTable#temporary}), before its
     *  name: the plain drop here (a session's temporary table hides the database's of its name, and the drop takes the
     *  session's); a dialect whose plain drop falls through to the database's table (ClickHouse's) names it. */
    protected String dropTemporaryTable() {
        return "Drop table if exists ";
    }

    @Override
    public String render(com.legend.sql.SqlDml dml) {
        // a text, its raises numbered as a statement's are and the sites dropped (render(SqlQuery)'s rule)
        return collectingSites(() -> dmlText(dml), (text, sites) -> text);
    }

    private String dmlText(com.legend.sql.SqlDml dml) {
        com.legend.base.RunScope.planning("render a statement");
        return switch (dml) {
            case com.legend.sql.SqlDml.InsertValues iv -> {
                SqlWriter writer = newWriter().append("INSERT INTO ").append(ddlQualified(iv.schema(), iv.table(), iv.quoting()))
                        .append(dmlColumns(iv.columns(), iv.quotedColumns())).append(" VALUES ");
                for (int r = 0; r < iv.rows().size(); r++) {
                    writer.append(r == 0 ? "(" : ", (").list(iv.rows().get(r)).append(")");
                }
                RenderedStatement insert = writer.append(";").statement();
                if (!insert.binds().isEmpty()) {
                    throw new DialectCapability("plan parameters " + insert.binds() + " in a DML row: a row holds"
                            + " values, and a DML statement is text");
                }
                yield insert.sql();
            }
            case com.legend.sql.SqlDml.InsertFromTable it -> "INSERT INTO "
                    + ddlQualified(it.schema(), it.table(), it.quoting()) + dmlColumns(it.columns(), it.quotedColumns())
                    + " SELECT * FROM " + ident(it.source()) + ";";
            case com.legend.sql.SqlDml.DeleteAll da ->
                    "DELETE FROM " + ddlQualified(da.schema(), da.table(), da.quoting()) + ";";
            case com.legend.sql.SqlDml.CreateTempTableAs ct -> tempTableAs(ct).text();
            case com.legend.sql.SqlDml.CreateTableAs ct -> tableAs(ct).text();
            case com.legend.sql.SqlDml.InsertSelect is -> insertSelect(is).text();
            case com.legend.sql.SqlDml.Update u -> update(u).text();
            case com.legend.sql.SqlDml.DeleteWhere dw -> deleteWhere(dw).text();
            case com.legend.sql.SqlDml.Merge m -> merge(m).text();
            case com.legend.sql.SqlDml.LoadCsv lc -> String.join(";\n", csvLoad(lc).statements());
        };
    }

    /** {@inheritDoc} The base: refused by name -- the database reads no file of the runner's (option 1, the user's
     *  ruling of 2026-11-10 on docs/DATA_DELIVERY_DESIGN_2026_11_10.md §1.3). A database's native loader (Postgres
     *  {@code COPY ... FROM STDIN}, MariaDB {@code LOAD DATA LOCAL INFILE}, a cloud stage) is added one database at a
     *  time, when someone needs it: each is the database reading the file, so the model does not change. */
    @Override
    public CsvLoad csvLoad(com.legend.sql.SqlDml.LoadCsv load) {
        throw new DialectCapability("a CSV file's load into " + load.table() + " reached " + getClass().getSimpleName()
                + ", whose database reads no file of the runner's: refused by name, not split by the platform");
    }

    /**
     * A CSV reader's RECORD CHECK over its columns {@code C0..C<width>} -- one column past the table's, where a wide
     * record shows (docs/DATA_DELIVERY_DESIGN_2026_11_10.md §1.3, A3): a cell there refuses the load in the database, by
     * its own raise, as upstream refuses a record wider than the table. A condition for the read's WHERE: TRUE, or the
     * raise. It binds no value.
     */
    protected String csvRecordCheck(int width) {
        SqlExpr check = new SqlExpr.Case(List.of(new SqlExpr.Case.When(SqlExpr.Call.of(com.legend.sql.SqlFn.IS_NOT_NULL,
                SqlExpr.Column.of(null, new com.legend.sql.OutputCol("C" + width, com.legend.sql.SqlType.Scalar.VARCHAR,
                        true))), SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR, new SqlExpr.RaiseText(
                                com.legend.sql.RaiseKind.CSV_TOO_WIDE, List.of(new SqlExpr.IntLit(width)))))), new SqlExpr.BoolLit(true), SqlExpr.Reason.RAISE);
        SqlWriter where = newWriter().expr(check, 0);
        if (where.bound() != 0) {
            throw new IllegalStateException("a CSV load's record check binds no value");
        }
        return where.text();
    }

    /** A CSV read's cells into the table's columns, in order: each {@code C<i>}, an empty cell NULL (upstream's rule:
     *  an empty cell, quoted or not, is NULL), the INSERT casting each into its column. */
    protected static String csvCells(int width) {
        StringBuilder cells = new StringBuilder();
        for (int i = 0; i < width; i++) {
            cells.append(i == 0 ? "" : ", ").append("NULLIF(C").append(i).append(", '')");
        }
        return cells.toString();
    }

    /** {@code load}'s target, as an INSERT names it: the table and its columns. */
    protected String csvInsertInto(com.legend.sql.SqlDml.LoadCsv load) {
        return "INSERT INTO " + ddlQualified(load.schema(), load.table(), load.quoting())
                + dmlColumns(load.columns(), load.quotedColumns());
    }

    @Override
    public RenderedStatement renderStatement(com.legend.sql.SqlDml dml) {
        return collectingRaises(() -> dmlStatement(dml));
    }

    private RenderedStatement dmlStatement(com.legend.sql.SqlDml dml) {
        com.legend.base.RunScope.planning("render a statement");
        return switch (dml) {
            // a seed's rows, a copy, a table emptied: setup's statements, which bind no value (their text, as this
            // dialect renders it)
            case com.legend.sql.SqlDml.InsertValues iv -> new RenderedStatement(render(iv), List.of());
            case com.legend.sql.SqlDml.InsertFromTable it -> new RenderedStatement(render(it), List.of());
            case com.legend.sql.SqlDml.DeleteAll da -> new RenderedStatement(render(da), List.of());
            case com.legend.sql.SqlDml.CreateTempTableAs ct -> tempTableAs(ct).statement();
            case com.legend.sql.SqlDml.CreateTableAs ct -> tableAs(ct).statement();
            case com.legend.sql.SqlDml.InsertSelect is -> insertSelect(is).statement();
            case com.legend.sql.SqlDml.Update u -> update(u).statement();
            case com.legend.sql.SqlDml.DeleteWhere dw -> deleteWhere(dw).statement();
            case com.legend.sql.SqlDml.Merge m -> merge(m).statement();
            // its placeholders are the runner's to bind (the file's copy, or a row's cells): never values the plan binds
            case com.legend.sql.SqlDml.LoadCsv lc -> throw new IllegalStateException("a CSV file's load is spelled by"
                    + " csvLoad, its placeholders bound by the runner: " + lc.table());
        };
    }

    // ------------------------------------------------------------------ the store writes (docs/WRITES_DESIGN_2026_10_18.md §4)

    /** A query's rows into a table: refused unless the dialect's database is measured to run
     *  {@link #standardInsertSelect}, as every spelling is its dialect's (D1). Measured on DuckDB, H2 and Postgres 16,
     *  2026-10-18 (the writes' leg 2); the others refuse by name until each is. */
    protected SqlWriter insertSelect(com.legend.sql.SqlDml.InsertSelect is) {
        throw unmeasuredWrite("an INSERT of a query's rows");
    }

    /** An UPDATE of a table's rows: refused unless measured ({@link #standardUpdate}). */
    protected SqlWriter update(com.legend.sql.SqlDml.Update u) {
        throw unmeasuredWrite("an UPDATE");
    }

    /** A DELETE of the rows a condition holds for: refused unless measured ({@link #standardDeleteWhere}). */
    protected SqlWriter deleteWhere(com.legend.sql.SqlDml.DeleteWhere dw) {
        throw unmeasuredWrite("a DELETE ... WHERE");
    }

    /** An upsert by key: refused unless measured ({@link #standardMerge}). */
    protected SqlWriter merge(com.legend.sql.SqlDml.Merge m) {
        throw unmeasuredWrite("a MERGE");
    }

    private DialectCapability unmeasuredWrite(String what) {
        return new DialectCapability(what + " on " + getClass().getSimpleName() + ": no spelling measured on its"
                + " database (the store writes run on DuckDB, H2 and Postgres, the writes design's leg 2)");
    }

    /** The standard {@code INSERT INTO t (columns) query}, the query written as this dialect writes one, its passes
     *  applied. */
    protected final SqlWriter standardInsertSelect(com.legend.sql.SqlDml.InsertSelect is) {
        SqlWriter writer = newWriter().append("INSERT INTO ").append(ddlQualified(is.schema(), is.table(), is.quoting()))
                .append(dmlColumns(is.columns(), is.quotedColumns())).append(" ");
        return query(writer, passed(is.query()), 0).append(";");
    }

    /** The standard {@code UPDATE t AS alias SET c = value, ... [WHERE condition]} (an assigned column unqualified,
     *  as every measured database requires; the values and the condition read the row through the alias). */
    protected final SqlWriter standardUpdate(com.legend.sql.SqlDml.Update u) {
        SqlSelect read = storedReadsOver(u.table(), u.alias(), u.storedTypes(),
                u.assignments().stream().map(com.legend.sql.SqlDml.Update.Assignment::value).toList(), u.where());
        SqlWriter writer = newWriter().append("UPDATE ").append(ddlQualified(u.schema(), u.table(), u.quoting()))
                .append(" AS ").append(aliasIdent(u.alias())).append(" SET ");
        for (int i = 0; i < u.assignments().size(); i++) {
            com.legend.sql.SqlDml.Update.Assignment a = u.assignments().get(i);
            writer.append(i == 0 ? "" : ", ").append(storedName(a.column(), a.quoted())).append(" = ")
                    .expr(read.projections().get(i).expr(), 0);
        }
        if (read.where() != null) {
            condition(writer.append(" WHERE "), read.where());
        }
        return writer.append(";");
    }

    /** The standard {@code DELETE FROM t AS alias [WHERE condition]}. */
    protected final SqlWriter standardDeleteWhere(com.legend.sql.SqlDml.DeleteWhere dw) {
        SqlSelect read = storedReadsOver(dw.table(), dw.alias(), dw.storedTypes(), List.of(), dw.where());
        SqlWriter writer = newWriter().append("DELETE FROM ").append(ddlQualified(dw.schema(), dw.table(), dw.quoting()))
                .append(" AS ").append(aliasIdent(dw.alias()));
        if (read.where() != null) {
            condition(writer.append(" WHERE "), read.where());
        }
        return writer.append(";");
    }

    /** An UPDATE's or a DELETE's expressions in the scope of their one table, read as a query reads it: the
     *  {@link StoredReads} pass over {@code SELECT values FROM table AS alias WHERE where} (a column this dialect reads
     *  other than as held is read so at every reference, as in a query; the other passes rewrite a query's shape and
     *  have nothing to rewrite in a column's value or a row's condition), its projections and condition read back in
     *  order. */
    private SqlSelect storedReadsOver(String table, String alias,
            java.util.Map<String, com.legend.sql.SqlDdl.ColumnType> storedTypes, List<SqlExpr> values,
            @com.legend.base.Nullable SqlExpr where) {
        List<SqlSelect.Projection> ps = new java.util.ArrayList<>();
        for (int i = 0; i < values.size(); i++) {
            ps.add(new SqlSelect.Projection(values.get(i), "__v" + i, null));
        }
        if (ps.isEmpty()) {
            ps.add(new SqlSelect.Projection(new SqlExpr.IntLit(1), "__v", null));
        }
        SqlSelect scope = SqlSelect.starOf(new com.legend.sql.SqlSource.Table(table, alias, List.of(), false, storedTypes,
                com.legend.sql.NameQuoting.BARE)).withProjections(ps).withWhere(where);
        return (SqlSelect) new StoredReads(this::readsStored).rewriteRoot(scope);
    }

    /** The standard {@code MERGE INTO t AS alias USING (query) AS source ON ... WHEN MATCHED THEN UPDATE SET ... WHEN
     *  NOT MATCHED THEN INSERT (...) VALUES (...)}: each column read from the source as a query reads a derived
     *  table's column ({@link #columnRef} under the query output's origin: a stored column's name folded where its
     *  database folds it), written into the table's column as its store declared it. */
    protected final SqlWriter standardMerge(com.legend.sql.SqlDml.Merge m) {
        String target = aliasIdent(m.alias());
        java.util.function.Function<String, String> read = name -> columnRef(SqlExpr.Column.of(m.sourceAlias(),
                m.query().outputs().stream().filter(o -> o.name().equals(name)).findFirst()
                        .orElseThrow(() -> new IllegalStateException("a MERGE's source has no column '" + name + "' "
                                + m.query().outputs()))));
        SqlWriter writer = newWriter().append("MERGE INTO ").append(ddlQualified(m.schema(), m.table(), m.quoting()))
                .append(" AS ").append(target).append(" USING (");
        query(writer, passed(m.query()), 0).append(") AS ").append(aliasIdent(m.sourceAlias())).append(" ON ");
        for (int i = 0; i < m.keys().size(); i++) {
            String k = m.keys().get(i);
            writer.append(i == 0 ? "" : " AND ").append(target).append(".").append(storedName(k, m.quotedColumns()
                    .contains(k))).append(" = ").append(read.apply(k));
        }
        java.util.List<String> others = m.columns().stream().filter(c -> !m.keys().contains(c)).toList();
        if (!others.isEmpty()) {
            writer.append(" WHEN MATCHED THEN UPDATE SET ");
            for (int i = 0; i < others.size(); i++) {
                String c = others.get(i);
                writer.append(i == 0 ? "" : ", ").append(storedName(c, m.quotedColumns().contains(c))).append(" = ")
                        .append(read.apply(c));
            }
        }
        writer.append(" WHEN NOT MATCHED THEN INSERT").append(dmlColumns(m.columns(), m.quotedColumns()))
                .append(" VALUES (");
        for (int i = 0; i < m.columns().size(); i++) {
            writer.append(i == 0 ? "" : ", ").append(read.apply(m.columns().get(i)));
        }
        return writer.append(");");
    }

    /** A temporary table holding a query's rows (the test-data generator's): refused unless the dialect's database is
     *  measured to run {@link #createTemporaryTableAs}, as every spelling is its dialect's (D1). Until the PR audit of
     *  2026-10-16 every dialect inherited the standard spelling. */
    protected SqlWriter tempTableAs(com.legend.sql.SqlDml.CreateTempTableAs ct) {
        throw new DialectCapability("a temporary table from a query (CREATE TEMPORARY TABLE ... AS) on "
                + getClass().getSimpleName() + ": no spelling measured on its database (the test-data generator's"
                + " sessions are H2, DuckDB and SQLite)");
    }

    /** The standard {@code CREATE TEMPORARY TABLE t AS <query>}, for a dialect whose database runs it: the query
     *  written as this dialect writes a query, its passes applied, each plan parameter bound where it is written. */
    protected final SqlWriter createTemporaryTableAs(com.legend.sql.SqlDml.CreateTempTableAs ct) {
        return createTemporaryTableAs(ct, false);
    }

    /** {@link #createTemporaryTableAs(com.legend.sql.SqlDml.CreateTempTableAs)}; {@code named}: its columns named
     *  ({@code CREATE TEMPORARY TABLE t ("a", ...) AS <query>}), each delimited, when the statement names them. */
    protected final SqlWriter createTemporaryTableAs(com.legend.sql.SqlDml.CreateTempTableAs ct, boolean named) {
        return createTemporaryTableAs(ct, named, "CREATE TEMPORARY TABLE ", "");
    }

    /** {@link #createTemporaryTableAs(com.legend.sql.SqlDml.CreateTempTableAs, boolean)}, the statement opened by
     *  {@code create} and {@code options} written before its {@code AS}. The table's name is spelled as a query
     *  reads a bare name ({@link #tableName}), so the statement that makes it, the queries that read it and its
     *  drop name one table (PR #67's review, 2026-10-22: Postgres made {@code "legend_stage_rowsA"} and read
     *  {@code legend_stage_rowsa}). */
    protected final SqlWriter createTemporaryTableAs(com.legend.sql.SqlDml.CreateTempTableAs ct, boolean named,
            String create, String options) {
        SqlWriter head = newWriter().append(create).append(tableName(ct.table(), com.legend.sql.NameQuoting.BARE));
        if (named && !ct.columns().isEmpty()) {
            head.append(" (").append(String.join(", ", ct.columns().stream().map(this::delimited).toList()))
                    .append(")");
        }
        return query(head.append(options).append(" AS "), passed(ct.query()), 0).append(";");
    }

    /** A host's table holding a query's rows (a snapshot's copy, the final audit's 1(b), 2026-11-12): refused unless the
     *  dialect's database is measured to run {@link #createTableAs} -- every host copies into its own DuckDB. */
    protected SqlWriter tableAs(com.legend.sql.SqlDml.CreateTableAs ct) {
        throw new DialectCapability("a snapshot's copy (CREATE TABLE ... AS) on " + getClass().getSimpleName()
                + ": no spelling measured on its database (every host copies into its own DuckDB)");
    }

    /** The standard {@code CREATE TABLE [schema.]table AS <query>}, for a dialect whose database runs it: each name
     *  delimited, the query written as this dialect writes a query statement -- its passes applied, its result's columns
     *  labeled ({@link #renderStatement(SqlQuery)}'s own root), each plan parameter bound where it is written -- so the
     *  statement is the query's own under the table's making, and binds what the query alone binds, in its order. */
    protected final SqlWriter createTableAs(com.legend.sql.SqlDml.CreateTableAs ct) {
        SqlWriter head = newWriter().append("CREATE TABLE ")
                .append(ct.schema() == null ? "" : delimited(ct.schema()) + ".").append(delimited(ct.table()));
        return query(head.append(" AS "), labeled(passed(ct.query())), 0);
    }

    /** {@code " (a, b)"}, each column a {@link #storedName} (as the queries reference it), or empty for every
     *  column. */
    private String dmlColumns(java.util.List<String> columns, java.util.Set<String> quoted) {
        return columns.isEmpty() ? "" : " (" + String.join(", ",
                columns.stream().map(c -> storedName(c, quoted.contains(c))).toList()) + ")";
    }

    /** {@code schema.table}, each name spelled as a query references it ({@link #storedName}: a declared-quoted one
     *  delimited, its case kept; a bare one by {@link #physicalName}, a reserved or unusual name quoted), so the
     *  statement that creates or fills a table and the query that reads it name one table; the default schema spells
     *  bare. */
    private String ddlQualified(@com.legend.base.Nullable String schema, String table, com.legend.sql.NameQuoting quoting) {
        return schema == null || schema.isEmpty() || "default".equals(schema)
                ? storedName(table, quoting.table())
                : storedName(schema, quoting.schema()) + "." + storedName(table, quoting.table());
    }

    /** {@inheritDoc} A declared-quoted name delimited by this dialect's quote character, its case kept; a bare one by
     *  {@link #physicalName}. */
    @Override
    public String storedName(String name, boolean declaredQuoted) {
        return declaredQuoted ? delimited(name) : physicalName(name);
    }

    /** A store column's declared type as this database spells it in DDL: every dialect's whole table (2026-10-15, the
     *  dialect program's owner guard: until then H2's spelling was the base, and each dialect overrode a few). */
    protected abstract String ddlType(com.legend.sql.SqlDdl.ColumnType t);

    /** A column identifier in DDL: the dialect's ONE identifier rule
     *  ({@link #ident}); a declared-quoted name is delimited by this dialect's quote character, its case kept (a
     *  {@code "} on every database wrote a string, not a name, on Databricks: the PR #39 audit, 2026-10-14). */
    protected String ddlIdentifier(String name, boolean declaredQuoted) {
        return declaredQuoted ? delimited(name) : ident(name);
    }

    /** {@inheritDoc} The DDL's column rule ({@link #ddlIdentifier}). */
    @Override
    public String insertColumnName(String name, boolean declaredQuoted) {
        return ddlIdentifier(name, declaredQuoted);
    }

    /** A key-list identifier ({@code PRIMARY KEY(...)}): the column rule. */
    protected String ddlKeyIdentifier(String name, boolean declaredQuoted) {
        return ddlIdentifier(name, declaredQuoted);
    }

    /** {@code columns} as a table's column list, each its name, type and nullability as this dialect's DDL spells
     *  them. */
    protected String ddlColumns(java.util.List<com.legend.sql.SqlDdl.Column> columns) {
        StringBuilder sb = new StringBuilder();
        for (com.legend.sql.SqlDdl.Column col : columns) {
            if (sb.length() > 0) {
                sb.append(ddlColumnSeparator());
            }
            sb.append(ddlIdentifier(col.name(), col.declaredQuoted())).append(' ').append(ddlType(col.type()))
                    .append(ddlNullability(col.primaryKey() || col.notNull()));
        }
        return sb.toString();
    }

    protected String ddlColumnSeparator() {
        return ", ";
    }

    /** A DDL column's nullability: {@code NOT NULL}, or the engine's explicit {@code NULL}. */
    protected String ddlNullability(boolean notNull) {
        return notNull ? " NOT NULL" : " NULL";
    }

    @Override
    public String physicalName(String name) {
        return ident(name);
    }

    protected String ident(String name) {
        if (PLAIN.matcher(name).matches() && !reservedWords().contains(name.toLowerCase(java.util.Locale.ROOT))) {
            return name;
        }
        // a QUOTE-BEARING identity ('"date"' — quoted store declaration)
        // is already its own spelling — but ONLY when its interior is a
        // valid quoted body (quote chars appear as doubled pairs); a
        // stray interior quote would walk out of the identifier (C2.1)
        if (quotedIdentifier(name, quoteChar())) {
            return name;
        }
        return delimited(name);
    }

    protected SqlWriter nl(SqlWriter writer, int depth) {
        return inlineMode ? writer.append(" ")
                : writer.append("\n").append("  ".repeat(depth));
    }

    /** Nested CONCAT calls splice into ONE flat argument list (the engine
     * emits concat(a, '_', b), never concat(concat(a, '_'), b)). */
    protected static java.util.List<SqlExpr> flattenConcat(java.util.List<SqlExpr> a) {
        java.util.List<SqlExpr> out = new java.util.ArrayList<>();
        for (SqlExpr e : a) {
            if (e instanceof SqlExpr.Call c && c.fn() == SqlFn.CONCAT) {
                out.addAll(flattenConcat(c.args()));
            } else {
                out.add(e);
            }
        }
        return out;
    }

    /** NUMERIC CHARTER Rule 1: a Float literal's bare spelling — the pure
     * Float's own text (a point always present, never E-notation), so the
     * database types it DECIMAL, never INTEGER (1e18 spells
     * {@code 1000000000000000000.0}) and never DOUBLE. */
    /** The product's: the double (register S20, "IEEE everywhere"). A dialect whose DOUBLE literal its lane has not
     *  measured yet says DECIMAL (ClickHouse, BigQuery, Snowflake: an F-row of the edge program, 2026-11-17). */
    @Override
    public com.legend.sql.SqlExpr.FloatLit.Kind floatLiteralKind() {
        return com.legend.sql.SqlExpr.FloatLit.Kind.DOUBLE;
    }

    /** A Float literal of the DECIMAL kind: its plain digits, a DECIMAL of them, or an extreme magnitude in exponent
     *  form, a DOUBLE ({@link #plainFloat}, the numeric charter's Rule 1: the text every Float literal had before S20).
     *  The edge writes legend-engine's literal so; legend-engine writes an extreme one positionally too, which DuckDB
     *  reads as a DECIMAL up to 38 digits (a pre-existing difference at |x| < 1e-6 and >= 1e15; a toString at a last
     *  step is legend-pure's print, written in Java at the edge from the typed value). */
    protected String decimalFloatLiteral(double v) {
        return plainFloat(v);
    }

    /** A Float literal is the double (register S20, the user's ruling of 2026-11-05: "every Float literal a DOUBLE,
     *  IEEE everywhere (S119), exact arithmetic is Decimal's"; built 2026-11-17, Phase 5b): its shortest digits in
     *  exponent form, which DuckDB, Trino and Databricks read as a DOUBLE ({@code 1.5E0}, {@code -0.0E0}); a dialect
     *  whose exponent literal is no DOUBLE spells its own. Not finite: the plain form, as before. */
    protected String floatLiteral(double v) {
        return Double.isFinite(v) ? doubleLiteral(v) : plainFloat(v);
    }

    /** The double's shortest digits ({@code Double.toString}, which read back as the same double) in exponent form. */
    protected static String doubleLiteral(double v) {
        String s = Double.toString(v);
        return s.contains("E") ? s : s + "E0";
    }

    static String plainFloat(double v) {
        // a negative zero keeps its sign, as a double literal: BigDecimal has no -0, and a plain -0.0 is a decimal,
        // which has none either (the orchestrator's round 56, 2026-11-15: -0.0 was written 0.0, the value rewritten
        // before the database saw it)
        if (v == 0.0 && Double.doubleToRawLongBits(v) != 0L) {
            return "-0.0E0";
        }
        // the numeric charter's Rule 1, one owner (SqlTyping.floatDecimal; the runner binds a Float by it): plain
        // digits, or an extreme magnitude in exponent form
        java.math.BigDecimal plain = com.legend.sql.SqlTyping.floatDecimal(v);
        return plain != null ? plain.toPlainString() : Double.toString(v);
    }
}
