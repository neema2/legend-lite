package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;

import java.util.List;
import java.util.Set;

/**
 * The DuckDB dialect: {@link AnsiSqlRenderer} plus DuckDB's genuine
 * capabilities and idioms — native QUALIFY, native PIVOT (with its
 * unqualified-USING quirk), ASOF joins, list lambdas (folds, list
 * predicates), bracket array literals, and the {@code ->}/{@code ->>} JSON
 * operators (text extraction under scalar casts). Everything here is
 * SPELLING or SHAPE for this backend; meaning lives in the IR.
 */
// not final: the compatibility edge's dialect of the same database (com.legend.edge.PureText) subclasses it, overriding
// @SpellingArm methods alone (EdgeSpellingHookTest; phase D's D1.0, 2026-11-12; noted 2026-11-15, the D part 1 audit)
public class DuckDb extends AnsiSqlRenderer {

    @Override
    protected String product() {
        return "DuckDB";
    }

    /**
     * An outer join's ON without the IS NOT NULL tests a comparison beside them already makes (2026-10-17, the IQ
     * island's TPC-H corpus lane): DuckDB plans a LEFT JOIN whose ON tests a preserved column IS NOT NULL as a nested
     * loop (BLOCKWISE_NL_JOIN), where the bare equality is a hash join -- 56 s against 0.6 s at TPC-H's scale 0.01.
     * The two are one condition: an ON matches only where it is TRUE, and a comparison is never TRUE for a NULL.
     */
    @Override
    protected SqlExpr joinCondition(SqlSource.Join.Kind kind, SqlExpr on) {
        if (kind != SqlSource.Join.Kind.LEFT && kind != SqlSource.Join.Kind.RIGHT && kind != SqlSource.Join.Kind.FULL) {
            return on;
        }
        List<SqlExpr> conjuncts = new java.util.ArrayList<>();
        conjuncts(on, conjuncts);
        java.util.Set<SqlExpr> compared = new java.util.HashSet<>();
        for (SqlExpr c : conjuncts) {
            if (c instanceof SqlExpr.Call call && COMPARISONS.contains(call.fn())) {
                compared.addAll(call.args());
            }
        }
        List<SqlExpr> kept = new java.util.ArrayList<>();
        for (SqlExpr c : conjuncts) {
            if (!(c instanceof SqlExpr.Call call && call.fn() == SqlFn.IS_NOT_NULL && call.args().size() == 1
                    && compared.contains(call.args().get(0)))) {
                kept.add(c);
            }
        }
        if (kept.size() == conjuncts.size()) {
            return on;
        }
        SqlExpr out = kept.get(0);
        for (int i = 1; i < kept.size(); i++) {
            out = SqlExpr.Call.of(SqlFn.AND, out, kept.get(i));
        }
        return out;
    }

    /** The comparisons that are never TRUE for a NULL operand. */
    private static final Set<SqlFn> COMPARISONS = Set.of(SqlFn.EQUAL, SqlFn.NOT_EQUAL, SqlFn.LESS, SqlFn.LESS_EQUAL,
            SqlFn.GREATER, SqlFn.GREATER_EQUAL);

    /** Into {@code out}, {@code e}'s conjuncts under AND. */
    private static void conjuncts(SqlExpr e, List<SqlExpr> out) {
        if (e instanceof SqlExpr.Call call && call.fn() == SqlFn.AND) {
            call.args().forEach(a -> conjuncts(a, out));
        } else {
            out.add(e);
        }
    }

    /** {@inheritDoc} 9: a literal with a nonzero digit past the microsecond is a {@code TIMESTAMP_NS} ({@link #timestampLit}) (S181, A7, 2026-11-10). */
    @Override
    protected int literalFractionDigits() {
        return 9;
    }

    /** {@inheritDoc} 9: its TIMESTAMP_NS keeps nanoseconds (ruling 7, 2026-12-05). */
    @Override
    public int finestTimestampDigits() {
        return 9;
    }

    /** {@inheritDoc} 6: its {@code TIMESTAMP} keeps microseconds (measured: a finer digit is cut) (S181, A7, 2026-11-10). */
    @Override
    public int timestampColumnDigits() {
        return 6;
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
            case BOOLEAN -> "BOOLEAN";
            case INTEGER -> "INTEGER";
            case BIGINT -> "BIGINT";
            case HUGEINT -> "HUGEINT";
            case DOUBLE -> "DOUBLE";
            case VARCHAR, TEMPORAL_TEXT -> "VARCHAR";
            case DATE -> "DATE";
            case TIMESTAMP -> "TIMESTAMP";
            case TIMESTAMPTZ -> "TIMESTAMPTZ";
            case JSON -> "JSON";
            case TIME -> "TIME";
            case DECIMAL_TEXT -> 
                    throw new IllegalStateException(s + " cast reached a dialect without " + s + " support");
        };
    }

    /** A struct type: {@code STRUCT(a T, ...)}, each field its name (spelled) and type. */
    @Override
    protected String structTypeName(com.legend.sql.SqlType.Struct st) {
        return "STRUCT(" + structFields(st).stream().map(f -> f.getKey() + " " + f.getValue())
                .collect(java.util.stream.Collectors.joining(", ")) + ")";
    }

    /** A date format's parts: DuckDB's strftime codes, the base's {@code strftimeText} (the dialect program's
     *  Phase 1, 2026-10-13: each dialect declares its date-format vocabulary). */
    @Override
    protected String formatText(SqlExpr.FormatLit fl) {
        return strftimeText(fl);
    }

    /** {@code strftime}, its format split after {@code %n} when more of it follows: DuckDB 1.5.5 writes nine fraction
     *  digits ({@code %n}) with a wrong length when the format goes on -- six digits, the rest, then three bytes past
     *  the text (measured 2026-10-26 on the 1.5.5 wheel: NULs on x64, {@code e\r\0]} on aarch64, where PR #78's arm
     *  lane found the JSON wire's {@code "2024-03-10T03:00:00.000000+0000e\r\u0000"}); {@code %n} last is whole on
     *  every timestamp kind. So {@code strftime(x, '...%n') || '+0000'}: the text after it a literal when it is text
     *  alone, else its own strftime. */
    private SqlWriter strftime(SqlWriter writer, java.util.List<SqlExpr> args) {
        if (args.size() == 2 && args.get(1) instanceof SqlExpr.FormatLit fl) {
            java.util.List<com.legend.sql.DateFmt> parts = fl.parts();
            int nano = parts.indexOf(com.legend.sql.DateFmt.Part.SUBSEC_NANO);
            if (nano >= 0 && nano < parts.size() - 1) {
                java.util.List<com.legend.sql.DateFmt> tail = parts.subList(nano + 1, parts.size());
                writer.append("(");
                writer.function("strftime", java.util.List.of(args.get(0), new SqlExpr.FormatLit(parts.subList(0, nano + 1))));
                writer.append(" || ");
                if (tail.stream().allMatch(p -> p instanceof com.legend.sql.DateFmt.Text)) {
                    writer.expr(new SqlExpr.FormatLit(tail), 0);
                } else {
                    writer.function("strftime", java.util.List.of(args.get(0), new SqlExpr.FormatLit(tail)));
                }
                return writer.append(")");
            }
        }
        return writer.function("strftime", args);
    }

    /** {@inheritDoc} Yes: an embedded engine. */
    @Override
    public boolean inProcess() {
        return true;
    }

    /** {@inheritDoc} Written beside this dialect ({@code DuckDbHostOperations}). */
    @Override
    public HostOperations hostOperations() {
        return DuckDbHostOperations.INSTANCE;
    }

    /** DuckDB's own name for an in-memory database: a connection's path ({@code jdbc:duckdb::memory:}, which
     *  legend-engine's DuckDB opens) and an {@code ATTACH}'s. */
    static final String IN_MEMORY = ":memory:";

    /** {@inheritDoc} DuckDB's own name for an in-memory database: legend-engine's DuckDB opens
     *  {@code jdbc:duckdb:<path>}, and its datasource refuses a specification with no path (it puts the path into a
     *  {@code Properties}, which holds no null). */
    @Override
    public String inMemoryPath() {
        return IN_MEMORY;
    }

    /** DuckDB's aggregates, each by its name in the shared {@code name(args)} form (the dialect program's Phase 1,
     *  2026-10-13: an exhaustive switch, so a new aggregate asks this dialect too). */
    @Override
    protected SqlWriter reducer(SqlWriter writer, com.legend.sql.SqlAgg.Reducer r) {
        return switch (r.fn()) {
            case SUM -> aggregate(writer, "SUM", r);
            case COUNT -> aggregate(writer, "COUNT", r);
            case AVG -> aggregate(writer, "AVG", r);
            case MIN -> aggregate(writer, "MIN", r);
            case MAX -> aggregate(writer, "MAX", r);
            case ANY_VALUE -> aggregate(writer, "ANY_VALUE", r);
            case STDDEV_SAMP -> aggregate(writer, "STDDEV_SAMP", r);
            case STDDEV_POP -> aggregate(writer, "STDDEV_POP", r);
            case VAR_SAMP -> aggregate(writer, "VAR_SAMP", r);
            case VAR_POP -> aggregate(writer, "VAR_POP", r);
            case MEDIAN -> aggregate(writer, "MEDIAN", r);
            case MODE -> aggregate(writer, "MODE", r);
            case STRING_AGG -> aggregate(writer, "STRING_AGG", r);
            case LIST -> aggregate(writer, "LIST", r);
            case QUANTILE_CONT -> aggregate(writer, "QUANTILE_CONT", r);
            case QUANTILE_DISC -> aggregate(writer, "QUANTILE_DISC", r);
            case CORR -> aggregate(writer, "CORR", r);
            case COVAR_SAMP -> aggregate(writer, "COVAR_SAMP", r);
            case COVAR_POP -> aggregate(writer, "COVAR_POP", r);
            case ARG_MAX -> aggregate(writer, "ARG_MAX", r);
            case ARG_MIN -> aggregate(writer, "ARG_MIN", r);
            case BOOL_AND -> aggregate(writer, "BOOL_AND", r);
            case BOOL_OR -> aggregate(writer, "BOOL_OR", r);
            case VARIANCE -> aggregate(writer, "VARIANCE", r);
            case STDDEV -> aggregate(writer, "STDDEV", r);
            case WAVG, HASH_LIST, IS_DISTINCT_MARK, UNIQUE_VALUE_ONLY -> throw loweringMarker(r);
            // a window function is a ranking or value function, never an aggregate (windowCall writes it), and so is
            // an exponential moving average (an ordered window's: the lowering refuses one anywhere else)
            case EMA, ROW_NUMBER, RANK, DENSE_RANK, PERCENT_RANK, CUME_DIST, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE,
                 NTH_VALUE -> throw windowFunction(r);
        };
    }

    /** B6 — DuckDB sessions pin UTC: the driver's Timestamps are
     * wall-preserving under it (the platform's naive-UTC temporal
     * contract, PureDateLiteral); a local-zone session shifts wall
     * times at the JDBC boundary. H2 deliberately does NOT pin (its
     * driver funnels zone-less TIMESTAMPs through the session zone —
     * a UTC session + local JVM shifted every wall time; witnessed
     * 2026-01-07T00:00 read back as 01-06T19:00). The FACT lives here;
     * execution stays in the exec funnel (F1.3). */
    @Override
    public java.util.List<String> sessionSetup() {
        return java.util.List.of("SET TimeZone='UTC'");
    }

    /** A test plan's session runs single-threaded (G10, the compatibility owner's ruling of 2026-11-19): with its
     *  threads DuckDB raises whichever of two failing expressions one reaches first, and a join's build side is not an
     *  order it keeps (measured: testAdjustByDaysBigNumber's fused verdict statement, 30 runs, three different errors;
     *  single-threaded, the expected side's range error 30 times in 30). {@code threads} is the database's own
     *  setting: a test plan's target, whose session statements are not a product plan's, never shares an in-memory
     *  database with one. */
    @Override
    public java.util.List<String> repeatableSessionSetup() {
        return java.util.List.of("SET threads TO 1");
    }

    /** An effect segment runs as one transaction: DuckDB's DDL is transactional, so a
     *  failing statement applies nothing and the SQL-text replay's ledger records nothing
     *  (homework §19). */
    @Override
    public String script(java.util.List<String> statements) {
        return "BEGIN TRANSACTION;\n" + terminatedEach(statements) + "\nCOMMIT;";
    }

    @Override
    public String scriptAbort() {
        return "ROLLBACK";
    }

    /** DuckDB's documented evaluate-once: {@code AS MATERIALIZED}. */
    @Override
    protected String cteAs(com.legend.sql.SqlWith.Cte c) {
        return c.materialized() ? " AS MATERIALIZED (" : " AS (";
    }

    /** A Date and a DateTime parameter are upstream's own type, DuckDB's microsecond {@code TIMESTAMP}
     *  (duckdbExtension.pure: {@code TIMESTAMP '%s'} for both), bound as its whole text, which DuckDB reads as upstream's
     *  literal does -- a value of a digit past the microsecond refused by the statement's own raise, never cut (S181,
     *  A7; D1, P4; the correctness re-audit's 1, 2026-11-09: until
     *  then {@code TIMESTAMP_NS}, which holds 1677 to 2262 only and so refused every milestoned table's 9999-12-31). A
     *  number is bound bare, typed as its literal is. */
    @Override
    protected @com.legend.base.Nullable ParameterType parameterType(com.legend.sql.DeclaredKind kind) {
        return switch (kind) {
            case FLOAT, DECIMAL, NUMBER -> null;
            case DATE, DATE_TIME -> new ParameterType("TIMESTAMP", new RenderedStatement.AsText(6));
        };
    }

    /** {@code e}, refused by name where it is a literal with a nonzero digit past the microsecond, which {@code where}
     *  keeps no more of (S181: never cut; the A delta audit's 7, 2026-11-11, measured on 1.5.6: {@code date_add} and
     *  {@code + INTERVAL} over a {@code TIMESTAMP_NS} answer microseconds, and a cast to {@code TIMESTAMP} cuts;
     *  {@code strftime} and {@code epoch_ns} keep all nine). */
    private SqlExpr microsecondsOnly(SqlExpr e, String where) {
        if (e instanceof SqlExpr.TimestampLit t && timestampLit(t.iso()).startsWith("TIMESTAMP_NS")) {
            throw new DialectCapability("the date-time " + t.iso() + " has a digit past the microsecond, which "
                    + where + " on DuckDB keeps no more of (6): refused, never cut (S181)");
        }
        return e;
    }

    /** DuckDB's bare {@code TIMESTAMP} is MICROSECOND precision — a
     *  literal with NONZERO sub-microsecond digits silently truncates
     *  (proven with a standalone repro: comparisons against a
     *  TIMESTAMP_NS column then invert). Only those bind as
     *  {@code TIMESTAMP_NS}: the milestoning INFINITY sentinel spells
     *  nine ZERO ns digits, where truncation is lossless and the plain
     *  spelling must stay. */
    @Override
    protected String timestampLit(String iso) {
        int dot = iso.lastIndexOf('.');
        if (dot >= 0 && iso.length() - dot - 1 > 6) {
            String subMicro = iso.substring(dot + 7)
                    .replaceAll("[^0-9].*$", "");
            if (!subMicro.isEmpty() && !subMicro.matches("0+")) {
                return "TIMESTAMP_NS '" + iso + "'";
            }
        }
        return super.timestampLit(iso);
    }

    /**
     * A DuckDB column, from its STRUCTURED catalog (T2; the user, 2026-10-01: no type strings
     * parsed): its canonical type ({@code duckdb_types().logical_type}, joined on the column's
     * {@code data_type_id}), and a DECIMAL's precision and scale as numbers. Every type the DDL can
     * say is declared as itself; the unsigned and 128-bit integers are converted at the source to
     * exact decimals; a type Pure cannot name -- a time of day, a UUID, an interval, an enum, a bit
     * string -- is declared OTHER, a String read as its text in place; a zoned timestamp is its UTC instant, read in place
     * under the UTC session and converted only in a copy ({@link CatalogType.Read#COPY_CONVERTED}); a
     * nested value (STRUCT, LIST, MAP, UNION, ARRAY) is a Variant as stored; JSON (an ALIAS of VARCHAR,
     * so known by its alias name) is a Variant; bytes are left out, by name. Every other canonical
     * type is refused, by a decision recorded in {@link #CATALOG_REFUSED} -- never guessed.
     */
    @Override
    public CatalogType catalogType(CatalogModel.Column column) {
        return CATALOG_RULES.typeOf(column);
    }

    /** {@inheritDoc} DuckDB matches a name case-insensitively, so a bare declaration reaches every catalog name. */
    @Override
    public boolean bareNameReaches(String catalogName) {
        return true;
    }

    /** {@inheritDoc} DuckDB's star modifier, {@code * REPLACE (<conversion> AS "<column>", ...)}: an upload's
     *  rewrite, a Snap into the tab, a Python frame. */
    @Override
    public String copySelectList(List<CatalogModel.Conversion> conversions) {
        if (conversions.isEmpty()) {
            return "*";
        }
        List<String> items = new java.util.ArrayList<>();
        for (CatalogModel.Conversion c : conversions) {
            items.add(c.sql() + " AS " + CatalogModel.sqlIdent(c.column()));
        }
        return "* REPLACE (" + String.join(", ", items) + ")";
    }

    /**
     * Every canonical DuckDB type ({@code duckdb_types().logical_type}) a Database declares, and how.
     * DECIMAL is declared from its precision and scale ({@link #catalogType}). A canonical type is
     * here, in {@link #CATALOG_REFUSED}, or DECIMAL: a test holds the three to every canonical type
     * the DuckDB this builds with has, so a new one is a decision, not a silent refusal (and DataCube's
     * typed-values test holds every canonical type of the browser's DuckDB to a decision, asking the
     * writer).
     */
    public static final java.util.Map<String, CatalogType> CATALOG_TYPES = catalogTypes();

    /**
     * THE question every reader asks DuckDB's catalog for a table's columns -- the tab's, the
     * warehouse's, a test's: each column's name, its own type name, its canonical type (joined on
     * its type id, inside the same DuckDB), and a DECIMAL's precision and scale. A LEFT join: a column
     * whose type names no canonical one is kept, with none, and refused by name -- never dropped.
     * {@code {schema}} and {@code {table}} are filled with SQL string literals ({@link #catalogColumnsQuery}).
     */
    private static final String CATALOG_COLUMNS_SQL = """
            SELECT c.column_name, c.data_type, t.logical_type, c.numeric_precision, c.numeric_scale, NOT c.is_nullable AS not_null
            FROM duckdb_columns() c
            LEFT JOIN (SELECT DISTINCT type_oid, logical_type FROM duckdb_types()
                       WHERE internal AND type_oid IS NOT NULL) t ON t.type_oid = c.data_type_id
            WHERE c.database_name = current_database() AND c.schema_name = {schema} AND c.table_name = {table}
            ORDER BY c.column_index""";

    /** {@inheritDoc} {@link #CATALOG_COLUMNS_SQL}, each placeholder filled by its place in the template, so a name
     *  holding {@code {table}} stays a name. */
    @Override
    public String catalogColumnsQuery(String schema, String table) {
        int s = CATALOG_COLUMNS_SQL.indexOf("{schema}");
        int t = CATALOG_COLUMNS_SQL.indexOf("{table}");
        return CATALOG_COLUMNS_SQL.substring(0, s) + stringLit(schema)
                + CATALOG_COLUMNS_SQL.substring(s + "{schema}".length(), t) + stringLit(table)
                + CATALOG_COLUMNS_SQL.substring(t + "{table}".length());
    }

    /** Type ALIASES (a column's own type name, upper-cased) that are not their canonical type's: JSON. */
    public static final java.util.Map<String, CatalogType> CATALOG_ALIASES =
            java.util.Map.of("JSON", CatalogType.asStored("SEMISTRUCTURED"));

    /** Canonical types refused, each with its reason. */
    public static final java.util.Map<String, String> CATALOG_REFUSED = catalogRefused();

    /** DuckDB's catalog decisions as one {@link CatalogRules}: an unsized DECIMAL is refused. */
    public static final CatalogRules CATALOG_RULES =
            new CatalogRules("DuckDB", CATALOG_TYPES, CATALOG_ALIASES, CATALOG_REFUSED, "DECIMAL", null);

    private static java.util.Map<String, CatalogType> catalogTypes() {
        java.util.Map<String, CatalogType> m = new java.util.LinkedHashMap<>();
        // a type Pure cannot name is declared OTHER: a Pure String, read as its text wherever it is
        // referenced (StoredReads; SEMANTICS_REGISTER S26) -- in place on any source, so a read-only
        // table keeps the column
        CatalogType other = CatalogType.asStored("OTHER");
        CatalogType variant = CatalogType.asStored("SEMISTRUCTURED");
        m.put("VARCHAR", CatalogType.asStored("VARCHAR(4096)"));
        m.put("BOOLEAN", CatalogType.asStored("BIT"));
        m.put("TINYINT", CatalogType.asStored("TINYINT"));
        m.put("SMALLINT", CatalogType.asStored("SMALLINT"));
        m.put("INTEGER", CatalogType.asStored("INTEGER"));
        m.put("BIGINT", CatalogType.asStored("BIGINT"));
        // an unsigned or 128-bit integer holds values its signed width cannot: the next width, or exact decimals
        m.put("UTINYINT", CatalogType.asStored("SMALLINT"));
        m.put("USMALLINT", CatalogType.asStored("INTEGER"));
        m.put("UINTEGER", CatalogType.asStored("BIGINT"));
        m.put("UBIGINT", CatalogType.converted("DECIMAL(20,0)", "CAST(%s AS DECIMAL(20,0))"));
        m.put("HUGEINT", CatalogType.converted("DECIMAL(38,0)", "CAST(%s AS DECIMAL(38,0))"));
        m.put("FLOAT", CatalogType.asStored("REAL"));
        m.put("DOUBLE", CatalogType.asStored("DOUBLE"));
        m.put("DATE", CatalogType.asStored("DATE"));
        m.put("TIMESTAMP", CatalogType.asStored("TIMESTAMP"));
        m.put("TIMESTAMP_S", CatalogType.asStored("TIMESTAMP"));
        m.put("TIMESTAMP_MS", CatalogType.asStored("TIMESTAMP"));
        m.put("TIMESTAMP_NS", CatalogType.asStored("TIMESTAMP"));
        // a zoned timestamp is its UTC instant: read in place under the UTC session (every reading
        // session's, sessionSetup), and a copy holds its UTC wall time, whatever zone later reads it
        m.put("TIMESTAMP WITH TIME ZONE", CatalogType.copyConverted("TIMESTAMP", "CAST(timezone('UTC', %s) AS TIMESTAMP)"));
        m.put("TIME", other);
        m.put("TIME WITH TIME ZONE", other);
        m.put("UUID", other);
        m.put("INTERVAL", other);
        m.put("BIT", other);
        m.put("BIGNUM", other);
        m.put("ENUM", other);
        // nested: a Variant AS STORED -- no conversion: navigation reads it as it is, and a whole value
        // is read through to_json where it is used whole (docs/VARIANT_STORAGE_CENSUS_2026_09_27.md)
        m.put("STRUCT", variant);
        m.put("LIST", variant);
        m.put("MAP", variant);
        m.put("UNION", variant);
        m.put("ARRAY", variant);
        // bytes: the column is left out, by name, and the table still opens (a Postgres bytea is one)
        m.put("BLOB", CatalogType.leftOut("bytes: no Pure Database type holds them"));
        return java.util.Collections.unmodifiableMap(m);
    }

    private static java.util.Map<String, String> catalogRefused() {
        java.util.Map<String, String> m = new java.util.LinkedHashMap<>();
        m.put("GEOMETRY", "a spatial value: no Pure Database type holds it");
        m.put("UHUGEINT", "not yet decided");
        m.put("TIME_NS", "not yet decided");
        m.put("VARIANT", "not yet decided");
        m.put("NULL", "a column of no type");
        m.put("TYPE", "a type, not a value");
        return java.util.Collections.unmodifiableMap(m);
    }

    /** DuckDB (the execution backend): every keyword DuckDB will not take as a table or column name (its
     *  {@code reserved} and {@code type_function} categories, {@code duckdb_keywords()}), held so by
     *  DuckDbKeywordsTest against the pinned DuckDB; a few more DML words besides. */
    public static final Lexicon LEXICON = new Lexicon('"', Set.of(
            "all", "analyse", "analyze", "and", "anti", "any", "array", "as", "asc", "asof", "asymmetric", "at",
            "authorization", "between", "binary", "both", "by", "case", "cast", "check", "collate", "collation",
            "column", "columns", "concurrently", "constraint", "create", "cross", "default", "deferrable", "delete",
            "desc", "describe", "distinct", "do", "drop", "else", "end", "except", "exists", "false", "fetch", "for",
            "foreign", "freeze", "from", "full", "generated", "glob", "group", "having", "ilike", "in", "initially",
            "inner", "insert", "intersect", "into", "is", "isnull", "join", "lambda", "lateral", "leading", "left",
            "like", "limit", "map", "natural", "not", "notnull", "null", "offset", "on", "only", "or", "order",
            "outer", "overlaps", "pivot", "pivot_longer", "pivot_wider", "placing", "positional", "primary",
            "qualify", "references", "returning", "right", "select", "semi", "show", "similar", "some", "struct",
            "summarize", "symmetric", "table", "tablesample", "then", "to", "trailing", "true", "try_cast", "union",
            "unique", "unpack", "unpivot", "update", "using", "values", "variadic", "verbose", "when", "where",
            "window", "with"));

    public static final CarrierStrategies.Caps CAPS = new CarrierStrategies.Caps(true, true, true, true);

    public DuckDb() {
        super(LEXICON);
    }

    /** DuckDB DDL: a store FLOAT is DOUBLE (H2's FLOAT is double
     *  precision; DuckDB's is single), a BIT column is BOOLEAN.
     *  Identifiers follow the ONE DuckDB rule ({@code ident}: the DuckDB
     *  lexicon quotes the words DuckDB reserves — default, else, do ...). */
    @Override
    protected String ddlType(com.legend.sql.SqlDdl.ColumnType t) {
        return switch (t) {
            case com.legend.sql.SqlDdl.ColumnType.Plain p -> switch (p.kind()) {
                case BIGINT -> "BIGINT";
                case SMALLINT -> "SMALLINT";
                case TINYINT -> "TINYINT";
                case INTEGER -> "INTEGER";
                case FLOAT, DOUBLE -> "DOUBLE";
                case REAL -> "REAL";
                case BIT -> "BOOLEAN";
                case TIMESTAMP -> "TIMESTAMP";
                case DATE -> "DATE";
                case TIME -> "TIME";
                case TIMESTAMP_NS, TIMESTAMP_FINEST -> "TIMESTAMP_NS";
                case JSON -> "JSON";
                case VARCHAR -> "VARCHAR";
                case OTHER, DISTINCT, ARRAY, OBJECT -> throw DdlSpelling.unspelled(p.kind());
            };
            case com.legend.sql.SqlDdl.ColumnType.Sized z -> DdlSpelling.sized(z);
            case com.legend.sql.SqlDdl.ColumnType.Scaled s -> DdlSpelling.scaled(s);
        };
    }

    /** A product of two Decimals whose digits together pass 18 (D1, the orchestrator's decision of 2026-11-17, found by
     *  FloatAndDecimalTest): DuckDB keeps such a product a DECIMAL(18) when both operands fit 18 digits, and raises
     *  "Overflow in multiplication of DECIMAL(18)" for a value Pure computes exactly ({@code 123456789.123456789D *
     *  3.0D}). A DECIMAL(38) one before them, {@code CAST(1 AS DECIMAL(38,0)) * x * y}, makes the product a DECIMAL(38)
     *  at the operands' own scales, exact -- no scale written, since an operand's fact may not be the database's (a
     *  relation literal's column claims DECIMAL(38,0) where DuckDB holds the literal's DECIMAL(18,9): measured). Any
     *  other product as written. */
    private static SqlExpr.Call decimalProductWidened(SqlExpr.Call c) {
        if (c.args().size() == 2 && decimalOf(c.args().get(0)) instanceof com.legend.sql.SqlType.Decimal x
                && decimalOf(c.args().get(1)) instanceof com.legend.sql.SqlType.Decimal y
                && x.precision() + y.precision() > 18) {
            SqlExpr wide = new SqlExpr.Cast(new SqlExpr.IntLit(1), new com.legend.sql.SqlType.Decimal(38, 0),
                    SqlExpr.Reason.OPERATOR);
            return new SqlExpr.Call(c.fn(), List.of(wide, c.args().get(0), c.args().get(1)));
        }
        return c;
    }

    private static com.legend.sql.SqlType.@com.legend.base.Nullable Decimal decimalOf(SqlExpr e) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() instanceof com.legend.sql.SqlType.Decimal d ? d : null;
    }

    @Override
    protected SqlWriter call(SqlWriter writer, SqlExpr.Call c, int parentPrec) {
        List<SqlExpr> a = c.args();
        // every function, each by name (the dialect program's Phase 1, 2026-10-13: an exhaustive switch, so a new
        // function asks this dialect too)
        return switch (c.fn()) {
            // census J20 (2026-11-18): the one numeric rule, this dialect's full match (AnsiSqlRenderer.isNumeric)
            case IS_NUMERIC -> isNumeric(writer, c.args().get(0), parentPrec);
            // ---- DuckDB's own spellings (the base renderer's until the dialect program's Phase 1, D1, 2026-10-13)
            // ENGINE DOMAIN SEMANTICS (goal #18 dialect gaps, E2E §4.1):
            // the engine's H2 returns NaN for out-of-domain acos/asin;
            // DuckDB THROWS 'Unable to compute acos of 1.1'. Same rows on
            // both backends means guarding the domain and yielding NaN —
            // the engine's answer — not propagating DuckDB's exception.
            case ACOS -> domainGuarded(writer, "acos", a);
            case ASIN -> domainGuarded(writer, "asin", a);
            // within the domain by the statement's own guard: the function alone
            case ACOS_IN_DOMAIN -> writer.function("acos", a);
            case ASIN_IN_DOMAIN -> writer.function("asin", a);
            // now(): DuckDB returns TIMESTAMPTZ; the engine's H2 returns a
            // plain (session-local naive) TIMESTAMP, and DuckDB 1.5 refuses
            // implicit TIMESTAMP_NS<->TZ comparison — cast to the engine's
            // type (session TZ is pinned UTC).
            case NOW -> writer.append("CAST(now() AS TIMESTAMP)");
            // the functions only DuckDB runs (DuckDbSpellings: the engine-H2 text names them too)
            case BIT_NOT -> DuckDbSpellings.bitNot(writer, a);
            case MAP_EMPTY -> DuckDbSpellings.mapEmpty(writer);
            case JSON_MERGE_PATCH -> DuckDbSpellings.jsonMergePatch(writer, a);
            case ENCODE_BASE64 -> DuckDbSpellings.encodeBase64(writer, a);
            case DECODE_BASE64 -> DuckDbSpellings.decodeBase64(writer, a);
            case MAKE_TIMESTAMP -> DuckDbSpellings.makeTimestamp(writer, a);
            case TIME_BUCKET -> DuckDbSpellings.timeBucket(writer, a);
            case FROM_EPOCH_MS -> DuckDbSpellings.fromEpochMs(writer, a);
            case INT_DIVIDE -> DuckDbSpellings.intDivide(writer, a);
            // (unitFn literal, amount, date) — the unit FUNCTION NAME rides
            // as a string literal and renders bare: d + to_years(n).
            case ADD_INTERVAL, ADD_INTERVAL_TEMPORAL -> op(writer, parentPrec, () -> writer.expr(
                            microsecondsOnly(a.get(2), "a date's arithmetic"), 5)
                    .append(" + ").append(DuckDbSpellings.intervalFunction(part(a.get(0)))).append("(").expr(a.get(1), 0)
                    .append(")"));
            // ---- each function as this dialect spells it, by name (the dialect program's Phase 1, D1, 2026-10-13:
            // an exhaustive switch; a spelling several databases share is a named helper of the base)
            // the ANSI operators
            case AND, OR, EQUAL, NOT_EQUAL, LESS, LESS_EQUAL, GREATER, GREATER_EQUAL, PLUS, MINUS ->
                    infix(writer, c, parentPrec);
            case TIMES -> infix(writer, decimalProductWidened(c), parentPrec);
            // the shared spellings this dialect's lanes prove
            case NOT -> notPrefix(writer, c.args(), parentPrec);
            // Pure's divide is a Float division: both operands DOUBLE
            case DIVIDE -> divideAsDoubles(writer, c.args());
            case MOD -> modFloored(writer, c.args());
            case REM -> modTruncated(writer, c.args());
            case NEGATE -> negation(writer, c.args());
            case IS_NULL -> isNullTest(writer, c.args());
            case IS_NOT_NULL -> isNotNullTest(writer, c.args());
            case IN -> inList(writer, c.args(), parentPrec);
            // 64-bit parse (PCT Long.MIN/MAX round-trips)
            case PARSE_INT -> guardedParseInt(writer, c.args().get(0),
                    w -> w.append("regexp_full_match(").expr(c.args().get(0), 0).append(", '[+-]?[0-9]+')"),
                    w -> castAs(w, c.args().get(0), "BIGINT"));
            case CAST_INT, CAST_FLOAT -> rawCast(writer, c, parentPrec);
            // NULL-skipping flat concat (the database's concat skips NULL arguments)
            case CONCAT -> concatFlat(writer, c.args());
            // joinStrings' interleaved concat, never flattened
            case CONCAT_JOIN -> writer.function("concat", c.args());
            // the product's join of a row's cells: CONCAT_WS skips a NULL part with its separator (measured, Phase 3)
            case CONCAT_WS -> writer.function("concat_ws", c.args());
            case PI -> writer.append("pi()");
            case CEILING -> bigintOf(writer, "ceil", c.args());
            case FLOOR -> bigintOf(writer, "floor", c.args());
            case SIGN -> bigintOf(writer, "sign", c.args());
            case XOR -> xorAsAndOr(writer, c.args(), parentPrec);
            case LPAD -> padWithSpaceToInteger(writer, "lpad", c.args());
            case RPAD -> padWithSpaceToInteger(writer, "rpad", c.args());
            case UC_FIRST -> firstCharCased(writer, "upper", c.args(), parentPrec);
            case LC_FIRST -> firstCharCased(writer, "lower", c.args(), parentPrec);
            // the binary collation: this database compares texts by their code points already (measured 2026-11-12,
            // the B2d.3 audit's M4), so the order key is the text as it is
            case BINARY_COLLATE -> writer.expr(c.args().get(0), parentPrec);
            // generateGuid's contract is text: the uuid as VARCHAR
            case GUID -> writer.append("CAST(uuid() AS VARCHAR)");
            // the database's random float in [0, 1), once per row
            case RANDOM -> writer.append("random()");
            case TODAY -> writer.append("current_date");
            case DATE_TRUNC_DAY -> castAs(writer, c.args().get(0), "DATE");
            case DATE_TRUNC -> dateTruncArm(writer, c);
            case CURRENT_USER_FN -> writer.append("current_user");
            case IS_DISTINCT_FROM, NULL_SAFE_NOT_EQUAL, NULL_SAFE_EQUAL -> nullSafe(writer, c);
            // its own list equality (item 3's S4: probed on 1.5.6 to agree with the portable form)
            case SAME_IN_ORDER, SAME_IN_ANY_ORDER -> sameLists(writer, c, "list_sort");
            // parseDate(text): the ISO text as a timestamp
            case PARSE_DATE -> castAs(writer, c.args().get(0), "TIMESTAMP");
            // Pure's divide-with-scale is HALF_UP: plain ROUND (half away from zero)
            case ROUND_HALF_UP -> writer.function("ROUND", c.args());
            // the database's own ROUND over the arguments as given (legend-engine's roundOfTheDatabase, L4)
            case ROUND_RAW, DECIMAL_RAW -> asGiven(writer, c, "ROUND", "DECIMAL");
            case ERROR -> raiseEnvelope(writer, c.args(), "error");
            case DECIMAL_TO_TEXT -> writer.expr(varcharCast(c.args().get(0)), parentPrec);
            case BOOL_TO_TEXT -> castAs(writer, c.args().get(0), "VARCHAR");
            case FLOAT_TO_TEXT -> floatToText(writer, c.args().get(0));
            // a Float's full-precision text: DuckDB's own cast (its shortest digits, which read back)
            case FLOAT_FULL_TEXT -> castAs(writer, c.args().get(0), "VARCHAR");
            case DATETIME_TO_TEXT, DATETIME_CANON_TEXT, CELL_TEXT ->
                    throw expandedFirst(c);
            // the hooks: this dialect's own (or the base's refusal)
            case LIST_FILTER, LIST_TRANSFORM, LIST_CONCAT, LIST_GET, LIST_AT, LIST_POSITION, LIST_ZIP, LIST_DISTINCT,
                 LIST_APPEND, LIST_SUM, LIST_MIN, LIST_MAX, LIST_AVG, LIST_MEDIAN, LIST_MODE, LIST_SORT,
                 LIST_SORT_DESC, LIST_TAIL, LIST_INIT, RANGE_FN, LIST_PRODUCT, LIST_REDUCE, LIST_SLICE, REPEAT_VALUE,
                 LIST_BOOL_AND, LIST_BOOL_OR, LIST_REVERSE, TYPEOF -> listCall(writer, c.fn(), c.args());
            case LIST_EXISTS -> listExists(writer, c.args());
            case LIST_FOR_ALL -> listForAll(writer, c.args());
            case STRUCT_INSERT -> structInsert(writer, c.args());
            case UNNEST -> unnestProjection(writer, c.args());
            case ROUND -> roundHalfEven(writer, c.args());
            case BIT_AND, BIT_OR, BIT_XOR, BIT_SHIFT_LEFT, BIT_SHIFT_RIGHT -> bitOp(writer, c.fn(), c.args());
            case PURE_SPLIT_PART -> splitPartCall(writer, c.args());
            case HASH -> hashSigned(writer, c.args());
            case ALL_DISTINCT -> allDistinct(writer, c.args());
            case TO_VARIANT -> variantConstruct(writer, c.args());
            case VARIANT_ELEMENTS -> variantElements(writer, c.args());
            case VARIANT_GET -> variantGet(writer, c.args());
            // this database's plain spellings: name(args)
            case ABS -> writer.function("abs", c.args());
            case COALESCE -> writer.function("coalesce", c.args());
            case LENGTH -> lengthArm(writer, c);
            case UPPER -> writer.function("upper", c.args());
            case LOWER -> writer.function("lower", c.args());
            case GREATEST -> writer.function("greatest", c.args());
            case LEAST -> writer.function("least", c.args());
            case LIST_FLATTEN -> writer.function("flatten", c.args());
            case SQRT -> writer.function("sqrt", c.args());
            case CBRT -> writer.function("cbrt", c.args());
            case EXP -> writer.function("exp", c.args());
            case LN -> writer.function("ln", c.args());
            case LOG10 -> writer.function("log10", c.args());
            case POW -> writer.function("power", c.args());
            case SIN -> writer.function("sin", c.args());
            case COS -> writer.function("cos", c.args());
            case TAN -> writer.function("tan", c.args());
            case ATAN -> writer.function("atan", c.args());
            case ATAN2 -> writer.function("atan2", c.args());
            case SINH -> writer.function("sinh", c.args());
            case COSH -> writer.function("cosh", c.args());
            case TANH -> writer.function("tanh", c.args());
            case REGEXP_EXTRACT -> writer.function("regexp_extract", c.args());
            case REGEXP_EXTRACT_ALL -> writer.function("regexp_extract_all", c.args());
            case REGEXP_REPLACE -> writer.function("regexp_replace", c.args());
            case REGEXP_FULL_MATCH -> writer.function("regexp_full_match", c.args());
            case MAP_FROM_LISTS -> writer.function("map", c.args());
            case MAP_FROM_ENTRIES -> writer.function("map_from_entries", c.args());
            case MAP_EXTRACT -> writer.function("map_extract", c.args());
            case MAP_KEYS -> writer.function("map_keys", c.args());
            case MAP_VALUES -> writer.function("map_values", c.args());
            case MAP_CONCAT -> writer.function("map_concat", c.args());
            case SUBSTRING, SUBSTRING_AS_GIVEN -> writer.function("substr", c.args());
            case STRPOS -> writer.function("strpos", c.args());
            case STARTS_WITH -> writer.function("starts_with", c.args());
            case ENDS_WITH -> writer.function("ends_with", c.args());
            case MATCHES -> writer.function("regexp_matches", c.args());
            case LEFT -> writer.function("left", c.args());
            case RIGHT -> writer.function("right", c.args());
            case TRIM -> writer.function("trim", c.args());
            case LTRIM -> writer.function("ltrim", c.args());
            case RTRIM -> writer.function("rtrim", c.args());
            case REPLACE -> writer.function("replace", c.args());
            case TRANSLATE -> writer.function("translate", c.args());
            case SPLIT -> writer.function("string_split", c.args());
            case SPLIT_PART -> writer.function("split_part", c.args());
            case REVERSE_STRING -> writer.function("reverse", c.args());
            case ASCII_CODE -> writer.function("ascii", c.args());
            // chr takes a 32-bit code; a computed Integer is a BIGINT here (IQ island, 2026-10-17: CHAR(65 + MOD(id, 26)))
            case CHR -> writer.append("chr(CAST(").expr(c.args().get(0), 0).append(" AS INTEGER))");
            case LEVENSHTEIN -> writer.function("levenshtein", c.args());
            case FORMAT -> writer.function("printf", c.args());
            case MD5 -> writer.function("md5", c.args());
            case SHA1 -> writer.function("sha1", c.args());
            case SHA256 -> writer.function("sha256", c.args());
            case EXTRACT -> writer.append("date_part(").append(stringLit(DuckDbSpellings.datePart(part(a.get(0)))))
                    .append(", ").list(a.subList(1, a.size())).append(")");
            case MAKE_DATE -> writer.function("make_date", c.args());
            case DATE_DIFF -> writer.append("date_diff(").append(stringLit(DuckDbSpellings.datePart(part(a.get(0)))))
                    .append(", ").list(a.subList(1, a.size())).append(")");
            case TIMEZONE -> writer.function("timezone", c.args());
            // a date plus a time of day is the timestamp at it (measured, 1.4.4)
            case DATE_AT_TIME -> op(writer, parentPrec, () -> writer.expr(a.get(0), 5).append(" + ")
                    .expr(a.get(1), 6));
            case EPOCH_SECONDS -> writer.function("epoch", c.args());
            case EPOCH_MS -> writer.function("epoch_ms", c.args());
            // the nanosecond epoch (exact over a TIMESTAMP_NS, measured 1.4.4) and the TIMESTAMP_NS it makes
            case EPOCH_NS -> writer.function("epoch_ns", c.args());
            case FROM_EPOCH_NS -> writer.function("make_timestamp_ns", c.args());
            case FROM_EPOCH_SECONDS -> writer.function("to_timestamp", c.args());
            case DAYNAME -> writer.function("dayname", c.args());
            case MONTHNAME -> writer.function("monthname", c.args());
            case COT -> writer.function("cot", c.args());
            case RADIANS -> writer.function("radians", c.args());
            case DEGREES -> writer.function("degrees", c.args());
            case REPEAT_STR -> writer.function("repeat", c.args());
            case JARO_WINKLER -> writer.function("jaro_winkler_similarity", c.args());
            case LIST_LENGTH -> writer.function("len", c.args());
            case STRFTIME -> strftime(writer, c.args());
            case STRPTIME -> writer.function("strptime", c.args());
            case JSON_TYPE -> writer.function("json_type", c.args());
            case JSON_ARRAY_LENGTH -> writer.function("json_array_length", c.args());
            case JSON_PRETTY -> writer.function("json_pretty", c.args());
        };
    }

    /** The {@code ACOS} and {@code ASIN} arms of {@link #call}: NaN outside the domain, as the engine's H2. */
    private SqlWriter domainGuarded(SqlWriter writer, String fn, List<SqlExpr> a) {
        return writer.append("(CASE WHEN (").expr(a.get(0), 0).append(") BETWEEN -1 AND 1 THEN ").append(fn).append("(")
                .expr(a.get(0), 0).append(") WHEN (").expr(a.get(0), 0).append(") IS NOT NULL THEN 'NaN'::DOUBLE END)");
    }

    /** len(DOUBLE): the corpus spells length() over numeric-typed expressions (engine H2 coerces); DuckDB has no
     *  len(DOUBLE) — stringify the argument first, matching the engine's implicit varchar coercion. */
    private SqlWriter lengthArm(SqlWriter writer, SqlExpr.Call c) {
        return c.args().get(0) instanceof SqlExpr.StringLit
                ? writer.function("length", c.args())
                : writer.append("length(CAST(").expr(c.args().get(0), 0).append(" AS VARCHAR))");
    }

    /** date_trunc('day', ts): DuckDB returns a DATE at day grain and coarser (TIMESTAMP only for hour and finer); the
     *  semantic fact is pure's firstHourOfDay(Date):DateTime — the engine's H2 keeps the TIMESTAMP, so this backend
     *  casts back to it. The coarser parts are the Date-typed heads (firstDayOf*) and stay as they are. */
    private SqlWriter dateTruncArm(SqlWriter writer, SqlExpr.Call c) {
        String spelled = stringLit(DuckDbSpellings.datePart(part(c.args().get(0))));
        if (part(c.args().get(0)) == com.legend.sql.DatePart.DAY) {
            writer.append("CAST(");
            dateTruncDateGrained(writer, c.args(), spelled);
            return writer.append(" AS TIMESTAMP)");
        }
        return dateTruncDateGrained(writer, c.args(), spelled);
    }

    @Override
    protected java.util.List<com.legend.sql.SqlRewriter> passes() {
        // carrier strategies FIRST (base contract), then this dialect's
        // structural rewrites
        // (a statement carries no order it did not ask for, on every road: the corpus replay compares DuckDB's own
        // order since the imitation of H2's scan order the tests' harness once added here was deleted, 2026-11-30, step
        // 8's part B's B9, carried by step 9)
        java.util.List<com.legend.sql.SqlRewriter> ps =
                new java.util.ArrayList<>(java.util.List.of(
                        new CarrierStrategies(CAPS),
                        new QuantileOrder(),
                        new UnqualifyPivotArgs(), new FoldToListReduce(),
                        new CheckedDefectsToLists(),
                        new SubstringClamp(), ConstantKeysAsExpressions.groupByOnly(),
                        // IQ island, 2026-10-17: a LEFT JOIN condition's scalar subquery of the null-supplying side,
                        // which DuckDB cannot plan, filters that side before the join
                        new OuterJoinSubqueryFilters()));
        // a select over one subselect merged into it where the answer is kept: DuckDB plans every level (SelectMerge)
        // a bare name labelled as written; every list operation a function, written in place
        ps.add(new SelectMerge(java.util.function.UnaryOperator.identity(), SelectMerge.IN_PLACE));
        // a chain of levels laid out again, each value once at its lowest level: two words' identical windows one
        // (SelectLayers, 2026-11-04, #169)
        ps.add(new SelectLayers(java.util.function.UnaryOperator.identity()));
        // last of this dialect's passes (StoredReads follows), on the statement root only: a stored Variant
        // column leaving through a star is read as JSON (docs/VARIANT_STORAGE_CENSUS_2026_09_27.md, the 2026-10-12
        // addendum)
        ps.add(new VariantEgress());
        return java.util.List.copyOf(ps);
    }

    /** DDL IDENTIFIER IDENTITY (2026-09-22). Standard SQL folds an unquoted
     * identifier to uppercase — H2 does, and the engine corpus depends on it
     * ({@code createTempTable('tt', ^Column(name='col', …))} reports {@code COL}).
     * DuckDB deviates: it preserves an identifier's spelling as written and
     * matches case-insensitively, quoted or not. So an unquoted identifier is
     * spelled FOLDED here — the same identity on every target, which is the
     * dialect's job — and a declared-quoted name keeps its case, as everywhere.
     * Matching is unaffected (DuckDB compares case-insensitively); only what the
     * database REPORTS as the name changes, to what the standard reports. */
    @Override
    protected String ddlIdentifier(String name, boolean declaredQuoted) {
        return declaredQuoted ? '"' + name + '"' : ident(name.toUpperCase(java.util.Locale.ROOT));
    }

    /** DuckDB's native list carrier: {@code list_aggregate(list,
     * 'name', extras...)} — byte-identical to the pre-R1 emission. */
    @Override
    protected SqlWriter reduceCollection(SqlWriter writer, SqlExpr.ReduceCollection rc) {
        writer.append("list_aggregate(").expr(rc.collection(), 0).append(", '")
                .append(rc.reducer().name().toLowerCase(java.util.Locale.ROOT)).append("'");
        for (SqlExpr x : rc.extras()) {
            writer.append(", ").expr(x, 0);
        }
        return writer.append(")");
    }

    /** DuckDB native membership (byte-identical to the pre-R2 call). */
    @Override
    protected SqlWriter membership(SqlWriter writer, SqlExpr.Membership m) {
        return writer.append("list_contains(").expr(m.collection(), 0).append(", ").expr(m.needle(), 0).append(")");
    }

    // ---- structural capabilities ----

    /**
     * {@inheritDoc} A key that IS one of its select's projections (the same expression; not a column or a literal,
     * short already, and an integer literal is a position) is written by that projection's name: the value written
     * once, in the select list (lean SQL on DuckDB, 2026-12-05: a sort over an extended column wrote the column's whole
     * expression again). DuckDB reads an ORDER BY name as one of the select's aliases before any input column (probed
     * on 1.5.6: {@code SELECT -t.a AS a ... ORDER BY a} orders by {@code -a}; a DISTINCT select's and an aggregate's
     * name too), but it matches the name WITHOUT REGARD TO CASE, a quoted name too, and of two that match it takes the
     * last without a word ({@code SELECT -t.a AS "C", t.c AS c ... ORDER BY "C"} orders by {@code c}: the independent
     * audit of lean SQL on DuckDB, M2, 2026-12-05). So a key is written by name only where that name matches exactly
     * one label the select writes, compared without regard to case ({@link #labelsWritten}); otherwise, or where a
     * label is not known here, by its expression, as on every other database.
     */
    @Override
    protected SqlWriter orderByKeys(SqlWriter writer, SqlSelect s) {
        Labels labels = labelsWritten(s);
        return writer.join(s.orderBy(), ", ", (w, k) -> sortKey(w, byOutputName(s, k, labels)));
    }

    /** The labels a select writes, as DuckDB reads them (a delimited one by its body): its aliases, a column's own
     *  label, a star's columns; and how many per-key names it writes ({@code _pk<n>_<stem>}, the key's place the
     *  runner's, so any name with the per-key prefix may be one of them). */
    private record Labels(List<String> names, int perKey) {
        /** How many of these labels {@code name} matches, as DuckDB matches an ORDER BY name: without regard to case
         *  (Java's folding is at least as wide as DuckDB's, so it errs toward more matches, and the expression). */
        long matching(String name) {
            long same = names.stream().filter(name::equalsIgnoreCase).count();
            return name.regionMatches(true, 0, PER_KEY_PREFIX, 0, PER_KEY_PREFIX.length()) ? same + perKey : same;
        }
    }

    /** {@code s}'s labels ({@link Labels}); null where one is not known here: a star over a source that declares no
     *  columns, a value with no label of lite's (the database's own label is its text). */
    private @com.legend.base.Nullable Labels labelsWritten(SqlSelect s) {
        List<String> names = new java.util.ArrayList<>();
        int perKey = 0;
        for (SqlSelect.Projection p : s.projections()) {
            String implicit = p.alias() == null ? implicitLabel(p) : null;
            if ((p.out() != null && p.out().origin() == com.legend.sql.OutputCol.Origin.PER_KEY)
                    || (p.expr() instanceof SqlExpr.Column c && c.origin() == com.legend.sql.OutputCol.Origin.PER_KEY)) {
                perKey++;
            } else if (p.alias() != null) {
                names.add(labelRead(aliasIdent(p.alias())));
            } else if (implicit != null) {
                names.add(labelRead(implicit));
            } else if (p.expr() instanceof SqlExpr.Column c) {
                names.add(labelRead(columnName(c)));
            } else if (p.expr() instanceof SqlExpr.Star || p.expr() instanceof SqlExpr.StarExcept) {
                List<SqlSelect.Projection> spelled = new java.util.ArrayList<>();
                boolean known = p.expr() instanceof SqlExpr.Star st
                        ? starred(s.from(), st.table(), List.of(), false, spelled)
                        : starred(s.from(), ((SqlExpr.StarExcept) p.expr()).table(),
                                ((SqlExpr.StarExcept) p.expr()).except(), false, spelled);
                if (!known) {
                    return null;
                }
                spelled.forEach(sp -> names.add(labelRead(aliasIdent(java.util.Objects.requireNonNull(sp.alias())))));
            } else {
                return null;
            }
        }
        return new Labels(names, perKey);
    }

    /** A written identifier as DuckDB reads it: a delimited one's body, its doubled quotes single. */
    private String labelRead(String written) {
        String q = String.valueOf(quoteChar());
        return quotedIdentifier(written, quoteChar())
                ? written.substring(1, written.length() - 1).replace(q + q, q) : written;
    }

    /** {@code k} written by the name of the one projection that IS it ({@link #orderByKeys}), else as it is. */
    private SqlSelect.SortKey byOutputName(SqlSelect s, SqlSelect.SortKey k, @com.legend.base.Nullable Labels labels) {
        if (labels == null || k.expr() instanceof SqlExpr.Column || k.expr() instanceof SqlExpr.IntLit
                || k.expr() instanceof SqlExpr.StringLit) {
            return k;
        }
        SqlSelect.Projection only = null;
        for (SqlSelect.Projection p : s.projections()) {
            if (p.expr().equals(k.expr())) {
                if (only != null) {
                    return k;
                }
                only = p;
            }
        }
        if (only == null || only.alias() == null
                || (only.out() != null && only.out().origin() == com.legend.sql.OutputCol.Origin.PER_KEY)) {
            return k;
        }
        SqlExpr.Column byName = SqlExpr.Column.derived(null, only.alias());
        String written = columnRef(byName);
        if (!written.equals(aliasIdent(only.alias())) || labels.matching(labelRead(written)) != 1) {
            return k;
        }
        return new SqlSelect.SortKey(byName, k.ascending(), k.nullOrder(), k.outputName());
    }

    @Override
    protected boolean supportsQualify() {
        return true;
    }

    @Override
    protected SqlWriter appendQualify(SqlWriter writer, SqlSelect s, int depth) {
        return nl(writer, depth).append("QUALIFY ").expr(java.util.Objects.requireNonNull(s.qualify(),
                "appendQualify without a qualify clause"), 0);
    }

    @Override
    protected String asOfJoinClause() {
        return "ASOF LEFT JOIN";
    }

    /** Native PIVOT; DuckDB forbids qualified column refs inside ON/USING. */
    @Override
    protected SqlWriter pivotSource(SqlWriter writer, SqlSource.Pivot p, int depth) {
        writer.append("(PIVOT ");
        source(writer, p.source(), depth);
        // ON columns quote UNCONDITIONALLY (the corpus pins "year" — the
        // usual pivot keys are date-part words DuckDB half-reserves).
        // args arrive pre-unqualified (the UnqualifyPivotArgs pass)
        writer.append(" ON ").join(p.on(), ", ", (w, e) -> {
            if (e instanceof SqlExpr.Column c) {
                w.append(delimited(c.name()));
            } else {
                w.expr(e, 0);
            }
        });
        if (!p.in().isEmpty()) {
            writer.append(" IN (").list(p.in()).append(")");
        }
        // real pure names pivot columns value__|__agg; DuckDB joins value + '_' + alias, so the alias carries the
        // '_|__agg' tail.
        writer.append(" USING ").join(p.usings(), ", ", (w, u) -> reducer(w, u.agg()).append(" AS ")
                .append(ident("_|__" + u.alias())));
        return writer.append(") AS ").append(ident(p.alias()));
    }

    // ---- shared subtrees: computed once ----

    /**
     * A SELECT'S SHARED SUBTREES, EACH COMPUTED ONCE ({@link SharedSubtrees}: which ones, and why -- the desk's option
     * chain 364,053 characters of SQL without it, its tab 9 s to draw in the browser, 2026-10-27). Each is a helper column
     * ({@code __e<i>}) of a select of its own beneath this one: a level for each depth of helpers inside helpers, each
     * level the source's columns and its helpers under the source's own alias, so this select's columns read the source
     * as they did and each shared subtree by its helper's name, its filter on the first level, its star without the
     * helpers ({@code EXCLUDE}). Not DuckDB's lateral aliases (a column read by the name an earlier column of the same
     * select gives it): DuckDB writes the earlier column's expression in where its name is read, so a helper read by
     * helpers costs what the whole tree did, doubling a level -- measured 1.4.4, fourteen levels of a value read twice
     * 2.5 s over 1,000 rows; selects stacked, thirty levels 10 ms over 100,000. Only a select over one source (a table or
     * a subselect: its columns read by its alias), with no grouping, QUALIFY or aggregate outside a window.
     */
    @Override
    protected SqlWriter select(SqlWriter writer, SqlSelect s, int depth) {
        return super.select(writer, sharedOnce(s), depth);
    }

    /** A select's shared subtrees worth a helper: of 50 nodes or more. DuckDB computes a small one twice for less than a
     *  select of its own costs, and a select's text stays as it was but where the compiler wrote a function's body
     *  wherever it is called (the option chain's subtrees, each hundreds of nodes). */
    private static final SharedSubtrees SELECT_SUBTREES = new SharedSubtrees(50);

    /** {@code s} with its shared subtrees each computed once, on the levels beneath it (#select); {@code s} itself where it
     *  has none, or is not a select they can go beneath. */
    private static SqlSelect sharedOnce(SqlSelect s) {
        if (s.projections().isEmpty() || !s.groupBy().isEmpty() || s.having() != null || s.qualify() != null
                || !(s.from() instanceof SqlSource.Table || s.from() instanceof SqlSource.Subselect)
                || s.projections().stream().anyMatch(p -> p.expr() instanceof SqlExpr.StarExcept || aggregates(p.expr()))) {
            return s;
        }
        List<SqlExpr> shared = SELECT_SUBTREES.shared(s.projections().stream().map(SqlSelect.Projection::expr)
                .filter(e -> !(e instanceof SqlExpr.Star)).toList());
        if (shared.isEmpty()) {
            return s;
        }
        String alias = s.from().alias();
        // each helper's level: one above the deepest helper inside it (smallest first: those are named before it)
        java.util.Map<SqlExpr, String> names = new java.util.LinkedHashMap<>();
        java.util.Map<SqlExpr, Integer> levels = new java.util.HashMap<>();
        int deepest = 0;
        for (SqlExpr h : shared) {
            java.util.Set<SqlExpr> inside = SELECT_SUBTREES.within(h);
            int level = 0;
            for (SqlExpr named : names.keySet()) {
                if (inside.contains(named)) {
                    level = Math.max(level, java.util.Objects.requireNonNull(levels.get(named)) + 1);
                }
            }
            names.put(h, "__e" + names.size());
            levels.put(h, level);
            deepest = Math.max(deepest, level);
        }
        // the levels, innermost first: the source's columns and the level's helpers, under the source's alias
        SqlSource from = s.from();
        for (int level = 0; level <= deepest; level++) {
            List<SqlSelect.Projection> ps = new java.util.ArrayList<>();
            ps.add(new SqlSelect.Projection(new SqlExpr.Star(alias), null, null));
            for (var h : names.entrySet()) {
                if (java.util.Objects.requireNonNull(levels.get(h.getKey())) == level) {
                    ps.add(new SqlSelect.Projection(h.getKey().mapChildren(c -> named(c, names, alias)), h.getValue(), null));
                }
            }
            from = new SqlSource.Subselect(new SqlSelect(ps, false, from, level == 0 ? s.where() : null, List.of(), null, null,
                    List.of(), null, null, List.of()), alias, null);
        }
        List<String> helpers = List.copyOf(names.values());
        List<SqlSelect.Projection> top = s.projections().stream().map(p -> p.expr() instanceof SqlExpr.Star star
                ? new SqlSelect.Projection(new SqlExpr.StarExcept(star.table(), helpers), null, null)
                : new SqlSelect.Projection(named(p.expr(), names, alias), p.alias(), p.out())).toList();
        return new SqlSelect(top, s.distinct(), from, null, s.groupBy(), s.having(), s.qualify(), s.orderBy(), s.limit(),
                s.offset(), s.outputs());
    }

    /** Whether {@code e} aggregates rows outside a window: its select's one row is no row a helper is computed on. */
    private static boolean aggregates(SqlExpr e) {
        return switch (e) {
            case com.legend.sql.SqlAgg.Reducer r -> true;
            case SqlExpr.WindowCall w -> false;
            default -> e.children().stream().anyMatch(DuckDb::aggregates);
        };
    }

    /** {@code e} with each subtree a helper computes read by its name, on the source's alias: through the calls, CASEs and
     *  casts a helper may be among, never into a window, an aggregate or a subquery, which read their own rows. */
    private static SqlExpr named(SqlExpr e, java.util.Map<SqlExpr, String> names, String alias) {
        String name = names.get(SharedSubtrees.bare(e));
        if (name != null) {
            return SqlExpr.Column.derived(alias, name);
        }
        return e instanceof SqlExpr.Call || e instanceof SqlExpr.Case || e instanceof SqlExpr.Cast || e instanceof SqlExpr.Group
                ? e.mapChildren(c -> named(c, names, alias)) : e;
    }

    // ---- list idioms: DuckDB is the lambda backend ----

    /** An ordered window's exponential moving average (lite's {@code ema(values, alpha)}): DuckDB has none, so the
     *  window's values as a list, folded in its order -- {@code list_reduce} starts at the first, then
     *  {@code alpha * v + (1 - alpha) * acc}, a null skipped (the fold so far kept), a NaN carried as arithmetic
     *  carries it; a frame of no rows, or of nulls only, is null. The values as doubles: a fold's accumulator is
     *  its list's element type (measured 1.4.4). Every other window call as the base writes it.
     *
     *  <p>A frame from the partition's start folds each row's whole history -- quadratic: 24 s for 100,000 prints
     *  (2026-10-27, DuckDB 1.4.4; the live desk's Stock and News tabs, docs/DUCKDB_LIVE_2026_10_25.md stage A). A
     *  value {@code k} rows back weighs {@code (1 - alpha)^k} of it, so where the values are proven never null the fold
     *  reads only the rows whose weight is at least 2^-64, a double's precision beneath it: {@code ceil(64 ln 2 / -ln(1
     *  - alpha))} rows (421 for an alpha of 0.1), a count the database computes. Measured: 0.3 s for the 100,000, every
     *  row the full fold's to the last place but 16, those within one unit of it. A null among the values would make
     *  those rows fewer values than that, so a column that may be null keeps the whole history; so does an alpha not
     *  spelled, or outside (0, 1). */
    @Override
    protected SqlWriter windowCall(SqlWriter writer, SqlExpr.WindowCall w) {
        if (!(w.fn() instanceof com.legend.sql.SqlAgg.Reducer r) || r.fn() != com.legend.sql.SqlAgg.Fn.EMA) {
            return super.windowCall(writer, w);
        }
        SqlExpr alpha = r.args().get(1);
        com.legend.sql.SqlAgg.Reducer list = new com.legend.sql.SqlAgg.Reducer(com.legend.sql.SqlAgg.Fn.LIST,
                List.of(new SqlExpr.Cast(r.args().get(0), com.legend.sql.SqlType.Scalar.DOUBLE, SqlExpr.Reason.OPERATOR)),
                false, List.of());
        SqlExpr values = new SqlExpr.WindowCall(list, w.partitionBy(), w.orderBy(), w.frame());
        SqlExpr acc = SqlExpr.Column.param("acc", values);
        SqlExpr v = SqlExpr.Column.param("v", values);
        SqlExpr step = new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.IS_NULL, v), acc),
                new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.IS_NULL, acc), v)),
                SqlExpr.Call.of(SqlFn.PLUS, SqlExpr.Call.of(SqlFn.TIMES, alpha, v),
                        SqlExpr.Call.of(SqlFn.TIMES, SqlExpr.Call.of(SqlFn.MINUS, new SqlExpr.FloatLit(1.0), alpha), acc)),
                SqlExpr.Reason.OPERATOR);
        SqlExpr.Lambda fold = new SqlExpr.Lambda(List.of("acc", "v"), step);
        SqlExpr rows = emaRows(r, w.frame());
        if (rows == null) {
            return writer.expr(SqlExpr.Call.of(SqlFn.LIST_REDUCE, values, fold), 0);
        }
        writer.append("list_reduce(");
        reducer(writer, list).append(" OVER (");
        if (!w.partitionBy().isEmpty()) {
            writer.append("PARTITION BY ").list(w.partitionBy()).append(" ");
        }
        writer.append("ORDER BY ").join(w.orderBy(), ", ", this::sortKey).append(" ROWS BETWEEN ").expr(rows, 0)
                .append(" PRECEDING AND ").append(bound(java.util.Objects.requireNonNull(w.frame()).to())).append(")");
        return writer.append(", ").expr(fold, 0).append(")");
    }

    /** The rows an EMA's fold reads back from the current one, where its frame starts at the partition's start and
     *  older rows weigh less than a double holds ({@link #windowCall}): {@code ceil(64 ln 2 / -ln(1 - alpha))}, for
     *  the database to compute; null to read the whole history. */
    private static @com.legend.base.Nullable SqlExpr emaRows(com.legend.sql.SqlAgg.Reducer r,
            SqlExpr.WindowCall.@com.legend.base.Nullable Frame frame) {
        boolean fromStart = frame != null && frame.kind() == SqlExpr.WindowCall.Frame.Kind.ROWS
                && frame.from() instanceof SqlExpr.WindowCall.Frame.Bound.UnboundedPreceding;
        boolean neverNull = r.args().get(0).type() instanceof com.legend.sql.TypeFact.Typed t && !t.nullable();
        boolean spelled = r.args().get(1) instanceof SqlExpr.FloatLit a && a.value() > 0 && a.value() < 1;
        if (!fromStart || !neverNull || !spelled) {
            return null;
        }
        SqlExpr bits = SqlExpr.Call.of(SqlFn.TIMES, new SqlExpr.IntLit(64), SqlExpr.Call.of(SqlFn.LN, new SqlExpr.IntLit(2)));
        SqlExpr perRow = SqlExpr.Call.of(SqlFn.NEGATE,
                SqlExpr.Call.of(SqlFn.LN, SqlExpr.Call.of(SqlFn.MINUS, new SqlExpr.FloatLit(1.0), r.args().get(1))));
        return new SqlExpr.Cast(SqlExpr.Call.of(SqlFn.CEILING, SqlExpr.Call.of(SqlFn.DIVIDE, bits, perRow)),
                com.legend.sql.SqlType.Scalar.BIGINT, SqlExpr.Reason.DIALECT);
    }

    /** {@inheritDoc} A sub-query inside a list's function is refused by name here: DuckDB runs none there ("Binder
     *  Error: subqueries in lambda expressions are not supported", 1.5.6; measured by the equality measure,
     *  2026-11-27: a comparison of two tables or two maps written inside a list's function failed so when the query
     *  ran). What needs a statement of its own -- two tables compared, two maps -- cannot stand inside one. */
    @Override
    protected SqlWriter lambda(SqlWriter writer, SqlExpr.Lambda l) {
        if (holdsASubquery(l.body())) {
            throw new DialectCapability("a value that needs a statement of its own (a comparison of two tables or of"
                    + " two maps, a read of another query) stands inside a list's function, where DuckDB runs no"
                    + " sub-query: write it outside the function");
        }
        return writer.append(l.params().size() == 1 ? l.params().get(0) : "(" + String.join(", ", l.params()) + ")")
                .append(" -> ").expr(l.body(), 0);
    }

    private static boolean holdsASubquery(SqlExpr body) {
        // what DuckDB WRITES of the body: of the "same values" instruction its two list values alone (sameLists);
        // the two sides' rows that ride with it, for the dialects that compare rows, are never written here
        SqlExpr written = new com.legend.sql.SqlRewriter() {
            @Override
            protected SqlExpr expr(SqlExpr x) {
                return x instanceof SqlExpr.Call c && c.args().size() == 4
                        && (c.fn() == SqlFn.SAME_IN_ORDER || c.fn() == SqlFn.SAME_IN_ANY_ORDER)
                        ? new SqlExpr.Call(c.fn(), c.args().subList(0, 2)) : x;
            }

            SqlExpr of(SqlExpr x) {
                return rewriteExpr(x);
            }
        }.of(body);
        boolean[] hit = {false};
        new com.legend.sql.SqlRewriter() {
            @Override
            protected SqlExpr expr(SqlExpr x) {
                if (x instanceof SqlExpr.ScalarSubquery || x instanceof SqlExpr.Exists
                        || x instanceof SqlExpr.InSubquery || x instanceof SqlExpr.Quantified) {
                    hit[0] = true;
                }
                return x;
            }

            void scan(SqlExpr x) {
                rewriteExpr(x);
            }
        }.scan(written);
        return hit[0];
    }


    /** {@inheritDoc} DuckDB keeps the SQL standard's {@code information_schema} (and a {@code pg_catalog}, which no
     *  grid lists): the corpus's catalog-grid tests prove it, the primary keys' {@code key_column_usage} and
     *  {@code table_constraints} pair included (DuckDB 1.4.4, probed 2026-09-05: ordinal positions, quoted names). */
    @Override
    protected SqlWriter catalog(SqlWriter writer, SqlSource.Catalog c) {
        return InformationSchemaCatalog.write(writer, c, this, CATALOG_GRID_TYPES);
    }

    /** {@inheritDoc} DuckDB's own reader over the runner's copy, its path the one {@code ?} (the user's ruling of
     *  2026-11-09): strict -- no detection, the header read and dropped, each column named and text (the INSERT casts
     *  each cell into its column), a record of another width refused ({@code strict_mode}), an empty or quoted empty
     *  cell NULL -- in the declared delimiter and quote, a quote doubled within a quoted cell (Commons CSV's
     *  {@code EXCEL}). A record may be as long as the load admits a file ({@code max_line_size}, the load's size limit:
     *  DuckDB's default, 2 MB, refused a 3 MB record, measured 2026-11-10 on 1.5.6; the limit allocates no buffer of its
     *  size: 200 loads of a small file read at 500 MB and at 2 MB measured alike, 340 ms and 308 ms, the process's peak
     *  resident memory 103 MB and 105 MB, the correctness audit's note, 2026-11-10). Its read buffer ({@code buffer_size})
     *  is the same size, said: left unsaid DuckDB reserves sixteen times the line limit, 7.8 GiB for 500 MB, against its
     *  memory limit (80% of the machine's), and a 7 GB macOS runner refused every load before reading a byte ("could
     *  not allocate block of size 7.8 GiB", PR #95's CI, 2026-11-12); DuckDB refuses a buffer smaller than the line
     *  limit, so the two are equal (measured on 1.5.6 at a 2 GB memory limit: unsaid refused, equal loads). Where its rule is not upstream's (a
     *  blank line skipped, a quote after a space read as quoted, mixed line breaks refused, a record wide by one EMPTY
     *  cell loaded) is a register row (S184), pinned by {@code DataLoadsTest}. A3's one try at refusing that last case
     *  in DuckDB's SQL (one column more, {@code null_padding}, a record check) works only where the file holds no quoted
     *  line break -- DuckDB's parallel reader refuses one under {@code null_padding}, and its serial reader drops a
     *  record whose quote never closes, in silence (measured 2026-11-10) -- so it is the user's to rule (S184). */
    @Override
    public CsvLoad csvLoad(com.legend.sql.SqlDml.LoadCsv load) {
        // its record check's raise a site of the load's one table (phase D's Phase 2, 2026-11-16)
        return collectingSites(() -> csvStatements(load), CsvLoad::withSites);
    }

    private CsvLoad csvStatements(com.legend.sql.SqlDml.LoadCsv load) {
        StringBuilder columns = new StringBuilder();
        for (int i = 0; i < load.columns().size(); i++) {
            columns.append(i == 0 ? "" : ", ").append(stringLit("c" + i)).append(": 'VARCHAR'");
        }
        String delimiter = stringLit(String.valueOf(load.delimiter()));
        String quote = stringLit(String.valueOf(load.quote()));
        return new CsvLoad(java.util.List.of(csvInsertInto(load) + " SELECT * FROM read_csv(?, header = true, delim = "
                + delimiter + ", quote = " + quote + ", escape = " + quote + ", auto_detect = false, strict_mode = true,"
                + " nullstr = '', max_line_size = " + (long) load.sizeLimitMegabytes() * 1024 * 1024 + ", buffer_size = "
                + (long) load.sizeLimitMegabytes() * 1024 * 1024 + ", columns = {" + columns + "})"), java.util.List.of());
    }

    /** {@inheritDoc} DuckDB runs the standard spelling: the test-data generator's sessions prove it (the corpus's
     *  generator tests, ReservedNamesGenerationTest). */
    @Override
    protected SqlWriter tempTableAs(com.legend.sql.SqlDml.CreateTempTableAs ct) {
        return createTemporaryTableAs(ct);
    }

    /** {@inheritDoc} DuckDB runs the standard spelling: every host's copy is made in its own DuckDB (the tab's,
     *  Python's; a snapshot's copy, the final audit's 1(b), 2026-11-12). */
    @Override
    protected SqlWriter tableAs(com.legend.sql.SqlDml.CreateTableAs ct) {
        return createTableAs(ct);
    }

    /** DuckDB's catalog names a column's type as its JDBC driver does, a DECIMAL with its precision and scale
     *  ({@code DECIMAL(10,2)}), whose code is DECIMAL's; each name's code is the driver's (measured 2026-10-16 against
     *  {@code DatabaseMetaData.getColumns}, CatalogGridTest). REAL is FLOAT there. */
    private static final InformationSchemaCatalog.Types CATALOG_GRID_TYPES = new InformationSchemaCatalog.Types(
            "data_type", "CASE WHEN data_type LIKE 'DECIMAL%' THEN 'DECIMAL' ELSE data_type END",
            gridTypeCodes());

    private static java.util.Map<String, InformationSchemaCatalog.TypeCode> gridTypeCodes() {
        java.util.Map<String, InformationSchemaCatalog.TypeCode> m = new java.util.LinkedHashMap<>();
        m.put("INTEGER", InformationSchemaCatalog.TypeCode.INTEGER);
        m.put("VARCHAR", InformationSchemaCatalog.TypeCode.VARCHAR);
        m.put("BIGINT", InformationSchemaCatalog.TypeCode.BIGINT);
        m.put("SMALLINT", InformationSchemaCatalog.TypeCode.SMALLINT);
        m.put("TINYINT", InformationSchemaCatalog.TypeCode.TINYINT);
        m.put("DOUBLE", InformationSchemaCatalog.TypeCode.DOUBLE);
        m.put("FLOAT", InformationSchemaCatalog.TypeCode.FLOAT);
        m.put("DECIMAL", InformationSchemaCatalog.TypeCode.DECIMAL);
        m.put("DATE", InformationSchemaCatalog.TypeCode.DATE);
        m.put("TIMESTAMP", InformationSchemaCatalog.TypeCode.TIMESTAMP);
        m.put("BOOLEAN", InformationSchemaCatalog.TypeCode.BOOLEAN);
        m.put("TIME", InformationSchemaCatalog.TypeCode.TIME);
        m.put("TIMESTAMP WITH TIME ZONE", InformationSchemaCatalog.TypeCode.TIMESTAMP_WITH_TIMEZONE);
        m.put("BLOB", InformationSchemaCatalog.TypeCode.BLOB);
        return m;
    }

    /**
     * {@code file:} reads objects, the file a POINTER bound at the run (L6a, the user's ruling of 2026-11-10: the runner
     * binds the path its admission allows, never written into the statement), its one {@code data} column (the engine's
     * scheme dispatch). A {@code data:} source never reaches here: it is one bound parameter its own
     * {@link #sourceUrl(SqlWriter, SqlSource.SourceUrl)} splits ({@code planner.DataSources}; the JSON pass, 2026-11-11).
     */
    @Override
    protected SqlWriter sourceUrl(SqlWriter writer, String url) {
        if (url.startsWith("file:")) {
            return writer.append("SELECT json AS data FROM read_json_objects(").bind(new RenderedStatement.Bind("",
                    new RenderedStatement.Binding.Source(url))).append(")");
        }
        // a data: source never reaches here (AnsiSqlRenderer.refuseUnread); any other scheme has no reader here
        return super.sourceUrl(writer, url);
    }

    /** {@inheritDoc} The payload bound as one parameter, split by the database (the JSON pass, 2026-11-11: until then
     *  a session table in its {@code temp} schema its load made and its release dropped). */
    @Override
    public SqlSource deliver(SqlDialect.DataPayload payload) {
        return payload.bound();
    }

    /** A {@code data:} payload bound as one parameter, split here (the JSON pass, 2026-11-11, measured on 1.5: 100,000
     *  records in 83 ms): each element its {@code JSON}, a frame's record its place as the array's key (from 0, the
     *  payload's order); an empty array no row. */
    @Override
    protected SqlWriter sourceUrl(SqlWriter writer, SqlSource.SourceUrl u) {
        if (!u.url().startsWith("data:")) {
            return super.sourceUrl(writer, u);
        }
        writer.append("SELECT legend_payload.value AS ").append(aliasIdent(payloadColumn(u).name()));
        if (u.placed()) {
            com.legend.sql.OutputCol place = placeColumn(u);
            writer.append(", CAST(legend_payload.key AS ").append(castTypeName(place.type())).append(") AS ")
                    .append(aliasIdent(place.name()));
        }
        writer.append(" FROM json_each(CAST(");
        return bindPayload(writer, u).append(" AS JSON)) AS legend_payload");
    }

    /** Pure semantics ride the expansion: exists([])=false, forAll([])=true. */
    @Override
    protected SqlWriter listExists(SqlWriter writer, List<SqlExpr> args) {
        return listPredicate(writer, args, "list_bool_or", false);
    }

    @Override
    protected SqlWriter listForAll(SqlWriter writer, List<SqlExpr> args) {
        return listPredicate(writer, args, "list_bool_and", true);
    }

    /** len(list_distinct(x)) = len(x) — no duplicates iff dedup is a
     * no-op; NULL (empty) coalesces to true. */
    @Override
    protected SqlWriter allDistinct(SqlWriter writer, List<SqlExpr> args) {
        return writer.append("coalesce(len(list_distinct(").expr(args.get(0), 0).append(")) = len(")
                .expr(args.get(0), 0).append("), TRUE)");
    }

    private SqlWriter listPredicate(SqlWriter writer, List<SqlExpr> args, String agg, boolean emptyDefault) {
        return writer.append("coalesce(").append(agg).append("(").function("list_transform", args).append("), ")
                .append(boolLit(emptyDefault)).append(")");
    }

    @Override
    protected SqlWriter listCall(SqlWriter writer, SqlFn fnName, List<SqlExpr> args) {
        return switch (fnName) {
            case LIST_FILTER -> writer.function("list_filter", args);
            case LIST_TRANSFORM -> writer.function("list_transform", args);
            case LIST_FLATTEN -> writer.function("flatten", args);
            case LIST_CONCAT -> writer.function("list_concat", args);
            case JSON_MERGE_PATCH -> writer.function("json_merge_patch", args);
            case LIST_GET, LIST_AT -> writer.function("list_extract", args);
            case LIST_POSITION -> writer.function("list_position", args);
            case LIST_ZIP -> writer.function("list_zip", args);
            case LIST_DISTINCT -> writer.function("list_distinct", args);
            case LIST_APPEND -> writer.function("list_append", args);
            case LIST_SUM -> writer.function("list_sum", args);
            case LIST_MIN -> writer.function("list_min", args);
            case LIST_MAX -> writer.function("list_max", args);
            case LIST_AVG -> writer.function("list_avg", args);
            case LIST_MEDIAN -> writer.function("list_median", args);
            case LIST_MODE -> writer.append("list_aggregate(").expr(args.get(0), 0).append(", 'mode')");
            case LIST_PRODUCT -> writer.append("list_aggregate(").expr(args.get(0), 0).append(", 'product')");
            case LIST_REDUCE -> writer.function("list_reduce", args);
            case LIST_SLICE -> writer.function("array_slice", args);
            case LIST_BOOL_AND -> writer.append("list_aggregate(").expr(args.get(0), 0).append(", 'bool_and')");
            case LIST_BOOL_OR -> writer.append("list_aggregate(").expr(args.get(0), 0).append(", 'bool_or')");
            case LIST_REVERSE -> writer.function("list_reverse", args);
            case TYPEOF -> writer.function("typeof", args);
            case LIST_SORT -> writer.function("list_sort", args);
            case LIST_SORT_DESC -> writer.function("list_reverse_sort", args);
            case LIST_TAIL -> writer.expr(args.get(0), 8).append("[2:]");
            case LIST_INIT -> writer.expr(args.get(0), 8).append("[:-2]");
            case RANGE_FN -> writer.function("range", args);
            case REPEAT_VALUE -> writer.append("list_transform(range(").expr(args.get(1), 0).append("), _i -> ")
                    .expr(args.get(0), 0).append(")");
            default -> throw new IllegalStateException("not a list call: " + fnName);
        };
    }

    @Override
    protected SqlWriter hashSigned(SqlWriter writer, List<SqlExpr> a) {
        // hash() is UBIGINT and CAST is range-checked, not
        // bit-reinterpreting: flip the sign bit in unsigned space, then
        // shift down by 2^63 in HUGEINT space — exact two's-complement
        // reinterpretation, bijective, hash evaluated once
        return writer.append("CAST(CAST(xor(").function("hash", a)
                .append(", CAST(9223372036854775808 AS UBIGINT)) AS HUGEINT) - 9223372036854775808 AS BIGINT)");
    }

    @Override
    protected SqlWriter roundHalfEven(SqlWriter writer, List<SqlExpr> a) {
        if (a.size() == 2 && a.get(0).type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() instanceof com.legend.sql.SqlType.Decimal && a.get(1) instanceof SqlExpr.IntLit n
                && n.value() >= 0 && n.value() <= 37) {
            // an exact decimal to a constant scale (IQ island, 2026-10-17, the corpus lane's wide CASTs: ROUND_EVEN of a
            // DECIMAL is a DOUBLE, 1524157887653619.89 came back .84): DuckDB's ROUND of a DECIMAL is exact, half away
            // from zero, so an exact half -- the remainder by the unit half of it -- whose rounding is odd steps back
            // one unit toward zero, to its even neighbour
            java.math.BigDecimal unit = java.math.BigDecimal.ONE.movePointLeft((int) n.value());
            String u = unit.toPlainString();
            String h = unit.divide(java.math.BigDecimal.valueOf(2)).toPlainString();
            String twice = unit.multiply(java.math.BigDecimal.valueOf(2)).toPlainString();
            SqlWriter.Piece x = w -> w.append("(").expr(a.get(0), 0).append(")");
            SqlWriter.Piece rounded = w -> w.append("ROUND(").piece(x).append(", " + n.value() + ")");
            return writer.append("(CASE WHEN abs(").piece(x).append(" % " + u + ") = " + h + " AND ").piece(rounded)
                    .append(" % " + twice + " <> 0 THEN ").piece(rounded).append(" - sign(").piece(x).append(") * "
                            + u + " ELSE ").piece(rounded).append(" END)");
        }
        // round_even is a 2-arg macro — bare round(x) means precision 0.
        return a.size() == 1
                ? writer.append("ROUND_EVEN(").expr(a.get(0), 0).append(", 0)")
                : writer.function("ROUND_EVEN", a);
    }

    @Override
    protected SqlWriter bitOp(SqlWriter writer, SqlFn fnName, List<SqlExpr> a) {
        return switch (fnName) {
            case BIT_AND -> writer.append("(").expr(a.get(0), 6).append(" & ").expr(a.get(1), 6).append(")");
            case BIT_OR -> writer.append("(").expr(a.get(0), 6).append(" | ").expr(a.get(1), 6).append(")");
            case BIT_XOR -> writer.function("xor", a);
            case BIT_SHIFT_LEFT -> writer.append("(").expr(a.get(0), 6).append(" << ").expr(a.get(1), 6).append(")");
            case BIT_SHIFT_RIGHT -> writer.append("(").expr(a.get(0), 6).append(" >> ").expr(a.get(1), 6).append(")");
            default -> throw new IllegalStateException("not a bit op: " + fnName);
        };
    }

    @Override
    protected SqlWriter variantConstruct(SqlWriter writer, List<SqlExpr> a) {
        // a stored Variant column is read as it is: to_json converts either storage once
        if (a.size() == 1 && storedVariant(a.get(0))) {
            writer.append("to_json(");
            return navigated(writer, a.get(0)).append(")");
        }
        return writer.function("to_json", a);
    }

    /** A list's elements with their places: the standard's {@code UNNEST(xs) WITH ORDINALITY}, 1-based (DuckDB 1.5.4
     *  and later, every runtime's; measured on 1.5.6; 2026-12-10, C3). */
    @Override
    protected SqlWriter listElementsSource(SqlWriter writer, com.legend.sql.SqlSource.ListElements le) {
        return unnestWithOrdinality(writer, le, w -> w.expr(le.list(), 0));
    }

    /** DuckDB explodes select-list unnest into rows — placement idiom. */
    @Override
    protected SqlWriter unnestProjection(SqlWriter writer, List<SqlExpr> args) {
        return writer.function("UNNEST", args);
    }

    @Override
    protected SqlWriter arrayLit(SqlWriter writer, List<SqlExpr> elements) {
        return writer.append("[").list(elements).append("]");
    }

    @Override
    protected SqlWriter structLit(SqlWriter writer, SqlExpr.StructLit s) {
        // stringLit, not raw interpolation: a Pure property name may carry
        // quotes ('quoted name' declarations) — C2.1 injection surface
        return writer.append("{").join(s.fields(), ", ", (w, f) -> structFieldValue(w.append(stringLit(f.name()))
                .append(": "), f)).append("}");
    }

    /** A NULL-valued field spells its builder-DECLARED slot type (the
     * {@link SqlExpr.StructLit.Field#declared} half the IR types by —
     * SqlTyping's declared-slot arm): DuckDB otherwise infers the
     * "NULL" type for the slot and two instances of ONE class stop
     * unifying (list_reduce accumulator vs reducer struct — the fold
     * family's {@code VARCHAR[] -> "NULL"} cast wall). */
    private SqlWriter structFieldValue(SqlWriter writer, SqlExpr.StructLit.Field f) {
        // a value built of literals under a BIGINT-declared slot spells the slot's type too: DuckDB types a bare
        // literal by its magnitude (INT32 below 2^31), arithmetic of such literals and the struct's field with it,
        // and arithmetic over the field then overflows at 32 bits (3,661 seconds times a billion, the Cypher
        // island's duration leg, measured 1.4.4); a column's own type and a cast's stand
        return f.declared() != null
                && (f.value().type() instanceof com.legend.sql.TypeFact.Bottom
                        || f.declared() == com.legend.sql.SqlType.Scalar.BIGINT
                                && !(f.value() instanceof SqlExpr.Column) && !(f.value() instanceof SqlExpr.Cast))
                ? writer.append("CAST(").expr(f.value(), 0).append(" AS ").append(castTypeName(f.declared()))
                        .append(")")
                : writer.expr(f.value(), 0);
    }

    @Override
    protected SqlWriter structGet(SqlWriter writer, SqlExpr.StructGet g) {
        // a POSITIONAL field (list_zip yields unnamed structs): the
        // 1-based index, never a quoted name
        return writer.append("struct_extract(").expr(g.source(), 0).append(", ")
                .append(g.field().chars().allMatch(Character::isDigit) ? g.field() : stringLit(g.field())).append(")");
    }

    // ---- variant (JSON) idioms ----

    @Override
    protected SqlWriter variantGet(SqlWriter writer, List<SqlExpr> args) {
        // Parenthesized ALWAYS: DuckDB's lambda arrow and the JSON arrow
        // collide inside list lambdas (i -> i -> 'k' fails to parse). An
        // INTEGER key takes the arrow too, never a subscript: on JSON the two
        // agree (0-based, -1 the last, past the end NULL), but a native LIST's
        // subscript is 1-based -- (xs)[1] is the FIRST element there, the
        // second in JSON (docs/VARIANT_STORAGE_CENSUS_2026_09_27.md, D1).
        writer.append("(");
        return navigated(writer, args.get(0)).append(" -> ").expr(args.get(1), 8).append(")");
    }

    /**
     * A STORED Variant column may hold DuckDB JSON or a native STRUCT/LIST/MAP
     * (docs/VARIANT_STORAGE_CENSUS_2026_09_27.md). Navigation reads either as it is (it casts to
     * JSON itself); a whole value used as-is -- projected, grouped, sorted, compared -- is read as
     * JSON ({@code CAST(col AS JSON)}), so every storage answers alike.
     */
    private static boolean storedVariant(SqlExpr e) {
        return e instanceof SqlExpr.Column c
                && (c.origin() == com.legend.sql.OutputCol.Origin.PHYSICAL
                        || c.origin() == com.legend.sql.OutputCol.Origin.PHYSICAL_QUOTED)
                && c.type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() == com.legend.sql.SqlType.Scalar.JSON;
    }

    /** The operand of a navigation: a stored Variant column as it is. */
    private SqlWriter navigated(SqlWriter writer, SqlExpr e) {
        return storedVariant(e) ? writer.append(super.columnRef((SqlExpr.Column) e)) : writer.expr(e, 7);
    }

    @Override
    protected String columnRef(SqlExpr.Column c) {
        String ref = super.columnRef(c);
        // CAST AS JSON, not to_json: it passes JSON through untouched, parses JSON text held in
        // a VARCHAR (to_json would quote it as a string), and turns a STRUCT/LIST/MAP into the
        // same JSON to_json would
        return storedVariant(c) ? "CAST(" + ref + " AS JSON)" : ref;
    }

    @Override
    protected @com.legend.base.Nullable String implicitLabel(com.legend.sql.SqlSelect.Projection p) {
        return storedVariant(p.expr()) ? aliasIdent(((SqlExpr.Column) p.expr()).name()) : super.implicitLabel(p);
    }

    /**
     * A Variant's elements (toMany(@Variant)): an array's, a JSON null element kept as JSON's null -- a cast of the
     * ARRAY to JSON[] makes it SQL's NULL, which a list reads as no element (2026-10-12, the #SQL{}# line:
     * jsonb_array_elements and an array's length disagreed with Postgres's); NULL for SQL's NULL or JSON's null; any
     * other value is the error Pure's toMany raises (PCT testToManyFromNonArray), as the cast's was. The wildcard's
     * list is spelled {@code CAST(json_extract(.., '$[*]') AS JSON[])} (2026-10-17, docs/CYPHER_STUDY_2026_10_15.md
     * §12.62): DuckDB's binder types {@code json_extract}'s wildcard over a constant NULL input as JSON, not a list,
     * and {@code list_transform} over the CASE then fails to bind; the cast of a list to its own type is the
     * identity, and the Cypher island's typed null Variant ({@code CAST(NULL AS JSON)}, a class lacking a property
     * typed two ways) is such a constant.
     *
     * <p>A value that holds a check of its own ({@link #holdsACheck}) is written ONCE (lean SQL on DuckDB, 2026-12-05,
     * docs/records/pct-duckdb-2026-12-05/LEAN-SQL-DUCKDB.md): the check reads its value five times, so writing a
     * nested {@code toMany(@Variant)} in each place made the TEXT five times larger per level (two levels: 2,210
     * characters). It is bound as the one element of a list and read by the lambda's name
     * ({@code list_extract(list_transform([v], __vj -> ...), 1)}): a lambda reads no row, so the bound value may be a
     * lateral's or a nested check's, and the answer, its type ({@code JSON[]}) and the raised text are the five-fold
     * form's (probed on DuckDB 1.5.6 against it: arrays, nested arrays, JSON null, SQL NULL, an empty array, an object
     * and a number raising, over a lateral's column). A nested check stands in the list, outside the lambda's body, so
     * the one name never shadows itself. Every other value -- a column, a navigation, a cast, a stored read -- is
     * written in each place, as before: DuckDB evaluates the repeated value once, so the five-fold form runs as fast
     * as over a bare column, and the list and the lambda cost each row about 30-57% more (the independent audit of
     * lean SQL on DuckDB, S1, and its re-audit, SF1, 2026-12-05: 2M rows on 1.5.6).
     */
    @Override
    protected SqlWriter variantElements(SqlWriter writer, List<SqlExpr> args) {
        SqlExpr v = args.get(0);
        if (v instanceof SqlExpr.Call inner && inner.fn() == SqlFn.VARIANT_ELEMENTS) {
            // the elements of a Variant's elements ($v->toMany(@Variant)->flatten(~c), whose flatten takes the
            // elements of its input): the inner is a JSON[] or NULL, which as JSON is an array or NULL, whose elements
            // are the same list -- the check written once (lean SQL on DuckDB, 2026-12-05)
            return writer.expr(inner, 0);
        }
        SqlWriter.Piece json = w -> {
            if (v instanceof SqlExpr.Cast c && c.target() == com.legend.sql.SqlType.Scalar.JSON) {
                // a value cast to JSON already: CAST AS JSON passes JSON through untouched, so a second is the same
                w.expr(v, 0);
            } else {
                w.append("CAST(");
                if (storedVariant(v)) {
                    navigated(w, v);
                } else {
                    w.expr(v, 0);
                }
                w.append(" AS JSON)");
            }
        };
        if (!holdsACheck(v)) {
            return writer.append("(CASE WHEN json_type(").piece(json).append(") = 'ARRAY' THEN CAST(json_extract(")
                    .piece(json).append(", '$[*]') AS JSON[]) WHEN ").piece(json).append(" IS NULL OR json_type(")
                    .piece(json).append(") = 'NULL' THEN NULL ELSE error('Expect variant that contains an ''ARRAY'',")
                    .append(" but got ''' || json_type(").piece(json).append(") || '''') END)");
        }
        return writer.append("list_extract(list_transform([").piece(json)
                .append("], __vj -> CASE WHEN json_type(__vj) = 'ARRAY' THEN CAST(json_extract(__vj,")
                .append(" '$[*]') AS JSON[]) WHEN __vj IS NULL OR json_type(__vj) = 'NULL' THEN NULL ELSE")
                .append(" error('Expect variant that contains an ''ARRAY'', but got ''' || json_type(__vj) || '''')")
                .append(" END), 1)");
    }

    /** Whether {@code e} holds a {@code toMany(@Variant)} check anywhere in its tree, through the one structural
     *  contract every walker shares ({@link SqlExpr#children}): the one value {@link #variantElements} binds once. */
    private static boolean holdsACheck(SqlExpr e) {
        if (e instanceof SqlExpr.Call c && c.fn() == SqlFn.VARIANT_ELEMENTS) {
            return true;
        }
        for (SqlExpr k : e.children()) {
            if (holdsACheck(k)) {
                return true;
            }
        }
        return false;
    }

    @Override
    protected SqlWriter structInsert(SqlWriter writer, List<SqlExpr> args) {
        String name = ((SqlExpr.StringLit) args.get(1)).value();
        return writer.append("struct_insert(").expr(args.get(0), 0).append(", \"").append(name.replace("\"", "\"\""))
                .append("\" := ").expr(args.get(2), 0).append(")");
    }

    /** {@inheritDoc} A literal only: a TIMESTAMP literal is microseconds, a nanosecond one makes its assert a
     *  nanosecond one (VerdictSql.nanos); any other value DuckDB types as a date-time may be a {@code TIMESTAMP_NS} its
     *  type does not say (a column of one, a nanosecond adjust), read by {@link #variantAwareCast}. */
    @Override
    protected boolean judgesAsHeld(SqlExpr.Cast c) {
        return c.reason() == SqlExpr.Reason.JUDGE && c.value() instanceof SqlExpr.TimestampLit && super.judgesAsHeld(c);
    }

    /** The days DuckDB's {@code TIMESTAMP_NS} holds, whole (measured on 1.5.6, 2026-11-22: 1677-09-22 00:00 and
     *  2262-04-10 23:59:59.999999 convert; 1677-09-21 00:12:44 and 2262-04-11 23:47:16.854776 do not). */
    private static final String FIRST_NANOS_DAY = "1677-09-22";
    private static final String DAY_PAST_NANOS = "2262-04-11";

    /**
     * A scalar cast whose value is a variant ACCESS extracts TEXT first
     * ({@code ->>} strips JSON quoting) — the swap lives HERE, in rendering,
     * not in the IR.
     */
    /** A Float literal as DuckDB's double: the double itself, its exponent form, which DuckDB reads correctly rounded
     *  (its DECIMAL-to-DOUBLE cast is not: B3 step 1b, 2026-11-24); a negative one bare, as every negative literal is
     *  written, a negation before it parenthesizing it ({@link #writesLeadingMinus}). */
    @Override
    protected SqlWriter.Piece floatLiteralAsDouble(SqlExpr.FloatLit f) {
        String d = doubleLiteral(f.value());
        return w -> w.append(d);
    }

    /** A Float literal cast to DOUBLE is written bare here ({@link #floatLiteralAsDouble}): a negative one starts with
     *  a minus. */
    @Override
    protected boolean writesLeadingMinus(SqlExpr x) {
        if (x instanceof SqlExpr.Cast c && c.target() == com.legend.sql.SqlType.Scalar.DOUBLE
                && c.value() instanceof SqlExpr.FloatLit f && Double.isFinite(f.value())) {
            return Math.copySign(1.0, f.value()) < 0;
        }
        return super.writesLeadingMinus(x);
    }

    @Override
    protected SqlWriter variantAwareCast(SqlWriter writer, SqlExpr.Cast c) {
        if (c.target() == com.legend.sql.SqlType.Scalar.TIMESTAMP && c.reason() == SqlExpr.Reason.JUDGE) {
            // the judge's instant, to the microsecond (register S399; S181, the user's rule of 2026-11-22): a value
            // DuckDB types as a date-time is compared as it holds it (judgesAsHeld); one written as its text is read
            // as DuckDB's TIMESTAMP, which holds microseconds and every year, a text with a nonzero digit past the
            // sixth refused, never cut (an assert whose values carry nanoseconds is read to the nanosecond, below)
            SqlExpr v = c.value();
            if (v.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() == com.legend.sql.SqlType.Scalar.TIMESTAMP) {
                // a value DuckDB types as a date-time: read as its TIMESTAMP, every year, a nanosecond one with a digit
                // past the sixth refused by name (the precision audit's H3, 2026-11-22: compared as held, DuckDB
                // promoted the other value to TIMESTAMP_NS and refused a year past 2262 with its own conversion error)
                return writer.append("(CASE WHEN ").expr(v, 4).append(" IS NULL THEN NULL WHEN CAST(").expr(v, 0)
                        .append(" AS TIMESTAMP) <> ").expr(v, 4).append(" THEN ").piece(judgedRaise(6))
                        .append(" ELSE CAST(").expr(v, 0).append(" AS TIMESTAMP) END)");
            }
            return judgedText(writer, v, 6, w -> w.append("regexp_matches(").expr(v, 0).append(", '" + digitPast(6)
                    + "')"), w -> w.append("CAST(").expr(v, 0).append(" AS TIMESTAMP)"));
        }
        if (c.target() == com.legend.sql.SqlType.Scalar.TIMESTAMP && c.reason() == SqlExpr.Reason.JUDGE_NANOS) {
            // the judge's instant, to the nanosecond, where an assert's values carry nanoseconds (register S399; S181,
            // the user's rule of 2026-11-22: "do nanoseconds typed for whatever range allows, refuse if out of
            // range"): DuckDB's TIMESTAMP_NS, typed, every digit; a value outside the days it holds refused by name
            // (its range checked as a TIMESTAMP, which holds every year: a cast outside it is a conversion error), a
            // text with a nonzero digit past the ninth too (the cast would cut it)
            SqlExpr v = c.value();
            boolean typed = v.type() instanceof com.legend.sql.TypeFact.Typed t
                    && t.type() == com.legend.sql.SqlType.Scalar.TIMESTAMP;
            SqlWriter.Piece micros = typed ? w -> w.expr(v, 0) : w -> w.append("CAST(").expr(v, 0).append(" AS TIMESTAMP)");
            writer.append("(CASE WHEN ").expr(v, 4).append(" IS NULL THEN NULL WHEN ");
            if (!typed) {
                writer.append("regexp_matches(").expr(v, 0).append(", '" + digitPast(9) + "') THEN ")
                        .piece(judgedRaise(9)).append(" WHEN ");
            }
            return writer.piece(micros).append(" < TIMESTAMP '" + FIRST_NANOS_DAY + "' OR ").piece(micros)
                    .append(" >= TIMESTAMP '" + DAY_PAST_NANOS + "' THEN ")
                    .piece(judgedRangeRaise(FIRST_NANOS_DAY, "2262-04-10")).append(" ELSE CAST(").expr(v, 0)
                    .append(" AS TIMESTAMP_NS) END)");
        }
        if (c.target() == com.legend.sql.SqlType.Scalar.TIMESTAMP) {
            microsecondsOnly(c.value(), "a cast to its TIMESTAMP");
        }
        if (!(c.target() instanceof com.legend.sql.SqlType.Array)
                && c.value() instanceof SqlExpr.Call call && call.fn() == SqlFn.VARIANT_GET) {
            writer.append("CAST((");
            return navigated(writer, call.args().get(0)).append(" ->> ").expr(call.args().get(1), 8).append(") AS ")
                    .append(castTypeName(c.target())).append(")");
        }
        // to/toMany of a whole stored Variant: a cast reads either storage as it is (a native
        // LIST casts to BIGINT[] directly) -- except to TEXT, where a native value would print in
        // DuckDB's own syntax ({'sku': ABC}); that one reads it as JSON first
        if (storedVariant(c.value()) && c.target() != com.legend.sql.SqlType.Scalar.VARCHAR
                && c.target() != com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT
                && c.target() != com.legend.sql.SqlType.Scalar.DECIMAL_TEXT) {
            writer.append("CAST(");
            return navigated(writer, c.value()).append(" AS ").append(castTypeName(c.target())).append(")");
        }
        // a Float parsed from text (parseFloat): DuckDB's CAST accepts forms legend-pure raises on ('+-1' read -1,
        // '1_000' 1000, 'nan' and 'inf' in any case; measured, 87 shapes); the text is held to legend-pure's grammar
        // as its compiled mode reads it (Double.valueOf: trimmed, NaN and Infinity as spelled, one trailing f accepted
        // and stripped, one rule on every database), any other raising
        // TEXT_NOT_FLOAT (the orchestrator's ruling, 2026-11-16: the guard applies wherever a database accepts an
        // invalid form; Phase 8)
        if (c.target() == com.legend.sql.SqlType.Scalar.DOUBLE && c.reason() == SqlExpr.Reason.USER
                && c.value().type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() == com.legend.sql.SqlType.Scalar.VARCHAR) {
            SqlExpr v = c.value();
            return writer.append("(CASE WHEN ").expr(v, 4).append(" IS NULL THEN NULL WHEN regexp_full_match(")
                    .expr(v, 0).append(", '\\s*[+-]?(NaN|Infinity|(\\d+\\.?\\d*|\\.\\d+)([eE][+-]?\\d+)?[fF]?)\\s*')")
                    .append(" THEN CAST(regexp_replace(").expr(v, 0).append(", '[fF]\\s*$', '') AS DOUBLE) ELSE ")
                    .expr(SqlExpr.Call.of(SqlFn.ERROR, new SqlExpr.RaiseText(com.legend.sql.RaiseKind.TEXT_NOT_FLOAT,
                            List.of(v))), 0)
                    .append(" END)");
        }
        if (c.target() == com.legend.sql.SqlType.Scalar.DOUBLE && c.value() instanceof SqlExpr.FloatLit f
                && Double.isFinite(f.value())) {
            // a Float literal cast to DOUBLE is written as the double itself, its exponent form, which DuckDB reads as
            // a DOUBLE, correctly rounded: DuckDB's DECIMAL-to-DOUBLE cast is not (CAST(0.09531017980432493 AS DOUBLE)
            // is 0.09531017980432492, one unit in the last place below the literal's double; measured on DuckDB 1.5.6,
            // B3 step 1b, 2026-11-24 -- an assert's expected Float on the compatibility route, whose literal is written
            // as a decimal, compared one ULP off the database's own ln). The value the literal names, nothing computed.
            return writer.piece(floatLiteralAsDouble(f));
        }
        return super.variantAwareCast(writer, c);
    }

    /** splitPart over the list encoding: list_extract(list_filter(string_split(s, t),
     *  x -> x <> ''), p) — a list index past the end is NULL. */
    @Override
    protected SqlWriter splitPartCall(SqlWriter writer, List<SqlExpr> a) {
        SqlExpr parts = SqlExpr.Call.of(SqlFn.SPLIT, a.get(0), a.get(1));
        SqlExpr nonEmpty = SqlExpr.Call.of(SqlFn.LIST_FILTER, parts,
                new SqlExpr.Lambda(List.of("x"),
                        SqlExpr.Call.of(SqlFn.NOT_EQUAL,
                                SqlExpr.Column.param("x", parts),
                                new SqlExpr.StringLit(""))));
        return writer.expr(SqlExpr.Call.of(SqlFn.LIST_GET, nonEmpty, a.get(2)), 0);
    }

    /** {@inheritDoc} Its JSON_TYPE answers DuckDB's names (its own json_type). */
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

    /** {@inheritDoc} A DATE is {@code DATE}; no other type's name is compared. */
    @Override
    protected String typeofName(com.legend.sql.SqlType.Scalar type) {
        if (type == com.legend.sql.SqlType.Scalar.DATE) {
            return "DATE";
        }
        throw new DialectCapability("a TYPEOF compared with " + type + "'s name reached DuckDB");
    }

    // the probe plan's facts (2026-10-20): measured 2026-10-20: 70,000 columns answered, no limit met; setTransactionIsolation refused, every transaction a snapshot
    /** None: DuckDB aborts a transaction on a run-time error and has NO savepoint (measured on 1.5.6, the
     *  test-is-the-product plan's M3a: {@code SAVEPOINT} is a parser error, the JDBC call unsupported), so a fused
     *  verdict statement it rejects inside a transaction cannot fall back to the verdicts' own wrappers -- a named
     *  limit (M3a counted 0 such rejections in the corpora). */
    @Override
    public @com.legend.base.Nullable Savepoint failureSavepoint() {
        return null;
    }

    @Override
    public KeysSnapshot keysSnapshot() {
        return KeysSnapshot.TRANSACTION;
    }

    @Override
    public @com.legend.base.Nullable Integer resultColumnLimit() {
        return null;
    }

    /** {@inheritDoc} Measured on DuckDB 1.4 (2026-10-18, the writes' leg 2): the standard spellings, an alias written with
     *  {@code AS}; each statement atomic on an error (a key or NOT NULL violation leaves the table as it was). */
    @Override
    protected SqlWriter insertSelect(com.legend.sql.SqlDml.InsertSelect is) {
        return standardInsertSelect(is);
    }

    @Override
    protected SqlWriter update(com.legend.sql.SqlDml.Update u) {
        return standardUpdate(u);
    }

    @Override
    protected SqlWriter deleteWhere(com.legend.sql.SqlDml.DeleteWhere dw) {
        return standardDeleteWhere(dw);
    }

    @Override
    protected SqlWriter merge(com.legend.sql.SqlDml.Merge m) {
        return standardMerge(m);
    }

    /** {@inheritDoc} {@code to_json(value)} (the seam program's S3c, 2026-10-30). */
    @Override
    protected SqlWriter variantOf(SqlWriter writer, SqlWriter.Piece value) {
        return writer.append("to_json(").piece(value).append(")");
    }

    /** {@inheritDoc} A list literal, {@code [c1, c2, ...]} (the seam program's S3c, 2026-10-30). */
    @Override
    protected SqlWriter arrayOfCells(SqlWriter writer, SqlWriter.Piece cell) {
        return writer.append("[").region("", ", ", null, cell).append("]");
    }

    /** {@inheritDoc} Measured on DuckDB 1.5.6.0 (the seam program's S3c, 2026-10-30). */
    @Override
    protected boolean writesGridReports() {
        return true;
    }

    /** {@inheritDoc} {@code printf}'s six decimals, trimmed; its {@code nan} and {@code inf} by Pure's names (measured on 1.5, 2026-11-15).
     *  A NaN has no sign in Pure, but {@code printf} writes the one its bits carry, and 0/0 sets it on x86 and not on
     *  ARM: {@code -nan} and {@code nan} are both {@code NaN}, so the text is the same on every machine (the edge cases'
     *  net on macOS, 2026-11-30, G10; the user's word for the nine characters a site, "Approve both"). */
    @Override
    @SpellingArm
    protected SqlWriter floatToText(SqlWriter writer, SqlExpr x) {
        writer.append("replace(regexp_replace(");
        trimmedSix(writer, "rtrim", w -> w.append("printf('%.6f', ").expr(asDouble(x), 0).append(")"));
        return writer.append(", '-?nan', 'NaN'), 'inf', 'Infinity')");
    }

}
