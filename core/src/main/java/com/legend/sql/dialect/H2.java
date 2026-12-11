// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;

import java.util.List;
import java.util.Set;

/**
 * The H2 EXECUTION dialect (H2_BACKEND.md §12 step 8) — a sibling of
 * {@link DuckDb} extending {@link AnsiSqlRenderer} (legend-engine's
 * golden-text printer, which extended it, went with that text: A2 of the
 * compatibility program, 2026-11-19, CP-4). This dialect's contract is
 * EXECUTABLE SQL for lite's ONE H2, 2.5.252 (the user, 2026-11-05: "I want latest version of H2"; until then core
 * and the corpus ran 2.1.214, legend-engine's own and patched, and PCT's lane 2.4.240 through a second dialect,
 * {@code H2Modern}, chosen by the connected server's version; register S141): every spelling here was probed against
 * the real jar or read from its function catalog; anything H2 cannot express inherits the base renderer's LOUD walls
 * and graduates into the declared-gap registry (§9), never a silent wrong answer.
 *
 * <p>Capability notes (probed, see the doc's verification addendum):
 * native QUALIFY; NO correlated table-function arguments (LATERAL absent — the collection-carrier family walls);
 * typed-JSON navigation ({@code (j)."field"}, the key quoted -- an unquoted identifier upcases and silently misses --
 * and {@code (j)[i]}, ONE-BASED where the IR is zero-based), over typed JSON only (the JSON_ARRAY / JSON_ARRAYAGG /
 * JSON_OBJECT carriers and JSON columns; a CAST from VARCHAR is not), where legend-engine's 2.1.214 uses a Java
 * function inside the database, a route this dialect bans.
 */
public class H2 extends AnsiSqlRenderer {

    @Override
    protected String product() {
        return "H2";
    }

    /** The words H2 2.x reserves that legend-engine's own H2 session frees ({@code NON_KEYWORDS}: H2Manager's list,
     *  4.145.0), so a golden replayed here reads as it did in the engine's run. A session's setting, which commits no
     *  transaction: H2's session statement ({@link #sessionSetup}). */
    public static final String NON_KEYWORDS = "ANY,ASYMMETRIC,AUTHORIZATION,CAST,CURRENT_PATH,CURRENT_ROLE,DAY,DEFAULT,"
            + "ELSE,END,HOUR,KEY,MINUTE,MONTH,SECOND,SESSION_USER,SET,SOME,SYMMETRIC,SYSTEM_USER,TO,UESCAPE,USER,VALUE,"
            + "WHEN,YEAR,OVER";

    /** H2's session statement: the engine's non-keywords, set on every connection (a session's setting; measured on
     *  2.5.252: it commits no open transaction). */
    public static final List<String> SESSION_SETUP = List.of("SET NON_KEYWORDS " + NON_KEYWORDS);

    /** THE PRODUCT'S H2 SETTINGS (the audit's J22, RULED by the user 2026-11-17): H2's own defaults, declared
     *  ({@code MODE=REGULAR}, {@code DEFAULT_NULL_ORDERING=LOW}: what a bare 2.5.252 database answers, measured); the
     *  null placement is written on every sort key ({@code AnsiSqlRenderer.sortKey}), as on every other database. A
     *  database's settings are its connection's data (the one-edition program's L6, 2026-12-03, census C03: until then
     *  a two-form kind, {@code DatabaseSettingsForm}, whose two forms were {@code ProductDatabaseSettings} and the
     *  edge's {@code EngineDatabaseSettings}; legend-engine's are the data its door's H2 is made with,
     *  {@code edge.PureText.dialect}). */
    public static final List<Setting> PRODUCT_SETTINGS = List.of(new Setting("MODE", "REGULAR"),
            new Setting("DEFAULT_NULL_ORDERING", "LOW"));

    /** {@code required} with the statement answering each of them the database does NOT have, as one text
     *  ({@code NAME=VALUE}, by name; {@code NAME=(not reported)} for one it does not report at all): none where it has
     *  them all. The required settings are the statement's own rows, each joined to what the database reports (the C
     *  final audit's J4, 2026-11-12: until then a setting the database did not report answered no row, so it passed).
     *  Measured on 2.5.252: a bare database answers {@code DEFAULT_NULL_ORDERING=LOW} and {@code MODE=REGULAR}, a name
     *  it does not have {@code (not reported)}. */
    public static DatabaseSettings settings(List<Setting> required) {
        StringBuilder sql = new StringBuilder("SELECT R.SETTING || '=' || COALESCE(S.SETTING_VALUE, '(not reported)')"
                + " FROM (VALUES ");
        for (int i = 0; i < required.size(); i++) {
            sql.append(i > 0 ? ", " : "").append("('").append(required.get(i).name()).append("', '")
                    .append(required.get(i).value()).append("')");
        }
        return new DatabaseSettings(required, sql.append(") AS R(SETTING, REQUIRED) LEFT JOIN INFORMATION_SCHEMA.SETTINGS"
                + " S ON S.SETTING_NAME = R.SETTING WHERE S.SETTING_VALUE IS NULL OR S.SETTING_VALUE <> R.REQUIRED"
                + " ORDER BY R.SETTING").toString());
    }


    /** {@inheritDoc} The statement's own rows (the JSON pass, the user's ruling of 2026-11-11: "for h2 should we also
     *  inline so we can get rid of all the temp table code completely?"): H2 refuses an array parameter of more than
     *  65,536 elements, so a payload is not bound here; its rows took 460 ms for 100,000 records (measured). */
    @Override
    public com.legend.sql.SqlSource deliver(SqlDialect.DataPayload payload) {
        return inlineRows(payload);
    }

    /** {@inheritDoc} 9: its {@code TIMESTAMP '...'} literal keeps the digits it is written with, nine at most (S181, A7, 2026-11-10). */
    @Override
    protected int literalFractionDigits() {
        return 9;
    }

    /** {@inheritDoc} 9: its TIMESTAMP(9) keeps nanoseconds (ruling 7, 2026-12-05). */
    @Override
    public int finestTimestampDigits() {
        return 9;
    }

    /** {@inheritDoc} 6: its {@code TIMESTAMP}'s default precision (measured on 2.5.252: a finer digit is rounded) (S181, A7, 2026-11-10). */
    @Override
    public int timestampColumnDigits() {
        return 6;
    }

    @Override
    public @com.legend.base.Nullable RaiseReadBack raiseReadBack() {
        return null;   // its errors carry a raise's text
    }

    /** {@inheritDoc} H2's non-keywords ({@link #SESSION_SETUP}). */
    @Override
    public List<String> sessionSetup() {
        return SESSION_SETUP;
    }

    /** {@inheritDoc} The settings this H2 was made with, its connection's data. */
    @Override
    public DatabaseSettings databaseSettings() {
        return settings;
    }

    /** This database's name for each scalar type, a refusal where it has none (the dialect program's Phase 1,
     *  2026-10-13: an exhaustive switch, so a new scalar type asks this dialect too). */
    @Override
    protected String scalarTypeName(com.legend.sql.SqlType.Scalar s) {
        return switch (s) {
            case BOOLEAN -> "BOOLEAN";
            case INTEGER -> "INTEGER";
            case BIGINT -> "BIGINT";
            case HUGEINT -> "NUMERIC(39)";
            case DOUBLE -> "DOUBLE PRECISION";
            case VARCHAR, TEMPORAL_TEXT -> "VARCHAR";
            case DATE -> "DATE";
            case TIMESTAMP -> "TIMESTAMP";
            // H2 names a zoned timestamp so, to the nanosecond as its TIMESTAMP(9) is (A6, 2026-11-10: "TIMESTAMPTZ" is
            // no H2 type, so a zoned literal's cast failed at run)
            case TIMESTAMPTZ -> "TIMESTAMP(9) WITH TIME ZONE";
            case JSON -> "JSON";
            // to the nanosecond: H2's TIME keeps no fraction of a second (its default precision is 0, measured
            // 2.1.214; the independent review, 2026-10-18)
            case TIME -> "TIME(9)";
            case DECIMAL_TEXT -> 
                    throw new IllegalStateException(s + " cast reached a dialect without " + s + " support");
        };
    }

    /** No STRUCT type here: a struct cast is refused. */
    @Override
    protected String structTypeName(com.legend.sql.SqlType.Struct st) {
        throw new DialectCapability("a STRUCT type reached a dialect without struct support");
    }

    /** The base passes plus the lateral explode (H2 2.1 has no LATERAL;
     * see LateralExplodeToUnion). */
    @Override
    protected java.util.List<com.legend.sql.SqlRewriter> passes() {
        java.util.List<com.legend.sql.SqlRewriter> ps = new java.util.ArrayList<>();
        ps.add(new CarrierStrategies(CAPS));
        if (!supportsQualify()) {
            ps.add(new QualifyToSubselect());
        }
        // a lateral over a constant list first: its rows need no correlation (ConstantLateralsAsRows)
        ps.add(new ConstantLateralsAsRows());
        ps.add(new LateralExplodeToUnion());
        // a lateral that only filters its source by the row before it: a join (CorrelatedFiltersAsJoins)
        ps.add(new CorrelatedFiltersAsJoins());
        ps.add(new AggregatesDeliverDouble(java.util.Set.of(com.legend.sql.SqlAgg.Fn.AVG)));
        // a select that only names its subselect's columns folded into it: H2 plans each nested derived table again at
        // every level above it (ProjectionWrapsFold)
        ps.add(new ProjectionWrapsFold(n -> n.toUpperCase(java.util.Locale.ROOT)));   // a bare name labelled in upper case
        // and a select over one subselect merged into it where the answer is kept (SelectMerge, 2026-11-04)
        ps.add(new SelectMerge(n -> n.toUpperCase(java.util.Locale.ROOT), SelectMerge.IN_PLACE));
        // and a chain of windowed levels laid out again, each value once (SelectLayers, 2026-11-04, #169)
        ps.add(new SelectLayers(n -> n.toUpperCase(java.util.Locale.ROOT)));
        // (SharedRelationsInPlace.bindingAValue went 2026-11-06, with main's H2 2.5.252: a shared relation that binds a
        // value stays one WITH, as everywhere -- SharedRelationsInPlaceTest runs it on H2 and reads its rows)
        // (GridReportCtesInline went 2026-11-05: H2 2.5.252 keeps a bound parameter inside a common table expression
        // another one reads, which 2.1.214 and 2.2.224 lost -- H2LostCteParameterTest, which pinned the defect, failed
        // on the new H2 as it was written to, and went with the pass)
        // LAST: every source the passes above introduced is in scope when
        // references take their source's spelling (Phase 1, batch 135)
        ps.add(new SourceSpelling());
        return java.util.List.copyOf(ps);
    }

    /** H2 2.1.214 reserved words — the ENGINE's own list
     * (h2Extension2_1_214.pure:180-192). This is the GOLDEN TEXT
     * channel's set ({@code Ddl.createTable ENGINE_TEXT}'s
     * column-name rule quotes exactly what the engine quotes); the
     * EXECUTION lexicon {@link #LEXICON} derives from it. */
    public static final Lexicon ENGINE_LEXICON = new Lexicon('"', Set.of(
            "all", "and", "array", "as", "between", "case", "check",
            "constraint", "cross", "current_catalog", "current_date",
            "current_schema", "current_time", "current_timestamp",
            "current_user", "distinct", "except", "exists", "false", "fetch",
            "for", "foreign", "from", "full", "group", "having", "if", "in",
            "inner", "intersect", "interval", "is", "join", "left", "like",
            "limit", "localtime", "localtimestamp", "minus", "natural", "not",
            "null", "offset", "on", "or", "order", "primary", "qualify",
            "row", "rownum", "select", "table", "true", "union", "unique",
            "unknown", "using", "values", "where", "window", "with",
            "_rowid_", "both", "groups", "ilike", "leading", "over",
            "partition", "range", "regexp", "rows", "top", "trailing"));

    /** Stock H2 2.1.214 EXECUTION lexicon: the engine's list plus the
     * words the STOCK parser rejects in alias position (witnessed:
     * {@code AS right} &rarr; syntax error) that the engine's laxer
     * FORK omits. Execution-dialect-only — golden text channels use
     * {@link #ENGINE_LEXICON}. */
    public static final Lexicon LEXICON = new Lexicon('"',
            java.util.stream.Stream.concat(
                    ENGINE_LEXICON.reservedWords().stream(),
                    java.util.stream.Stream.of("right"))
                    .collect(java.util.stream.Collectors.collectingAndThen(java.util.stream.Collectors.toCollection(java.util.LinkedHashSet::new), java.util.Collections::unmodifiableSet)));

    /** H2 2.5.252's OWN keywords that the engine's list ({@link #ENGINE_LEXICON}) leaves bare: exactly the engine's
     *  {@link #NON_KEYWORDS} but {@code OVER}, which that list quotes. H2's keywords are its driver's
     *  ({@code org.h2.command.Token}, 89 of them; {@code H2KeywordsTest} reads them there and holds every one quoted). A
     *  bare name that is one of these is quoted IN UPPER CASE -- the identifier H2 makes of the bare name, which it
     *  folds to upper case -- so it names the same column as before and a session without the engine's non-keywords
     *  parses it too (the third re-audit's MUST-FIX 2(c), 2026-11-12: a store's column {@code key} was written bare,
     *  which such a session refuses). */
    static final Set<String> FREED_BY_THE_ENGINE = java.util.Arrays.stream(NON_KEYWORDS.split(","))
            .map(w -> w.toLowerCase(java.util.Locale.ROOT))
            .filter(w -> !ENGINE_LEXICON.reservedWords().contains(w))
            .collect(java.util.stream.Collectors.collectingAndThen(java.util.stream.Collectors.toCollection(
                    java.util.TreeSet::new), java.util.Collections::unmodifiableSet));

    /** {@code name} is a plain name H2 reserves and the engine's session frees ({@link #FREED_BY_THE_ENGINE}). */
    private static boolean freedByTheEngine(String name) {
        return name.matches("[A-Za-z_][A-Za-z0-9_$]*")
                && FREED_BY_THE_ENGINE.contains(name.toLowerCase(java.util.Locale.ROOT));
    }

    /** {@inheritDoc} A name H2 reserves that the engine's session frees, quoted as the upper-case identifier H2 makes
     *  of it bare ({@link #FREED_BY_THE_ENGINE}). */
    @Override
    protected String ident(String name) {
        return freedByTheEngine(name) ? delimited(name.toUpperCase(java.util.Locale.ROOT)) : super.ident(name);
    }

    /** H2: no native lists, no correlated explosion (the ONLY probed
     * backend without it), JSON constructors only. */
    public static final CarrierStrategies.Caps CAPS = new CarrierStrategies.Caps(false, false, false, false);

    private final DatabaseSettings settings;

    /** The product's H2 ({@link #PRODUCT_SETTINGS}). */
    public H2() {
        this(PRODUCT_SETTINGS);
    }

    /** H2 on a database with {@code settings}: the connection's data, which the door that admits the query states (P8
     *  of the one-edition proof, 2026-12-02: legend-engine's door's H2 is legend-engine's database; until then the plan
     *  style's two-form {@code DatabaseSettingsForm}, which an edge subclass read; a list since L6, 2026-12-03). */
    public H2(List<Setting> settings) {
        super(LEXICON);
        this.settings = settings(settings);
    }

    @Override
    protected boolean supportsQualify() {
        return true;
    }

    /** SCHEMA-QUALIFIED references spell like the engine (convergence
     * batch B, 2026-08-29): the engine renders schema and table parts
     * through its identifierProcessor — bare unless pre-quoted,
     * reserved, or space-bearing — and its schema/table DDL spells the
     * SAME way, so bare references resolve on a case-sensitive
     * session (witness: calendarAggregation's
     * LegendCalendarSchema.NY_Calendar — created bare, referenced
     * quoted by the ANSI base's unconditional per-part quote → whole
     * family dead under engine casing). Single-part names already ride
     * {@link #ident} (bare-unless-needed); this brings the dotted
     * branch to the same rule. */
    @Override
    protected String tableName(String name, com.legend.sql.NameQuoting quoting) {
        int dot = name.indexOf('.');
        if (dot <= 0) {
            return super.tableName(name, quoting);
        }
        // a part the store declared quoted keeps its case (delimited); a bare one by the reference rule
        return (quoting.schema() ? delimited(name.substring(0, dot)) : execPart(name.substring(0, dot))) + "."
                + (quoting.table() ? delimited(name.substring(dot + 1)) : execPart(name.substring(dot + 1)));
    }

    /** EXCEPT names are DERIVED labels of the framed source (TDS/pivot
     * frames — the only EXCEPT producers) — they spell like every other
     * derived name: the alias rule. */
    @Override
    protected String starExceptName(String name) {
        return aliasIdent(name);
    }

    /** {@code RAWTOHEX(HASH('<algorithm>', x))}: a string's digest in lower-case hex. */
    private static SqlWriter digest(SqlWriter writer, String algorithm, List<SqlExpr> a) {
        return writer.append("RAWTOHEX(HASH('").append(algorithm).append("', ").expr(a.get(0), 0).append("))");
    }

    /** {@inheritDoc} H2 keeps the SQL standard's {@code information_schema}: the corpus's catalog-grid tests prove
     *  it, the primary keys' {@code key_column_usage} and {@code table_constraints} pair included (H2 2.1.214, probed
     *  2026-09-05: ordinal positions, quoted names). */
    @Override
    protected SqlWriter catalog(SqlWriter writer, com.legend.sql.SqlSource.Catalog c) {
        return InformationSchemaCatalog.write(writer, c, this, CATALOG_GRID_TYPES);
    }

    /** {@inheritDoc} H2's own reader, {@code CSVREAD}, over the runner's copy (docs/DATA_DELIVERY_DESIGN_2026_11_10.md
     *  §1.3, A3: "H2 reads CSV in process with CSVREAD, its SQL checks refusing malformed records"): it takes no bound
     *  path itself, so the copy's path is bound to a session variable first ({@code SET @legend_csv = ?}, measured
     *  2026-11-10 on 2.5.252), then read in the declared delimiter and quote, a quote doubled within a quoted cell,
     *  every cell's text kept whole ({@code preserveWhitespace}), the columns named so the header is skipped unread
     *  whatever its width, an empty cell NULL; each cell cast into its column by the INSERT. One column more than the
     *  table's: a record with a cell there is refused in the database, as upstream refuses a wide record. CSVREAD reads
     *  an empty cell as NULL, as it reads a cell the record lacks (its {@code nullString} option changes neither,
     *  measured), so three cases read as valid records, each a register row (S186): a short record, a record wide by
     *  one empty cell, a quote left open (the rest of the file its cell). A delimiter or a quote that is white space is
     *  not expressible in CSVREAD's options, refused by name. */
    @Override
    public CsvLoad csvLoad(com.legend.sql.SqlDml.LoadCsv load) {
        // its record check's raise a site of the load's one table (phase D's Phase 2, 2026-11-16)
        return collectingSites(() -> csvStatements(load), CsvLoad::withSites);
    }

    private CsvLoad csvStatements(com.legend.sql.SqlDml.LoadCsv load) {
        for (char c : new char[] {load.delimiter(), load.quote()}) {
            if (Character.isWhitespace(c)) {
                throw new DialectCapability("a CSV file whose delimiter or quote is white space: H2's CSVREAD takes"
                        + " none in its options");
            }
        }
        int width = load.columns().size();
        // the names are split by the field separator (measured 2026-11-10 on 2.5.252: 'C0,C1,C2' under ';' is one
        // column), so they are joined with it (the correctness audit's note)
        StringBuilder names = new StringBuilder();
        for (int i = 0; i <= width; i++) {
            names.append(i == 0 ? "" : String.valueOf(load.delimiter())).append("C").append(i);
        }
        String options = "charset=UTF-8 fieldSeparator=" + load.delimiter() + " fieldDelimiter=" + load.quote()
                + " escape=" + load.quote() + " preserveWhitespace=true";
        return new CsvLoad(List.of("SET @legend_csv = ?", csvInsertInto(load) + " SELECT " + csvCells(width)
                + " FROM (SELECT * FROM CSVREAD(@legend_csv, " + stringLit(names.toString()) + ", "
                + stringLit(options) + ") OFFSET 1 ROW) AS x WHERE " + csvRecordCheck(width)),
                // the session keeps no path of the runner's copy once the load has read it or failed to (§3: no
                // leftovers): run on every exit
                List.of("SET @legend_csv = NULL"));
    }

    /** {@inheritDoc} H2 runs the standard spelling: the test-data generator's sessions prove it (the corpus's
     *  generator tests, ReservedNamesGenerationTest). A program's staged rows are a LOCAL table, TRANSACTIONAL and
     *  dropped ON COMMIT: H2's {@code CREATE TEMPORARY TABLE} commits the open transaction and makes a table every
     *  session sees, and a {@code DROP TABLE} commits it too, where the local, transactional table commits nothing
     *  and is gone when the transaction ends, committed or rolled back (measured 2026-10-22 on H2 2.1.214, PR #67's
     *  review: a staged program's failing last write had left its first write committed). */
    @Override
    protected SqlWriter tempTableAs(com.legend.sql.SqlDml.CreateTempTableAs ct) {
        return ct.staged() ? createTemporaryTableAs(ct, false, "CREATE LOCAL TEMPORARY TABLE ",
                " ON COMMIT DROP TRANSACTIONAL") : createTemporaryTableAs(ct);
    }

    /** {@inheritDoc} H2: its staged table is dropped ON COMMIT ({@link #tempTableAs}), since a {@code DROP TABLE}
     *  would commit the program's transaction. */
    @Override
    public boolean dropsStagedTablesWithTheirTransaction() {
        return true;
    }

    /** H2's catalog names a column's type by its own name ({@code CHARACTER VARYING}, {@code DOUBLE PRECISION}) and
     *  keeps the declared one beside it: its JDBC driver reads the code by the declared name where there is one
     *  (a FLOAT is FLOAT, a DECIMAL DECIMAL, though both are stored as another) and reports a DECIMAL by that name.
     *  Measured 2026-10-16 against {@code DatabaseMetaData.getColumns} on H2 2.1.214 (CatalogGridTest). */
    private static final InformationSchemaCatalog.Types CATALOG_GRID_TYPES = new InformationSchemaCatalog.Types(
            "CASE WHEN declared_data_type = 'DECIMAL' THEN 'DECIMAL' ELSE data_type END",
            "COALESCE(declared_data_type, data_type)", gridTypeCodes());

    private static java.util.Map<String, InformationSchemaCatalog.TypeCode> gridTypeCodes() {
        java.util.Map<String, InformationSchemaCatalog.TypeCode> m = new java.util.LinkedHashMap<>();
        m.put("INTEGER", InformationSchemaCatalog.TypeCode.INTEGER);
        m.put("CHARACTER VARYING", InformationSchemaCatalog.TypeCode.VARCHAR);
        m.put("BIGINT", InformationSchemaCatalog.TypeCode.BIGINT);
        m.put("SMALLINT", InformationSchemaCatalog.TypeCode.SMALLINT);
        m.put("TINYINT", InformationSchemaCatalog.TypeCode.TINYINT);
        m.put("DOUBLE PRECISION", InformationSchemaCatalog.TypeCode.DOUBLE);
        m.put("FLOAT", InformationSchemaCatalog.TypeCode.FLOAT);
        m.put("REAL", InformationSchemaCatalog.TypeCode.REAL);
        m.put("DECIMAL", InformationSchemaCatalog.TypeCode.DECIMAL);
        m.put("NUMERIC", InformationSchemaCatalog.TypeCode.NUMERIC);
        m.put("DATE", InformationSchemaCatalog.TypeCode.DATE);
        m.put("TIMESTAMP", InformationSchemaCatalog.TypeCode.TIMESTAMP);
        m.put("BOOLEAN", InformationSchemaCatalog.TypeCode.BOOLEAN);
        m.put("CHARACTER", InformationSchemaCatalog.TypeCode.CHAR);
        m.put("TIME", InformationSchemaCatalog.TypeCode.TIME);
        m.put("TIMESTAMP WITH TIME ZONE", InformationSchemaCatalog.TypeCode.TIMESTAMP_WITH_TIMEZONE);
        m.put("BINARY VARYING", InformationSchemaCatalog.TypeCode.VARBINARY);
        m.put("BINARY", InformationSchemaCatalog.TypeCode.BINARY);
        return m;
    }

    /** A list's elements with their places ({@link com.legend.sql.SqlSource.ListElements}): a list literal as a UNION
     *  ALL of one-row selects, each the element under the element's column and its place -- the explosion it replaces,
     *  with the place (H2 holds a list as JSON, whose UNNEST answers JSON values, and an array would keep each
     *  literal's own type: 'a' a CHARACTER, 1.0 and 1.000 two scales, which the judges then read apart: #179's round
     *  on b9afc1e1; 2026-12-10, C3). A list that is no literal is refused by name: the lowering reads only a literal's
     *  places. */
    @Override
    protected SqlWriter listElementsSource(SqlWriter writer, com.legend.sql.SqlSource.ListElements le) {
        return literalRowsSource(writer, le);
    }

    /** Aliases and every DERIVED label quote UNCONDITIONALLY — the
     * engine's own convention (as "root", as "legalName"): on the
     * case-sensitive session a bare invented name would uppercase in
     * result-set LABELS and break label-reading consumers (the PCT
     * minted-name decode saw 'ID' for 'id' — the batch-C blocker). */
    /** {@inheritDoc} A column the source declares PHYSICAL (a {@code data:} payload's rows, {@link #inlineRows}: its
     *  queries read the element bare, as a table's column) is spelled as a reference to it is ({@link #columnName}),
     *  so the case-sensitive session names one column (the JSON pass, 2026-11-11). */
    @Override
    protected String valuesColumn(com.legend.sql.SqlSource.Values v, int i) {
        String name = v.columns().get(i);
        return v.outputs().stream().anyMatch(o -> o.name().equals(name)
                && o.origin() == com.legend.sql.OutputCol.Origin.PHYSICAL) ? execPart(name) : aliasIdent(name);
    }

    @Override
    protected String aliasIdent(String name) {
        // a quoted declaration is its own spelling only when its interior holds its quote doubled (the one check: the
        // C4 audit's H2 hole, 2026-11-13, was this shortcut asking nothing); anything else delimited whole
        if (quotedIdentifier(name, '"')) {
            return name;
        }
        return delimited(name);
    }

    /** Alias-less projections label EXPLICITLY from the projection's
     * DECLARED output (engine convention; outputs-from-projections —
     * the output rides the projection itself, no positional pairing):
     * on this case-sensitive session an implicit label folds to the
     * PHYSICAL case while downstream layers reference the DECLARED
     * name (witness: the calendar aggregate's bare hireType labeling
     * HIRETYPE under the csv wrap's "hireType" read). Stars and
     * deliberately output-less projections pass labels through. */
    @Override
    protected SqlWriter projection(SqlWriter writer, com.legend.sql.SqlSelect.Projection p) {
        if (p.alias() != null || p.out() == null) {
            return super.projection(writer, p);
        }
        return writer.expr(p.expr(), 0).append(" AS ").append(aliasIdent(p.out().name()));
    }

    /** The origin-driven reference rule (convergence slice 3): DERIVED
     * spells exactly like its definition ({@link #aliasIdent});
     * PHYSICAL spells as the DDL spelled it (bare-unless-special —
     * pre-quoted declarations ride their quotes in the name);
     * origin-LESS walls loudly — a guessed spelling on a
     * case-sensitive session is a silent wrong answer. */
    @Override
    protected String columnName(SqlExpr.Column c) {
        if (c.origin() == null) {
            throw new DialectCapability("origin-less column reference"
                    + " reached the case-sensitive H2 renderer: "
                    + (c.table() == null ? "" : c.table() + ".")
                    + c.name() + " — stamp the construction site"
                    + " (Column.derived/physical or an OutputCol door)");
        }
        return switch (c.origin()) {
            case DERIVED -> aliasIdent(c.name());
            // declared quoted: delimited, its case kept
            case PHYSICAL_QUOTED -> delimited(c.name());
            case PHYSICAL -> execPart(c.name());
            // a per-key name is written with its key's position by the expression writer (AnsiSqlRenderer.perKeyName)
            case PER_KEY -> throw new IllegalStateException("a per-key name '" + c.name() + "' spelled without its"
                    + " key's position: the expression writer writes it inside its per-key region");
        };
    }

    /** A stored name as this dialect's queries reference a physical column or table part. */
    @Override
    public String physicalName(String name) {
        return execPart(name);
    }

    private String execPart(String part) {
        // the one check, as aliasIdent asks it (the C4 audit's H2 hole, 2026-11-13)
        if (quotedIdentifier(part, '"')) {
            return part;
        }
        if (freedByTheEngine(part)) {
            // H2's own keyword the engine's session frees: the upper-case identifier H2 makes of it bare
            return delimited(part.toUpperCase(java.util.Locale.ROOT));
        }
        if (!part.matches("[A-Za-z_][A-Za-z0-9_$]*")
                || reservedWords()
                        .contains(part.toLowerCase(java.util.Locale.ROOT))) {
            // delimited, its quotes doubled (until 2026-11-13 wrapped as given: a quote inside walked out)
            return delimited(part);
        }
        return part;
    }

    /** A store column's declared type as H2 spells it in DDL (until 2026-10-15 the base renderer's, which every
     *  dialect overrode a few of: the dialect program's owner guard). */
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
                case BIT -> "BIT";
                case TIMESTAMP -> "TIMESTAMP";
                case DATE -> "DATE";
                case TIME -> "TIME(9)"; // (a fraction of a second kept, as the cast's)
                case TIMESTAMP_NS, TIMESTAMP_FINEST -> "TIMESTAMP(9)";
                case JSON -> "JSON";
                case VARCHAR -> "VARCHAR";
                case OTHER, DISTINCT, ARRAY, OBJECT -> throw DdlSpelling.unspelled(p.kind());
            };
            case com.legend.sql.SqlDdl.ColumnType.Sized z -> DdlSpelling.sized(z);
            case com.legend.sql.SqlDdl.ColumnType.Scaled s -> DdlSpelling.scaled(s);
        };
    }

    /** H2 types a parameter when it prepares the statement — by its neighbour (a decimal beside an integer column is
     *  read as an integer: {@code ID * ?} with 1.5 answers {@code [2, 6]}), or not at all when it stands alone
     *  ({@code Unknown data type}) — so every placeholder is written typed, as a literal of the parameter's value is,
     *  which answers as the literal does (docs/execution-plan-boundary-2026-10-05/probes/literal-results.txt). A
     *  parameter of one type is cast to it, a date-time to the nanosecond (a plain {@code TIMESTAMP} keeps six digits
     *  and rounds the rest, where the literal keeps nine); a parameter of a declared kind (a Float's, a Decimal's, a
     *  Number's, a Date's, a DateTime's) to its declared kind's fixed type ({@link #parameterType}: D1, P4, 2026-11-09 --
     *  until then a TYPE HOLE the runner filled with the type of the value's literal). */
    @Override
    protected SqlWriter placeholder(SqlWriter writer, com.legend.sql.SqlExpr.PlanParam p) {
        com.legend.sql.DeclaredKind declared = p.declared();
        if (declared != null) {
            return super.placeholder(writer, p);
        }
        if (!(p.type() instanceof com.legend.sql.TypeFact.Typed t)) {
            throw new DialectCapability("plan parameter '" + p.name() + "' has no type and is not typed by its value,"
                    + " and H2 types a parameter when it prepares the statement: not bound on H2");
        }
        return writer.append("CAST(").bind(scalarBind(p)).append(" AS ").append(parameterTypeName(t.type()))
                .append(")");
    }

    /** A parameter's cast type: its type's, a date-time's to the nanosecond. */
    private String parameterTypeName(com.legend.sql.SqlType t) {
        return t == com.legend.sql.SqlType.Scalar.TIMESTAMP ? "TIMESTAMP(9)" : castTypeName(t);
    }

    /** H2 types a placeholder when it prepares it, so each declared kind is cast to the closest fixed type (D1, ruled
     *  2026-11-07; P4): a Float {@code FLOAT} (upstream's own), a Decimal and a Number {@code DECFLOAT} (exact), a Date
     *  and a DateTime a {@code TIMESTAMP(9)}, bound as text. Until P4 the runner wrote the type of each value's literal
     *  into a hole. The Decimal and the Number arms are PENDING THE USER'S RULING (R2, drafted row S175): upstream writes
     *  both bare, so a Decimal keeps its scale ({@code 2.50}) and a whole Number stays an integer, where a
     *  {@code DECFLOAT} keeps neither. */
    @Override
    protected @com.legend.base.Nullable ParameterType parameterType(com.legend.sql.DeclaredKind kind) {
        return switch (kind) {
            case FLOAT -> new ParameterType("FLOAT", null);
            case DECIMAL, NUMBER -> new ParameterType("DECFLOAT", null);
            case DATE, DATE_TIME -> new ParameterType("TIMESTAMP(9)", new RenderedStatement.AsText(null));
        };
    }

    /** {@inheritDoc} Yes: an embedded engine. */
    @Override
    public boolean inProcess() {
        return true;
    }

    /** Native QUALIFY (probed capability note above) — the clause
     * renders like DuckDB's; the base default walls, which stranded
     * the one PCT qualify test despite supportsQualify(). */
    @Override
    protected SqlWriter appendQualify(SqlWriter writer, com.legend.sql.SqlSelect s,
            int depth) {
        return nl(writer, depth).append("QUALIFY ").expr(java.util.Objects.requireNonNull(s.qualify(),
                "appendQualify without a qualify clause"), 0);
    }

    /** No native dynamic PIVOT — the two-phase staticization pre-pass
     * pins the key values, then the static emulation strategy runs. */
    // the probe plan's facts (2026-10-20): measured 2026-10-20 (2.1.214): 16,384 columns; REPEATABLE READ accepted
    @Override
    public KeysSnapshot keysSnapshot() {
        return KeysSnapshot.REPEATABLE_READ;
    }

    @Override
    public @com.legend.base.Nullable Integer resultColumnLimit() {
        return 16384;
    }

    @Override
    public boolean needsStaticPivot() {
        return true;
    }

    @Override
    protected SqlWriter call(SqlWriter writer, SqlExpr.Call c, int parentPrec) {
        List<SqlExpr> a = c.args();
        // every function, each by name: the switch is this dialect's whole table (the dialect program's Phase 1,
        // 2026-10-13: an exhaustive switch, so a new function asks this dialect too)
        return switch (c.fn()) {
            // census J20 (2026-11-18): the one numeric rule, this dialect's full match (AnsiSqlRenderer.isNumeric)
            case IS_NUMERIC -> isNumeric(writer, c.args().get(0), parentPrec);
            case FORMAT -> formatArm(writer, c);
            case EQUAL -> equalArm(writer, c, parentPrec);
            case DATE_DIFF -> dateDiffArm(writer, c);
            case SPLIT_PART -> splitPartArm(writer, c);
            case REGEXP_EXTRACT -> regexpExtractArm(writer, c);
            // ---- this dialect's own spellings
            // integer division: DuckDB spells `a // b`,
            // and `//` is a LINE COMMENT on H2 — `SELECT 7 // 2` returns 7
            // silently (H2_BACKEND.md H5.2). H2's `/` over INT operands IS
            // integer division; CAST pins the operand type against widening.
            case INT_DIVIDE ->
                    writer.append("CAST(").expr(a.get(0), 6).append(" / ").expr(a.get(1), 6).append(" AS BIGINT)");
            // date arithmetic: DuckDB spells its interval idiom
            // `d + to_days(n)`; H2's form is dateadd(UNIT, n, d) — probed
            // 2.1.214 for DAY/MONTH/MICROSECOND, negative amounts, and
            // CAST-around composition.
            case ADD_INTERVAL, ADD_INTERVAL_TEMPORAL -> writer.append("dateadd(")
                    .append(dateUnit(part(a.get(0)))).append(", ").expr(a.get(1), 0)
                    .append(", ").expr(a.get(2), 0).append(")");
            // H2 has no date_part — the SQL-standard extract(UNIT FROM x)
            // form (probed 2.1.214: HOUR over TIMESTAMP and TIME)
            case EXTRACT -> writer.append("extract(").append(datePart(part(a.get(0))))
                    .append(" FROM ").expr(a.get(1), 0).append(")");
            // H2 has no starts_with — LEFT/CHAR_LENGTH equality (probed,
            // incl. '%' in the prefix: no LIKE-escaping hazard)
            case STARTS_WITH -> writer.append("(LEFT(").expr(a.get(0), 0).append(", CHAR_LENGTH(").expr(a.get(1), 0)
                    .append(")) = ").expr(a.get(1), 0).append(")");
            // strpos (P3): H2 spells LOCATE with SWAPPED args — probed
            // 2.1.214 parity on all edges (1-based, miss 0, empty needle 1).
            case STRPOS -> writer.append("LOCATE(").expr(a.get(1), 0).append(", ").expr(a.get(0), 0).append(")");
            // ends_with (P3): the RIGHT/CHAR_LENGTH twin of STARTS_WITH
            // (probed incl. '%' suffix and needle-longer-than-string).
            case ENDS_WITH -> writer.append("(RIGHT(").expr(a.get(0), 0).append(", CHAR_LENGTH(").expr(a.get(1), 0)
                    .append(")) = ").expr(a.get(1), 0).append(")");
            // boolean text (P7): H2 CAST prints 'TRUE' — the reference
            // prints 'true'; NULL stays NULL through the CASE.
            // a Decimal's or a Number's text in plain digits, as upstream prints the number (the user's ruling of
            // 2026-11-09, S175: "use decfloat ... h2 has a string printer"): H2's own number printer, TO_CHAR, whose
            // leading zero before a fraction is written back (measured on 2.5.252: 100, 1000, 2.5, 0.000001, -0.5,
            // 1E+40 plain), where its VARCHAR cast of a DECFLOAT writes 1E+2 -- for every operand the Lowerer marks by
            // its Pure type (the tenets audit's M-6, A6, 2026-11-10: until then this dialect walked the operand's shape,
            // decfloatShaped, and missed an if, a max, a let and a computed column)
            case DECIMAL_TO_TEXT -> writer.append("REGEXP_REPLACE(TO_CHAR(").expr(c.args().get(0), 0)
                    .append("), '^(-?)\\.', '$10.')");
            case BOOL_TO_TEXT -> writer.append("CASE WHEN ").expr(a.get(0), 0).append(" THEN 'true' WHEN NOT ")
                    .expr(a.get(0), 0).append(" THEN 'false' END");
            // full-regexp match (P7): REGEXP_LIKE anchored '^(?:p)$' —
            // probed partial-vs-full parity; literal patterns anchor at
            // build time, dynamic ones through CONCAT.
            case REGEXP_FULL_MATCH -> regexpFullMatch(writer, c);
            // error(msg) (P3): SIGNAL raises with the message and is LAZY
            // under CASE (probed 2.1.214: guarded branches do not fire,
            // taken branches raise, THEN-arm types unify). B7: the U+001F
            // provenance sentinel rides both ends (RaisedErrors).
            case ERROR -> errorArm(writer, c);
            // epoch(ts) / epoch_ms(ts): H2 has neither — the standard
            // EXTRACT(EPOCH FROM ts) (seconds with the subsecond fraction;
            // probed 2.1.214: 1417706543.123) and its millisecond scaling.
            case EPOCH_SECONDS -> writer.append("EXTRACT(EPOCH FROM ").expr(a.get(0), 0).append(")");
            case EPOCH_NS, FROM_EPOCH_NS -> throw new DialectCapability("a nanosecond epoch: H2 keeps"
                    + " microseconds (the Cypher island's nanosecond leg is DuckDB's)");
            case EPOCH_MS -> writer.append("CAST(EXTRACT(EPOCH FROM ").expr(a.get(0), 0).append(") * 1000 AS BIGINT)");
            // ---- each function as this dialect spells it, by name (the dialect program's Phase 1, D1, 2026-10-13:
            // an exhaustive switch; a spelling several databases share is a named helper of the base)
            // the ANSI operators
            case AND, OR, NOT_EQUAL, LESS, LESS_EQUAL, GREATER, GREATER_EQUAL, PLUS, MINUS, TIMES ->
                    infix(writer, c, parentPrec);
            // the shared spellings (the base's named helpers)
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
            case PARSE_INT -> parseInteger(writer, c.args().get(0));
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
            case LPAD -> padWithSpace(writer, "lpad", c.args());
            case RPAD -> padWithSpace(writer, "rpad", c.args());
            case UC_FIRST -> firstCharCased(writer, "upper", c.args(), parentPrec);
            case LC_FIRST -> firstCharCased(writer, "lower", c.args(), parentPrec);
            // the binary collation: this database compares texts by their code points already (measured 2026-11-12,
            // the B2d.3 audit's M4), so the order key is the text as it is
            case BINARY_COLLATE -> writer.expr(c.args().get(0), parentPrec);
            // generateGuid's contract is text: the uuid as VARCHAR
            case GUID -> writer.append("CAST(uuid() AS VARCHAR)");
            case RANDOM -> writer.append("RAND()");
            case TODAY -> writer.append("current_date");
            case NOW -> writer.append("now()");
            case DATE_TRUNC_DAY -> castAs(writer, c.args().get(0), "DATE");
            // a week starts on Monday, Pure's (firstDayOfWeek is mostRecentDayOfWeek(Monday), legend-engine's
            // dateExtension.pure): H2's 'week' starts on the session locale's first day, Sunday under en_US (measured,
            // track A5, 2026-11-19: firstDayOfWeek(%2014-12-04) answered 2014-11-30 where every other database answers
            // 2014-12-01); its 'iso_week' starts on Monday
            case DATE_TRUNC -> dateTruncDateGrained(writer, c.args(), stringLit(part(a.get(0)) == com.legend.sql.DatePart.WEEK
                    ? "iso_week" : datePart(part(a.get(0))).toLowerCase(java.util.Locale.ROOT)));
            case CURRENT_USER_FN -> writer.append("current_user");
            case IS_DISTINCT_FROM, NULL_SAFE_NOT_EQUAL, NULL_SAFE_EQUAL, SAME_IN_ORDER, SAME_IN_ANY_ORDER -> nullSafe(writer, c);
            // parseDate(text): the ISO text as a timestamp
            case PARSE_DATE -> castAs(writer, c.args().get(0), "TIMESTAMP");
            // Pure's divide-with-scale is HALF_UP: plain ROUND (half away from zero)
            case ROUND_HALF_UP -> writer.function("ROUND", c.args());
            // the database's own ROUND over the arguments as given (legend-engine's roundOfTheDatabase, L4)
            case ROUND_RAW, DECIMAL_RAW -> asGiven(writer, c, "ROUND", "DECIMAL");
            case FLOAT_TO_TEXT -> floatToText(writer, c.args().get(0));
            // a Float's full-precision text: H2's own cast (Java's shortest digits, which read back)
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
            case LENGTH -> writer.function("length", c.args());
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
            // outside [-1, 1] the engine's H2 (2.1.214) answers NaN and H2 2.5 raises, as DuckDB does: the domain
            // guarded, the engine's answer (the DuckDB dialect's own guard)
            case ASIN, ACOS, ASIN_IN_DOMAIN, ACOS_IN_DOMAIN -> inverseTrig(writer, c);
            case ATAN -> writer.function("atan", c.args());
            case ATAN2 -> writer.function("atan2", c.args());
            case SINH -> writer.function("sinh", c.args());
            case COSH -> writer.function("cosh", c.args());
            case TANH -> writer.function("tanh", c.args());
            case REGEXP_EXTRACT_ALL -> writer.function("regexp_extract_all", c.args());
            case REGEXP_REPLACE -> regexpReplace(writer, c);
            case MAP_FROM_LISTS -> writer.function("map", c.args());
            case MAP_FROM_ENTRIES -> writer.function("map_from_entries", c.args());
            case MAP_EXTRACT -> writer.function("map_extract", c.args());
            case MAP_KEYS -> writer.function("map_keys", c.args());
            case MAP_VALUES -> writer.function("map_values", c.args());
            case MAP_CONCAT -> writer.function("map_concat", c.args());
            case SUBSTRING, SUBSTRING_AS_GIVEN -> writer.function("substr", c.args());
            case MATCHES -> writer.function("regexp_like", c.args());
            case LEFT -> writer.function("left", c.args());
            case RIGHT -> writer.function("right", c.args());
            case TRIM -> writer.function("trim", c.args());
            case LTRIM -> writer.function("ltrim", c.args());
            case RTRIM -> writer.function("rtrim", c.args());
            case REPLACE -> writer.function("replace", c.args());
            case TRANSLATE -> translate(writer, c.args());
            case SPLIT -> writer.function("string_split", c.args());
            case REVERSE_STRING -> writer.function("reverse", c.args());
            case ASCII_CODE -> writer.function("ascii", c.args());
            case CHR -> writer.function("chr", c.args());
            case LEVENSHTEIN -> writer.function("levenshtein", c.args());
            // H2 has no md5/sha1/sha256: its HASH digests, RAWTOHEX spells the digest in lower-case hex (2026-10-16,
            // the dialect program's Phase 3: the test-data generator's string hashing reached H2's sha256 and H2
            // refused it; DigestTest asks H2 and DuckDB for the same digests)
            case MD5 -> digest(writer, "MD5", c.args());
            case SHA1 -> digest(writer, "SHA-1", c.args());
            case SHA256 -> digest(writer, "SHA-256", c.args());
            case MAKE_DATE -> writer.function("make_date", c.args());
            // DuckDB's timezone(zone, t), which H2 lacks (the correctness audit's S3, A6, 2026-11-10: a regression from
            // a58c212b, every DateTime parameter on a zoned connection failed at run). An instant becomes the zone's
            // wall time: its text in the zone's own offset (FORMATDATETIME prints a zoned value so; a CAST of one goes
            // through the session's zone), read back as a plain timestamp. A plain value is read as a wall time in the
            // zone: its text with the zone's name, cast to an instant. Measured on 2.5.252 under a non-UTC session
            // against DuckDB's timezone(), DST changes included, the nine fraction digits kept (ZonedDateTimeParameterTest)
            case TIMEZONE -> zonedInstant(a.get(1))
                    ? writer.append("CAST(FORMATDATETIME((").expr(a.get(1), 0).append(") AT TIME ZONE ")
                            .expr(a.get(0), 0).append(", 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS') AS TIMESTAMP(9))")
                    // the operand read as a timestamp first, so a date's text has its time (the A delta audit's note
                    // 15, 2026-11-11, measured on 2.5.252: '2024-01-01 UTC' does not parse; '2024-01-01 00:00:00 UTC'
                    // does)
                    : writer.append("CAST(CONCAT(CAST(CAST(").expr(a.get(1), 0).append(" AS TIMESTAMP(9)) AS VARCHAR),"
                            + " ' ', ").expr(a.get(0), 0).append(") AS TIMESTAMP(9) WITH TIME ZONE)");
            // H2 adds a date and a time to a timestamp (its datetime arithmetic; designed, not measured here)
            case DATE_AT_TIME -> op(writer, parentPrec, () -> writer.expr(a.get(0), 5).append(" + ")
                    .expr(a.get(1), 6));
            case FROM_EPOCH_SECONDS -> writer.function("to_timestamp", c.args());
            case DAYNAME -> writer.function("dayname", c.args());
            case MONTHNAME -> writer.function("monthname", c.args());
            case COT -> writer.function("cot", c.args());
            case RADIANS -> writer.function("radians", c.args());
            case DEGREES -> writer.function("degrees", c.args());
            case REPEAT_STR -> writer.function("repeat", c.args());
            case JARO_WINKLER -> writer.function("jaro_winkler_similarity", c.args());
            case LIST_LENGTH -> listLength(writer, c);
            case STRFTIME -> writer.function("formatdatetime", c.args());
            case STRPTIME -> writer.function("parsedatetime", c.args());
            case JSON_TYPE -> jsonType(writer, c.args().get(0));
            case JSON_ARRAY_LENGTH -> writer.function("json_array_length", c.args());
            case JSON_PRETTY -> writer.function("json_pretty", c.args());
            // refused by name (D1, measured 2026-10-13: H2 cannot run DuckDB's spelling)
            case JSON_MERGE_PATCH ->
                    throw new DialectCapability("a JSON merge reached H2, which has no json_merge_patch()");
            case BIT_NOT -> throw new DialectCapability("bitNot reached H2, which has no xor()");
            case MAP_EMPTY -> throw new DialectCapability("an empty map reached H2, which has no map type");
            case ENCODE_BASE64 -> throw new DialectCapability("encodeBase64 reached H2, which has no to_base64()");
            case MAKE_TIMESTAMP ->
                    throw new DialectCapability("a date-time constructor reached H2, which has no make_timestamp()");
            case FROM_EPOCH_MS ->
                    throw new DialectCapability("a date from epoch milliseconds reached H2, which has no epoch_ms()");
            case DECODE_BASE64 -> throw new DialectCapability("decodeBase64 reached H2, which has no from_base64()");
            case TIME_BUCKET -> timeBucket(writer, c.args());
        };
    }

    /** format(template, args…) over a LITERAL template: H2 has no printf (probed absent, 2026-07-31) — the template
     * is a concatenation of its text segments with each %d / %s slot CAST to VARCHAR (the metamodel's
     * dataTypeToSqlText: 'VARCHAR(%d)', 'DECIMAL(%d, %d)'); any other specifier is a capability gap, loud. */
    private SqlWriter formatArm(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        if (!a.isEmpty() && a.get(0) instanceof SqlExpr.StringLit tpl) {
            return formatAsConcat(writer, tpl.value(), a.subList(1, a.size()));
        }
        return writer.function("printf", c.args());
    }

    /** bool = text (P8): the reference COERCES the string to bool ('N' -> false, probed) where strict H2 rejects the
     * compare — a parseable literal becomes the boolean it names; anything else falls through (the type error stays
     * loud). */
    private SqlWriter equalArm(SqlWriter writer, SqlExpr.Call c, int parentPrec) {
        List<SqlExpr> a = c.args();
        if (a.size() == 2) {
            for (int i = 0; i < 2; i++) {
                if (booleanShaped(a.get(i))
                        && a.get(1 - i) instanceof SqlExpr.StringLit bs) {
                    String t = bs.value().toLowerCase(java.util.Locale.ROOT);
                    Boolean b = switch (t) {
                        case "true", "t", "1", "yes", "y" -> Boolean.TRUE;
                        case "false", "f", "0", "no", "n" -> Boolean.FALSE;
                        default -> null;
                    };
                    if (b != null) {
                        return writer.append("(").expr(a.get(i), 4).append(" = ").append((b ? "TRUE" : "FALSE"))
                                .append(")");
                    }
                }
            }
        }
        return infix(writer, c, parentPrec);
    }

    /** DuckDB's time_bucket with its origins (1970-01-01; weeks the Monday 1969-12-29), which H2 has no function
     *  for (a trader screen's candles, 2026-10-25): a fixed unit floors the microseconds since the origin to the
     *  bucket's multiple (a floored modulo, so an instant before 1970 floors down too); months and years the month
     *  index since 1970-01 -- MariaDB's and SQLite's decomposition. Only an integer LITERAL quantity of at least 1 is
     *  spelled: Pure raises for one below 1 ("Unsupported duration quantity"), as DuckDB's time_bucket does, and the
     *  floored modulo would answer one, so a literal below 1 is refused by name (PR #212's audit, 2026-12-10), and so
     *  is a computed quantity, which could be below 1 on some row (its re-audit, 2026-12-11). */
    private SqlWriter timeBucket(SqlWriter writer, List<SqlExpr> a) {
        com.legend.sql.DatePart unit = part(a.get(0));
        SqlExpr n = a.get(1);
        if (!(n instanceof SqlExpr.IntLit q)) {
            throw new DialectCapability("a time bucket of a quantity that is not an integer literal reached H2: its"
                    + " spelling takes an integer literal quantity of at least 1 (Pure raises \"Unsupported duration"
                    + " quantity\" below 1, which the floored modulo would answer)");
        }
        if (q.value() < 1) {
            throw new DialectCapability("a time bucket of quantity " + q.value() + " reached H2: Pure's timeBucket takes a"
                    + " quantity of at least 1 (\"Unsupported duration quantity\")");
        }
        if (unit == com.legend.sql.DatePart.MILLISECOND || unit == com.legend.sql.DatePart.MICROSECOND) {
            throw new DialectCapability("a " + unit + " time bucket reached H2: Pure's timeBucket takes YEARS down to"
                    + " SECONDS (\"Unsupported duration unit\"; PR #212's third audit, 2026-12-11)");
        }
        SqlExpr t = a.get(2);
        Long micros = bucketMicros(unit);
        if (micros != null) {
            String origin = unit == com.legend.sql.DatePart.WEEK ? "TIMESTAMP '1969-12-29 00:00:00'"
                    : "TIMESTAMP '1970-01-01 00:00:00'";
            SqlWriter.Piece size = w -> w.append("(CAST(").expr(n, 0).append(" AS BIGINT) * " + micros + ")");
            SqlWriter.Piece m = w -> w.append("DATEDIFF(MICROSECOND, " + origin + ", ").expr(t, 0).append(")");
            return writer.append("DATEADD(MICROSECOND, ").piece(m).append(" - MOD(MOD(").piece(m).append(", ")
                    .piece(size).append(") + ").piece(size).append(", ").piece(size).append("), " + origin + ")");
        }
        int months = unit == com.legend.sql.DatePart.MONTH ? 1 : unit == com.legend.sql.DatePart.YEAR ? 12 : 0;
        if (months == 0) {
            throw new DialectCapability("a " + unit + " time bucket has no H2 spelling");
        }
        SqlWriter.Piece k = w -> w.append("((EXTRACT(YEAR FROM ").expr(t, 0).append(") - 1970) * 12 + EXTRACT(MONTH FROM ")
                .expr(t, 0).append(") - 1)");
        SqlWriter.Piece size = w -> w.append("(CAST(").expr(n, 0).append(" AS BIGINT) * " + months + ")");
        return writer.append("DATEADD(MONTH, ").piece(k).append(" - MOD(MOD(").piece(k).append(", ").piece(size)
                .append(") + ").piece(size).append(", ").piece(size).append("), TIMESTAMP '1970-01-01 00:00:00')");
    }

    /** A fixed-length unit's length in microseconds, from a week down to a second (Pure's units); null for a calendar
     *  one, and for one below a second, which Pure's timeBucket refuses. */
    private static @com.legend.base.Nullable Long bucketMicros(com.legend.sql.DatePart unit) {
        return switch (unit) {
            case WEEK -> 7L * 86400000000L;
            case DAY -> 86400000000L;
            case HOUR -> 3600000000L;
            case MINUTE -> 60000000L;
            case SECOND -> 1000000L;
            case YEAR, QUARTER, MONTH, MILLISECOND, MICROSECOND, NANOSECOND, DAY_OF_YEAR, ISO_DAY_OF_WEEK -> null;
        };
    }

    /** date_diff (P7): DATEDIFF(UNIT, a, b) — probed sign parity (10 / -10) with the reference
     * date_diff('unit', a, b). */
    private SqlWriter dateDiffArm(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        return writer.append("DATEDIFF(").append(datePart(part(a.get(0)))).append(", ")
                .expr(a.get(1), 0).append(", ").expr(a.get(2), 0).append(")");
    }

    /** A date part as H2's {@code extract} and {@code DATEDIFF} name it (and, in lower case, its {@code date_trunc}). */
    private static String datePart(com.legend.sql.DatePart p) {
        return switch (p) {
            case YEAR -> "YEAR";
            case QUARTER -> "QUARTER";
            case MONTH -> "MONTH";
            case WEEK -> "WEEK";
            case DAY -> "DAY";
            case HOUR -> "HOUR";
            case MINUTE -> "MINUTE";
            case SECOND -> "SECOND";
            case MILLISECOND -> "MILLISECOND";
            case MICROSECOND -> "MICROSECOND";
            case NANOSECOND -> throw new DialectCapability("a nanosecond part has no measured H2 spelling (the"
                    + " Cypher island's nanosecond leg is DuckDB's)");
            case DAY_OF_YEAR -> "DOY";
            case ISO_DAY_OF_WEEK -> "ISODOW";
        };
    }

    /** split_part (R5c): H2 has no token pick — the probed EXACT spelling (empty tokens KEPT, missing token -> '',
     * matching DuckDB split_part on all 6 probed edges): separator-count CASE guard + REGEXP_REPLACE with
     * \Q\E-quoted separator (H2 regexes are java.util.regex). Literal single-char separator + literal positive index
     * only — the strategy rule emits nothing else. */
    private SqlWriter splitPartArm(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        if (a.get(1) instanceof SqlExpr.StringLit sep
                && sep.value().length() == 1
                && a.get(2) instanceof SqlExpr.IntLit ix && ix.value() >= 1) {
            String sepLit = stringLit(sep.value());
            String q = "\\Q" + sep.value() + "\\E";
            String cls = "[^" + q + "]*";
            String pat = stringLit("^(?:" + cls + q + "){"
                    + (ix.value() - 1) + "}(" + cls + ").*$");
            return writer.append("CASE WHEN (CHAR_LENGTH(").expr(a.get(0), 0).append(") - CHAR_LENGTH(REPLACE(")
                    .expr(a.get(0), 0).append(", ").append(sepLit).append(", ''))) < ").append(ix.value() - 1)
                    .append(" THEN '' ELSE REGEXP_REPLACE(").expr(a.get(0), 0).append(", ").append(pat)
                    .append(", '$1') END");
        }
        return writer.function("split_part", c.args());
    }

    /** regexp_extract(s, p[, g]): H2 spells REGEXP_SUBSTR(s, p, 1, 1, NULL, g) — probed 2.1.214: group g returns the
     * capture ('-1.3421E-8' -> '1.3421'); a MISS is NULL where DuckDB yields '' — COALESCE keeps the contract the
     * callers read ('' = the group did not match). */
    private SqlWriter regexpExtractArm(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        if (a.size() == 2 || a.size() == 3) {
            writer.append("COALESCE(REGEXP_SUBSTR(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0)
                    .append(", 1, 1, NULL, ");
            return (a.size() == 3 ? writer.expr(a.get(2), 0) : writer.append("0")).append("), '')");
        }
        return writer.function("regexp_extract", c.args());
    }

    /** The {@code REGEXP_FULL_MATCH} arm of {@link #call}. */
    private SqlWriter regexpFullMatch(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        writer.append("REGEXP_LIKE(").expr(a.get(0), 0).append(", ");
        return (a.get(1) instanceof SqlExpr.StringLit pl
                ? writer.append(stringLit("^(?:" + pl.value() + ")$"))
                : writer.append("CONCAT('^(?:', ").expr(a.get(1), 0).append(", ')$')")).append(")");
    }

    /** The {@code ERROR} arm of {@link #call}. */
    private SqlWriter errorArm(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        // optional second arg = 'line:col' provenance (PureSql.raise) —
        // same in-envelope U+001E convention as raiseEnvelope
        writer.append("SIGNAL('45000', CHAR(31) || ");
        if (c.args().size() > 1) {
            writer.expr(c.args().get(1), 0).append(" || CHAR(30) || ");
        }
        return writer.append("(").expr(a.get(0), 0).append(") || CHAR(31))");
    }

    /** H2 window-frame interval bounds want the SQL-standard QUOTED
     * SINGULAR form ({@code INTERVAL '3' DAY} — probed; DuckDB's bare
     * plural {@code INTERVAL 3 DAYS} is a syntax error). WEEKS has no
     * standard interval unit — 7-day multiples. */
    @Override
    protected String bound(SqlExpr.WindowCall.Frame.Bound b) {
        return switch (b) {
            case SqlExpr.WindowCall.Frame.Bound.IntervalPreceding p ->
                    h2Interval(p.n(), p.unit()) + " PRECEDING";
            case SqlExpr.WindowCall.Frame.Bound.IntervalFollowing f ->
                    h2Interval(f.n(), f.unit()) + " FOLLOWING";
            default -> super.bound(b);
        };
    }

    private static String h2Interval(long n, String unit) {
        String u = unit.toUpperCase(java.util.Locale.ROOT);
        if (u.equals("WEEKS") || u.equals("WEEK")) {
            return "INTERVAL '" + (n * 7) + "' DAY";
        }
        return "INTERVAL '" + n + "' "
                + (u.endsWith("S") ? u.substring(0, u.length() - 1) : u);
    }

    /** A DurationUnit's part -> H2 dateadd unit keyword (the
     * engine's extensionDefaults mapToDBUnitType; once duplicated in
     * legend-engine's SQL-text printer, deleted with A2, 2026-11-19 — semantic unit data, not
     * golden formatting). */
    private static String dateUnit(com.legend.sql.DatePart unit) {
        return switch (unit) {
            case YEAR -> "YEAR";
            case MONTH -> "MONTH";
            case WEEK -> "WEEK";
            case DAY -> "DAY";
            case HOUR -> "HOUR";
            case MINUTE -> "MINUTE";
            case SECOND -> "SECOND";
            case MILLISECOND -> "MILLISECOND";
            case MICROSECOND -> "MICROSECOND";
            case QUARTER, NANOSECOND, DAY_OF_YEAR, ISO_DAY_OF_WEEK -> throw new DialectCapability(
                    "interval unit '" + unit + "' reached a dialect without a dateadd unit");
        };
    }

    /** Collection VALUES ride the JSON carrier (§2b, probed 2.1.214):
     * {@code JSON_ARRAY(e1, ..., eN NULL ON NULL)} — NULL ON NULL keeps
     * DuckDB's [null] element semantics (default ABSENT drops them);
     * dates serialize as ISO strings. The executor's unwrap parses the
     * JSON text back to the element list. */
    @Override
    protected SqlWriter arrayLit(SqlWriter writer, java.util.List<SqlExpr> elements) {
        if (elements.isEmpty()) {
            return writer.append("JSON_ARRAY()");
        }
        return writer.append("JSON_ARRAY(").list(elements).append(" NULL ON NULL)");
    }

    /** Scalar -> variant JSON: {@code CAST(x AS JSON)} — probed
     * 2.1.214: numbers stay JSON numbers, booleans true/false, strings
     * quote; exact toVariant semantics. */
    @Override
    protected SqlWriter variantConstruct(SqlWriter writer, List<SqlExpr> a) {
        return writer.append("CAST(").expr(a.get(0), 0).append(" AS JSON)");
    }

    /** {@code SELECT * EXCEPT (...)} (probed 2.1.214, qualified and
     * bare — DuckDB's EXCLUDE is a syntax error here). */
    @Override
    protected String starExceptKeyword() {
        return "EXCEPT";
    }

    /** H2's row-order pseudo-column (probed 2.1.214: bare and inside
     * STRING_AGG's ORDER BY). */
    @Override
    protected String rowOrderColumn() {
        return "_ROWID_";
    }

    /** {@code format} with a literal template as {@code ||} concatenation
     * (see {@link #call}). */
    private SqlWriter formatAsConcat(SqlWriter writer, String template, List<SqlExpr> args) {
        writer.append("(");
        StringBuilder text = new StringBuilder();
        int slot = 0;
        boolean first = true;
        for (int i = 0; i < template.length(); i++) {
            char ch = template.charAt(i);
            if (ch != '%') {
                text.append(ch);
                continue;
            }
            if (i + 1 >= template.length()) {
                throw new DialectCapability("format template ends in a bare"
                        + " '%' — no H2 spelling");
            }
            char spec = template.charAt(++i);
            if (spec == '%') {
                text.append('%');
                continue;
            }
            if (spec != 'd' && spec != 's') {
                throw new DialectCapability("format specifier '%" + spec
                        + "' reached H2, which has no printf — only %d / %s"
                        + " concatenate");
            }
            if (slot >= args.size()) {
                throw new DialectCapability("format template has more slots"
                        + " than arguments");
            }
            if (text.length() > 0) {
                writer.append(first ? "" : " || ").append("'")
                        .append(text.toString().replace("'", "''")).append("'");
                first = false;
                text.setLength(0);
            }
            writer.append(first ? "" : " || ").append("CAST(").expr(args.get(slot++), 0).append(" AS VARCHAR)");
            first = false;
        }
        if (text.length() > 0 || first) {
            writer.append(first ? "" : " || ").append("'")
                    .append(text.toString().replace("'", "''")).append("'");
        }
        return writer.append(")");
    }

    // (The NULLS-LAST bare-key override is GONE — §7 slice-2 burn,
    // 2026-09-01: it conformed H2 to DuckDB's default for
    // self-consistency between our two executions, which inverted the
    // ENGINE's nulls-low ASC semantics on both. The base renderer now
    // pins engine placement explicitly on every bare key, so both
    // executions agree AND match the engine's own asserts.)

    /** FORMATDATETIME wants java.time patterns, not %-codes (probed
     * 2.1.214 byte-equal to DuckDB strftime on iso-micro, date, month/
     * weekday names, 12-hour + AM/PM). Literal text quotes ALWAYS —
     * the 'T' separator would otherwise parse as an era directive; the
     * enclosing {@code stringLit} doubles the quotes for SQL. */
    @Override
    protected String formatText(SqlExpr.FormatLit fl) {
        StringBuilder out = new StringBuilder();
        for (com.legend.sql.DateFmt p : fl.parts()) {
            out.append(switch (p) {
                case com.legend.sql.DateFmt.Text t ->
                        "'" + t.s().replace("'", "''") + "'";
                case com.legend.sql.DateFmt.Part part -> switch (part) {
                    case YEAR4 -> "yyyy";
                    case MONTH2 -> "MM";
                    case DAY2 -> "dd";
                    case HOUR2 -> "HH";
                    case MIN2 -> "mm";
                    case SEC2 -> "ss";
                    case SUBSEC_MICRO -> "SSSSSS";
                    /* nine-digit fractional seconds (the value-read
                     * wire decode, disagree-9 burn) — java.time nanos */
                    case SUBSEC_NANO -> "nnnnnnnnn";
                    // DuckDB %g trims trailing zeros — java.time has no
                    // trim token; the shape stays loud until witnessed.
                    case SUBSEC_MIN -> throw new DialectCapability(
                            "minimal-fraction date format reached a"
                            + " dialect without a trim-zeros token");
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

    /** DuckDB's QUANTILE_CONT(v, q) has no H2 spelling — the SQL-standard
     * inverse-distribution form PERCENTILE_CONT(q) WITHIN GROUP (ORDER BY
     * v), probed 2.1.214. The LIST collect rides the JSON carrier:
     * {@code JSON_ARRAYAGG(x [ORDER BY ... NULLS ...] NULL ON NULL)} —
     * probed grammar (order clause BEFORE the null clause), zero rows ->
     * NULL and [null] element parity with DuckDB list(). NULLS placement
     * renders EXPLICITLY (the base reducer drops nullOrder). Other
     * reducers render on the base. */
    @Override
    protected SqlWriter reducer(SqlWriter writer, com.legend.sql.SqlAgg.Reducer r) {
        return switch (r.fn()) {
            case SUM -> h2Aggregate(writer, "SUM", r);
            case COUNT -> h2Aggregate(writer, "COUNT", r);
            case AVG -> h2Aggregate(writer, "AVG", r);
            case MIN -> h2Aggregate(writer, "MIN", r);
            case MAX -> h2Aggregate(writer, "MAX", r);
            // Pure's first() over a group is ANY non-empty value (empties vanish from a collection); H2 2.1.214 has no
            // ANY_VALUE, so a comparable scalar takes MIN (anyValue)
            case ANY_VALUE -> r.args().size() == 1 && !r.distinct() && r.orderBy().isEmpty() ? anyValue(writer, r)
                    : h2Aggregate(writer, "ANY_VALUE", r);
            case STDDEV_SAMP -> h2Aggregate(writer, "STDDEV_SAMP", r);
            case STDDEV_POP -> h2Aggregate(writer, "STDDEV_POP", r);
            case VAR_SAMP -> h2Aggregate(writer, "VAR_SAMP", r);
            case VAR_POP -> h2Aggregate(writer, "VAR_POP", r);
            case MEDIAN -> h2Aggregate(writer, "MEDIAN", r);
            case MODE -> h2Aggregate(writer, "MODE", r);
            case STRING_AGG -> h2Aggregate(writer, "STRING_AGG", r);
            case LIST -> r.args().size() == 1 && !r.distinct() ? listOfValues(writer, r)
                    : h2Aggregate(writer, "LIST", r);
            // the reducer's single order key IS the within-group order (a descending percentile); none = ascending
            case QUANTILE_CONT -> withinGroupShaped(r) ? percentile(writer, "PERCENTILE_CONT", r)
                    : h2Aggregate(writer, "QUANTILE_CONT", r);
            case QUANTILE_DISC -> withinGroupShaped(r) ? percentile(writer, "PERCENTILE_DISC", r)
                    : h2Aggregate(writer, "QUANTILE_DISC", r);
            case CORR -> h2Aggregate(writer, "CORR", r);
            case COVAR_SAMP -> h2Aggregate(writer, "COVAR_SAMP", r);
            case COVAR_POP -> h2Aggregate(writer, "COVAR_POP", r);
            case ARG_MAX -> argExtreme(writer, " DESC", r);
            case ARG_MIN -> argExtreme(writer, " ASC", r);
            case BOOL_AND -> h2Aggregate(writer, "BOOL_AND", r);
            case BOOL_OR -> h2Aggregate(writer, "BOOL_OR", r);
            case VARIANCE -> h2Aggregate(writer, "VARIANCE", r);
            case STDDEV -> h2Aggregate(writer, "STDDEV", r);
            case WAVG, HASH_LIST, IS_DISTINCT_MARK, UNIQUE_VALUE_ONLY -> throw loweringMarker(r);
            // lite's ema, an ordered window's: no spelling here yet
            case EMA -> throw unspelled(r);
            // a window function is a ranking or value function, never an aggregate (windowCall writes it)
            case ROW_NUMBER, RANK, DENSE_RANK, PERCENT_RANK, CUME_DIST, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE,
                 NTH_VALUE -> throw windowFunction(r);
        };
    }

    /** {@code maxBy}/{@code minBy} (SQL's ARG_MAX/ARG_MIN, which H2 has neither of: "Function ARG_MIN not found",
     *  a trader screen's VWAP, 2026-10-25): the value at the first place of the group's values ordered
     *  by the key, the rows whose key or value is NULL left out, as DuckDB's arg_min leaves them -- Postgres's spelling
     *  (which leaves out the NULL keys only). A tie on the key takes any of the tied rows' values, as ARG_MAX does. Each
     *  IS NOT NULL's operand at the precedence {@link #isNotNullTest} gives it, so a boolean value built with AND or OR
     *  stays one operand (PR #212's audit, 2026-12-10: `k IS NOT NULL AND a = 1 OR c = 1 IS NOT NULL` kept a NULL key). */
    private SqlWriter argExtreme(SqlWriter writer, String direction, com.legend.sql.SqlAgg.Reducer r) {
        return argExtreme(writer, direction, r, null);
    }

    /** The same over a window: the window's {@code OVER} on the array's aggregate, inside its first place's read --
     *  after the read it is no window function at all (2026-11-14, the H2 lane: {@code ARRAY_GET(...) OVER ()} a
     *  syntax error). */
    private SqlWriter argExtreme(SqlWriter writer, String direction, com.legend.sql.SqlAgg.Reducer r,
            SqlExpr.@com.legend.base.Nullable WindowCall window) {
        if (r.args().size() != 2 || r.distinct() || !r.orderBy().isEmpty()) {
            throw new DialectCapability(r.fn() + " of this shape reached H2");
        }
        writer.append("ARRAY_GET(ARRAY_AGG(").expr(r.args().get(0), 0).append(" ORDER BY ")
                .expr(r.args().get(1), 0).append(direction).append(") FILTER (WHERE ")
                .expr(r.args().get(1), 4).append(" IS NOT NULL AND ").expr(r.args().get(0), 4)
                .append(" IS NOT NULL)");
        if (window != null) {
            over(writer, window);
        }
        return writer.append(", 1)");
    }

    /** {@inheritDoc} maxBy and minBy as windows: {@link #argExtreme}'s read of the first place wraps the aggregate, so
     *  the window is written inside it. */
    @Override
    protected SqlWriter windowCall(SqlWriter writer, SqlExpr.WindowCall w) {
        if (w.fn() instanceof com.legend.sql.SqlAgg.Reducer r && r.fn() == com.legend.sql.SqlAgg.Fn.ARG_MAX) {
            return argExtreme(writer, " DESC", r, w);
        }
        if (w.fn() instanceof com.legend.sql.SqlAgg.Reducer r && r.fn() == com.legend.sql.SqlAgg.Fn.ARG_MIN) {
            return argExtreme(writer, " ASC", r, w);
        }
        return super.windowCall(writer, w);
    }

    /** An aggregate by its name; an ordered one pins the reference NULL placement too (the sortKey pin's
     *  aggregate-internal twin — witnessed: sorted joinStrings led with TDSNull under H2's NULLS-FIRST default). */
    private SqlWriter h2Aggregate(SqlWriter writer, String name, com.legend.sql.SqlAgg.Reducer r) {
        if (r.orderBy().isEmpty()) {
            return aggregate(writer, name, r);
        }
        writer.append(name).append("(").append(r.distinct() ? "DISTINCT " : "");
        if (r.args().isEmpty()) {
            writer.append("*");
        } else {
            writer.list(r.args());
        }
        return writer.append(" ORDER BY ").join(r.orderBy(), ", ", (w, k) -> w.expr(k.expr(), 0)
                .append(k.ascending() ? " ASC" : " DESC")
                .append(k.nullOrder() == null
                        ? (k.ascending() ? " NULLS LAST" : " NULLS FIRST")
                        : k.nullOrder() == com.legend.sql.SqlSelect.SortKey.NullOrder.NULLS_FIRST
                                ? " NULLS FIRST" : " NULLS LAST"))
                .append(")");
    }

    /** Pure's first() over a group is ANY non-empty value (empties
     * vanish from a collection); H2 2.1.214 has no ANY_VALUE, so a
     * comparable scalar takes MIN, which is such a value. A JSON or
     * array carrier has no order to take a minimum over: a wall,
     * never a guess (rebuild W0.6 push 13, E5). */
    private SqlWriter anyValue(SqlWriter writer, com.legend.sql.SqlAgg.Reducer r) {
        SqlExpr arg = r.args().get(0);
        if (arg.type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() instanceof com.legend.sql.SqlType.Scalar sc
                && sc != com.legend.sql.SqlType.Scalar.JSON) {
            return writer.append("MIN(").expr(arg, 0).append(")");
        }
        throw new DialectCapability("first() over a group of "
                + (arg.type() instanceof com.legend.sql.TypeFact.Typed t2 ? t2.type() : arg.type())
                + " values has no H2 spelling: this H2 has no ANY_VALUE and MIN needs a comparable scalar");
    }

    /** A percentile H2 writes WITHIN GROUP: a value and a level, at most one order key. */
    private static boolean withinGroupShaped(com.legend.sql.SqlAgg.Reducer r) {
        return r.args().size() == 2 && !r.distinct() && r.orderBy().size() <= 1;
    }

    /** {@code name(level) WITHIN GROUP (ORDER BY value[ DESC])}. */
    private SqlWriter percentile(SqlWriter writer, String name, com.legend.sql.SqlAgg.Reducer r) {
        boolean desc = !r.orderBy().isEmpty()
                && !r.orderBy().get(0).ascending();
        return writer.append(name).append("(")
                .expr(r.args().get(1), 0).append(") WITHIN GROUP (ORDER BY ").expr(r.args().get(0), 0)
                .append(desc ? " DESC" : "").append(")");
    }

    /** A list of the group's values: {@code JSON_ARRAYAGG(x[ ORDER BY keys] NULL ON NULL)}. H2 2.5.252 rewrites an
     *  ORDERED {@code JSON_ARRAYAGG} nested anywhere in a derived table with its null clause BEFORE its {@code ORDER BY}
     *  and then refuses its own text ("expected )"; probed 2026-11-22, item 3's S4, on a derived table, a scalar
     *  subquery inside one, and a grouped one: every form fails, a top-level one passes). So an ordered list of a value
     *  the typing proves never NULL is written with no null clause (ABSENT and NULL ON NULL agree where no NULL
     *  arrives: the database judge's typed lists, which drop their NULLs); every other list keeps NULL ON NULL, its
     *  [null] element DuckDB's (the S4 audit's MEDIUM 3: the omission scoped to the ordered form H2 cannot spell). */
    private SqlWriter listOfValues(SqlWriter writer, com.legend.sql.SqlAgg.Reducer r) {
        SqlExpr value = r.args().get(0);
        boolean neverNull = !r.orderBy().isEmpty() && value.type() instanceof com.legend.sql.TypeFact.Typed t
                && !t.nullable();
        writer.append("JSON_ARRAYAGG(").expr(value, 0);
        if (!r.orderBy().isEmpty()) {
            // a key with no null order written explicitly, as every sort key is (AnsiSqlRenderer.sortKey: NULL the
            // largest), never left to the session's default ordering, which differs by connection (the second
            // independent audit of 2026-12-03, F9: legend-engine's door's H2 sessions order NULL high, lite's low)
            writer.append(" ORDER BY ").join(r.orderBy(), ", ", (w, k) -> sortKey(w, k));
        }
        return writer.append(neverNull ? ")" : " NULL ON NULL)");
    }

    /** Banker's ROUND (probed on 2.1.214 against DuckDB ROUND_EVEN over
     * 2.5/3.5/-2.5/0.125/0.135/2.4 — all six equal): exact-.5 fractions
     * steer to the even integer of the scaled value, everything else is
     * plain ROUND. */
    @Override
    protected SqlWriter roundHalfEven(SqlWriter writer, List<SqlExpr> a) {
        SqlWriter.Piece p = a.size() == 1 ? w -> w.append("1")
                : w -> w.append("POWER(10, ").expr(a.get(1), 0).append(")");
        SqlWriter.Piece scaled = w -> w.append("(").expr(a.get(0), 6).append(" * ").piece(p).append(")");
        return writer.append("(CASE WHEN ").piece(scaled).append(" - FLOOR(").piece(scaled).append(") = 0.5")
                .append(" THEN (CASE WHEN MOD(CAST(FLOOR(").piece(scaled).append(") AS BIGINT), 2) = 0 THEN FLOOR(")
                .piece(scaled).append(") ELSE FLOOR(").piece(scaled).append(") + 1 END)").append(" ELSE ROUND(")
                .piece(scaled).append(") END / ").piece(p).append(")");
    }

    /** SQL-standard constructor, probed on 2.1.214:
     * {@code JSON_OBJECT('k': v, ...)}. The kv list alternates
     * key-expression, value-expression. */
    @Override
    protected SqlWriter jsonArray(SqlWriter writer, SqlExpr.JsonArray j) {
        return writer.append("JSON_ARRAY(").list(j.elements()).append(")");
    }

    @Override
    protected SqlWriter jsonObject(SqlWriter writer, SqlExpr.JsonObject j) {
        writer.append("JSON_OBJECT(");
        List<SqlExpr> kv = j.kv();
        for (int i = 0; i + 1 < kv.size(); i += 2) {
            if (i > 0) {
                writer.append(", ");
            }
            writer.expr(kv.get(i), 0).append(": ").expr(kv.get(i + 1), 0);
        }
        return writer.append(')');
    }

    /** SQL-standard aggregate, probed on 2.1.214:
     * {@code COALESCE(JSON_ARRAYAGG(v ORDER BY ...), JSON '[]')} — the
     * COALESCE keeps the graph contract's empty-array-over-zero-rows. */
    @Override
    protected SqlWriter jsonArrayAgg(SqlWriter writer, SqlExpr.JsonArrayAgg j) {
        writer.append("COALESCE(JSON_ARRAYAGG(").expr(j.value(), 0);
        if (!j.orderKeys().isEmpty()) {
            writer.append(" ORDER BY ").join(j.orderKeys(), ", ", (w, k) -> w.expr(k.expr(), 0)
                    .append(k.desc() ? " DESC" : " ASC").append(" NULLS LAST"));
        }
        return writer.append("), JSON '[]')");
    }

    /** A cast TO JSON is the PARSE intent (DuckDB's CAST parses; {@code fromJson(text)} lowers to it) -- but H2's
     *  CAST from VARCHAR QUOTES the text as a JSON string instead (probed: {@code CAST('[10,20]' AS JSON)} is
     *  {@code "[10,20]"}, a string). The parsing spellings: {@code JSON '...'} for a literal, {@code (x FORMAT JSON)}
     *  for dynamic text. Until 2026-10-29 only {@code H2Modern} spelled them and this dialect's {@code fromJson}
     *  answered a JSON STRING (the result boundary program's track F, the homework README §9): measured that day on
     *  2.1.214 and 2.2.224, both spellings parse there too. TO_VARIANT keeps the quoting CAST
     *  ({@link #variantConstruct}): that IS toVariant's string semantics. */
    private SqlWriter jsonParseCast(SqlWriter writer, SqlExpr.Cast c) {
        if (c.value() instanceof SqlExpr.StringLit sl) {
            return writer.append("JSON ").append(stringLit(sl.value()));
        }
        if (c.value() instanceof SqlExpr.NullLit) {
            // a typed NULL stays SQL's NULL: (NULL FORMAT JSON) is JSON's null, not SQL's (measured 2.1.214:
            // (CAST(NULL AS VARCHAR) FORMAT JSON) IS NULL is false)
            return writer.append("CAST(NULL AS JSON)");
        }
        return writer.append("(").expr(c.value(), 0).append(" FORMAT JSON)");
    }

    /** Boolean-to-text diverges: H2 CAST(bool AS VARCHAR) prints
     * 'TRUE', the reference 'true' (witnessed: assertEquals true vs
     * TRUE). A STRUCTURALLY BOOLEAN value casting to VARCHAR spells the
     * reference text via CASE — detection is by node shape (EXISTS,
     * literals, comparisons, logic, null tests, membership), never by
     * guessing a column's type. */
    /** parseInteger, guarded ({@link #guardedParseInt}); the cast reads the text the grammar admitted alone. */
    private SqlWriter parseInteger(SqlWriter writer, SqlExpr x) {
        SqlWriter.Piece matches = w -> w.append("REGEXP_LIKE(").expr(x, 0).append(", '^[+-]?[0-9]+$')");
        return guardedParseInt(writer, x, matches,
                w -> w.append("CAST(").piece(admitted(x, matches)).append(" AS BIGINT)"));
    }

    /** The text a parse's grammar admitted, else NULL: H2 folds a cast of a constant when it PREPARES the statement,
     *  in a CASE arm never taken too (the golden net, 2026-11-17: parseInteger('abc') raised H2's "Data conversion
     *  error" before the guard chose), so the conversion is written over this, which folds to NULL where the grammar
     *  refuses and leaves the guard's named raise to answer. */
    private static SqlWriter.Piece admitted(SqlExpr x, SqlWriter.Piece matches) {
        return w -> w.append("CASE WHEN ").piece(matches).append(" THEN ").expr(x, 0).append(" END");
    }

    /** Whether {@code v} navigates a value H2 carries as JSON (a variant's path, a struct's field): its result is JSON,
     *  read as a typed value only through a cast ({@link #variantAwareCast}). */
    private static boolean navigation(SqlExpr v) {
        return v instanceof SqlExpr.Call call && (call.fn() == SqlFn.VARIANT_GET || call.fn() == SqlFn.VARIANT_ELEMENTS)
                || v instanceof SqlExpr.StructGet;
    }

    /** {@inheritDoc} Not a navigation's: H2 holds it as JSON ({@link #navigation}). */
    @Override
    protected boolean judgesAsHeld(SqlExpr.Cast c) {
        return super.judgesAsHeld(c) && !navigation(c.value());
    }

    @Override
    protected SqlWriter variantAwareCast(SqlWriter writer, SqlExpr.Cast c) {
        if (c.target() instanceof com.legend.sql.SqlType.Array && c.value() instanceof SqlExpr.ArrayLit empty
                && empty.elements().isEmpty()) {
            // the EMPTY list given its element type: H2 carries a list as JSON, which has
            // no element type to cast to -- the list as it is written (as listLength reads an Array-typed cast).
            // Step 6B, slice 6: CAST(JSON_ARRAY() AS BIGINT[]) was a syntax error
            return writer.expr(c.value(), 0);
        }
        if (c.target() == com.legend.sql.SqlType.Scalar.TIMESTAMP && judged(c)) {
            // a judge's instant written as its text (register S399; S181, the user's rule of 2026-11-22): read as a
            // TIMESTAMP(9), every digit a literal here keeps -- H2's cast to TIMESTAMP rounds a seventh -- and a text
            // with a nonzero digit past the ninth refused, never rounded (a value H2 types as a date-time is compared
            // as it holds it: judgesAsHeld); a field of a struct H2 carries as JSON read as its text first
            SqlExpr v = navigation(c.value())
                    ? new SqlExpr.Cast(c.value(), com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.JUDGE)
                    : c.value();
            return judgedText(writer, v, 9, w -> w.append("REGEXP_LIKE(").expr(v, 0).append(", '" + digitPast(9) + "')"),
                    w -> w.append("CAST(").expr(v, 0).append(" AS TIMESTAMP(9))"));
        }
        // a double's Float literal is H2's double already (floatLiteral: CAST(x AS DOUBLE PRECISION)): its cast to a
        // double is the identity, never written again (S20's waste look, 2026-11-17)
        if (c.target() == com.legend.sql.SqlType.Scalar.DOUBLE && c.value() instanceof SqlExpr.FloatLit f && f.isDouble()
                && Double.isFinite(f.value())) {
            return writer.expr(f, 0);
        }
        // parseFloat: a refusal raised H2's own conversion error, never lite's kind (the user's error design,
        // 2026-11-16): legend-pure's grammar, Java regex (\p{Space} for the POSIX class REGEXP_LIKE does not read),
        // the trailing f stripped before H2's cast, which holds NaN and Infinity itself (Phase 8)
        if (isParseFloat(c)) {
            SqlExpr x = c.value();
            SqlWriter.Piece matches = w -> w.append("REGEXP_LIKE(").expr(x, 0)
                    .append(", '" + FLOAT_GRAMMAR.replace("[[:space:]]", "\\p{Space}") + "')");
            return guardedParseFloat(writer, x, matches,
                    w -> w.append("CAST(TRIM(REGEXP_REPLACE(").piece(admitted(x, matches))
                            .append(", '[fF]\\p{Space}*$', '')) AS DOUBLE PRECISION)"));
        }
        if (c.target() == com.legend.sql.SqlType.Scalar.JSON) {
            return jsonParseCast(writer, c);
        }
        // a scalar cast over a navigation extracts TEXT first: H2 rejects JSON -> number/boolean casts outright and
        // its VARCHAR cast is the value's JSON text (probed). A JSON STRING is that text unquoted and unescaped: H2
        // normalizes a string when it parses it -- an escaped solidus is a solidus, a backslash-u escape of any but a
        // control character the character itself -- so its text escapes only a quote, a backslash and a control
        // character (backslash-b, -f, -n, -r, -t, or backslash-u and four hex digits), each of which STRINGDECODE (the
        // Java string literal's decoding) reads back exactly, an escaped backslash before a u included (measured on
        // 2.5.252, the JSON pass's H2 fix, 2026-11-11: until then
        // TRIM stripped the quotes and kept every escape, so "a\\b" read a\\b, and a string's own edge quotes went
        // with them). H2 has no JSON_VALUE. A number or a boolean is its text; a JSON null is SQL's NULL (its text the
        // word null, where a JSON string "null" is quoted); a decimal target takes the text as a scalar one does (the
        // lane round 33's stress finding, 2026-11-10)
        // (a value typed JSON -- a variant, an Any's carrier -- read as a number, a decimal or a Boolean the same way:
        // H2 refuses the direct cast, the audit of 2026-11-22; its VARCHAR cast stays the JSON text, the variant's)
        boolean jsonValue = c.value().type() instanceof com.legend.sql.TypeFact.Typed jt
                && jt.type() == com.legend.sql.SqlType.Scalar.JSON && c.target() != com.legend.sql.SqlType.Scalar.VARCHAR;
        if ((navigation(c.value()) || jsonValue) && (c.target() instanceof com.legend.sql.SqlType.Scalar
                || c.target() instanceof com.legend.sql.SqlType.Decimal)) {
            writer.append("CAST(CASE WHEN CAST(").expr(c.value(), 0).append(" AS VARCHAR) LIKE '\"%' THEN STRINGDECODE(")
                    .append("SUBSTRING(CAST(").expr(c.value(), 0).append(" AS VARCHAR), 2, LENGTH(CAST(")
                    .expr(c.value(), 0).append(" AS VARCHAR)) - 2)) ELSE NULLIF(CAST(").expr(c.value(), 0)
                    .append(" AS VARCHAR), 'null') END AS ");
            return writer.append(castTypeName(c.target())).append(")");
        }
        // leg 3.1b (the H2 grid canon spelled a BOOLEAN COLUMN as 'FALSE' —
        // two rows the since-deleted byte channel lost): a
        // value whose TYPE FACT is BOOLEAN takes the reference spelling
        // too, not only a boolean-SHAPED expression
        boolean booleanFact = c.value().type() instanceof com.legend.sql.TypeFact.Typed tf
                && tf.type() == com.legend.sql.SqlType.Scalar.BOOLEAN;
        if (c.target() == com.legend.sql.SqlType.Scalar.VARCHAR
                && (booleanFact || booleanShaped(c.value()))) {
            return writer.append("CASE WHEN ").expr(c.value(), 0).append(" THEN 'true' WHEN NOT ").expr(c.value(), 0)
                    .append(" THEN 'false' END");
        }
        return super.variantAwareCast(writer, c);
    }

    /** {@code JSON_TYPE}: H2 has no {@code json_type} (2026-11-05: the database judge's canon reached it once H2's JSON
     *  navigation was spelled); its kind read from the SQL standard's {@code IS JSON} predicates and the value's text
     *  ({@code CAST} to VARCHAR keeps the JSON spelling), named as {@link #jsonKindName} names it -- probed on 2.5.252
     *  over every kind, a navigation's result included. SQL's NULL answers NULL, as DuckDB's does. */
    private SqlWriter jsonType(SqlWriter writer, SqlExpr x) {
        writer.append("(CASE WHEN (").expr(x, 0).append(") IS NULL THEN NULL WHEN (").expr(x, 0)
                .append(") IS JSON OBJECT THEN ").append(stringLit(jsonKindName(com.legend.sql.JsonKind.OBJECT)))
                .append(" WHEN (").expr(x, 0).append(") IS JSON ARRAY THEN ")
                .append(stringLit(jsonKindName(com.legend.sql.JsonKind.ARRAY)));
        writer.append(" WHEN CAST((").expr(x, 0).append(") AS VARCHAR) = 'null' THEN ")
                .append(stringLit(jsonKindName(com.legend.sql.JsonKind.NULL)))
                .append(" WHEN CAST((").expr(x, 0).append(") AS VARCHAR) IN ('true', 'false') THEN ")
                .append(stringLit(jsonKindName(com.legend.sql.JsonKind.BOOLEAN)))
                .append(" WHEN CAST((").expr(x, 0).append(") AS VARCHAR) LIKE '\"%' THEN ")
                .append(stringLit(jsonKindName(com.legend.sql.JsonKind.STRING)))
                .append(" WHEN REGEXP_LIKE(CAST((").expr(x, 0).append(") AS VARCHAR), '^-?[0-9]+$') THEN ")
                .append(stringLit(jsonKindName(com.legend.sql.JsonKind.INTEGER)));
        return writer.append(" ELSE ").append(stringLit(jsonKindName(com.legend.sql.JsonKind.FLOAT))).append(" END)");
    }

    /** {@code ASIN} and {@code ACOS}: NaN outside the domain, as the engine's H2 answers. The function reads its
     *  argument CLAMPED to the domain: H2 folds a constant inside a CASE's untaken branch too, and raises on
     *  {@code acos(2.0)} there (measured on 2.5.252); the CASE picks NaN outside the domain. An absent argument stays
     *  absent, as {@code acos(NULL)} is on the engine's H2: NULL fails the BETWEEN, so NaN is the arm of a present
     *  argument alone and a NULL falls through the CASE to NULL (2026-11-06: an ELSE NaN answered {@code true} for
     *  {@code $x.rateOpt->map(v|$v->sin()->acos()->greaterThan(1.3))} over an absent value, the stress corpus's
     *  VN_Acos and VN_Asin on the H2 lane; SQLite's and MariaDB's guards test for NULL first, for the same reason). */
    private SqlWriter inverseTrig(SqlWriter writer, SqlExpr.Call c) {
        String fn = c.fn() == SqlFn.ASIN || c.fn() == SqlFn.ASIN_IN_DOMAIN ? "asin" : "acos";
        if (c.fn() == SqlFn.ASIN || c.fn() == SqlFn.ACOS) {
            return domainGuarded(writer, fn, c.args());
        }
        // within the domain by the statement's own guard: the function over its argument clamped all the same,
        // because H2 folds a constant inside a CASE's untaken branch too and raises on acos(2.0) there
        return writer.append(fn).append("(LEAST(GREATEST(").expr(c.args().get(0), 0).append(", -1), 1))");
    }

    /** The guarded form of {@link #inverseTrig}: {@code ASIN} and {@code ACOS} themselves. */
    private SqlWriter domainGuarded(SqlWriter writer, String fn, List<SqlExpr> a) {
        return writer.append("(CASE WHEN (").expr(a.get(0), 0).append(") BETWEEN -1 AND 1 THEN ").append(fn)
                .append("(LEAST(GREATEST(").expr(a.get(0), 0).append(", -1), 1)) WHEN (").expr(a.get(0), 0)
                .append(") IS NOT NULL THEN CAST('NaN' AS DOUBLE PRECISION) END)");
    }

    /** {@code CARDINALITY} counts a JSON array's elements (probed: 3 for {@code '[1,2,3]'}); an Array-typed cast over
     *  the list only re-types it and is unwrapped. */
    private SqlWriter listLength(SqlWriter writer, SqlExpr.Call c) {
        if (c.args().size() != 1) {
            throw new IllegalArgumentException("LIST_LENGTH takes one list, given " + c.args().size());
        }
        SqlExpr arg = c.args().get(0);
        if (arg instanceof SqlExpr.Cast ac && ac.target() instanceof com.legend.sql.SqlType.Array) {
            arg = ac.value();
        }
        return writer.append("CARDINALITY(").expr(arg, 0).append(")");
    }

    /** {@code (x)."key"} / {@code (x)[i+1]}: a dynamic key has no spelling (field access is an identifier) and meets
     *  the base renderer's wall. */
    @Override
    protected SqlWriter variantGet(SqlWriter writer, List<SqlExpr> args) {
        if (args.get(1) instanceof SqlExpr.StringLit root && root.value().equals("$")) {
            // the root is the value itself (a Variant read as its text: CastPolicy; item 3's S4: until 2026-11-22 the
            // field "$", which H2 reads as no member)
            return writer.append("(").expr(args.get(0), 0).append(")");
        }
        if (args.get(1) instanceof SqlExpr.StringLit key) {
            return writer.append("(").expr(args.get(0), 7).append(").\"")
                    .append(key.value().replace("\"", "\"\"")).append("\"");
        }
        if (args.get(1) instanceof SqlExpr.IntLit ix) {
            return writer.append("(").expr(args.get(0), 7).append(")[").append(ix.value() + 1).append("]");
        }
        return super.variantGet(writer, args);
    }

    /** A struct value rides the JSON-object carrier: a literal is {@code JSON_OBJECT} (canonical field order), a field
     *  read is navigation. */
    @Override
    protected SqlWriter structLit(SqlWriter writer, SqlExpr.StructLit s) {
        return writer.append("JSON_OBJECT(")
                .join(s.fields(), ", ", (w, f) -> w.append(stringLit(f.name())).append(": ").expr(f.value(), 0))
                .append(")");
    }

    @Override
    protected SqlWriter structGet(SqlWriter writer, SqlExpr.StructGet g) {
        return writer.append("(").expr(g.source(), 7).append(").\"").append(g.field().replace("\"", "\"\""))
                .append("\"");
    }

    private static boolean booleanShaped(SqlExpr e) {
        return switch (e) {
            case SqlExpr.BoolLit ignored -> true;
            case SqlExpr.Exists ignored -> true;
            case SqlExpr.Membership ignored -> true;
            case SqlExpr.Group g -> booleanShaped(g.inner());
            case SqlExpr.Call c -> switch (c.fn()) {
                case AND, OR, NOT, XOR, EQUAL, NOT_EQUAL, LESS, LESS_EQUAL,
                     GREATER, GREATER_EQUAL, IS_NULL, IS_NOT_NULL, IN,
                     IS_DISTINCT_FROM, NULL_SAFE_EQUAL, NULL_SAFE_NOT_EQUAL,
                     STARTS_WITH, ENDS_WITH -> true;
                default -> false;
            };
            default -> false;
        };
    }

    /** translate, where H2's means the same: its TRANSLATE keeps a character of {@code from} past {@code to}'s end
     *  ({@code translate('abcabc', 'abc', 'x')} is {@code xbcxbc} on 2.4.240, measured 2026-10-15), where the function
     *  removes it ({@code xx}). So it is spelled only when {@code to}, a literal, is at least as long as {@code from}, a
     *  literal, and refused otherwise: H2's own answer would be a different one. */
    private static SqlWriter translate(SqlWriter writer, java.util.List<SqlExpr> a) {
        if (a.get(1) instanceof SqlExpr.StringLit from && a.get(2) instanceof SqlExpr.StringLit to
                && to.value().codePointCount(0, to.value().length())
                        >= from.value().codePointCount(0, from.value().length())) {
            return writer.function("translate", a);
        }
        throw new DialectCapability("TRANSLATE reached H2 with a to shorter than its from, or either not a literal:"
                + " H2's TRANSLATE keeps the characters translate removes");
    }

    /** Pure's splitPart with the engine's meaning (commons split: the separator is a SET of
     *  characters, adjacent separators collapse, 1-based part, NULL past the end) in plain H2:
     *  the part-th maximal run of non-separator characters, {@code REGEXP_SUBSTR(s, '[^…]+', 1, part)},
     *  which is NULL when there is no such run. Each separator character is written as
     *  {@code \x{h…}}, so no character is special inside the class. It used to call
     *  {@code legend_h2_extension_split_part}, a function only the engine's H2 (and our test
     *  harness) installs, so product SQL failed on a plain H2 (execution plan W0.2(a)); that
     *  spelling was legend-engine's golden text's alone (gone with it, A2, 2026-11-19). A separator that
     *  is not a literal has no spelling here and is refused. */
    @Override
    protected SqlWriter splitPartCall(SqlWriter writer, java.util.List<SqlExpr> a) {
        if (!(a.get(1) instanceof SqlExpr.StringLit sep) || sep.value().isEmpty()) {
            throw new DialectCapability(
                    "splitPart on H2 needs a literal, non-empty separator");
        }
        StringBuilder cls = new StringBuilder("[^");
        sep.value().codePoints().forEach(cp ->
                cls.append("\\x{").append(Integer.toHexString(cp)).append('}'));
        cls.append("]+");
        return writer.append("REGEXP_SUBSTR(").expr(a.get(0), 0).append(", ").append(stringLit(cls.toString()))
                .append(", 1, ").expr(a.get(2), 0).append(")");
    }

    /** {@inheritDoc} Its JSON_TYPE (an emulation, {@link #jsonType}) answers DuckDB's names. */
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
        throw new DialectCapability("a TYPEOF compared with " + type + "'s name reached H2");
    }

    /** {@inheritDoc} Measured on H2 2.x (2026-10-18, the writes' leg 2): the standard spellings, an alias written with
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

    /** {@inheritDoc} {@code CAST(value AS JSON)} (the seam program's S3c, 2026-10-30). */
    @Override
    protected SqlWriter variantOf(SqlWriter writer, SqlWriter.Piece value) {
        return writer.append("CAST(").piece(value).append(" AS JSON)");
    }

    /** {@inheritDoc} {@code JSON_ARRAY(c1, c2, ... NULL ON NULL)}, as {@link #arrayLit} writes a list (the seam
     *  program's S3c, 2026-10-30; measured on 2.1.214: {@code [1,"a"]}, {@code [2,null]}). */
    @Override
    protected SqlWriter arrayOfCells(SqlWriter writer, SqlWriter.Piece cell) {
        return writer.append("JSON_ARRAY(").region("", ", ", null, cell).append(" NULL ON NULL)");
    }

    /** {@inheritDoc} Measured on H2 2.1.214 (the seam program's S3c, 2026-10-30). */
    @Override
    protected boolean writesGridReports() {
        return true;
    }

    /** {@inheritDoc} The value's six-decimal DECIMAL text, trimmed; H2's NaN and infinities, which no DECIMAL holds, as its own text of them, Java's (NaN exceeds every number, so one test finds the three; measured on 2.5.252, 2026-11-15). */
    @Override
    @SpellingArm
    protected SqlWriter floatToText(SqlWriter writer, SqlExpr x) {
        writer.append("CASE WHEN ABS(").expr(x, 0).append(") > 1.7976931348623157E308 THEN CAST(").expr(x, 0)
                .append(" AS VARCHAR) ELSE ");
        trimmedSix(writer, "rtrim", w -> w.append("CAST(CAST(").expr(x, 0).append(" AS DECIMAL(1000, 6)) AS VARCHAR)"));
        return writer.append(" END");
    }

    /** A Float literal is the double (S20, Phase 5b, 2026-11-17): H2 reads an exponent literal as a DECFLOAT and a
     *  plain one as a NUMERIC (measured, 2.5.252), so the double's digits cast; a negative zero cast from its text (the
     *  orchestrator's round 56, 2026-11-15: -0.0 was written 0.0). */
    @Override
    protected String floatLiteral(double v) {
        if (v == 0.0 && Double.doubleToRawLongBits(v) != 0L) {
            return "CAST('-0.0' AS DOUBLE PRECISION)";
        }
        return Double.isFinite(v) ? "CAST(" + Double.toString(v) + " AS DOUBLE PRECISION)" : super.floatLiteral(v);
    }

    /** The {@code REGEXP_REPLACE} arm of the call switch: the call's options are DuckDB's, as every dialect reads them
     *  (MariaDb's, SQLite's and Postgres's arms) -- {@code 'g'} every match, {@code 'i'} and {@code 'c'} the case.
     *  H2's {@code REGEXP_REPLACE} is Java's {@code String.replaceAll} (its replacement Java's, {@code $n} a group, as
     *  Pure's own {@code regexpReplace} reads it) and takes the case as its own flags ({@code 'i'}, {@code 'c'}). The
     *  first match alone is written as MariaDb's arm writes it: the pattern anchored after the shortest prefix,
     *  {@code ^([\s\S]*?)(pattern)}, replaced by the prefix ({@code $1}) and the replacement with its group references
     *  moved by two, a digit that begins the replacement escaped so it joins no group number (Java's {@code \0} is the
     *  digit; the final audit of B8) -- a literal pattern and replacement; a group past 7, a named group in the
     *  replacement and a back-reference inside the pattern (its number would move too) refused by name. Until 2026-11-30 the options
     *  reached H2 as its flags, which refuse {@code 'g'} (the edge's {@code parseJSON} failed on every H2 lane, part B's
     *  B8), and a first match replaced every match (PCT's {@code testregexpReplace}: {@code aXX} for {@code aXc}). */
    private SqlWriter regexpReplace(SqlWriter writer, SqlExpr.Call c) {
        List<SqlExpr> a = c.args();
        String options = "";
        if (a.size() > 3) {
            if (!(a.get(3) instanceof SqlExpr.StringLit o)) {
                throw new DialectCapability("regexp_replace options that are no literal reached H2");
            }
            options = o.value();
        }
        boolean global = false;
        String flags = "";
        for (char o : options.toCharArray()) {
            switch (o) {
                case 'g' -> global = true;
                case 'i' -> flags = "i";
                case 'c' -> flags = "c";
                default -> throw new DialectCapability("regexp_replace option '" + o + "' reached H2");
            }
        }
        if (!global) {
            if (!(a.get(1) instanceof SqlExpr.StringLit pattern) || !(a.get(2) instanceof SqlExpr.StringLit replacement)) {
                throw new DialectCapability("a regexp_replace of the first match alone, its pattern or replacement no"
                        + " literal, reached H2, whose REGEXP_REPLACE replaces every match");
            }
            String patternText = pattern.value();
            for (int i = 0; i + 1 < patternText.length(); i++) {
                if (patternText.charAt(i) == '\\') {
                    if (Character.isDigit(patternText.charAt(i + 1))) {
                        throw new DialectCapability("a regexp_replace of the first match alone whose pattern holds a"
                                + " back-reference reached H2");
                    }
                    i++;
                }
            }
            StringBuilder moved = new StringBuilder("$1");
            if (!replacement.value().isEmpty() && Character.isDigit(replacement.value().charAt(0))) {
                // a digit right after $1 would read as part of its group number
                moved.append('\\');
            }
            String r = replacement.value();
            for (int i = 0; i < r.length(); i++) {
                char ch = r.charAt(i);
                if (ch == '\\' && i + 1 < r.length()) {
                    moved.append(ch).append(r.charAt(++i));
                } else if (ch == '$' && i + 1 < r.length() && Character.isDigit(r.charAt(i + 1))) {
                    int k = r.charAt(++i) - '0';
                    if (k + 2 > 9 || i + 1 < r.length() && Character.isDigit(r.charAt(i + 1))) {
                        throw new DialectCapability("regexp_replace of group " + k + " (first match only) reached H2");
                    }
                    moved.append('$').append(k + 2);
                } else if (ch == '$') {
                    throw new DialectCapability("regexp_replace's named group (first match only) reached H2");
                } else {
                    moved.append(ch);
                }
            }
            writer.append("REGEXP_REPLACE(").expr(a.get(0), 0).append(", ")
                    .expr(new SqlExpr.StringLit("^([\\s\\S]*?)(" + patternText + ")"), 0).append(", ")
                    .expr(new SqlExpr.StringLit(moved.toString()), 0);
            if (!flags.isEmpty()) {
                writer.append(", '" + flags + "'");
            }
            return writer.append(")");
        }
        writer.append("REGEXP_REPLACE(").expr(a.get(0), 0).append(", ").expr(a.get(1), 0).append(", ")
                .expr(a.get(2), 0);
        if (!flags.isEmpty()) {
            writer.append(", '" + flags + "'");
        }
        return writer.append(")");
    }
}
