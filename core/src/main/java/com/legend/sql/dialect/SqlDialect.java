package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;

import com.legend.sql.SqlQuery;

/**
 * The dialect seam: rendering (Phase J). The facts of a database's driver that reading a result back needs are its
 * CONNECTOR's since D72 (2026-10-30; {@code exec.DatabaseConnector.decoding} -- until then four hooks here, which the
 * runtime read through the plan side): a driver's own carriers (SQLite's dates as text, booleans as 1 or 0) are read
 * by the plan column's slot in the typed reader ({@code exec/JdbcDecode}), and what a slot cannot say the connector
 * says.
 */
public interface SqlDialect {

    /** How this dialect's database computes with a Float literal (register S20, built 2026-11-17, Phase 5b): the
     *  planner passes it to the lowering as data, which builds the literal's fact by it, and the dialect writes the
     *  literal by that fact -- one source for both. The compatibility edge writes the product's (its own DECIMAL
     *  override, the edge program's §6 row 21, was deleted 2026-11-25 by the user's ruling; register S20). */
    com.legend.sql.SqlExpr.FloatLit.Kind floatLiteralKind();

    /** A query as SQL text: a statement with no bound parameters (one reaching the text is refused). */
    String render(SqlQuery query);

    /** {@link #render} on one line, its clauses separated by single spaces (written so, never collapsed: a string
     *  literal keeps its own whitespace): the form legend-engine prints a statement it reports, such as the
     *  test-data generator's fetches, which its tests compare with their newlines removed. */
    String renderInline(SqlQuery query);

    /** A query as a statement for execution with bound values: its text with a {@code ?} for each bound parameter, and
     *  the parameters in placeholder order (docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §10, E). */
    RenderedStatement renderStatement(SqlQuery query);

    /** B6 (truthfulness burn) — SESSION SETUP IS DIALECT-OWNED as a
     * FACT: the statements a backend's session needs for the
     * platform's value contracts. The dialect DECIDES; the exec layer
     * EXECUTES (F1.3: java.sql never enters this package) — the plan
     * runner runs them on a connection before its first statement for
     * the target, once per connection and again after a rollback
     * (D66, 2026-10-30), idempotent by contract. Default: none. */
    default java.util.List<String> sessionSetup() {
        return java.util.List.of();
    }

    /** The statements that make this database's answers on a session REPEATABLE, run after {@link #sessionSetup}:
     *  where the database would otherwise answer by how it schedules its threads (G10; the compatibility owner's ruling
     *  of 2026-11-19, option (a)). A fact, as {@link #sessionSetup}: a plan that must answer the same on every run (a
     *  test body's, whose target {@code planner.Targets#repeatable} writes) sends them as its target's session
     *  statements; a product plan's session does not. Named for what it is since step 9's S9 (2026-11-30; until then
     *  {@code testSessionSetup}). Default: none. */
    default java.util.List<String> repeatableSessionSetup() {
        return java.util.List.of();
    }

    /** The digits of a second a {@code TIMESTAMP} column keeps, as this dialect's DDL declares one: a known value of
     *  more is refused at planning, never cut (S181, the user's ruling of 2026-11-10; a load's cell,
     *  {@code setup.RowLoad}). A {@code TIMESTAMP_NS} column keeps nine wherever a dialect declares one. Each dialect
     *  states its own, measured. */
    int timestampColumnDigits();

    /** The digits of a second the database's finest date-time keeps ({@code SqlDdl.ColumnType.Kind.TIMESTAMP_FINEST}):
     *  nine where the database has a nanosecond type; a database whose finest keeps fewer states its own (ruling 7, the
     *  setup-SQL build, 2026-12-05: a value finer than this is refused in lite's and legend-pure's code, and held as the
     *  database holds it in legend-engine's). Abstract, as {@link #timestampColumnDigits} is (invariant 4: no default;
     *  the confirming audit of the setup-SQL build). */
    int finestTimestampDigits();

    /**
     * How a raise this dialect keeps in the SESSION is read back after a statement fails (C2, 2026-11-12, D4: the charter's
     * A3(c), "declared error read-back"): where this database's errors cannot carry a raise's text (MariaDB's and MySQL's:
     * SIGNAL runs only in a stored program), the dialect keeps the text in a session variable and these two statements
     * read it and clear it; the plan's target carries them as data ({@code ExecutionPlan.Target#raiseReadBack}) and exec
     * sends exactly them after a failure, nothing else. Null where the database's errors carry the raise. Each dialect
     * answers: a default would lose a new database's raised message without a word. Until C2 the connector declared them
     * (the exec connector's {@code raiseRecovery}), outside every plan.
     */
    @com.legend.base.Nullable RaiseReadBack raiseReadBack();

    /**
     * The settings a database this dialect writes for MUST HAVE, as values (the C checkpoint's SHOULD-FIX 3, the
     * orchestrator's ruling of 2026-11-12): settings that are the DATABASE's, not a session's, whose {@code SET} commits
     * an open transaction (H2's {@code MODE} and {@code DEFAULT_NULL_ORDERING}, measured on 2.5.252), so they cannot be
     * session statements ({@link #sessionSetup}), which run inside a caller's transaction. The plan's target carries
     * them as data ({@code ExecutionPlan.Target#settings}): exec writes them where it opens the database (H2's in-memory
     * URL), and on a session it did not open sends {@code readBack} -- this dialect's statement answering each
     * setting the database has otherwise -- and refuses a session it answers any for, by name, never running the plan with
     * other semantics. Null where the database needs none. Each dialect answers, as {@link #raiseReadBack}: a default
     * would let a new database's settings go undeclared without a word. Until 2026-11-12 the H2 connector put them on
     * every in-memory URL, outside every plan.
     */
    @com.legend.base.Nullable DatabaseSettings databaseSettings();

    /** The settings a database must have ({@code required}, each a name and its value, as the database reports it) and
     *  the statement that reads them back ({@code readBack}: one text per required setting the database has OTHERWISE,
     *  its name and its value; no row where it has them all -- the database compares, exec carries the texts). */
    record DatabaseSettings(java.util.List<Setting> required, String readBack) {
        public DatabaseSettings {
            required = java.util.List.copyOf(required);
            java.util.Objects.requireNonNull(readBack, "readBack");
            if (required.isEmpty()) {
                throw new IllegalArgumentException("a database's settings name at least one setting");
            }
        }
    }

    /** One setting a database must have: its name and its value, each as the database reports them. */
    record Setting(String name, String value) {
        public Setting {
            java.util.Objects.requireNonNull(name, "name");
            java.util.Objects.requireNonNull(value, "value");
        }
    }

    /** The two statements that read back and clear a raise a session holds: {@code read} selects the one text (one row,
     *  one column; null where none is held), {@code reset} clears it, so a later failure reads no stale one. */
    record RaiseReadBack(String read, String reset) {
        public RaiseReadBack {
            java.util.Objects.requireNonNull(read, "read");
            java.util.Objects.requireNonNull(reset, "reset");
        }
    }

    /**
     * A {@code data:} payload as the planner hands it to the dialect (the user, 2026-11-11: "how to represent the data in
     * the plan vs the database mechanism ... Shouldn't that all be delegated to dialect to decide?"): ONE representation
     * whatever the database -- the source it was read from and its elements cut once (an array's elements, or a frame's
     * records in their order). How it reaches the database is {@link #deliver}'s, the dialect's alone.
     */
    record DataPayload(com.legend.sql.SqlSource.SourceUrl source, java.util.List<String> elements, long boundBefore,
            boolean runValues) {
        /** The element's column: each element's JSON. */
        public static final String ELEMENT = "data";

        /**
         * {@code boundBefore}: the characters of the payloads its statement binds before this one, each slot counted
         * (a payload bound twice twice), as a driver counts its parameters; {@code runValues}: whether the statement
         * binds a value only its run knows (a declared parameter, a keyed region's key, a live source's admitted path),
         * whose size no plan can count. A database whose driver bounds a statement's parameters together decides
         * against them (Databricks: the B checkpoint's correctness audit, C3, 2026-11-11 -- until then each payload was
         * measured alone, so two that fit refused at run together).
         */
        public DataPayload {
            java.util.Objects.requireNonNull(source, "source");
            elements = java.util.List.copyOf(elements);
            if (boundBefore < 0) {
                throw new IllegalArgumentException("a payload's characters bound before it: " + boundBefore);
            }
        }

        /** {@code source}'s payload, cut into {@code elements}, the one value its statement binds. */
        public static DataPayload alone(com.legend.sql.SqlSource.SourceUrl source, java.util.List<String> elements) {
            return new DataPayload(source, elements, 0, false);
        }

        /** The relation's columns: the element, and its place where the source reads it
         *  ({@link com.legend.sql.SqlSource.SourceUrl#placed}). */
        public java.util.List<String> columnNames() {
            return source.placed() ? java.util.List.of(ELEMENT, com.legend.sql.SqlSource.SourceUrl.PLACE)
                    : java.util.List.of(ELEMENT);
        }

        /** The elements as one JSON array, in their order: the text a database splits itself. */
        public String array() {
            return "[" + String.join(",", elements) + "]";
        }

        /** The source, its payload the elements' one array: what a statement that splits the payload itself reads
         *  ({@link #deliver}), its dialect binding {@link #array} to its placeholder when it renders it. */
        public com.legend.sql.SqlSource.SourceUrl bound() {
            return new com.legend.sql.SqlSource.SourceUrl("data:application/json," + array(), source.alias(),
                    source.outputs(), source.form());
        }
    }

    /**
     * The source a statement reads {@code payload} from on this database, measured per database (the JSON pass,
     * 2026-11-11, the user's rulings: "move everything off temp table", and for H2 "inline so we can get rid of all the
     * temp table code completely"): the payload as ONE bound parameter the database splits ({@link DataPayload#bound},
     * which this dialect renders), or the statement's own rows ({@link #inlineRows}) where a database takes no such
     * parameter. No session table, no load, no release: the statement alone. Each dialect answers its own, no
     * default; the planner places the answer and decides nothing (2026-11-11: until then it switched on a declared kind
     * and built the rows itself).
     */
    com.legend.sql.SqlSource deliver(DataPayload payload);

    /** {@code payload}'s elements as the statement's own rows (a relation of literals; census M18, BOUNDED to the
     *  databases whose dialect answers so): each element, and its place where the source reads it, a row -- the element's
     *  JSON text the database parses ({@code CAST(... AS JSON)}, as its dialect spells it). A payload of no element is
     *  the relation's columns and no row (JSON everywhere, the empty payload too): one row of typed NULLs, which VALUES
     *  needs, removed by {@code WHERE FALSE} -- the shape the lowering's empty TDS literal takes. */
    default com.legend.sql.SqlSource inlineRows(DataPayload payload) {
        com.legend.sql.SqlSource.SourceUrl u = payload.source();
        java.util.List<String> columns = payload.columnNames();
        if (payload.elements().isEmpty()) {
            java.util.List<com.legend.sql.SqlExpr> none = new java.util.ArrayList<>(java.util.List.of(
                    new com.legend.sql.SqlExpr.Cast(new com.legend.sql.SqlExpr.NullLit(),
                            com.legend.sql.SqlType.Scalar.JSON, com.legend.sql.SqlExpr.Reason.DIALECT)));
            if (u.placed()) {
                none.add(new com.legend.sql.SqlExpr.IntLit(0));
            }
            return new com.legend.sql.SqlSource.Subselect(com.legend.sql.SqlSelect.starOf(
                    new com.legend.sql.SqlSource.Values(java.util.List.of(none), columns, u.alias() + "_none",
                            u.outputs())).withWhere(new com.legend.sql.SqlExpr.BoolLit(false)), u.alias(), null);
        }
        java.util.List<java.util.List<com.legend.sql.SqlExpr>> rows = new java.util.ArrayList<>(
                payload.elements().size());
        for (int i = 0; i < payload.elements().size(); i++) {
            com.legend.sql.SqlExpr element = new com.legend.sql.SqlExpr.Cast(
                    new com.legend.sql.SqlExpr.StringLit(payload.elements().get(i)), com.legend.sql.SqlType.Scalar.JSON, com.legend.sql.SqlExpr.Reason.DIALECT);
            rows.add(u.placed() ? java.util.List.of(element, new com.legend.sql.SqlExpr.IntLit(i))
                    : java.util.List.of(element));
        }
        return new com.legend.sql.SqlSource.Values(rows, columns, u.alias(), u.outputs());
    }

    /** A STORED name — a table, schema or column as its database holds it, or a quote-bearing declaration
     *  ({@code "date"}) that is its own spelling — as this dialect's queries reference it: a seed writing the
     *  table and a query reading it spell one name (C3c). */
    String physicalName(String name);

    /** A stored table, schema or column name as this dialect's queries reference it, given how its store DECLARED it:
     *  one declared quoted ({@code Table "Orders"}) delimited, its case kept; one declared bare by
     *  {@link #physicalName} (decision D8: Postgres folds it). The declaration is data ({@code sql.NameQuoting}, a
     *  column's {@code declaredQuoted}), never quote characters inside the name. */
    String storedName(String name, boolean declaredQuoted);

    /**
     * How this dialect's database READS a CSV file into a table ({@link com.legend.sql.SqlDml.LoadCsv};
     * docs/DATA_DELIVERY_DESIGN_2026_11_10.md §1.2-§1.3, A3, option 1: "a file is a pointer, like a table"): its own
     * reader over the runner's verified copy, the statements' one {@code ?} the copy's path -- DuckDB's
     * {@code read_csv}, H2's {@code CSVREAD}. A database that reads no file refuses the load by name
     * ({@code DialectCapability}), at planning: no Java splits, binds or casts a file's cells (until A3 the runner
     * streamed them into one row's insert).
     */
    CsvLoad csvLoad(com.legend.sql.SqlDml.LoadCsv load);

    /** A CSV file's load as this dialect spells it: the database's reader, its statements in order, each {@code ?}
     *  the runner's copy's path; {@code after}, the statements that undo what they set on the session (H2's path
     *  variable), run on every exit, a failed load's too (the A checkpoint's tenets audit, 14, 2026-11-10: until then
     *  the last of {@code statements}, which a failed insert never reached). */
    record CsvLoad(java.util.List<String> statements, java.util.List<String> after,
            java.util.List<com.legend.sql.dialect.RaiseSite> sites) {
        public CsvLoad {
            statements = java.util.List.copyOf(statements);
            after = java.util.List.copyOf(after);
            sites = java.util.List.copyOf(sites);
            if (statements.isEmpty()) {
                throw new IllegalArgumentException("a CSV load of no statement");
            }
        }

        /** A load whose render wrote no raise yet: its sites added by the render that returns it. */
        public CsvLoad(java.util.List<String> statements, java.util.List<String> after) {
            this(statements, after, java.util.List.of());
        }

        /** This load with the raise sites its render wrote (phase D's Phase 2: its statements' one site table). */
        public CsvLoad withSites(java.util.List<com.legend.sql.dialect.RaiseSite> written) {
            return new CsvLoad(statements, after, written);
        }
    }

    /** Whether a {@code RelationalDatabaseConnection} declares this database: its text is SQL over relational tables.
     *  Every dialect's but MongoDB's, whose text is an aggregation pipeline its {@code MongoDBConnection} runs
     *  (docs/MONGODB_PLAN_2026_10_16.md D1, D4; the grammar's relational types do not list it). A test or tool that
     *  declares a relational connection on every database iterates these ({@code Databases.relational}; main's merge,
     *  2026-10-22, when MongoDB joined the implemented databases). Default: relational. */
    default boolean relational() {
        return true;
    }

    /** Whether a server of this database makes its tables at start from a deployment's plan, read by a fixed loader
     *  (Deephaven's: {@code DeephavenLoad}, docs/DEPLOYMENT_DESIGN_2026_11_14.md §9) rather than by a plan's statements.
     *  Default: not. */
    default boolean tablesMadeAtStartup() {
        return false;
    }

    /** Whether a statement of this database is a batch of table operations a server reads as its protocol's binary
     *  messages (Deephaven's: docs/DEEPHAVEN_RUN_SIDE_2026_11_16.md §4), which the planner writes as the bytes it sends,
     *  their run-time places listed -- never SQL text a session sends as it is. Default: not. */
    default boolean writesTableOperations() {
        return false;
    }

    /** Whether this database runs IN THIS PROCESS (an embedded engine, a private instance of which the platform opens:
     *  H2, DuckDB, SQLite) or on a SERVER: a plan writes the system metamodel store's tables as its target's setup on
     *  the one and as its sessions' own TEMPORARY tables on the other (the plan path program's step 9, 2026-10-19; until
     *  main's dialect program Phase 5 merged in, 2026-10-22, {@code Databases.inProcess} listed each database). The
     *  execution side's connector answers the same of its sessions ({@code exec.DatabaseConnector#inProcess}), and
     *  {@code ConnectorsTest} holds the two together. Default: a server. */
    default boolean inProcess() {
        return false;
    }

    /** Whether a program's staged table ({@link com.legend.sql.SqlDml.CreateTempTableAs#staged}) is dropped by the
     *  database as the program's transaction ends, committed or rolled back, so the program issues no drop of it.
     *  Default: it is not, and the program's last step drops it, within the transaction (a database whose DDL is
     *  transactional: a failed transaction takes the table back with its writes). */
    default boolean dropsStagedTablesWithTheirTransaction() {
        return false;
    }

    /** Whether the database writes each read of a common table expression again, never once for every read (a
     *  database with no materialized CTE that inlines one: ClickHouse, measured 2026-11-07 on 25.8). Where it does, a
     *  relation the statement reads more than once (the lowering's shared {@code __let<n>}) is planned as a temporary
     *  table of the session, computed once ahead of the statement (PlanMaker.stagedShared; docs/TS_DECISIONS_2026_11_07.md
     *  item 9b). */
    default boolean writesEachReadOfAWithAgain() {
        return false;
    }

    /** Whether, where the database writes each read of a WITH again ({@link #writesEachReadOfAWithAgain}), a relation
     *  the statement reads more than once is staged as a temporary table (ClickHouse). Where it cannot be (Trino and
     *  BigQuery: no temporary table of a query here; MongoDB, whose pipeline writes each read in place), the WITH stays
     *  -- each read computes the same rows, where the relation is the same rows each time -- and one that picks its rows
     *  by no order (a limit or an offset with no sort) is refused by name (PlanMaker.stagedShared; #81's final review,
     *  item 14k (9), 2026-11-10; MongoDB 2026-11-13; S360). */
    default boolean stagesSharedRelations() {
        return writesEachReadOfAWithAgain();
    }

    /** A result column's type as this database's driver names it ({@code getColumnTypeName}), in the platform's wire
     *  vocabulary ({@link WireNames}): the type census compares a plan's label with it (the dialect program's Phase 4,
     *  2026-10-15: until then the census held each database's names, keyed by the dialect's class name). Default: the
     *  names that say one type whichever driver gives them. */
    default String wireTypeName(@com.legend.base.Nullable String driverTypeName) {
        return WireNames.fold(driverTypeName);
    }

    /** The wire name a late-bound or pivot-made column is TYPED by, from the name its driver gives the column's type:
     *  {@link #wireTypeName}'s, or null where that name alone does not say the type. The census reads such a name with
     *  the column's precision and scale; typing by the name would be a guess (AGENTS.md invariant 4), so the column is
     *  not typed by it (2026-10-15, the audit of Phase 4: Snowflake's NUMBER had typed integer columns Decimal).
     *  Default: every name this database's driver gives says its type. */
    default @com.legend.base.Nullable String typingWireName(@com.legend.base.Nullable String driverTypeName) {
        return wireTypeName(driverTypeName);
    }

    /** Whether this database delivers a column the platform labels {@code label} as the wire type {@code wire} (in
     *  {@link #wireTypeName}'s vocabulary) by a carrier convention of its own: the census counts it delivered, not a
     *  divergence. Default: it has none. */
    default boolean deliversOwn(com.legend.sql.SqlType label, String wire) {
        return false;
    }

    /** How a dynamic pivot's probe plan's two statements (the keys probe and the body written for its keys) see one
     *  state of the data (the plan path program's probe plan, 2026-10-20). */
    enum KeysSnapshot {
        /** a transaction, the database's own isolation kept: every transaction there is one snapshot */
        TRANSACTION,
        /** a transaction at REPEATABLE READ, the isolation that makes its reads one snapshot there */
        REPEATABLE_READ,
        /** a transaction at SERIALIZABLE */
        SERIALIZABLE,
        /** no transaction across statements: a key written between the two is not the body's (register S110) */
        NONE
    }

    /** This database's {@link KeysSnapshot}, said by each dialect that runs a dynamic pivot's probe plan; a dialect
     *  that says none has no probe plan, refused by name. */
    default KeysSnapshot keysSnapshot() {
        throw new DialectCapability("a dynamic pivot's probe plan reached " + getClass().getSimpleName()
                + ", which says no snapshot for it");
    }

    /** The most columns one result answers on this database (measured on the in-process ones, the database's own
     *  documented limit on the servers), a probe plan asked for more refused by name; null where the database has
     *  none (DuckDB answered 70,000) or none is known. Said by each dialect that runs a probe plan. */
    default @com.legend.base.Nullable Integer resultColumnLimit() {
        throw new DialectCapability("a dynamic pivot's probe plan reached " + getClass().getSimpleName()
                + ", which says no column limit for it");
    }

    /** Whether this database has no native PIVOT: a pivot whose keys are named is written as the grouped CASE
     *  emulation, and a dynamic one is keyed, as on every database (its keys read by its plan's first step; the
     *  staticizer that read them at planning deleted 2026-10-31, the planner-driver seam program's S3a). */
    default boolean needsStaticPivot() {
        return false;
    }

    // (raw(statement, writtenFor), a raw statement as this session runs it -- as written on every database, Phase 6's B4
    // (ii), 2026-11-17, a spelling arm the tests' harness's DuckDB and Postgres overrode to translate legend-engine's H2
    // text: deleted by the setup-SQL build, 2026-12-05. A raw statement is sent as written where it stands: a raw read
    // (SqlSource.RawSql) and a connection's setup SQL by the product, a test's setup text by the test planner, which
    // reads text written for H2 into the tree where the plan runs elsewhere, testplan.ForeignSql)

    /** The path a written model's specification names for this database's in-memory session, where legend-engine must
     *  be given one (it opens the path a specification names, and refuses one that names none); null when this
     *  database's specification names no path for one. The platform reads a pathless specification as in memory (the
     *  dialect program's Phase 7, 2026-10-18: the model writer, {@code server.CreateClass}, asked the protocol's tag
     *  until then). */
    default @com.legend.base.Nullable String inMemoryPath() {
        return null;
    }

    /** This database's host operations (docs/ONE_PLATFORM_PROGRAM_2026_10_12.md C5 and D5): its own, written in its
     *  dialect's package, or each refused, naming the database. Until 2026-10-15 {@code HostOperations.of} chose them by
     *  the dialect's class, naming two databases outside their owners (the dialect program's owner guard). */
    default HostOperations hostOperations() {
        return new HostOperations.Refused(getClass().getSimpleName());
    }

    /** An effect segment's statements as ONE script (block-compiler stage 3): the
     *  target decides its transaction bracket INSIDE its dialect — DuckDB brackets
     *  the segment so a failure applies nothing (transactional DDL); H2 cannot roll
     *  DDL back and sends the statements bare. */
    default String script(java.util.List<String> statements) {
        return AnsiSqlRenderer.terminatedEach(statements);
    }

    /** The statement that ABORTS a failed script's bracket, or null when the dialect
     *  brackets nothing — a DuckDB transaction a failing statement left open must be
     *  rolled back, or every later transaction on the connection is refused. */
    default @com.legend.base.Nullable String scriptAbort() {
        return null;
    }

    /** The texts that guard a statement sent inside a transaction where this database ABORTS the transaction on a failing
     *  statement (F11, the test-is-the-product plan's B12): a savepoint set before the statement and rolled back to when
     *  the database rejects it, so what the transaction does next can still run; released otherwise. The test runner's
     *  fused verdict statement is guarded so (named for what it is since step 9's S9, 2026-11-30; until then
     *  {@code verdictSavepoint}).
     *  Null where none is written: measured for DuckDB (it aborts and has no savepoint, M3a, which says so itself) and
     *  H2 (it survives a failing statement, M3a); for every other database NOT measured -- today's behaviour kept, no
     *  savepoint sent, its F11 rung unproven until a lane measures it (the M3 audit: a null here is not a fact about
     *  those databases). */
    default @com.legend.base.Nullable Savepoint failureSavepoint() {
        return null;
    }

    /** The most characters a statement may have on this database: unbounded where the database has no limit a statement
     *  meets; a database with a hard limit on a statement's text or its parse says so. The test runner's fused verdict
     *  statement over several asserts ({@code VerdictBatch}) is halved until it fits -- the same verdicts, more
     *  statements (named for what it is since step 9's S9, 2026-11-30; until then {@code fusedStatementBudget}; PCT
     *  rounds 21-22, 2026-11-05: ClickHouse refused a 1.3M-character statement at its AST limit, and with the limit raised its
     *  analyzer took 10-12 GB; SQLite and BigQuery cap a statement near 1M characters). */
    default int statementCharacterBudget() {
        return Integer.MAX_VALUE;
    }

    /** The most branches a {@code UNION ALL} may hold on this database: a database with a cap on a compound statement's
     *  terms says so; unbounded elsewhere (item 3's S4, 2026-11-22). The test runner's fused verdict statement, one
     *  branch a member, is halved to fit as an over-budget one is (named for what it is since step 9's S9, 2026-11-30;
     *  until then {@code fusedMembers}). */
    default int unionMemberBudget() {
        return Integer.MAX_VALUE;
    }

    /** {@link #failureSavepoint}'s three texts. */
    record Savepoint(String set, String rollbackTo, String release) {
    }

    /** DDL rendered like a query (2026-09-16): the dialect spells the
     *  store's declared shape — its identifier rule, its type names.
     *  Retires the {@code Ddl.Flavor} enum and the {@code rawH2IsNative()}
     *  ternaries that chose it: a target is decided INSIDE its dialect. */
    String render(com.legend.sql.SqlDdl ddl);

    /** Row writes rendered like DDL (2026-09-23): the dialect's identifier
     *  rule and literal spelling. A write whose values bind a plan's parameter is refused as text: it is a
     *  statement ({@link #renderStatement(com.legend.sql.SqlDml)}). */
    String render(com.legend.sql.SqlDml dml);

    /** A row write as a statement for execution with bound values (docs/WRITES_DESIGN_2026_10_18.md §8, leg 7): its
     *  text with a {@code ?} for each bound parameter, and the parameters in placeholder order, as
     *  {@link #renderStatement(SqlQuery)} writes a query's. A seed's rows, a copy and a table emptied bind none. */
    RenderedStatement renderStatement(com.legend.sql.SqlDml dml);

    /** A store column's name in the column list of a row this dialect writes as TEXT (a seed's insert, the engine
     *  text's {@code setUpDataSQLs}): the rule its DDL names the column by, so the statement that fills a table names
     *  the columns the one that created it declared; a declared-quoted name keeps its quotes. */
    String insertColumnName(String name, boolean declaredQuoted);

    /** A column as this database's CATALOG describes it (structured: its canonical type, a
     *  decimal's precision and scale), read into what a Pure Database declares and the
     *  conversion it needs at the source (T2: a store's model comes from the database's own
     *  catalog, decided inside its dialect). Refused where unprobed; a type the dialect cannot
     *  declare is refused, naming it -- never guessed as text. */
    default CatalogType catalogType(CatalogModel.Column column) {
        throw new DialectCapability("reading this database's catalog type '" + column.dataType()
                + "' is not implemented for " + getClass().getSimpleName());
    }

    /** THE CATALOG QUESTION for one table: the statement whose rows are the table's columns as {@link CatalogModel}
     *  reads them (each column's name, its own type name, its canonical type, a decimal's precision and scale, whether
     *  it holds no null: {@link #catalogType}'s input), {@code schema} and {@code table} written in as this database's
     *  string literals. Refused, naming the dialect, where the platform does not ask the catalog itself (an attached
     *  database's tables are listed by their host). The dialect program's Phase 7, 2026-10-18: the tab's planner read
     *  DuckDB's question off its class until then. */
    default String catalogColumnsQuery(String schema, String table) {
        throw new UnsupportedOperationException("the platform asks no catalog question of " + getClass().getSimpleName());
    }

    /** Whether a store that declares the catalog's name {@code catalogName} BARE reaches the object the catalog
     *  names (CatalogModel declares the name quoted where it does not): a database that matches names
     *  case-insensitively always does; one that folds a bare name (Postgres, decision D8) only when the name is its
     *  own fold. Refused where the catalog is not read ({@link #catalogType}). */
    default boolean bareNameReaches(String catalogName) {
        throw new DialectCapability("reading this database's catalog names is not implemented for "
                + getClass().getSimpleName());
    }

    /** The select list a COPY of a table applies when the copy is made IN this database, so that it holds the
     *  declared types: each of {@code conversions} (the source catalog's, {@link #catalogType}, written for where
     *  copies run) under its column's name, every other column as it is; {@code *} when no column converts. Refused
     *  where this database cannot replace a column in a star select ({@link DuckDb#copySelectList} can: every host
     *  copies into its own DuckDB, the tab's or Python's). */
    default String copySelectList(java.util.List<CatalogModel.Conversion> conversions) {
        if (conversions.isEmpty()) {
            return "*";
        }
        throw new DialectCapability("a copy that converts columns in its star select is not implemented for "
                + getClass().getSimpleName());
    }

}
