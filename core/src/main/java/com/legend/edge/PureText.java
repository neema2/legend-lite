// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.database.PlanStyle;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;

/**
 * THE EDGE'S SQL RENDER TARGET (phase D's D1.0; docs/DATA_DELIVERY_DESIGN_2026_11_10.md §6.1, Q15: "Pure's exact
 * texts at the edge, as the edge's own SQL render target"): the dialect source the compatibility harnesses and
 * routes hand the planner ({@link #UPSTREAM}) -- PCT's channel A, the corpus, pure/v1's upstream routes -- so the
 * product's typed plan is spelled as legend-pure and legend-engine spell it. Each dialect here SUBCLASSES the
 * product's (open recursion: an arm the product's renderer reaches from inside its own walk is overridden, which a
 * wrapper could not do) and overrides ONLY the arms that spell upstream's text; an override that changes a product
 * semantic (a cast, a null rule, an order) is a defect unless it is a ruled register row. The arms each class
 * overrides are pinned ({@code PureTextOverridesTest}): D1.2-D1.5 move each compatibility arm here from the product
 * dialect, and the product's arm then spells lite's own form.
 *
 * <p>A class keeps its product dialect's simple name, so a refusal that names the dialect reads the same on both.
 */
public final class PureText {

    private PureText() {
    }

    /** The database legend-engine's test connections declare, so the one its golden texts are written for (the
     *  judges' engine-test methods, W9's judge half, 2026-11-16). */
    private static final DatabaseType ENGINE_TEST_DATABASE = DatabaseType.H2;

    /** THE DATABASES ON WHICH LEGEND-ENGINE'S {@code substring}, {@code indexOf} AND {@code substr} ARE CHECKED (A3: the
     *  edition's own functions since L4, its table until then; the user's ruling of 2026-11-20 ~07:55, "Delete the settings, make
     *  engine only mode for engine for everything", claude/compat-program 25ede64f §1). legend-engine sends those calls
     *  to the database as written, and the database's own functions decide, so its answer is checked per database:
     *  H2 and DuckDB, by the batteries (pct/batteries/agreement_engine_*.tsv, each answer legend-engine's but the
     *  3-argument {@code indexOf}, which legend-engine refuses: E-R2). On any other database a query holding such a
     *  call is refused by name until it is checked (the database lanes); the table's rows name no database. */
    private static final java.util.Set<DatabaseType> CHECKED = java.util.Set.of(DatabaseType.H2, DatabaseType.DuckDB);

    // ---- where each of legend-engine's functions answers (its database rows read these, EngineEditionRows; the rows
    //      name no database) -- a set grows only when a lane has read legend-engine's SQL for the function on the database and
    //      run it beside lite's rule (docs/records/edition-homework/lanes/engine-templates-2026-11-26.md)

    /** The databases whose own {@code substring}, position, {@code round} and date difference are read as
     *  legend-engine's answer for the row that writes them: {@link #CHECKED}. */
    static final java.util.Set<DatabaseType> ENGINE_FUNCTIONS_READ = CHECKED;

    /** The databases legend-engine 4.145.0 has that lite has too, each lane's reading of its extension
     *  (docs/records/edition-homework/lanes/engine-templates-2026-11-26.md): where a row that is legend-engine's by
     *  what it writes (the plain parses' cast) answers. Not SQLite, MariaDB, MySQL or MongoDB: legend-engine has no
     *  such database. */
    static final java.util.Set<DatabaseType> ENGINE_DATABASES = java.util.Collections.unmodifiableSet(
            java.util.EnumSet.of(DatabaseType.H2, DatabaseType.DuckDB, DatabaseType.Postgres, DatabaseType.Trino,
                    DatabaseType.Snowflake, DatabaseType.ClickHouse, DatabaseType.Databricks, DatabaseType.BigQuery));

    private static final java.util.Set<DatabaseType> ON_H2 = java.util.Set.of(DatabaseType.H2);
    private static final java.util.Set<DatabaseType> ON_DUCKDB = java.util.Set.of(DatabaseType.DuckDB);

    /** Where legend-engine's {@code toDecimal}, the database's DECIMAL with no precision written, is answered by the
     *  row: H2 (scale 0: {@code toDecimal(3.8)} is 4, as its own test record says). Not DuckDB yet, though
     *  legend-engine writes the same cast there ({@code DECIMAL(18,3)}): its adapter reads that value through a double
     *  and prints {@code 3.8D} where lite prints the value's own {@code 3.800D}, so PCT's two tests legend-engine
     *  passes would fail (measured 2026-11-26, pct/engine_lane); the row answers there once the door spells a Decimal
     *  as legend-engine's does (the edition program's step 8). */
    static final java.util.Set<DatabaseType> ENGINE_BARE_DECIMAL_READ = ON_H2;

    /** Where legend-engine's {@code isNumeric} is a regular expression, a plain decimal's text: H2, by its dialect
     *  translation ({@code toPostgresModel.pure:367}). */
    static final java.util.Set<DatabaseType> ENGINE_IS_NUMERIC_BY_PATTERN = ON_H2;

    /** Where legend-engine's {@code isNumeric} is {@code lower(s) = upper(s)}: DuckDB
     *  ({@code duckdbExtension.pure:238}). On Postgres, Trino, Snowflake, ClickHouse and BigQuery it has no SQL for
     *  the function (read by their lanes, 2026-11-26). */
    static final java.util.Set<DatabaseType> ENGINE_IS_NUMERIC_BY_CASE = ON_DUCKDB;

    /** Where legend-engine's {@code splitPart} is the database's own {@code split_part}: DuckDB
     *  ({@code duckdbExtension.pure:276}). On H2 it is a function of legend-engine's own Java
     *  ({@code legend_h2_extension_split_part}), which lite's H2 does not hold. */
    static final java.util.Set<DatabaseType> ENGINE_SPLIT_PART_READ = ON_DUCKDB;

    /** Where legend-engine's {@code toString} of a Float literal prints it as the database prints a double: H2, whose
     *  literal processor writes a Float literal {@code CAST(%s AS FLOAT)} ({@code h2Extension2_1_214.pure}'s
     *  {@code getLiteralProcessorsForH2}); every other database legend-engine has keeps the default processor, the
     *  literal bare ({@code extensionDefaults.pure}'s {@code getDefaultLiteralProcessors}). Read in legend-engine
     *  4.145.0; until 2026-11-26 the edge's SQL pass chose between the two ({@code PurePrintForms.FloatLiteral}). */
    static final java.util.Set<DatabaseType> ENGINE_FLOAT_LITERAL_AS_DOUBLE = ON_H2;

    /** Whether legend-engine 4.145.0 has {@code database} ({@link #ENGINE_DATABASES}): what a test that runs one of
     *  the table's rows on its lane's database asks, so that it names no database. */
    public static boolean legendEngineHas(DatabaseType database) {
        return ENGINE_DATABASES.contains(database);
    }

    // (isEdgeStyle(PlanStyle), whether a style was one of these four, asked by the SQL-text arm's appeal gate: deleted
    // 2026-12-02, the one-edition program's L8 (census C09) -- the arm is installed by the harness's door alone, so where
    // it runs its failed texts are appealed)

    public static final PlanStyle UPSTREAM = new PlanStyle() {
        @Override
        public SqlDialect dialect(DatabaseType type) {
            return PureText.dialect(type);
        }

        /** legend-engine's test connection as its tests declare it, the connection its object references name
         *  ({@link #ENGINES_TEST_CONNECTION}; census C12d). */
        @Override
        public String objectReferenceConnection() {
            return ENGINES_TEST_CONNECTION;
        }



        @Override
        public <F> F facet(Class<F> kind) {
            // the closed list first (the P2 checkpoint audit's S2, 2026-11-16): a kind outside it is refused by name
            // before any answer, so an answer added below without its declaration is unreachable
            if (!PlanStyleFacets.KINDS.contains(kind)) {
                throw new com.legend.error.NotImplementedException("the test-planning facet " + kind.getName()
                        + " is none of the declared kinds (com.legend.edge.PlanStyleFacets.KINDS)");
            }
            if (kind == com.legend.planner.UpstreamPlans.class) {
                return kind.cast(EnginePlans.FACET);
            }
            // (lowering.RelationTexts: gone 2026-11-25, stage B's B2b S5c -- a relation's toString and toCSV are lite's own
            // texts, ProductRelationText; legend-pure's and legend-engine's texts of a last step, a TDS's csv among them,
            // the doors' Java printer's, PrintedRelations)
            // (lowering.PureOnlyTexts: gone 2026-12-02, L4 of the one-edition program, census C08 -- the texts only
            // legend-pure writes are written on every door, lowering.PureTexts, and lite's edition refuses them where
            // they are typed)
            // (lowering.ResultEnvelopes: gone 2026-11-30, part B's B8a -- legend-engine's result JSON is printed here,
            // at the edge, where a test reads it: UpstreamPrints, JsonWalk)
            throw new com.legend.error.NotImplementedException("the test-planning facet " + kind.getName()
                    + " is none of the declared kinds (com.legend.edge.PlanStyleFacets.KINDS)");
        }


        /** The edge's form of each declared two-form kind (none declared yet: the kinds arrive with their families,
         *  census B9's DateTime and F's TEXT_FORMS); a kind outside the closed list is refused by name. */
        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            java.util.Objects.requireNonNull(productForm, "a two-form hook's product form");
            if (kind == com.legend.lowering.ListTexts.class) {
                return kind.cast(PureListTexts.INSTANCE);
            }
            // (DatabaseSettingsForm, legend-engine's H2 database settings: the door's connection data since P8 of the
            // one-edition proof, 2026-12-02 -- the product's H2 dialect on legend-engine's database, dialect(H2))
            // (LoweringForms, the lowering's two-form choices (the audit's K5, 2026-11-17): deleted 2026-12-03 with its last
            // form, census C12d -- an object reference's connection is the door's connection data,
            // objectReferenceConnection())
            if (kind == com.legend.lowering.DateTimeTexts.class) {
                return kind.cast(EdgeDateTimeTexts.INSTANCE);
            }
            // (planner.ExecutedValues, legend-engine's json-builder envelope around a serialized root's text composed in
            // SQL, train 17 item 2: gone 2026-11-30, part B's B8b -- printed here, at the edge, where a test reads it:
            // UpstreamPrints, PrintedSides.jsonBuilder)
            // (TestDataPlanner.Printing, a test-data generator's timestamp text: gone 2026-12-03, C13 of the one-edition
            // program -- a fact of the generator's code's edition, LitePrinting.TO_THE_SECOND)
            // (ActivityTexts, legend-engine's text of an activity's SQL: deleted 2026-12-03, C14 of the one-edition
            // program -- every door's activity reports lite's own SQL)
            // (planner.RoutedQueries, legend-engine's AggregationAwareActivity text (J5 of the edge audit, 2026-11-17):
            // deleted 2026-12-03, census C15 of the one-edition program -- the set a query was routed to is the
            // product's fact, and legend-engine's door prints the routed query where a test reads it, AggAwareActivities)
            if (kind == com.legend.planner.Edition.class) {
                // the door's edition (the edition program's step 2): this style is legend-pure's door (PCT's
                // legend-pure run, legend-pure's own tests'), and hands legend-pure's edition, whose functions say
                // where equal numbers of different types land (PureEditionRows since L4; step 6's slice 6.2, 2026-11-26: until then
                // the product's edition as it is). The corpus and legend-engine's doors hand their own in its place
                // (ENGINE_TESTS, PURE_V1)
                return kind.cast(PureEdition.DOOR);
            }
            throw new com.legend.error.NotImplementedException("the two-form kind " + kind.getName()
                    + " is none of the declared kinds (com.legend.edge.PlanStyleFacets.TWO_FORMS)");
        }



        /** legend-engine's key argument: the date's written text, {@code +0000} after a time (D1.2). */
        @Override
        public String graphKeyDate(String written) {
            return written + (written.indexOf('T') >= 0 ? "+0000" : "");
        }

        /** legend-engine's key argument: the String quoted (D1.2). */
        @Override
        public String graphKeyString(String value) {
            return "'" + value + "'";
        }


    };

    /** THE PURE/V1 ROUTE'S STYLE (B7, the user's ruling of 2026-11-17: pure/v1 matches legend-engine): {@link #UPSTREAM}
     *  in every dialect and facet but one (a user's call of a plan-text function is refused by name,
     *  {@link #refusePlanText}), and a raise legend-engine writes no check for (its census class A: since L4 of the
     *  one-edition program its own functions, {@code EngineEditionRows}) is the plain operation, the database's own
     *  error passing through, and the planner is handed legend-engine's edition
     *  ({@link EngineEdition#DOOR}; the edition program's step 2, 2026-11-25: its table and the planner's stamp took the
     *  place of the door's rewrite of the typed query). Handed by the pure/v1 routes alone ({@link PureV1Routes},
     *  {@link EdgeServer#runner}); PCT's legend-pure run keeps {@link #UPSTREAM}, the corpus plans under
     *  {@link #ENGINE_TESTS}, as PCT's legend-engine run does (its case under {@code ->from(runtime)}). */
    public static final PlanStyle PURE_V1 = new PlanStyle() {
        @Override
        public SqlDialect dialect(DatabaseType type) {
            return UPSTREAM.dialect(type);
        }

        @Override
        public String objectReferenceConnection() {
            return UPSTREAM.objectReferenceConnection();
        }


        @Override
        public String graphKeyDate(String written) {
            return UPSTREAM.graphKeyDate(written);
        }

        @Override
        public String graphKeyString(String value) {
            return UPSTREAM.graphKeyString(value);
        }

        @Override
        public <F> F facet(Class<F> kind) {
            refusePlanText(kind);
            return UPSTREAM.facet(kind);
        }


        /** UPSTREAM's form of each two-form hook: pure/v1 differs from it in its edition, legend-engine's, whose table
         *  also says which checks legend-engine's SQL does not write (B7's plain raises; until the edition program's
         *  step 3 a lowering form of this style's own). */
        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            if (kind == com.legend.planner.Edition.class) {
                java.util.Objects.requireNonNull(productForm, "a two-form hook's product form");
                return kind.cast(EngineEdition.DOOR);
            }
            return UPSTREAM.twoForm(kind, productForm);
        }
    };

    /** LEGEND-ENGINE'S OWN TESTS' STYLE (the relational corpus; the edition program's step 3, 2026-11-26;
     *  docs/records/edition-plan-to-finish-stage-b-2026-11-25.md section 2.3): {@link #UPSTREAM} in every dialect,
     *  facet and form, and the planner is handed legend-engine's tests' edition ({@link EngineEdition#DOOR}). A test of
     *  legend-engine's is Pure code that legend-pure runs, around queries it hands to {@code execute()}, which
     *  legend-engine runs: the queries get legend-engine's meaning, as at its API, and every call of the test's own
     *  code is stamped and keeps Pure's. Until this step the corpus planned under {@link #UPSTREAM}, lite's meaning on
     *  both sides. PCT's legend-pure run keeps {@link #UPSTREAM}: legend-pure's own tests, one audience throughout. */
    public static final PlanStyle ENGINE_TESTS = withEdition(UPSTREAM, EngineEdition.DOOR);

    // (ENGINE_PCT, PCT's legend-engine run's style, PURE_V1's dialects and forms with UPSTREAM's facets and an edition
    // whose programs all ran in the store: deleted 2026-12-03, L5 of the one-edition program, census C16b. legend-engine's
    // door writes a PCT case as its own PCT adapter sends it, under ->from(runtime), and plans it in ENGINE_TESTS, the
    // same dialects, facets and forms; the case's shape places it in the store)

    /** A USER'S CALL OF A PLAN-TEXT FUNCTION AT LEGEND-ENGINE'S DOOR IS REFUSED BY NAME (the user's ruling of
     *  2026-11-26: "I'm good with refusing those engine functions in the user/product path"; the register's S427).
     *  {@code toSQLString}, {@code toSQLStringPretty}, {@code planToString}, {@code executionPlan} and the DDL text
     *  generators are legend-engine's own tests' and its own Java's: asked of legend-engine 4.145.0 itself, a query or
     *  a model that calls one fails when it is compiled ("Function does not exist"), whoever sends it
     *  (docs/records/edition-homework/r3/measured-plan-text-reachability.md). Until this ruling lite's door answered
     *  some of them. The planner asks a style's {@code UpstreamPlans} facet only where the code it plans calls one, so
     *  the door's style refuses the facet; the routes' own Java (a generated plan's support functions, the test-data
     *  routes' timestamp text) calls the edge's classes directly and is not this. The tests' styles
     *  ({@link #UPSTREAM}, {@link #ENGINE_TESTS}) answer as before: there legend-pure's runtime
     *  runs them. */
    private static void refusePlanText(Class<?> kind) {
        if (kind == com.legend.planner.UpstreamPlans.class) {
            throw new com.legend.error.NotImplementedException("legend-engine's plan-text functions (toSQLString,"
                    + " toSQLStringPretty, toNonExecutableSQLString, planToString, planToStringWithoutFormatting,"
                    + " executionPlan and the DDL text generators) are not a user's to call: legend-engine refuses a"
                    + " query or a model that calls one when it compiles it (\"Function does not exist\"), and so does"
                    + " this door");
        }
    }

    /** {@code base} in every dialect, facet and form, with the planner handed {@code edition} in the place of the
     *  base's own. */
    private static PlanStyle withEdition(PlanStyle base, EngineEdition edition) {
        return new PlanStyle() {
            @Override
            public SqlDialect dialect(DatabaseType type) {
                return base.dialect(type);
            }

            @Override
            public String objectReferenceConnection() {
                return base.objectReferenceConnection();
            }


            @Override
            public String graphKeyDate(String written) {
                return base.graphKeyDate(written);
            }

            @Override
            public String graphKeyString(String value) {
                return base.graphKeyString(value);
            }

            @Override
            public <F> F facet(Class<F> kind) {
                return base.facet(kind);
            }


            @Override
            public <F> F twoForm(Class<F> kind, F productForm) {
                if (kind == com.legend.planner.Edition.class) {
                    java.util.Objects.requireNonNull(productForm, "a two-form hook's product form");
                    return kind.cast(edition);
                }
                return base.twoForm(kind, productForm);
            }
        };
    }

    // (requirePureV1, an identity check refusing a style that was not pure/v1's at legend-engine's host doors: deleted
    // 2026-12-02, the one-edition program's L2, census C37 -- the doors name their own style, HostAnswers)

    // (recording, a fresh recorder of legend-pure's words of one planning call's raise sites (K10b): deleted
    // 2026-11-20 with stage B's B1 -- legend-pure's words are worded after the run from a site's record,
    // PureMessages#worded)

    /** legend-engine's H2 database settings, its connection's data (the audit's J22, 2026-11-17, RULED by the user: the
     *  product's database has its own, {@code H2.PRODUCT_SETTINGS}): {@code MODE=LEGACY}, and
     *  {@code DEFAULT_NULL_ORDERING=HIGH}, its null placement (null is largest), which its printer leaves bare because
     *  the database already orders that way (H2Manager / H2Defaults, 4.145.0). Data only: the dialect writes the
     *  read-back. (The edge's form of a two-form kind, {@code EngineDatabaseSettings}, until the one-edition program's
     *  L6, 2026-12-03, census C03.) */
    private static final java.util.List<SqlDialect.Setting> ENGINES_H2_SETTINGS = java.util.List.of(
            new SqlDialect.Setting("MODE", "LEGACY"), new SqlDialect.Setting("DEFAULT_NULL_ORDERING", "HIGH"));

    /** legend-engine's test connection as its tests declare it, printed as legend-engine's connection JSON: the
     *  connection its object references name, whatever database a lane runs on (census C12d, the one-edition program's
     *  L7; the user's ruling of 2026-12-03, plan of record item 35, "Connection - okay"). Its tests' {@code testRuntime()}
     *  declares {@code ^TestDatabaseConnection(type = DatabaseType.H2, timeZone = 'GMT')} (relationalSetUp.pure,
     *  legend-engine 4.145.0), the door's input before the harness moves a lane's connection off H2; legend-engine's
     *  protocol writes that connection into a reference as below (its keys in order: a RelationalDatabaseConnection on
     *  H2's local datasource with H2's default authentication, no element, no post-processor), the text its goldens hold
     *  (testSimpleRelationalGraphFetch.pure, testObjectReferenceIn.pure). Data: the lowering writes it as given. (The
     *  edge's lowering form's constant until then, {@code EdgeLoweringForms.ENGINE_TEST_CONNECTION}, the audit's J12 of
     *  2026-11-17; register S362.) */
    private static final String ENGINES_TEST_CONNECTION = engineTestConnection("GMT");

    /** legend-engine's connection JSON of its test connection in {@code timeZone}: H2's, the one database legend-engine's
     *  tests declare (whatever database a lane runs on, the connection the tests declare is the one a reference names). */
    static String engineTestConnection(String timeZone) {
        if (!timeZone.matches("[A-Za-z0-9_/+-]+")) {
            throw new IllegalArgumentException("a time zone's name, written into a connection's JSON: " + timeZone);
        }
        return "{\"_type\":\"RelationalDatabaseConnection\"," + "\"authenticationStrategy\":{\"_type\":\"h2Default\"},"
                + "\"datasourceSpecification\":{\"_type\":\"h2Local\"}," + "\"element\":\"\",\"postProcessorWithParameter\":[],"
                + "\"postProcessors\":[],\"timeZone\":\"" + timeZone + "\"," + "\"type\":\"H2\"}";
    }

    /** The dialect a door plans {@code type}'s statements in: the product's own (com.legend.database.Databases), H2's
     *  given legend-engine's session settings (C03, its connection's data, P8; a list since L6, 2026-12-03). Since the one-edition
     *  program's L2 (2026-12-02; the user: "why would we not use product dialect ... shouldn't they always use the
     *  product now"): until then ten more subclasses, empty since A2 (2026-11-19, CP-4: lite prints its own SQL at every
     *  door), were the edge's for each database; the last, SQLite's, went with L4 the same day (C02, F05:
     *  HookRulingTest.everyDoorPlansWithTheProductsDialect). */
    public static SqlDialect dialect(DatabaseType type) {
        return switch (type) {
            // legend-engine's H2 database (MODE=LEGACY, DEFAULT_NULL_ORDERING=HIGH): the connection's data, on the
            // product's own H2 dialect (P8, 2026-12-02)
            case H2 -> new com.legend.sql.dialect.H2(ENGINES_H2_SETTINGS);
            case SQLite, DuckDB, Postgres, Databricks, Snowflake, BigQuery, MariaDB, MySQL, Trino, ClickHouse, MongoDB, DB2,
                 MemSQL, Sybase, SybaseIQ, Composite, SqlServer, Hive, Presto, Redshift, Spanner, Athena, Oracle, Aurora ->
                    com.legend.database.Databases.dialect(type);
        };
    }

    // (H2, the edge's subclass that read legend-engine's settings from the style: gone with P8, 2026-12-02 -- the door's
    // H2 is the product's H2 dialect given legend-engine's session settings, its connection's data)

    // (SQLite, the edge's subclass that wrote a Decimal's arithmetic as REAL arithmetic, "as legend-engine would here":
    // deleted 2026-12-02, the one-edition program's L4, census C02 and defect F05 -- legend-engine has no SQLite, and
    // the user's ruling of that day, "for sqlite try to be consistent with other dbs", makes it exact or refused by
    // name at every door, the product's SQLite dialect's own refusal)

    // (DuckDb, Postgres, Databricks, Snowflake, BigQuery, MariaDb, MySql, Trino, ClickHouse and MongoDb, the edge's
    // subclasses of the product's dialects, "spelled as upstream spells it", each overriding nothing since A2: deleted
    // 2026-12-02, the one-edition program's L2 -- the door plans those databases in the product's dialects)
}
