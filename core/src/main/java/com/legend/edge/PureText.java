// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;

/**
 * THE EDGE'S SQL RENDER TARGET (phase D's D1.0; docs/DATA_DELIVERY_DESIGN_2026_11_10.md §6.1, Q15: "Pure's exact
 * texts at the edge, as the edge's own SQL render target"): the dialect source the compatibility harnesses and
 * routes hand the planner ({@link #ENGINE_CONNECTION_DATA}) -- PCT's channel A, the corpus, pure/v1's upstream routes -- so the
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

    // (UPSTREAM, PURE_V1 and ENGINE_TESTS: one constant since build 4 of the one-edition program, 2026-12-04, EDGE_CONNECTION, declared below its two parts --
    // the three differed only in the edition each handed the planner, which the type-checker alone reads now,
    // TypedQuery.inEdition; equal by value once that went, they were three names for one value, which invites a later
    // comparison with a named style; the two-form kind went with them)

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
    private static final java.util.List<com.legend.model.ConnectionData.SessionSetting> ENGINES_H2_SETTINGS =
            java.util.List.of(new com.legend.model.ConnectionData.SessionSetting("MODE", "LEGACY"),
                    new com.legend.model.ConnectionData.SessionSetting("DEFAULT_NULL_ORDERING", "HIGH"));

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

    /** THE EDGE'S CONNECTION DATA, legend-engine's: its database's session settings, the test connection its object
     *  references name. Every compatibility door plans with it -- legend-pure's (PCT's
     *  legend-pure run, legend-pure's own tests), the pure/v1 routes, legend-engine's tests (the corpus, PCT's
     *  legend-engine run, a project's service tests) -- and what tells the doors apart is the edition each admits code
     *  in, the type-checker's ({@code TypedQuery.inEdition}, set by the door's admit). Build 4, 2026-12-04: until then
     *  three styles each door implemented (UPSTREAM, PURE_V1, ENGINE_TESTS), which also handed the planner its edition.
     *  Since 2026-12-06 (the user: "yes put settings on the connection") it is the data of the door's connections, which
     *  each door hands with its query ({@code TypedQuery.withConnectionData}) or its model, never the planner's
     *  parameter: until then a PlanStyle, EDGE_CONNECTION, that every planning entry took. */
    public static final com.legend.model.ConnectionData ENGINE_CONNECTION_DATA =
            new com.legend.model.ConnectionData(ENGINES_H2_SETTINGS, ENGINES_TEST_CONNECTION);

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
        // (an arm of its own for H2, given legend-engine's settings, until build 4, 2026-12-04: the settings are
        // connection data the product's owner hands its H2 dialect, Databases.dialect(type, settings))
        return com.legend.database.Databases.dialect(type,
                com.legend.database.Databases.settings(ENGINE_CONNECTION_DATA.sessionSettings()));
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
