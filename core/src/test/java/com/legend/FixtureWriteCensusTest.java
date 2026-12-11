// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE JAVA TEST FIXTURES' WRITES, BOUNDED (B2c, 2026-11-11, docs/DATA_DELIVERY_DESIGN_2026_11_10.md §6's B2c, the
 * user's yes: bounded by their guard, not converted; census M15's fixture half). A test that sets up its database by
 * JDBC sends the statements itself -- a CREATE, an INSERT, a DROP written as a literal into an {@code execute},
 * {@code executeUpdate}, {@code addBatch}, {@code executeQuery} or {@code prepareStatement} call. Each file that does is
 * pinned with its count; a new file, or a count that changes, fails here until its pin moves with a dated note naming
 * why. The total has a ceiling that only falls. Reads stay free (the read register was deleted 2026-09-29 for making
 * every test file ask), and so does a statement held in a variable (a shared seeder's: counted where it is written, as
 * a literal). Measured 2026-11-11: 906 literal write sends in 116 files.
 */
@Tag("census")
class FixtureWriteCensusTest {

    /** The test sources a fixture lives in (the census target's declared files). */
    private static final List<String> ROOTS = List.of("core/src/test/java", "spec/src", "testing/src/main/java",
            "warehouse/src/test");

    /** A send whose text is a literal, and the literal's first word: a JDBC send's, or a test's own text typed for a
     *  session's statements ({@code testbackend.Unplanned.sql}: since the C checkpoint's MUST-FIX 1, 2026-11-12, a
     *  session takes a PlannedSql, and a test's literal written through it is a send all the same). */
    private static final Pattern SEND = Pattern.compile(
            "(?:\\.(execute|executeUpdate|executeLargeUpdate|addBatch|executeQuery|prepareStatement)\\s*\\(|Unplanned"
                    + "\\.sql\\()\\s*(\"\"\"|\")\\s*(\\w+)");

    /** The words that write. */
    private static final Set<String> WRITES = Set.of("CREATE", "INSERT", "DROP", "UPDATE", "DELETE", "ALTER", "COPY",
            "MERGE", "GRANT", "TRUNCATE");

    /** The total's ceiling: it only falls. 906 -> 910 (2026-11-11, the B2a audit's S3 and S4): the session table's
     *  drop-safety tests make the USER'S table of its name -- the one row no plan may hold, since the plan's own must
     *  never reach it -- on every in-process database that spells one (DataTableSessionTest, 2) and on Postgres
     *  (DataDeliveryMatrixPostgresTest, 2). 910 -> 912 (2026-11-11, B2d, the user's ruling 3, register S191): the
     *  generator's faithful-output case seeds a cell holding a line break (TestDataPlannerTest, 2), which the test-data
     *  reader cannot read until B2d.2 makes it quote-aware -- then those two become its CSV and the ceiling falls back.
     *  912 -> 911 (2026-11-11, B2d.2's audit, H2 and M4): those two are TestDataPlannerTest's CSV now (the reader
     *  quote-aware), and GeneratedTestDataProgramTest seeds one text cell holding the empty text (1), which no CSV can
     *  seed (the reader loads an empty cell as NULL), for the reload's empty-text-as-NULL case. 911 -> 907 (2026-11-11,
     *  the JSON pass merged: no session table remains, so its drop-safety tests went -- DataTableSessionTest deleted,
     *  DataDeliveryMatrixPostgresTest's user's table of the name with it, 4). 907 -> 908 (2026-11-12, the B checkpoint's
     *  G4, the orchestrator's go): the reload keeps a keyless table's ('', 1) and (NULL, 1) as two rows, as upstream
     *  inserts each text row -- TestDataPlannerTest seeds the empty text (1), which no CSV can seed (the reader loads an
     *  empty cell as NULL); the table and its NULL row are its CSV. 908 -> 909 (2026-11-12, the B2d.3 audit's M4): the
     *  seed's COLLATE "C" on Postgres is shown on a column collated otherwise (PostgresArmTest, 1: one ALTER, the
     *  column's own collation, which no model or CSV can declare -- the embedded server's initdb --no-locale makes the
     *  database's own binary); the table and its rows are its CSV. 909 -> 912 (2026-11-12, the C checkpoint's MUST-FIX
     *  1): a session's statements take a PlannedSql, a test's own text typed by {@code Unplanned.sql}, which this census
     *  counts as a send (CatalogTurnFailureTest's 6 kept); ProgramRunnerTest's savepoint stand-ins, three INSERTs a
     *  {@code Savepoint} record held as strings this census did not see, are counted now (3). 912 -> 917 (2026-11-12,
     *  the third re-audit's MUST-FIX 2): a DECLARED H2 database is the user's, made by its user -- its table and rows
     *  written by the test as the user would, which no plan may do (DatabaseSettingsH2Test, 2: the point is that lite
     *  leaves it as it found it); and H2's own keywords as columns on a bare session, which no model can declare and no
     *  plan's load may write bare (H2KeywordsTest, 3). 917 -> 918 (2026-11-12, the same item's Cypher store, located by the
     *  D worker): its property tables' row, written by the dialect's own spelling on a bare session (H2KeywordsTest, 1).
     *  918 -> 922 (2026-11-12, the final audit's item 2, a DataCube table Output as one plan): the box's own table, made
     *  and filled as a page's file or a person's table is (DuckDbOutputPlanTest, 2: the Output reads a table its host
     *  holds, never one a model declares), a table of every DuckDB type a source column can hold, which no model can
     *  declare (1), and today's CREATE of the rows' statement LIMIT 0, the form the plan replaces, measured beside it
     *  (1). 922 -> 923 (2026-11-12, E1 item 3, the orchestrator's ask; merged onto 922 on 2026-11-13): a read-only
     *  catalog source's zoned column is read through the product door from a user's own table holding a zoned value
     *  (CatalogModelTest, 1: one CREATE TABLE AS, as a catalog source finds a table; no plan's load makes a user's
     *  table). 922 -> 925 (2026-11-13, the ClickHouse identifier breakout, the user's ruling: every dialect's identifier
     *  escaped for its own lexer): DataSourceServersTest's own table on the pinned ClickHouse, its backslash-named
     *  columns in the server's own spelling -- made by the server's DDL, never by the dialect whose identifier writer it
     *  checks (3). 922 -> 947 (2026-11-13, main's #95 merged into the timeseries branch, measured by the census's run): the
     *  timeseries branch's twelve files, written before this census, each a fixture's own rows or a lane's own database
     *  set up as its user's -- the price, cash and adversarial tables the #TS tests read (TsIslandTest 4,
     *  TsScaleMeasureTest 5 at 10M rows, TimeseriesLibraryTest 2; the documents', the oracle's, the replay's and the
     *  spike's 1 each), the dialect tests' own tables (SelectLayersTest 2, SharedRelationsInPlaceTest 2) and the
     *  ClickHouse and Snowflake backends' schemas (2, 3); 25.
     *  923/947 -> 948 (2026-11-14, merged main 3a217086a (#81) into claude/total-wall-e, measured on the merged tree):
     *  E's side's one (CatalogModelTest) and main's twenty-five, joined. 925, 947 -> 950 (2026-11-14, merged main
     *  3a217086a (#81) into the separation stream, measured by the census's run on the merged tree): both sides' moves
     *  together. 948/950 -> 951 (2026-11-15, merged main cf865632c (#101) into claude/total-wall-e, measured by the
     *  census's run on the merged tree): E's 948 and C4's three (950 - 947), joined.
     *  951 -> 953 (2026-12-10, H2 writes time buckets and maxBy/minBy in its own form, PR #212; the user, 2026-12-10:
     *  "if they fix bugs or make things better we should just do them"): H2ArgExtremeAndTimeBucketTest's two, a bare H2
     *  session's own table of prices (CREATE, INSERT), the H2 dialect's SQL run on H2 itself. 953 held (2026-12-11,
     *  the Arrow data path's P0, docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 3, rebased onto main 0f0a4a12c9,
     *  measured by the census's run on the rebased tree): the Arrow scorecard's generated relation, 1,000,000 rows
     *  from DuckDB's range(), which no model's data can say (ArrowScorecardTest, 1); the system census's total 949
     *  with it (this file's 920 and SystemFixtureWriteCensusTest's 29), main's 948.
     *  953 held (2026-12-11, the Deephaven end-to-end plan's slice 1, lite's ema, PR #244; its PRs ruled by the user
     *  2026-12-10, "D1 okay"): EmaTest's four, two DuckDB sessions' own tables of prints (CREATE, INSERT) the EMA's
     *  window folds, run on DuckDB itself; the total 953 with them, measured by the census's run on main's merge. */
    private static final int CEILING = 953;

    /** Each file's literal write sends (2026-11-11, B2c: the baseline as measured). */
    private static final Map<String, Integer> PINNED = Map.ofEntries(
            Map.entry("core/src/test/java/com/legend/KeyedPivotKeyRoundTripTest.java", 2),
            Map.entry("core/src/test/java/com/legend/StoreTypesDuckDbTest.java", 2),
            Map.entry("core/src/test/java/com/legend/TabularFunctionTest.java", 3),
            Map.entry("core/src/test/java/com/legend/compiler/spec/UserCallInlinerTest.java", 2),
            Map.entry("core/src/test/java/com/legend/exec/CatalogTurnFailureTest.java", 6),
            Map.entry("core/src/test/java/com/legend/exec/ContainsOverloadTest.java", 2),
            Map.entry("core/src/test/java/com/legend/exec/DataLoadsTest.java", 6),
            // 2026-11-13, the ClickHouse identifier breakout (the user's ruling: every dialect's identifier escaped for
            // its own lexer): the test's own table, its backslash-named columns in ClickHouse's own spelling -- made
            // by the server's DDL, never by the dialect whose identifier writer the test checks
            Map.entry("core/src/test/java/com/legend/exec/DataSourceServersTest.java", 3),
            // 2026-11-12, the third re-audit's MUST-FIX 2: a declared database's own table, made by its user (the
            // ceiling's note)
            Map.entry("core/src/test/java/com/legend/exec/DatabaseSettingsH2Test.java", 2),
            // 2026-11-12, the C checkpoint's MUST-FIX 1: the savepoint's three stand-in texts, typed by Unplanned.sql
            Map.entry("core/src/test/java/com/legend/exec/ProgramRunnerTest.java", 3),
            Map.entry("core/src/test/java/com/legend/exec/ExecutorTest.java", 4),
            // 2026-11-12, the final audit's item 2: the box's own table, every DuckDB type's, and today's CREATE beside
            // the Output's plan (the ceiling's note)
            Map.entry("core/src/test/java/com/legend/planner/DuckDbOutputPlanTest.java", 4),
            Map.entry("core/src/test/java/com/legend/exec/MissingValueInComputedColumnTest.java", 3),
            Map.entry("core/src/test/java/com/legend/exec/Phase1AuditTest.java", 1),
            Map.entry("core/src/test/java/com/legend/exec/PlanRunnerTest.java", 1),
            Map.entry("core/src/test/java/com/legend/exec/RowLoadH2Test.java", 1),
            Map.entry("core/src/test/java/com/legend/integration/AbstractDatabaseTest.java", 4),
            Map.entry("core/src/test/java/com/legend/integration/CypherIslandIntegrationTest.java", 9),
            Map.entry("core/src/test/java/com/legend/integration/DuckDBIntegrationTest.java", 247),
            Map.entry("core/src/test/java/com/legend/integration/EnumIntegrationTest.java", 16),
            Map.entry("core/src/test/java/com/legend/integration/GetCheckerTest.java", 4),
            Map.entry("core/src/test/java/com/legend/integration/GraphFetchCheckedIntegrationTest.java", 12),
            Map.entry("core/src/test/java/com/legend/integration/InheritanceIntegrationTest.java", 5),
            Map.entry("core/src/test/java/com/legend/integration/IsDistinctByTreeIntegrationTest.java", 4),
            Map.entry("core/src/test/java/com/legend/integration/JsonMappingIntegrationTest.java", 30),
            Map.entry("core/src/test/java/com/legend/integration/M2M2RTabularTest.java", 5),
            Map.entry("core/src/test/java/com/legend/integration/M2MChainIntegrationTest.java", 17),
            Map.entry("core/src/test/java/com/legend/integration/M2MIntegrationTest.java", 10),
            Map.entry("core/src/test/java/com/legend/integration/PivotJoinColumnTest.java", 2),
            Map.entry("core/src/test/java/com/legend/integration/PostgresRegressCorpusTest.java", 2),
            Map.entry("core/src/test/java/com/legend/integration/RelationApiIntegrationTest.java", 14),
            Map.entry("core/src/test/java/com/legend/integration/RelationMappingWindowSeamTest.java", 2),
            Map.entry("core/src/test/java/com/legend/integration/RenderCsvIntegrationTest.java", 2),
            Map.entry("core/src/test/java/com/legend/integration/SQLiteIntegrationTest.java", 4),
            Map.entry("core/src/test/java/com/legend/integration/SqlIslandIntegrationTest.java", 1),
            Map.entry("core/src/test/java/com/legend/integration/StreamingIntegrationTest.java", 2),
            Map.entry("core/src/test/java/com/legend/integration/UnionJoinMappedPropertyTest.java", 4),
            Map.entry("core/src/test/java/com/legend/integration/UnionTargetLeanJoinTest.java", 10),
            Map.entry("core/src/test/java/com/legend/integration/UserFunctionIntegrationTest.java", 7),
            Map.entry("core/src/test/java/com/legend/integration/VariantIntegrationTest.java", 4),
            Map.entry("core/src/test/java/com/legend/integration/WindowFunctionTest.java", 9),
            Map.entry("core/src/test/java/com/legend/integration/WriteCheckerTest.java", 2),
            Map.entry("core/src/test/java/com/legend/integration/WritePlansH2Test.java", 2),
            Map.entry("core/src/test/java/com/legend/lowering/AnyLiteralByteDecidabilityTest.java", 1),
            Map.entry("core/src/test/java/com/legend/lowering/CorrelatedComputedColumnTest.java", 1),
            Map.entry("core/src/test/java/com/legend/lowering/GroupByAverageMappingTest.java", 2),
            Map.entry("core/src/test/java/com/legend/lowering/JoinTortureTest.java", 8),
            Map.entry("core/src/test/java/com/legend/lowering/LowerRelationDuckDbTest.java", 20),
            Map.entry("core/src/test/java/com/legend/lowering/NullSemanticsTest.java", 2),
            Map.entry("core/src/test/java/com/legend/lowering/OptionalCollectionNullDropTest.java", 2),
            Map.entry("core/src/test/java/com/legend/lowering/QuotedColumnNameTest.java", 2),
            Map.entry("core/src/test/java/com/legend/lowering/ScaleCostsDuckDbTest.java", 1),
            Map.entry("core/src/test/java/com/legend/lowering/SqlCanonConformanceH2Test.java", 2),
            Map.entry("core/src/test/java/com/legend/normalizer/AssocSimpleNameProbeTest.java", 5),
            Map.entry("core/src/test/java/com/legend/normalizer/AssociationSetIdTest.java", 6),
            Map.entry("core/src/test/java/com/legend/normalizer/AssociationViewJoinTest.java", 8),
            Map.entry("core/src/test/java/com/legend/resolver/ChainTypeDispatchTest.java", 6),
            Map.entry("core/src/test/java/com/legend/resolver/NavPrefixCollisionTemporalTest.java", 4),
            Map.entry("core/src/test/java/com/legend/resolver/NavigationDepthTest.java", 10),
            Map.entry("core/src/test/java/com/legend/resolver/NestedExistsCorrelationStampTest.java", 6),
            Map.entry("core/src/test/java/com/legend/resolver/PivotOverClassQueryTest.java", 2),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveDeepEmptinessProbeTest.java", 6),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveDerivedLeafProbeTest.java", 4),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveFilterDemandTest.java", 10),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveGraphUnionProbeTest.java", 42),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveM2mTest.java", 6),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveNavigationTest.java", 6),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveNestedNavTest.java", 8),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveOtherwiseTest.java", 4),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveOuterDatedNavTest.java", 6),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveSerializeTest.java", 4),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveSimpleClassTest.java", 10),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveUnionChainTest.java", 7),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveUnionJtcProbeTest.java", 8),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveUnionMultiHopProbeTest.java", 8),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveUnionOuterDateProbeTest.java", 6),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveUnionSelfJoinProbeTest.java", 4),
            Map.entry("core/src/test/java/com/legend/resolver/ResolveUnionTest.java", 24),
            Map.entry("core/src/test/java/com/legend/resolver/RoutedChainKeyTest.java", 8),
            Map.entry("core/src/test/java/com/legend/resolver/RoutedEquiJoinTest.java", 4),
            Map.entry("core/src/test/java/com/legend/resolver/RoutedNavigateTest.java", 6),
            Map.entry("core/src/test/java/com/legend/resolver/RuntimeIfClassQueryTest.java", 2),
            Map.entry("core/src/test/java/com/legend/resolver/RuntimeTypeDispatchTest.java", 4),
            Map.entry("core/src/test/java/com/legend/resolver/StackDesignWitnessTest.java", 24),
            Map.entry("core/src/test/java/com/legend/resolver/StackRatchetWitnessTest.java", 18),
            Map.entry("core/src/test/java/com/legend/resolver/StackShapeWitnessTest.java", 14),
            Map.entry("core/src/test/java/com/legend/resolver/ValueMapPlacementTest.java", 2),
            // 2026-12-07, the Arrow data path's P0 (docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 3): the scorecard's
            // generated relation, 1,000,000 rows from DuckDB's range(), which no model's data can say (one CREATE)
            Map.entry("core/src/test/java/com/legend/server/ArrowScorecardTest.java", 1),
            Map.entry("core/src/test/java/com/legend/server/CypherParityPostgresTest.java", 3),
            Map.entry("core/src/test/java/com/legend/server/IqParityPostgresTest.java", 2),
            // 2026-11-12, the B2d.3 audit's M4: a column's own collation on Postgres (the ceiling's note)
            Map.entry("core/src/test/java/com/legend/server/PostgresArmTest.java", 2),
            Map.entry("core/src/test/java/com/legend/server/SqlIslandPostgresTest.java", 4),
            Map.entry("core/src/test/java/com/legend/server/SqlParityPostgresTest.java", 2),
            Map.entry("core/src/test/java/com/legend/setup/RowLoadCellsTest.java", 2),
            Map.entry("core/src/test/java/com/legend/sql/DuckDbValidityTest.java", 6),
            Map.entry("core/src/test/java/com/legend/sql/dialect/CarrierDifferentialTest.java", 14),
            Map.entry("core/src/test/java/com/legend/sql/dialect/CatalogGridTest.java", 3),
            // 2 -> 3 (2026-11-12, E1 item 3, the orchestrator's ask: a read-only catalog source's zoned column read
            // through the product door needs a user's own table holding a zoned value, as a catalog source finds it:
            // one CREATE TABLE AS; aReadOnlySourcesZonedColumnAnswersItsUtcInstant; the ceiling's note)
            Map.entry("core/src/test/java/com/legend/sql/dialect/CatalogModelTest.java", 3),
            // 2026-12-10, PR #212: H2's maxBy/minBy and time buckets run on a bare H2 session (the ceiling's note)
            Map.entry("core/src/test/java/com/legend/sql/dialect/H2ArgExtremeAndTimeBucketTest.java", 2),
            Map.entry("core/src/test/java/com/legend/sql/dialect/H2FirstInGroupTest.java", 2),
            // 2026-12-11, the Deephaven plan's slice 1: lite's ema on a DuckDB session's own table (the ceiling's note)
            Map.entry("core/src/test/java/com/legend/sql/dialect/EmaTest.java", 4),
            // 2026-11-12, the third re-audit's MUST-FIX 2(c): H2's keywords as columns on a bare session (the ceiling's
            // note)
            Map.entry("core/src/test/java/com/legend/sql/dialect/H2KeywordsTest.java", 4),
            Map.entry("core/src/test/java/com/legend/sql/dialect/H2SplitPartTest.java", 2),
            Map.entry("core/src/test/java/com/legend/sql/dialect/HostOperationsTest.java", 3),
            Map.entry("core/src/test/java/com/legend/sql/dialect/SqlWriterTest.java", 2),
            Map.entry("core/src/test/java/com/legend/sql/dialect/TempTableAsTest.java", 2),
            Map.entry("core/src/test/java/com/legend/testbackend/PostgresBackend.java", 2),
            Map.entry("core/src/test/java/com/legend/testcases/CypherParity.java", 4),
            Map.entry("core/src/test/java/com/legend/testcases/IqParity.java", 1),
            Map.entry("core/src/test/java/com/legend/testcases/PostgresSeed.java", 4),
            Map.entry("core/src/test/java/com/legend/testcases/SqlParity.java", 1),
            // 2026-11-12, the B checkpoint's G4: the reload keeps a keyless table's ('', 1) and (NULL, 1) as two rows;
            // its empty text, which no CSV can seed, written as it is (the table and its NULL row are its CSV)
            Map.entry("core/src/test/java/com/legend/testdatagen/TestDataPlannerTest.java", 1),
            // (spec/src/test/java/com/legend/harness/ReplayReferee.java, 7: 0 since 2026-12-06, the referee build of the
            // one-edition program's piece 3(b) -- the test-data generator's chained replay, goldenWithTemps, deleted on
            // the user's ruling: no caller)
            Map.entry("testing/src/main/java/com/legend/testing/EmbeddedPostgres.java", 1),
            // 12 -> 15, 2026-12-10, the heavy-failures program's A2 (the warehouse's JDBC driver binds a prepared
            // statement's parameters): the driver's write path is what its new tests check -- a table, a bound INSERT
            // into it (counted without running, then run twice rebound), and a GRANT's describe counting no parameters
            Map.entry("warehouse/src/test/java/com/legend/warehouse/WarehouseJdbcTest.java", 15),
            // 2026-11-13, main's #95 merged into the timeseries branch: the branch's own fixtures (the ceiling's note)
            Map.entry("core/src/test/java/com/legend/integration/TimeseriesLibraryTest.java", 2),
            Map.entry("core/src/test/java/com/legend/integration/TsAdversarialTest.java", 1),
            Map.entry("core/src/test/java/com/legend/integration/TsDocumentsTest.java", 1),
            Map.entry("core/src/test/java/com/legend/integration/TsGsquantParityTest.java", 1),
            // 4 -> 3 (2026-12-06, the setup-SQL build's part 10, the orchestrator's ruling on SQLite's ISO check): the
            // ticks are written as the dialect writes a date-time literal, no literal INSERT of the test's own
            Map.entry("core/src/test/java/com/legend/integration/TsIslandTest.java", 3),
            // TsLineSpikeTest.java's entry (1) went with the file: the CI clean sheet, 2026-12-07, the user's "9 look
            // okay to delete too"
            Map.entry("core/src/test/java/com/legend/integration/TsReplayTest.java", 1),
            Map.entry("core/src/test/java/com/legend/integration/TsScaleMeasureTest.java", 5),
            Map.entry("core/src/test/java/com/legend/sql/dialect/SelectLayersTest.java", 2),
            // + 2026-12-06, the setup-SQL build's part 10 (the orchestrator's ruling on SQLite's ISO check): one row
            // bound as exec binds a date-time on SQLite, the refusal it holds; the total unchanged (TsIslandTest 4 -> 3)
            Map.entry("core/src/test/java/com/legend/sql/dialect/SqliteIsoCheckTest.java", 1),
            Map.entry("core/src/test/java/com/legend/sql/dialect/SharedRelationsInPlaceTest.java", 2),
            Map.entry("core/src/test/java/com/legend/testbackend/ClickHouseBackend.java", 2),
            Map.entry("core/src/test/java/com/legend/testbackend/SnowflakeBackend.java", 3));

    static int writes(String source) {
        int n = 0;
        Matcher m = SEND.matcher(source);
        while (m.find()) {
            if (WRITES.contains(m.group(3).toUpperCase(java.util.Locale.ROOT))) {
                n++;
            }
        }
        return n;
    }

    /** Each file's pinned literal write sends, as this run reads them: the core's (compatibility's guard target adds the
     *  test runner's and compatibility's test files: SystemFixtureWriteCensusTest, step 9's S6, count 8, 2026-11-30). */
    Map<String, Integer> pinned() {
        return PINNED;
    }

    @Test
    void theFixturesWritesAreBounded() throws IOException {
        Map<String, Integer> found = new TreeMap<>();
        for (String root : ROOTS) {
            List<Path> files = SourceFiles.underWithMoved(root);
            assertTrue(files.stream().anyMatch(f -> f.toString().endsWith(".java")), "the census read no Java under "
                    + root + ": declare it in the census target's files");
            for (Path f : files) {
                if (!f.toString().endsWith(".java") || f.getFileName().toString().equals("FixtureWriteCensusTest.java")) {
                    continue;
                }
                int n = writes(Files.readString(f, StandardCharsets.UTF_8));
                if (n > 0) {
                    found.put(SourceFiles.path(f), n);
                }
            }
        }
        assertEquals(new TreeMap<>(pinned()), found, "a test file's JDBC writes moved: a new file, or a count that"
                + " changed, moves its pin with a dated note naming why (fewer is the direction: the fixtures' data is"
                + " the plan's loads where a test can say it as a model)");
        int total = found.values().stream().mapToInt(Integer::intValue).sum();
        assertTrue(total <= CEILING, total + " literal write sends, above the ceiling " + CEILING);
    }

    @Test
    void theCountReadsALiteralWriteAndNoReadOrVariable() {
        assertEquals(3, writes("st.execute(\"CREATE TABLE T (ID INT)\"); st.executeUpdate(\n  \"insert into T values"
                + " (1)\"); c.prepareStatement(\"DROP TABLE T\");"));
        assertEquals(0, writes("st.executeQuery(\"SELECT 1\"); st.execute(sql); st.execute(\"SET x = 1\");"));
    }
}
