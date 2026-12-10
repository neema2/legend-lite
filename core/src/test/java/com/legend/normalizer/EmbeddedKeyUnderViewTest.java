package com.legend.normalizer;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * AN EMBEDDED KEY UNDER A VIEW (2026-12-10, the user's ruling: "Check engine and pure both to make sure both consistent
 * then yes fix lite with a PR first then 195"). A set rooted on a view whose embedded block's {@code ~primaryKey} names a
 * column of the view's table that the view does not carry ANSWERS, as legend-engine answers it (run through
 * //tools/engine-runner) and as legend-pure compiles it (an embedded key's columns are checked only to exist on the
 * relation they name). Lite refused the whole set "is read under view": the frame rewrote the key, which no query
 * reads. The models are docs/records/heavy-failures-2026-12-10/nameresolver-drops-engine/'s, with a DuckDB connection.
 */
public class EmbeddedKeyUnderViewTest {

    private static final String DIRECT = """
            ###Pure
            Class v::Firm { name: String[1]; }
            Class v::P { id: Integer[1]; firm: v::Firm[1]; }
            Class v::Q extends v::P { }

            ###Relational
            Database v::db ( Table T (ID INTEGER PRIMARY KEY, FNAME VARCHAR(20), FID INTEGER)
                             View V ( ID: T.ID PRIMARY KEY, FNAME: T.FNAME ) )

            ###Mapping
            Mapping v::m
            (
               *v::P[direct]: Relational
               {
                  ~mainTable [v::db]V
                  id: [v::db]V.ID,
                  firm
                  (
                     ~primaryKey ( [v::db]T.FID )
                     name: [v::db]V.FNAME
                  )
               }
            )

            ###Connection
            RelationalDatabaseConnection v::c { store: v::db; type: DuckDB; specification: DuckDB { }; auth: Test; }

            ###Runtime
            Runtime v::r { mappings: [ v::m ]; connections: [ v::db: [ env: v::c ] ]; }
            """;

    private static final String CARRIED = """
            ###Pure
            Class v::Firm { name: String[1]; }
            Class v::P { id: Integer[1]; firm: v::Firm[1]; }
            Class v::Q extends v::P { }

            ###Relational
            Database v::db ( Table T (ID INTEGER PRIMARY KEY, FNAME VARCHAR(20), FID INTEGER)
                             View V ( ID: T.ID PRIMARY KEY, FNAME: T.FNAME, FID: T.FID ) )

            ###Mapping
            Mapping v::m
            (
               *v::P[direct]: Relational
               {
                  ~mainTable [v::db]V
                  id: [v::db]V.ID,
                  firm
                  (
                     ~primaryKey ( [v::db]T.FID )
                     name: [v::db]V.FNAME
                  )
               }
            )

            ###Connection
            RelationalDatabaseConnection v::c { store: v::db; type: DuckDB; specification: DuckDB { }; auth: Test; }

            ###Runtime
            Runtime v::r { mappings: [ v::m ]; connections: [ v::db: [ env: v::c ] ]; }
            """;

    public static final String PLAIN = """
            ###Pure
            Class v::Firm { name: String[1]; }
            Class v::P { id: Integer[1]; firm: v::Firm[1]; }
            Class v::Q extends v::P { }

            ###Relational
            Database v::db ( Table T (ID INTEGER PRIMARY KEY, FNAME VARCHAR(20), FID INTEGER)
                             View V ( ID: T.ID PRIMARY KEY, FNAME: T.FNAME ) )

            ###Mapping
            Mapping v::m
            (
               *v::P[parent]: Relational
               {
                  ~mainTable [v::db]T
                  id: [v::db]T.ID,
                  firm
                  (
                     ~primaryKey ( [v::db]T.FID )
                     name: [v::db]T.FNAME
                  )
               }
               *v::Q[child] extends [parent]: Relational
               {
                  ~mainTable [v::db]V
                  id: [v::db]V.ID
               }
            )

            ###Connection
            RelationalDatabaseConnection v::c { store: v::db; type: DuckDB; specification: DuckDB { }; auth: Test; }

            ###Runtime
            Runtime v::r { mappings: [ v::m ]; connections: [ v::db: [ env: v::c ] ]; }
            """;

    /** {@link #PLAIN} with a grandchild that names no table of its own and so reads the child's: legend-pure refuses
     *  the model for the child, legend-engine reads the child's table (#198's landing audit, M1, 2026-12-10). */
    public static final String CHAIN = PLAIN
            .replace("Class v::Q extends v::P { }", "Class v::Q extends v::P { }\n            Class v::R extends v::Q { }")
            .replace("""
                  id: [v::db]V.ID
               }
            )""", """
                  id: [v::db]V.ID
               }
               *v::R[grand] extends [child]: Relational
               {
                  id: [v::db]V.ID
               }
            )""");

    public static final String SUBST = """
            ###Pure
            Class v::Firm { name: String[1]; }
            Class v::P { id: Integer[1]; firm: v::Firm[1]; }
            Class v::Q extends v::P { }

            ###Relational
            Database v::db1 ( Table T (ID INTEGER PRIMARY KEY, FNAME VARCHAR(20), FID INTEGER) )
            Database v::db2 ( Table T (ID INTEGER PRIMARY KEY, FNAME VARCHAR(20), FID INTEGER)
                              View V ( ID: T.ID PRIMARY KEY, FNAME: T.FNAME ) )

            ###Mapping
            Mapping v::m1
            (
               *v::P[parent]: Relational
               {
                  ~mainTable [v::db1]T
                  id: [v::db1]T.ID,
                  firm
                  (
                     ~primaryKey ( [v::db1]T.FID )
                     name: [v::db1]T.FNAME
                  )
               }
            )
            Mapping v::m2
            (
               include v::m1[v::db1->v::db2]
               *v::Q[child] extends [parent]: Relational
               {
                  ~mainTable [v::db2]V
                  id: [v::db2]V.ID
               }
            )

            ###Connection
            RelationalDatabaseConnection v::c2 { store: v::db2; type: DuckDB; specification: DuckDB { }; auth: Test; }

            ###Runtime
            Runtime v::r2 { mappings: [ v::m2 ]; connections: [ v::db2: [ env: v::c2 ] ]; }
            """;

    public static final String SUBST_INCL = """
            ###Pure
            Class v::Firm { name: String[1]; }
            Class v::P { id: Integer[1]; firm: v::Firm[1]; }
            Class v::Q extends v::P { }

            ###Relational
            Database v::db1 ( Table T (ID INTEGER PRIMARY KEY, FNAME VARCHAR(20), FID INTEGER) )
            Database v::db2 ( include v::db1
                              View V ( ID: T.ID PRIMARY KEY, FNAME: T.FNAME ) )

            ###Mapping
            Mapping v::m1
            (
               *v::P[parent]: Relational
               {
                  ~mainTable [v::db1]T
                  id: [v::db1]T.ID,
                  firm
                  (
                     ~primaryKey ( [v::db1]T.FID )
                     name: [v::db1]T.FNAME
                  )
               }
            )
            Mapping v::m2
            (
               include v::m1[v::db1->v::db2]
               *v::Q[child] extends [parent]: Relational
               {
                  ~mainTable [v::db2]V
                  id: [v::db2]V.ID
               }
            )

            ###Connection
            RelationalDatabaseConnection v::c2 { store: v::db2; type: DuckDB; specification: DuckDB { }; auth: Test; }

            ###Runtime
            Runtime v::r2 { mappings: [ v::m2 ]; connections: [ v::db2: [ env: v::c2 ] ]; }
            """;

    private static List<String> answer(String model, String cls, String runtime) throws Exception {
        return answer(model, cls, runtime, com.legend.testing.Lean.Door.LITE);
    }

    public static List<String> answer(String model, String cls, String runtime, com.legend.testing.Lean.Door door)
            throws Exception {
        return answer(model, cls, runtime, door, List.of());
    }

    /** {@link #answer(String, String, String, com.legend.testing.Lean.Door)} with {@code more} run after the one row is
     *  loaded (a second row, to tell two tables apart: #198's landing audit, N1). */
    public static List<String> answer(String model, String cls, String runtime, com.legend.testing.Lean.Door door,
            List<String> more) throws Exception {
        try (java.sql.Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            try (java.sql.Statement st = c.createStatement()) {
                st.execute("CREATE TABLE T (ID INTEGER, FNAME VARCHAR, FID INTEGER)");
                st.execute("INSERT INTO T VALUES (1, 'Acme', 10)");
                for (String sql : more) {
                    st.execute(sql);
                }
            }
            var r = com.legend.testing.Lean.runAt(model,
                    "|" + cls + ".all()->project(~[id: p|$p.id, name: p|$p.firm.name])", runtime, c, door);
            return r.rows().stream().map(row -> row.get(0) + "|" + row.get(1)).toList();
        }
    }

    /** The set rooted on the view, its embedded key naming T.FID, which the view does not carry: refused before. */
    @Test
    void aViewsSetWhoseEmbeddedKeyTheViewDoesNotCarryAnswers() throws Exception {
        assertEquals(List.of("1|Acme"), answer(DIRECT, "v::P", "v::r"));
    }

    /** A key the view does carry answers, as before. */
    @Test
    void aViewsSetWhoseEmbeddedKeyTheViewCarriesAnswers() throws Exception {
        assertEquals(List.of("1|Acme"), answer(CARRIED, "v::P", "v::r"));
    }

    /** #195's extends spellings (a child extending the parent and naming its own ~mainTable, rooted on the view), in
     *  lite's edition (#198, 2026-12-10, the user's words, "Let's do the table fix"): refused, as legend-pure refuses
     *  them, "Cannot specify main table explicitly for extended mapping [child]"
     *  (RelationalInstanceSetImplementationProcessor.java:140). Before, all three answered (the plain spelling refused
     *  on main for another reason, "is read under view"). legend-pure's and legend-engine's editions are the edge's
     *  test's, {@code edge.ExtendedMainTableEditionTest}: legend-engine's answers all three, as it does. */
    @Test
    void anExtendingChildNamingItsOwnMainTableIsRefusedInLitesEdition() {
        String refused = "Cannot specify main table explicitly for extended mapping [child]";
        org.junit.jupiter.api.Assertions.assertAll(
                () -> org.junit.jupiter.api.Assertions.assertTrue(refusal(PLAIN, "v::Q", "v::r").contains(refused)),
                () -> org.junit.jupiter.api.Assertions.assertTrue(refusal(SUBST, "v::Q", "v::r2").contains(refused)),
                () -> org.junit.jupiter.api.Assertions.assertTrue(
                        refusal(SUBST_INCL, "v::Q", "v::r2").contains(refused)));
    }

    private static String refusal(String model, String cls, String runtime) {
        var e = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> answer(model, cls, runtime));
        return String.valueOf(e.getMessage());
    }

    /** An embedded key naming a column its relation does not have is refused, in legend-pure's words
     *  (DatabaseProcessor.java:530-536; legend-engine refuses it too, HelperRelationalBuilder.java:163): on a set rooted
     *  on the view, where main refused it for another reason ("is read under view"), and on a set rooted on the table,
     *  which main answered (a move toward both upstreams). A column T has and V does not is the direct test's: it
     *  answers. */
    @Test
    void anEmbeddedKeyNamingAColumnItsRelationLacksIsRefused() {
        String missing = "The column 'NOPE' can't be found in the table 'T'";
        String onView = refusal(DIRECT.replace("[v::db]T.FID", "[v::db]T.NOPE"), "v::P", "v::r");
        org.junit.jupiter.api.Assertions.assertTrue(onView.contains(missing), onView);
        String onTable = refusal(DIRECT.replace("[v::db]T.FID", "[v::db]T.NOPE")
                .replace("~mainTable [v::db]V", "~mainTable [v::db]T").replace("[v::db]V.", "[v::db]T."), "v::P", "v::r");
        org.junit.jupiter.api.Assertions.assertTrue(onTable.contains(missing), onTable);
    }


    /** The key's database spelled by an import ([db] under import v::*), as legend-pure and legend-engine resolve it:
     *  answers, and a missing column spelled so is refused in legend-pure's words, not as an unknown store. */
    @Test
    void anEmbeddedKeySpelledByImportResolvesItsStore() throws Exception {
        String imported = DIRECT.replace("###Mapping\n", "###Mapping\nimport v::*;\n").replace("[v::db]", "[db]");
        org.junit.jupiter.api.Assertions.assertNotEquals(DIRECT, imported);
        assertEquals(List.of("1|Acme"), answer(imported, "v::P", "v::r"));
        String missing = refusal(imported.replace("[db]T.FID", "[db]T.NOPE"), "v::P", "v::r");
        org.junit.jupiter.api.Assertions.assertTrue(
                missing.contains("The column 'NOPE' can't be found in the table 'T'"), missing);
    }

    /** An embedded key inherits no database, as legend-pure reads it (parsed with none, RelationalGraphBuilder.java:364;
     *  read with no default, DatabaseProcessor.java:471-474): a key written without [db] is refused in legend-pure's
     *  words, on a set rooted on the view (main refused it "is read under view") and on one rooted on the table (main
     *  answered it), and a join its database lacks is refused in legend-pure's words (main: "is read under view").
     *  legend-engine refuses all three too, in its own words ("Can't resolve from 'null' path", "Can't find join").
     *  The user's rulings of 2026-12-10 on #198: "yes". */
    @Test
    void anEmbeddedKeyWithNoDatabaseOrAMissingJoinIsRefusedInLegendPuresWords() {
        String noDb = "The system can't figure out which database to use.";
        String onView = refusal(DIRECT.replace("[v::db]T.FID", "T.FID"), "v::P", "v::r");
        String onTable = refusal(DIRECT.replace("[v::db]T.FID", "T.FID")
                .replace("~mainTable [v::db]V", "~mainTable [v::db]T").replace("[v::db]V.", "[v::db]T."), "v::P", "v::r");
        String join = refusal(DIRECT.replace("[v::db]T.FID", "[v::db]@NOJOIN | T.FID"), "v::P", "v::r");
        org.junit.jupiter.api.Assertions.assertAll(
                () -> org.junit.jupiter.api.Assertions.assertTrue(onView.contains(noDb), onView),
                () -> org.junit.jupiter.api.Assertions.assertTrue(onTable.contains(noDb), onTable),
                () -> org.junit.jupiter.api.Assertions.assertTrue(
                        join.contains("The join 'NOJOIN' has not been found in the database 'db'"), join));
    }

    /** A key naming a database the model lacks is refused as the store legend-engine names (PureModel.java:1241,
     *  lite's MISSING_STORE; the user's ruling of 2026-12-10 on #198, "yes"): main answered it. */
    @Test
    void anEmbeddedKeyNamingAMissingDatabaseIsRefusedAsAMissingStore() {
        String e = refusal(DIRECT.replace("[v::db]T.FID", "[v::nodb]T.FID"), "v::P", "v::r");
        org.junit.jupiter.api.Assertions.assertTrue(e.contains("The store 'v::nodb' can't be found."), e);
    }

    /** A set that names no table of its own and extends, through its chain, one that does reads that table: refused in
     *  lite's edition naming the set that names it, as legend-pure refuses the model
     *  (RelationalInstanceSetImplementationProcessor.java:140; #198's landing audit, M1, 2026-12-10). */
    @Test
    void aSetInheritingTheTableOfAnExtendingSetThatNamesItsOwnIsRefusedNamingThatSet() {
        org.junit.jupiter.api.Assertions.assertNotEquals(PLAIN, CHAIN);
        String e = refusal(CHAIN, "v::R", "v::r");
        org.junit.jupiter.api.Assertions.assertTrue(
                e.contains("Cannot specify main table explicitly for extended mapping [child]"), e);
    }

    /** {@link #DIRECT} rooted on its table, with a join to a second table (#198's landing audit, M2 and N7). */
    private static final String JOINED = DIRECT
            .replace("View V ( ID: T.ID PRIMARY KEY, FNAME: T.FNAME ) )",
                    "View V ( ID: T.ID PRIMARY KEY, FNAME: T.FNAME )\n"
                            + "                             Table T2 (ID INTEGER PRIMARY KEY, C INTEGER)\n"
                            + "                             Join J (T.ID = T2.ID) )")
            .replace("~mainTable [v::db]V", "~mainTable [v::db]T").replace("[v::db]V.", "[v::db]T.");

    /** On a set rooted on its table, a key through a join its database has answers (its terminal read in the join's
     *  database); one through a join the database lacks, which main answered, is refused in legend-pure's words
     *  (RelationalOperationElementProcessor.java:263); and a key broken in both its terminal and its join is refused
     *  for its column, as legend-pure checks the terminal first (:65-84). */
    @Test
    void onATableRootedSetAKeysJoinIsCheckedAsLegendPureChecksIt() throws Exception {
        org.junit.jupiter.api.Assertions.assertNotEquals(DIRECT, JOINED);
        assertEquals(List.of("1|Acme"), answer(JOINED.replace("[v::db]T.FID", "[v::db]@J | T2.C"), "v::P", "v::r"));
        String missing = refusal(JOINED.replace("[v::db]T.FID", "[v::db]@NOJOIN | T2.C"), "v::P", "v::r");
        org.junit.jupiter.api.Assertions.assertTrue(
                missing.contains("The join 'NOJOIN' has not been found in the database 'db'"), missing);
        String both = refusal(JOINED.replace("[v::db]T.FID", "[v::db]@NOJOIN | T2.NOPE"), "v::P", "v::r");
        org.junit.jupiter.api.Assertions.assertTrue(both.contains("The column 'NOPE' can't be found in the table 'T2'"),
                both);
    }

}
