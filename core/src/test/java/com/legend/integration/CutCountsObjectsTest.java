// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A positional cut on a class query counts the class's objects, checked by its RULE over a generated grid, not by a list
 * of shapes (docs/designs/2026-12-11-positional-cut-counts-objects.md): a query with a cut answers what the same query
 * without the cut answers, restricted to the objects the cut selects, in the same order (the sort's key, then the
 * object's key; an object's rows together).
 *
 * <p>The oracle never runs the cut: each object's place comes from the database's own answer to the query without it
 * (its sort, its null placement), and the test cuts the object list itself. Every cut ({@code take}, {@code drop},
 * {@code slice}, {@code limit}) against every place a property of many values is read (an association projected, a
 * to-one hop then a to-many, a to-many mapped in the class mapping, a milestoned navigation, a filter over a to-many),
 * filters before and after the cut, sorts ascending, descending and with ties, and a {@code groupBy} terminal.
 */
@DisplayName("A positional cut counts objects: the rule over a generated grid")
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class CutCountsObjectsTest {

    private Connection conn;
    private final Lean.Held held = new Lean.Held();

    @BeforeEach
    void setUp() throws SQLException {
        conn = LaneFloor.backend().open();
        sql("CREATE TABLE T_PERSON (ID INT PRIMARY KEY, NAME VARCHAR(100), FIRM_ID INT, DEPT_ID INT)",
                "CREATE TABLE T_FIRM (ID INT PRIMARY KEY, LEGAL_NAME VARCHAR(100))",
                "CREATE TABLE T_DEPT (ID INT PRIMARY KEY, NAME VARCHAR(50), ORG_ID INT)",
                "CREATE TABLE T_ORG (ID INT PRIMARY KEY, NAME VARCHAR(100))",
                "CREATE TABLE T_ADDRESS (ID INT PRIMARY KEY, PERSON_ID INT, CITY VARCHAR(100))",
                "CREATE TABLE T_HOME (ID INT PRIMARY KEY, PERSON_ID INT, CITY VARCHAR(100), FROM_Z DATE, THRU_Z DATE)",
                "INSERT INTO T_ORG VALUES (1, 'Acme Corp')",
                "INSERT INTO T_FIRM VALUES (1, 'Acme'), (2, 'Globex')",
                "INSERT INTO T_DEPT VALUES (1, 'Engineering', 1), (2, 'Sales', 1)",
                // Eve shares Alice's firm and department: ties under a firm sort, and a third Acme person
                "INSERT INTO T_PERSON VALUES (1, 'Alice', 1, 1), (2, 'Bob', 1, 2), (3, 'Charlie', 2, 1),"
                        + " (4, 'Diana', NULL, NULL), (5, 'Eve', 1, 1)",
                "INSERT INTO T_ADDRESS VALUES (1, 1, 'NYC'), (2, 1, 'LA'), (3, 2, 'Chicago'), (4, 5, 'NYC'),"
                        + " (5, 5, 'Boston'), (6, 5, 'LA')",
                "INSERT INTO T_HOME VALUES (1, 1, 'NYC', '2019-01-01', '2099-12-31'), (2, 1, 'LA', '2019-01-01', '2099-12-31'),"
                        + " (3, 2, 'Chicago', '2019-01-01', '2099-12-31'), (4, 1, 'Boston', '2000-01-01', '2010-01-01'),"
                        + " (5, 5, 'Paris', '2019-01-01', '2099-12-31')");
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (conn != null && !conn.isClosed()) {
            conn.close();
        }
    }

    private static final String[] CUTS = {"take(2)", "drop(2)", "slice(1, 3)", "limit(3)"};

    /** The ops before the sort: none, an own property, a to-one hop, a to-many (its rows multiply). */
    private static final String[] PRE = {"", "->filter(p|$p.id < 5)", "->filter(p|$p.firm.legalName == 'Acme')",
            "->filter(p|$p.dept.name == 'Engineering')",
            "->filter({p|$p.addresses.city == 'NYC' || $p.addresses.city == 'LA'})"};

    /** A sort and the column that shows its key (a firm sort ties Alice, Bob and Eve; it needs a firm). */
    private record Sort(String op, String key) {
    }

    private static final Sort[] SORTS = {
            new Sort("->sortBy(p|$p.name)", "x|$x.name"),
            new Sort("->sort(p|$p.name, {a, b|$b->compare($a)})", "x|$x.name"),
            new Sort("->filter(p|$p.firm->isNotEmpty())->sortBy(p|$p.firm.legalName->toOne())", "x|$x.firm.legalName")};

    private static final String[] POST = {"", "->filter(p|$p.id != 3)"};

    /** What is projected beside the id and the sort key: a to-many association, a to-one then a to-many, a to-one alone,
     *  and a to-many beside a to-one. */
    private static final String[] COLUMNS = {
            "v:x|$x.addresses.city",
            "v:x|$x.dept.org.departments.name",
            "v:x|$x.firm.legalName",
            "v:x|$x.addresses.city, w:x|$x.firm.legalName"};

    @Test
    @DisplayName("every cut, filter, sort and projection over associations: the rule holds")
    void theGrid() throws SQLException {
        int checked = 0;
        for (String cut : CUTS) {
            for (String pre : PRE) {
                for (Sort sort : SORTS) {
                    for (String post : POST) {
                        for (String cols : COLUMNS) {
                            check(associationModel(), "test::Person.all()", pre + sort.op(), cut, post,
                                    "~[id:x|$x.id, k:" + sort.key() + ", " + cols + "]");
                            checked++;
                        }
                    }
                }
            }
        }
        assertEquals(CUTS.length * PRE.length * SORTS.length * POST.length * COLUMNS.length, checked);
    }

    @Test
    @DisplayName("a cut with no sort: each selected object's rows, whole and together")
    void unsorted() throws SQLException {
        for (String cut : List.of("take(2)", "limit(3)")) {
            for (String cols : COLUMNS) {
                String query = "test::Person.all()->" + cut + "->project(~[id:x|$x.id, " + cols + "])";
                var cutRows = rows(associationModel(), query);
                var all = rows(associationModel(), "test::Person.all()->project(~[id:x|$x.id, " + cols + "])");
                List<String> ids = objectRuns(cutRows, query);
                int n = Integer.parseInt(cut.replaceAll("\\D", ""));
                assertEquals(Math.min(n, 5), ids.size(), query);
                for (String id : ids) {
                    assertEquals(bag(all, id), bag(cutRows, id), query + ": the rows of " + id);
                }
            }
        }
    }

    @Test
    @DisplayName("a groupBy terminal after a cut counts the selected objects' elements")
    void groupByTerminal() throws SQLException {
        for (String cut : CUTS) {
            for (String pre : PRE) {
                String order = "test::Person.all()" + pre + "->sortBy(p|$p.name)->project(~[id:x|$x.id, k:x|$x.name])";
                List<String> selected = cutObjects(rows(associationModel(), order), cut);
                String agg = "->groupBy([x|$x.id], [agg(x|$x.addresses.city, y|$y->count())], ['id', 'n'])";
                Map<String, String> without = counts(rows(associationModel(),
                        "test::Person.all()" + pre + "->sortBy(p|$p.name)" + agg));
                Map<String, String> with = counts(rows(associationModel(),
                        "test::Person.all()" + pre + "->sortBy(p|$p.name)->" + cut + agg));
                Map<String, String> expected = new HashMap<>();
                for (String id : selected) {
                    if (without.containsKey(id)) {
                        expected.put(id, without.get(id));
                    }
                }
                assertEquals(expected, with, pre + " " + cut);
            }
        }
    }

    @Test
    @DisplayName("a to-many mapped in the class mapping, and a milestoned navigation: the rule holds")
    void otherMappings() throws SQLException {
        for (String cut : CUTS) {
            for (Sort sort : List.of(SORTS[0], SORTS[1])) {
                check(classMappingModel(), "test::Person.all()", sort.op(), cut, "",
                        "~[id:x|$x.id, k:" + sort.key() + ", v:x|$x.addresses.city]");
                check(milestonedModel(), "test::Person.all()", sort.op(), cut, "",
                        "~[id:x|$x.id, k:" + sort.key() + ", v:x|$x.homes(%2020-01-01).city]");
            }
        }
    }

    // ---- the oracle ----

    /** One query of the grid checked by the rule. */
    private void check(String model, String root, String ordered, String cut, String post, String projection)
            throws SQLException {
        String withCut = root + ordered + "->" + cut + post + "->project(" + projection + ")";
        String withoutCut = root + ordered + post + "->project(" + projection + ")";
        String order = root + ordered + "->project(~[id:x|$x.id, k:" + keyOf(projection) + "])";
        List<List<String>> orderRows = rows(model, order);
        List<String> selected = cutObjects(orderRows, cut);
        List<List<String>> without = rows(model, withoutCut);
        List<List<String>> with = rows(model, withCut);
        List<String> actual = objectRuns(with, withCut);
        for (String id : actual) {
            assertEquals(bag(without, id), bag(with, id), withCut + ": the rows of object " + id);
        }
        if (!readsMany(withCut)) {
            // no read of many values: the rows are the objects already and the cut is main's, its ties in the
            // database's order (Pure's sort is stable over an extent whose order a database does not fix): the
            // objects' places in the sort must match, not which of a tie comes first
            if (post.isEmpty()) {
                Map<String, Integer> place = places(orderRows);
                assertEquals(selected.stream().map(place::get).toList(), actual.stream().map(place::get).toList(),
                        withCut + ": the objects' places in the sort");
            }
            return;
        }
        // the objects the answer holds, in the order asked: the selected ones the query without the cut keeps, a tie
        // broken by the object's key
        Set<String> kept = new LinkedHashSet<>();
        for (List<String> r : without) {
            kept.add(r.get(0));
        }
        List<String> expectedObjects = selected.stream().filter(kept::contains).toList();
        assertEquals(expectedObjects, actual, withCut + ": the objects, in order");
    }

    /** Whether a query reads a property of many values (the models' to-many properties). */
    private static boolean readsMany(String query) {
        return query.contains("addresses") || query.contains("departments") || query.contains("homes");
    }

    /** Each object's place in a sorted answer: its sort key's first place. */
    private static Map<String, Integer> places(List<List<String>> order) {
        Map<String, Integer> keyPlace = new HashMap<>();
        Map<String, Integer> place = new LinkedHashMap<>();
        for (int i = 0; i < order.size(); i++) {
            String k = String.valueOf(order.get(i).get(1));
            keyPlace.putIfAbsent(k, i);
            place.putIfAbsent(order.get(i).get(0), keyPlace.get(k));
        }
        return place;
    }

    /** The objects a cut selects from the database's order of the query without it: each object's place is its sort
     *  key's first place (equal keys are adjacent in a sorted answer), its key breaking a tie. */
    private static List<String> cutObjects(List<List<String>> order, String cut) {
        Map<String, Integer> place = places(order);
        List<String> objects = new ArrayList<>(place.keySet());
        objects.sort((a, b) -> {
            int c = Integer.compare(place.get(a), place.get(b));
            return c != 0 ? c : Integer.compare(Integer.parseInt(a), Integer.parseInt(b));
        });
        int[] window = window(cut, objects.size());
        return objects.subList(window[0], window[1]);
    }

    /** The positions a cut keeps of {@code size} objects: Pure's clamping (take.pure, drop.pure, slice.pure). */
    private static int[] window(String cut, int size) {
        List<Integer> n = new ArrayList<>();
        for (String part : cut.replaceAll("[^0-9,]", "").split(",")) {
            n.add(Integer.parseInt(part.trim()));
        }
        if (cut.startsWith("take") || cut.startsWith("limit")) {
            return new int[] {0, Math.min(n.get(0), size)};
        }
        if (cut.startsWith("drop")) {
            return new int[] {Math.min(n.get(0), size), size};
        }
        if (cut.startsWith("slice")) {
            return new int[] {Math.min(n.get(0), size), Math.min(n.get(1), size)};
        }
        fail("unknown cut " + cut);
        return new int[0];
    }

    /** The objects of an answer in the order they come, each once: failing when an object's rows are split. */
    private static List<String> objectRuns(List<List<String>> rows, String query) {
        List<String> runs = new ArrayList<>();
        for (List<String> r : rows) {
            String id = r.get(0);
            if (runs.isEmpty() || !runs.get(runs.size() - 1).equals(id)) {
                assertTrue(!runs.contains(id), query + ": the rows of object " + id + " are split: " + rows);
                runs.add(id);
            }
        }
        return runs;
    }

    /** An object's rows as a bag. */
    private static Map<List<String>, Integer> bag(List<List<String>> rows, String id) {
        Map<List<String>, Integer> out = new HashMap<>();
        for (List<String> r : rows) {
            if (r.get(0).equals(id)) {
                out.merge(r, 1, Integer::sum);
            }
        }
        return out;
    }

    private static Map<String, String> counts(List<List<String>> rows) {
        Map<String, String> out = new HashMap<>();
        for (List<String> r : rows) {
            out.put(r.get(0), r.get(1));
        }
        return out;
    }

    private static String keyOf(String projection) {
        int k = projection.indexOf("k:");
        int end = projection.indexOf(", ", k);
        return projection.substring(k + 2, end);
    }

    private List<List<String>> rows(String model, String query) throws SQLException {
        var r = held.run(model, query, "test::RT", conn);
        List<List<String>> out = new ArrayList<>();
        for (var row : r.rows()) {
            List<String> cells = new ArrayList<>();
            for (Object o : row) {
                cells.add(Objects.toString(o, null));
            }
            out.add(cells);
        }
        return out;
    }

    private void sql(String... statements) throws SQLException {
        try (Statement s = conn.createStatement()) {
            for (String stmt : statements) {
                s.execute(stmt);
            }
        }
    }

    // ---- the models ----



    private static String withRuntime(String model) {
        return model + """
                ###Connection
                RelationalDatabaseConnection store::Conn { type: DuckDB; specification: DuckDB { }; auth: Test; }
                ###Runtime
                Runtime test::RT { mappings: [ test::M ]; connections: [ store::DB: [ environment: store::Conn ] ]; }
                """;
    }

    private static String associationModel() {
        return withRuntime("""
                ###Pure
                Class test::Person { id: Integer[1]; name: String[1]; }
                Class test::Firm { id: Integer[1]; legalName: String[1]; }
                Class test::Dept { id: Integer[1]; name: String[1]; }
                Class test::Org { id: Integer[1]; name: String[1]; }
                Class test::Address { id: Integer[1]; city: String[1]; }
                Association test::PersonFirm { firm: test::Firm[0..1]; employees: test::Person[*]; }
                Association test::PersonDept { dept: test::Dept[0..1]; members: test::Person[*]; }
                Association test::PersonAddress { addresses: test::Address[*]; person: test::Person[1]; }
                Association test::DeptOrg { org: test::Org[1]; departments: test::Dept[*]; }
                ###Relational
                Database store::DB
                (
                    Table T_PERSON (ID INTEGER PRIMARY KEY, NAME VARCHAR(100), FIRM_ID INTEGER, DEPT_ID INTEGER)
                    Table T_FIRM (ID INTEGER PRIMARY KEY, LEGAL_NAME VARCHAR(100))
                    Table T_DEPT (ID INTEGER PRIMARY KEY, NAME VARCHAR(50), ORG_ID INTEGER)
                    Table T_ORG (ID INTEGER PRIMARY KEY, NAME VARCHAR(100))
                    Table T_ADDRESS (ID INTEGER PRIMARY KEY, PERSON_ID INTEGER, CITY VARCHAR(100))
                    Join PersonFirm(T_PERSON.FIRM_ID = T_FIRM.ID)
                    Join PersonDept(T_PERSON.DEPT_ID = T_DEPT.ID)
                    Join PersonAddress(T_PERSON.ID = T_ADDRESS.PERSON_ID)
                    Join DeptOrg(T_DEPT.ORG_ID = T_ORG.ID)

                )
                ###Mapping
                Mapping test::M
                (
                    test::Person: Relational { ~mainTable [store::DB] T_PERSON
                        id: [store::DB] T_PERSON.ID, name: [store::DB] T_PERSON.NAME }
                    test::Firm: Relational { ~mainTable [store::DB] T_FIRM
                        id: [store::DB] T_FIRM.ID, legalName: [store::DB] T_FIRM.LEGAL_NAME }
                    test::Dept: Relational { ~mainTable [store::DB] T_DEPT
                        id: [store::DB] T_DEPT.ID, name: [store::DB] T_DEPT.NAME }
                    test::Org: Relational { ~mainTable [store::DB] T_ORG
                        id: [store::DB] T_ORG.ID, name: [store::DB] T_ORG.NAME }
                    test::Address: Relational { ~mainTable [store::DB] T_ADDRESS
                        id: [store::DB] T_ADDRESS.ID, city: [store::DB] T_ADDRESS.CITY }
                    test::PersonFirm: Relational { AssociationMapping (
                        employees: [store::DB]@PersonFirm, firm: [store::DB]@PersonFirm ) }
                    test::PersonDept: Relational { AssociationMapping (
                        members: [store::DB]@PersonDept, dept: [store::DB]@PersonDept ) }
                    test::PersonAddress: Relational { AssociationMapping (
                        person: [store::DB]@PersonAddress, addresses: [store::DB]@PersonAddress ) }
                    test::DeptOrg: Relational { AssociationMapping (
                        departments: [store::DB]@DeptOrg, org: [store::DB]@DeptOrg ) }
                )
                """);
    }

    private static String classMappingModel() {
        return withRuntime("""
                ###Pure
                Class test::Person { id: Integer[1]; name: String[1]; addresses: test::Address[*]; }
                Class test::Address { id: Integer[1]; city: String[1]; }
                ###Relational
                Database store::DB
                (
                    Table T_PERSON (ID INTEGER PRIMARY KEY, NAME VARCHAR(100), FIRM_ID INTEGER, DEPT_ID INTEGER)
                    Table T_FIRM (ID INTEGER PRIMARY KEY, LEGAL_NAME VARCHAR(100))
                    Table T_DEPT (ID INTEGER PRIMARY KEY, NAME VARCHAR(50), ORG_ID INTEGER)
                    Table T_ORG (ID INTEGER PRIMARY KEY, NAME VARCHAR(100))
                    Table T_ADDRESS (ID INTEGER PRIMARY KEY, PERSON_ID INTEGER, CITY VARCHAR(100))
                    Join PersonFirm(T_PERSON.FIRM_ID = T_FIRM.ID)
                    Join PersonDept(T_PERSON.DEPT_ID = T_DEPT.ID)
                    Join PersonAddress(T_PERSON.ID = T_ADDRESS.PERSON_ID)
                    Join DeptOrg(T_DEPT.ORG_ID = T_ORG.ID)

                )
                ###Mapping
                Mapping test::M
                (
                    test::Person: Relational { ~mainTable [store::DB] T_PERSON
                        id: [store::DB] T_PERSON.ID, name: [store::DB] T_PERSON.NAME,
                        addresses: [store::DB]@PersonAddress }
                    test::Address: Relational { ~mainTable [store::DB] T_ADDRESS
                        id: [store::DB] T_ADDRESS.ID, city: [store::DB] T_ADDRESS.CITY }
                )
                """);
    }

    private static String milestonedModel() {
        return withRuntime("""
                ###Pure
                Class test::Person { id: Integer[1]; name: String[1]; }
                Class <<temporal.businesstemporal>> test::Home { city: String[1]; }
                Association test::PersonHome { homes: test::Home[*]; owner: test::Person[0..1]; }
                ###Relational
                Database store::DB
                (
                    Table T_PERSON (ID INTEGER PRIMARY KEY, NAME VARCHAR(100), FIRM_ID INTEGER, DEPT_ID INTEGER)
                    Table T_HOME (
                        milestoning( business(BUS_FROM=FROM_Z, BUS_THRU=THRU_Z) )
                        ID INTEGER PRIMARY KEY, PERSON_ID INTEGER, CITY VARCHAR(100), FROM_Z DATE, THRU_Z DATE
                    )
                    Join PersonHome(T_PERSON.ID = T_HOME.PERSON_ID)
                )
                ###Mapping
                Mapping test::M
                (
                    test::Person: Relational { ~mainTable [store::DB] T_PERSON
                        id: [store::DB] T_PERSON.ID, name: [store::DB] T_PERSON.NAME }
                    test::Home: Relational { ~mainTable [store::DB] T_HOME
                        city: [store::DB] T_HOME.CITY }
                    test::PersonHome: Relational { AssociationMapping (
                        homes: [store::DB]@PersonHome, owner: [store::DB]@PersonHome ) }
                )
                """);
    }
}
