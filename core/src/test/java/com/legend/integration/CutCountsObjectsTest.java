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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A positional cut on a class query counts the class's objects, checked by its RULE over generated orders of operations,
 * not a list of shapes (docs/designs/2026-12-11-positional-cut-counts-objects.md): a query with a cut answers what the
 * same query without its cuts answers, restricted to the objects the cuts select, in the order asked (every sort, the
 * last applied first, then the object's key; an object's rows together).
 *
 * <p>Every sequence of up to three operations, and a fixed sample of four, from a filter on the class's own property, a
 * filter through a to-one, a filter over a to-many, a sort ascending, a sort descending, a sort with ties (an
 * expression), {@code take}, {@code drop} and {@code slice}, with at least one cut, against projections that read a
 * to-many, a to-one then a to-many, and a to-one alone; then over other sources: a mapping's {@code ~primaryKey} on a
 * table with none, a table lite cannot identify (refused by name, and answered where nothing multiplies), a to-many in
 * the class mapping, a milestoned navigation, and a {@code groupBy} terminal.
 *
 * <p>The oracle: which objects the cuts select, and in what order, from the people below (Pure's operations over a
 * list, the extent in its key's order: the design's tie rule); what each object's rows are, from the database's own
 * answer to the query without its cuts.
 */
@DisplayName("A positional cut counts objects: the rule over generated orders of operations")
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
                "INSERT INTO T_PERSON VALUES (1, 'Alice', 1, 1), (2, 'Bob', 1, 2), (3, 'Charlie', 2, 1),"
                        + " (4, 'Diana', NULL, NULL), (5, 'Eve', 1, 1)",
                "INSERT INTO T_ADDRESS VALUES (1, 1, 'NYC'), (2, 1, 'LA'), (3, 2, 'Chicago'), (4, 5, 'NYC'),"
                        + " (5, 5, 'Boston'), (6, 5, 'LA')",
                "INSERT INTO T_HOME VALUES (1, 1, 'NYC', '2019-01-01', '2099-12-31'), (2, 1, 'LA', '2019-01-01', '2099-12-31'),"
                        + " (3, 2, 'Chicago', '2019-01-01', '2099-12-31'), (4, 1, 'Boston', '2000-01-01', '2010-01-01'),"
                        + " (5, 5, 'Paris', '2019-01-01', '2099-12-31')",
                // a union's two sets: the same id in both is two people
                "CREATE TABLE U_P1 (ID INT PRIMARY KEY, NAME VARCHAR(100))",
                "CREATE TABLE U_P2 (ID INT PRIMARY KEY, NAME VARCHAR(100))",
                "CREATE TABLE U_ADDRESS (ID INT PRIMARY KEY, PERSON_ID INT, CITY VARCHAR(100))",
                "INSERT INTO U_P1 VALUES (1, 'Alice'), (2, 'Bob')",
                "INSERT INTO U_P2 VALUES (1, 'Zed'), (3, 'Carl')",
                "INSERT INTO U_ADDRESS VALUES (1, 1, 'NYC'), (2, 1, 'LA'), (3, 2, 'Chicago'), (4, 3, 'Paris')");
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (conn != null && !conn.isClosed()) {
            conn.close();
        }
    }

    // ---- the people, and the operations over them ----

    /** A person as the tables hold one: a firm's name (null for none), the cities of the addresses. */
    private record Person(int id, String name, String firm, List<String> cities) {
    }

    private static final List<Person> PEOPLE = List.of(
            new Person(1, "Alice", "Acme", List.of("NYC", "LA")),
            new Person(2, "Bob", "Acme", List.of("Chicago")),
            new Person(3, "Charlie", "Globex", List.of()),
            new Person(4, "Diana", null, List.of()),
            new Person(5, "Eve", "Acme", List.of("NYC", "Boston", "LA")));

    /** A union's people, in its key's order (the first set's, then the second's): ids 1 in both sets. */
    private static final List<Person> UNION_PEOPLE = List.of(
            new Person(1, "Alice", null, List.of("NYC", "LA")),
            new Person(2, "Bob", null, List.of("Chicago")),
            new Person(1, "Zed", null, List.of("NYC", "LA")),
            new Person(3, "Carl", null, List.of("Paris")));

    private enum Kind { FILTER, SORT, CUT }

    /** An operation: its text, its kind, whether it reads a property of many values, and what it does to a list of
     *  people (Pure's: a filter keeps an order, a sort is stable, a cut is positional). */
    private record Op(String name, String text, Kind kind, boolean readsMany, UnaryOperator<List<Person>> apply) {
        @Override
        public String toString() {
            return name;
        }
    }

    private static Op filter(String name, String text, boolean readsMany, java.util.function.Predicate<Person> keep) {
        return new Op(name, text, Kind.FILTER, readsMany, l -> l.stream().filter(keep).toList());
    }

    private static Op sort(String name, String text, Comparator<Person> by) {
        return new Op(name, text, Kind.SORT, false, l -> l.stream().sorted(by).toList());
    }

    private static Op cut(String text, int from, int to) {
        return new Op(text, "->" + text, Kind.CUT, false,
                l -> l.subList(Math.min(from, l.size()), Math.min(to, l.size())));
    }

    private static final Op OWN = filter("own", "->filter(p|$p.id != 3)", false, p -> p.id() != 3);
    private static final Op TO_ONE = filter("toOne", "->filter(p|$p.firm.legalName == 'Acme')", false,
            p -> "Acme".equals(p.firm()));
    /** lite's reading of {@code ==} over many values: a row a value matches (Pure's is a collection's equality, a
     *  separate question; the rule is checked over lite's own answer) */
    private static final Op TO_MANY = filter("toMany",
            "->filter({p|$p.addresses.city == 'NYC' || $p.addresses.city == 'LA'})", true,
            p -> p.cities().contains("NYC") || p.cities().contains("LA"));
    private static final Op ASC = sort("asc", "->sortBy(p|$p.name)", Comparator.comparing(Person::name));
    private static final Op DESC = sort("desc", "->sort(p|$p.name, {a, b|$b->compare($a)})",
            Comparator.comparing(Person::name).reversed());
    /** a key that ties (Bob and Eve 3, Alice and Diana 5): an expression, the earlier order breaking its ties */
    private static final Op TIES = sort("ties", "->sortBy(p|$p.name->length())",
            Comparator.comparing(p -> p.name().length()));
    private static final Op TAKE = cut("take(2)", 0, 2);
    private static final Op DROP = cut("drop(1)", 1, Integer.MAX_VALUE);
    private static final Op SLICE = cut("slice(1, 3)", 1, 3);

    private static final List<Op> OPS = List.of(OWN, TO_ONE, TO_MANY, ASC, DESC, TIES, TAKE, DROP, SLICE);

    /** A projection beside the id, and whether it reads a property of many values (the rows multiply). */
    private record Projection(String cols, boolean readsMany) {
    }

    private static final Projection TO_MANY_COL = new Projection("v:x|$x.addresses.city", true);
    private static final Projection CHAINED_COL = new Projection("v:x|$x.dept.org.departments.name", true);
    private static final Projection TO_ONE_COL = new Projection("v:x|$x.firm.legalName", false);

    /** Every sequence of {@code ops} of a length with at least one cut, in the order written. */
    private static List<List<Op>> sequences(List<Op> ops, int length) {
        List<List<Op>> out = new ArrayList<>();
        List<List<Op>> partial = List.of(List.of());
        for (int i = 0; i < length; i++) {
            List<List<Op>> next = new ArrayList<>();
            for (List<Op> p : partial) {
                for (Op o : ops) {
                    List<Op> q = new ArrayList<>(p);
                    q.add(o);
                    next.add(q);
                }
            }
            partial = next;
        }
        for (List<Op> p : partial) {
            if (p.stream().anyMatch(o -> o.kind() == Kind.CUT)) {
                out.add(p);
            }
        }
        return out;
    }

    /** Every sequence up to three, and every seventh of four (a fixed sample: the same ones every run). */
    private static List<List<Op>> grid(List<Op> ops) {
        List<List<Op>> out = new ArrayList<>();
        for (int n = 1; n <= 3; n++) {
            out.addAll(sequences(ops, n));
        }
        List<List<Op>> four = sequences(ops, 4);
        for (int i = 0; i < four.size(); i += 7) {
            out.add(four.get(i));
        }
        return out;
    }

    @Test
    @DisplayName("every order of filters, sorts and cuts, over associations: the rule holds")
    void theGrid() throws SQLException {
        int checked = 0;
        for (List<Op> seq : grid(OPS)) {
            for (Projection p : List.of(TO_MANY_COL, CHAINED_COL, TO_ONE_COL)) {
                check(associationModel(), seq, p);
                checked++;
            }
        }
        assertTrue(checked > 1500, "the grid ran " + checked);
    }

    @Test
    @DisplayName("the audit's queries: a filter between a sort and a cut, cuts around a filter, stacked sorts")
    void theAuditsQueries() throws SQLException {
        // a filter between the sort and the cut (main answers [2, Chicago])
        assertEquals(List.of(List.of("2", "Chicago")), rows(associationModel(),
                "test::Person.all()->sortBy(p|$p.id)->filter(p|$p.name != 'Alice')->take(1)"
                        + "->project(~[id:x|$x.id, v:x|$x.addresses.city])"));
        for (List<Op> seq : List.of(List.of(cut("take(4)", 0, 4), OWN, cut("take(1)", 0, 1)),
                List.of(ASC, OWN, DROP), List.of(DESC, ASC, TAKE), List.of(TIES, DESC, TAKE),
                List.of(DESC, TIES, TAKE))) {
            check(associationModel(), seq, TO_MANY_COL);
        }
    }

    @Test
    @DisplayName("a mapping's ~primaryKey on a table with none identifies the objects: the same answers")
    void aDeclaredPrimaryKey() throws SQLException {
        String model = associationModel().replace(
                "Table T_PERSON (ID INTEGER PRIMARY KEY,", "Table T_PERSON (ID INTEGER,").replace(
                "test::Person: Relational { ~mainTable [store::DB] T_PERSON",
                "test::Person: Relational { ~primaryKey ([store::DB] T_PERSON.ID) ~mainTable [store::DB] T_PERSON");
        for (List<Op> seq : grid(OPS).subList(0, 48)) {
            check(model, seq, TO_MANY_COL);
        }
    }

    @Test
    @DisplayName("a class lite cannot identify: a cut before rows multiply is refused by name; the rest answers")
    void noIdentity() throws SQLException {
        String model = associationModel().replace(
                "Table T_PERSON (ID INTEGER PRIMARY KEY,", "Table T_PERSON (ID INTEGER,");
        for (List<Op> seq : grid(OPS).subList(0, 48)) {
            for (Projection p : List.of(TO_MANY_COL, TO_ONE_COL)) {
                if (!p.readsMany() && seq.stream().noneMatch(Op::readsMany)) {
                    check(model, seq, p);   // nothing multiplies: the rows are the objects
                    continue;
                }
                String query = query(seq, p, true);
                try {
                    rows(model, query);
                    fail(query + ": answered, and lite cannot identify a person");
                } catch (AssertionError e) {
                    throw e;
                } catch (RuntimeException e) {
                    assertTrue(String.valueOf(e.getMessage()).contains("declare a primary key"), query + ": " + e);
                }
            }
        }
        // a filter through an EXISTS multiplies nothing: answered
        assertEquals(List.of(List.of("1", "Alice")), rows(model,
                "test::Person.all()->filter(p|$p.addresses->exists(a|$a.city == 'NYC'))->sortBy(p|$p.name)->take(1)"
                        + "->project(~[id:x|$x.id, n:x|$x.name])"));
    }

    @Test
    @DisplayName("a to-many in the class mapping, and a milestoned navigation: the rule holds")
    void otherMappings() throws SQLException {
        List<Op> ops = List.of(OWN, ASC, DESC, TIES, TAKE, DROP, SLICE);
        for (int n = 1; n <= 2; n++) {
            for (List<Op> seq : sequences(ops, n)) {
                check(classMappingModel(), seq, TO_MANY_COL);
                check(milestonedModel(), seq, new Projection("v:x|$x.homes(%2020-01-01).city", true));
            }
        }
    }

    @Test
    @DisplayName("a union's objects, the same id in both sets two people, and a flattened navigation's: the rule holds")
    void unionAndFlattened() throws SQLException {
        List<Op> ops = List.of(OWN, TO_MANY, ASC, DESC, TIES, TAKE, DROP, SLICE);
        List<Person> employees = PEOPLE.stream().filter(p -> p.firm() != null).toList();
        for (int n = 1; n <= 2; n++) {
            for (List<Op> seq : sequences(ops, n)) {
                check(unionModel(), "test::Person.all()", UNION_PEOPLE, seq, new Projection("n:x|$x.name, "
                        + TO_MANY_COL.cols(), true));
                check(associationModel(), "test::Firm.all().employees", employees, seq, TO_MANY_COL);
            }
        }
    }

    @Test
    @DisplayName("a groupBy terminal after a cut counts the selected objects' elements")
    void groupByTerminal() throws SQLException {
        String agg = "->groupBy([x|$x.id], [agg(x|$x.addresses.city, y|$y->count())], ['id', 'n'])";
        for (int n = 1; n <= 2; n++) {
            for (List<Op> seq : sequences(OPS, n)) {
                if (refused(seq, true)) {
                    continue;
                }
                Map<String, String> without = new HashMap<>();
                for (List<String> r : rows(associationModel(), "test::Person.all()" + text(seq, false) + agg)) {
                    without.put(r.get(0), r.get(1));
                }
                Map<String, String> expected = new HashMap<>();
                for (Person p : objects(PEOPLE, seq)) {
                    expected.put(String.valueOf(p.id()), without.get(String.valueOf(p.id())));
                }
                Map<String, String> with = new HashMap<>();
                for (List<String> r : rows(associationModel(), "test::Person.all()" + text(seq, true) + agg)) {
                    with.put(r.get(0), r.get(1));
                }
                assertEquals(expected, with, text(seq, true) + agg);
            }
        }
    }

    // ---- the oracle ----

    private static String text(List<Op> seq, boolean withCuts) {
        StringBuilder sb = new StringBuilder();
        for (Op o : seq) {
            if (withCuts || o.kind() != Kind.CUT) {
                sb.append(o.text());
            }
        }
        return sb.toString();
    }

    private static String query(List<Op> seq, Projection p, boolean withCuts) {
        return query("test::Person.all()", seq, p, withCuts);
    }

    private static String query(String root, List<Op> seq, Projection p, boolean withCuts) {
        return root + text(seq, withCuts) + "->project(~[id:x|$x.id, " + p.cols() + "])";
    }

    /** The people the operations select, in their order: Pure's operations over the extent in its key's order. */
    private static List<Person> objects(List<Person> people, List<Op> seq) {
        List<Person> l = people;
        for (Op o : seq) {
            l = o.apply().apply(l);
        }
        return l;
    }

    /** Refused by name: rows multiply, and a filter between two cuts reads many values (an object's own row after the
     *  first cut holds one value of them). */
    private static boolean refused(List<Op> seq, boolean multiplies) {
        int first = -1;
        int last = -1;
        for (int i = 0; i < seq.size(); i++) {
            if (seq.get(i).kind() == Kind.CUT) {
                first = first < 0 ? i : first;
                last = i;
            }
        }
        for (int i = first + 1; i < last; i++) {
            if (seq.get(i).readsMany()) {
                return multiplies;
            }
        }
        return false;
    }

    /** One generated query checked by the rule. */
    private void check(String model, List<Op> seq, Projection p) throws SQLException {
        check(model, "test::Person.all()", PEOPLE, seq, p);
    }

    /** One generated query over a root and its people checked by the rule; an object is its id and its name (a
     *  union's ids repeat across its sets). */
    private void check(String model, String root, List<Person> people, List<Op> seq, Projection p)
            throws SQLException {
        String withCut = query(root, seq, p, true);
        boolean multiplies = p.readsMany() || seq.stream().anyMatch(Op::readsMany);
        if (refused(seq, multiplies)) {
            try {
                rows(model, withCut);
                fail(withCut + ": answered, and a filter between two cuts reads many values");
            } catch (AssertionError e) {
                throw e;
            } catch (RuntimeException e) {
                assertTrue(String.valueOf(e.getMessage()).contains("a filter after a positional cut"),
                        withCut + ": " + e);
            }
            return;
        }
        List<List<String>> without = identified(rows(model, query(root, seq, p, false)), people);
        List<List<String>> with = identified(rows(model, withCut), people);
        List<String> actual = objectRuns(with, withCut);
        for (String id : actual) {
            assertEquals(bag(without, id), bag(with, id), withCut + ": the rows of object " + id);
        }
        List<String> expected = objects(people, seq).stream().map(CutCountsObjectsTest::identity).toList();
        if (multiplies || ordered(seq)) {
            assertEquals(expected, actual, withCut + ": the objects, in order");
        } else if (countFixed(seq)) {
            // nothing multiplies: the rows are the objects and the cut is a database's, over an extent whose order no
            // database fixes (a tie, or no sort before a cut): how many, never which
            assertEquals(expected.size(), actual.size(), withCut + ": how many objects");
        }
    }

    /** Whether no filter follows a cut over an order the sorts leave open (which objects it cut decides how many the
     *  filter keeps). */
    private static boolean countFixed(List<Op> seq) {
        boolean total = false;
        boolean open = false;
        for (Op o : seq) {
            if (o == ASC || o == DESC) {
                total = true;
            } else if (o.kind() == Kind.CUT && !total) {
                open = true;
            } else if (o.kind() == Kind.FILTER && open) {
                return false;
            }
        }
        return true;
    }

    private static String identity(Person p) {
        return p.id() + ":" + p.name();
    }

    /** The rows, each led by its object's identity: the id, and the name where a union's ids repeat (its projection
     *  shows the name second). */
    private static List<List<String>> identified(List<List<String>> rows, List<Person> people) {
        boolean byName = people == UNION_PEOPLE;
        Map<String, String> names = new HashMap<>();
        for (Person p : people) {
            names.put(String.valueOf(p.id()), p.name());
        }
        List<List<String>> out = new ArrayList<>();
        for (List<String> r : rows) {
            List<String> k = new ArrayList<>(r);
            k.set(0, r.get(0) + ":" + (byName ? r.get(1) : names.get(r.get(0))));
            out.add(k);
        }
        return out;
    }

    /** Whether every cut, and the answer, follows an order the sorts fix whole (no tie left to the database). */
    private static boolean ordered(List<Op> seq) {
        boolean total = false;
        for (Op o : seq) {
            if (o == ASC || o == DESC) {
                total = true;
            } else if (o.kind() == Kind.CUT && !total) {
                return false;
            }
        }
        return total;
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

    private static String unionModel() {
        return withRuntime("""
                ###Pure
                Class test::Person { id: Integer[1]; name: String[1]; addresses: test::Address[*]; }
                Class test::Address { city: String[1]; }
                ###Relational
                Database store::DB
                (
                    Table U_P1 (ID INTEGER PRIMARY KEY, NAME VARCHAR(100))
                    Table U_P2 (ID INTEGER PRIMARY KEY, NAME VARCHAR(100))
                    Table U_ADDRESS (ID INTEGER PRIMARY KEY, PERSON_ID INTEGER, CITY VARCHAR(100))
                    Join P1Address(U_P1.ID = U_ADDRESS.PERSON_ID)
                    Join P2Address(U_P2.ID = U_ADDRESS.PERSON_ID)
                )
                ###Mapping
                Mapping test::M
                (
                    *test::Person: Operation
                    {
                        meta::pure::router::operations::union_OperationSetImplementation_1__SetImplementation_MANY_(p1, p2)
                    }
                    test::Person[p1]: Relational { ~mainTable [store::DB] U_P1
                        id: [store::DB] U_P1.ID, name: [store::DB] U_P1.NAME, addresses: [store::DB]@P1Address }
                    test::Person[p2]: Relational { ~mainTable [store::DB] U_P2
                        id: [store::DB] U_P2.ID, name: [store::DB] U_P2.NAME, addresses: [store::DB]@P2Address }
                    test::Address: Relational { ~mainTable [store::DB] U_ADDRESS
                        city: [store::DB] U_ADDRESS.CITY }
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
