// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.planner;

import com.legend.Compiler;
import com.legend.executionplan.ExecutionPlan;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE TYPE A GRAPH FETCH'S PLAN DECLARES FOR ITS OBJECTS is the chain's own, as the type-checker typed it (the
 * honest-verdicts build, 2026-12-05, a product fix): a chain that maps to another class serializes that class's objects
 * and its plan says so. Until then the plan declared the extent's class -- {@code Firm.all()->map(f | $f.employees)}
 * answered Persons in a column typed Firm -- found by the SQL-text referee's type check on three corpus tests
 * ({@code testMapGraphFetch...}). Planning only: no database is read.
 */
class GraphAnswerTypeTest {

    private static final String MODEL = """
            Class s::Firm { legalName: String[1]; }
            Class s::Person { firstName: String[1]; lastName: String[1]; }
            Association s::FirmPerson { firm: s::Firm[0..1]; employees: s::Person[*]; }
            ###Relational
            Database s::DB
            (
                Table FIRM (ID INTEGER PRIMARY KEY, LEGAL_NAME VARCHAR(100))
                Table PERSON (ID INTEGER PRIMARY KEY, FIRST_NAME VARCHAR(100), LAST_NAME VARCHAR(100), FIRM_ID INTEGER)
                Join FirmPerson(PERSON.FIRM_ID = FIRM.ID)
            )
            ###Mapping
            Mapping s::M
            (
                s::Firm: Relational { ~mainTable [s::DB] FIRM legalName: [s::DB] FIRM.LEGAL_NAME }
                s::Person: Relational { ~mainTable [s::DB] PERSON
                    firstName: [s::DB] PERSON.FIRST_NAME, lastName: [s::DB] PERSON.LAST_NAME }
                s::FirmPerson: Relational { AssociationMapping (
                    employees: [s::DB]@FirmPerson, firm: [s::DB]@FirmPerson ) }
            )
            ###Connection
            RelationalDatabaseConnection s::Conn { store: s::DB; type: H2; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime s::RT { mappings: [s::M]; connections: [ s::DB: [ c1: s::Conn ] ]; }
            """;

    /** The plan's one column of a graph fetch's objects. */
    private static ExecutionPlan.Column objects(String query) {
        ExecutionPlan plan = Compiler.query(Compiler.compileModel(MODEL), query).executionPlan("s::RT");
        ExecutionPlan.TdsResult root = (ExecutionPlan.TdsResult) plan.root();
        assertEquals(ExecutionPlan.TdsResult.Shape.OBJECTS, root.shape(), query);
        assertEquals(1, root.columns().size(), query);
        return root.columns().get(0);
    }

    /** The plan's one column of a graph fetch's objects: its declared type path. */
    private static String objectsType(String query) {
        return objects(query).type();
    }

    @Test
    void aChainThatMapsToAnotherClassDeclaresThatClass() {
        assertEquals("s::Person", objectsType("|s::Firm.all()->map(f | $f.employees->filter(e | $e.lastName == 'Smith'))"
                + "->graphFetch(#{s::Person{firstName, lastName}}#)->serialize(#{s::Person{firstName, lastName}}#)"));
    }

    @Test
    void aChainThatKeepsItsClassDeclaresIt() {
        assertEquals("s::Firm", objectsType("|s::Firm.all()->filter(f | $f.legalName == 'Firm1')"
                + "->graphFetch(#{s::Firm{legalName}}#)->serialize(#{s::Firm{legalName}}#)"));
    }

    /** A chain that ends in {@code first()} or {@code toOne()} declares the chain's own multiplicity (the audit of
     *  2026-12-05 asked it pinned: until the fix every graph declared the extent's {@code [*]}). */
    @Test
    void aChainThatEndsInOneObjectDeclaresItsMultiplicity() {
        String tree = "#{s::Firm{legalName}}#";
        ExecutionPlan.Column first = objects("|s::Firm.all()->sortBy(f | $f.legalName)->first()"
                + "->graphFetch(" + tree + ")->serialize(" + tree + ")");
        assertEquals("s::Firm", first.type());
        assertEquals(new ExecutionPlan.Multiplicity(0, 1), first.multiplicity());
        ExecutionPlan.Column one = objects("|s::Firm.all()->filter(f | $f.legalName == 'Firm1')->toOne()"
                + "->graphFetch(" + tree + ")->serialize(" + tree + ")");
        assertEquals("s::Firm", one.type());
        assertEquals(new ExecutionPlan.Multiplicity(1, 1), one.multiplicity());
        ExecutionPlan.Column many = objects("|s::Firm.all()->graphFetch(" + tree + ")->serialize(" + tree + ")");
        assertEquals(new ExecutionPlan.Multiplicity(0, null), many.multiplicity());
    }
}
