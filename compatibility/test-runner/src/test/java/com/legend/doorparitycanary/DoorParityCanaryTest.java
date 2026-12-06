// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparitycanary;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.TypedQuery;
import com.legend.model.ConnectionData;
import com.legend.doorparity.DoorParity;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.StorelessRuntime;
import org.junit.jupiter.api.Test;


import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE COMPARISON'S CANARIES (A10 of step 8; the audit of 2026-12-01, S7): {@link DoorParity} is run on a door built here
 * whose leak is planted, and must name it. A door whose connection data reaches the plan's SQL -- its object references
 * naming a connection of its own -- is UNEXPLAINED, naming the connection part; and a door whose code is typed in
 * legend-engine's edition and writes nothing of its own is IDENTICAL to the product reading the same body (the edition
 * moves no planning). (H2's session settings, the style's other part, change no statement's text -- the dialect reads
 * them into the plan target's settings alone, which the comparison leaves uncompared, {@code DoorParity.UNCOMPARED} --
 * so no leak can be planted through them; measured with the setup-SQL build, 2026-12-05.) (The one-edition program's raw-SQL build, 2026-12-04: until then a door could plant a dialect of
 * its own through the style's writers, a DuckDB spelling VARCHAR as TEXT, or one writing legend-engine's one-argument
 * TRIM its own way, a leak seen only where that edition's code reaches; the writers are deleted, a door hands
 * connection data alone, so neither can be planted, and that third canary went with them. Until the one-edition
 * program's L5, 2026-12-03, the planted door's edition ran its programs whole in the store; L5 placed every program by
 * its shape, so the body here writes its store query, {@code ->from(runtime)}, as legend-engine's PCT adapter does.)
 */
class DoorParityCanaryTest {

    /** A storeless test body on {@code database}, planned with the host judge, its code typed in {@code edition}. */
    private static TypedQuery body(String text, DatabaseType database, com.legend.compiler.spec.edition.Edition edition) {
        return Compiler.query(Compiler.compileModel(StorelessRuntime.with("", database)), text).inEdition(edition);
    }

    /** A class mapped to a table, and a runtime on DuckDB over it: an object reference names the connection its door
     *  hands the planner. */
    private static final String MAPPED = """
            ###Pure
            Class test::Item { id: Integer[1]; name: String[1]; }
            ###Relational
            Database store::DB ( Table T_ITEM (ID INTEGER PRIMARY KEY, NAME VARCHAR(50)) )
            ###Mapping
            Mapping test::M
            (
                test::Item: Relational { ~mainTable [store::DB] T_ITEM id: [store::DB] T_ITEM.ID, name: [store::DB] T_ITEM.NAME }
            )
            ###Connection
            RelationalDatabaseConnection store::Conn { store: store::DB; type: %s; %s; }
            ###Runtime
            Runtime test::RT { mappings: [ test::M ]; connections: [ store::DB: [ environment: store::Conn ] ]; }
            """;

    /** A serialization whose object references name their connection (alloyConfig's last flag). */
    private static final String REFERENCED = "|meta::pure::functions::asserts::assertEquals('', test::Item.all()"
            + "->graphFetch(#{test::Item {name}}#)->serialize(#{test::Item {name}}#,"
            + " meta::pure::graphFetch::execution::alloyConfig(false, false, false, false, true)))";

    /** legend-engine's trim inside a store query, as its PCT adapter sends a case: the database's own one-argument
     *  TRIM (outside one, the type-checker's {@code OutsideAStoreQuery} gives it Pure's own). */
    private static final String TRIMMED = "|meta::pure::functions::asserts::assertEquals('a', ' a '->trim()->from("
            + StorelessRuntime.RUNTIME + "))";

    private static final ExecuteOptions PRODUCT = ExecuteOptions.NONE
            .withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST);

    private static DoorParity.Result compare(String text, DatabaseType database, Canary door) {
        com.legend.compiler.spec.edition.Edition typed = door.engine() ? com.legend.compiler.spec.edition.Edition.ENGINE
                : com.legend.compiler.spec.edition.Edition.LITE;
        return DoorParity.compare("canary", body(text, database, typed).withConnectionData(door.data()),
                body(text, database, com.legend.compiler.spec.edition.Edition.LITE), StorelessRuntime.RUNTIME,
                PRODUCT, PRODUCT);
    }

    @Test
    void aDoorWhoseConnectionDataReachesThePlanIsUnexplained() {
        String model = MAPPED.formatted(DatabaseType.DuckDB, com.legend.exec.Connectors.of(
                com.legend.planner.ConnectionPlans.type(DatabaseType.DuckDB)).storelessDeclaration());
        com.legend.compiler.element.ModelContext ctx = Compiler.compileModel(model);
        DoorParity.Result r = DoorParity.compare("canary",
                Compiler.query(ctx, REFERENCED).withConnectionData(new Canary(false, true).data()),
                Compiler.query(ctx, REFERENCED), "test::RT", PRODUCT, PRODUCT);
        assertEquals(DoorParity.Verdict.UNEXPLAINED, r.verdict(), r.line());
        assertTrue(r.explanations().contains("connection"), r.line());
    }

    @Test
    void aDoorWhoseCodeIsTypedInItsEditionPlansAsTheProductDoes() {
        DoorParity.Result r = compare(TRIMMED, DatabaseType.DuckDB, new Canary(true, false));
        assertEquals(DoorParity.Verdict.IDENTICAL, r.verdict(), r.line());
    }

    // (aDialectLeakSeenOnlyWhereTheEditionsCodeReachesIsUnexplained, a door's own dialect writing legend-engine's
    // one-argument TRIM its own way: gone with the setup-SQL build, 2026-12-05 -- a door hands no
    // dialect, so no leak gated by an edition's code can be planted; the settings a door hands reach every statement)

    /** A planted door: the product's connection data but for its object references' connection where
     *  {@code connection} (one of its own, which a reference's text carries), and its code typed in legend-engine's edition where {@code engine}
     *  (its {@code trim} in a store query the database's own one-argument TRIM; the edition is the type-checker's, set on
     *  the body, {@link #compare}). */
    private record Canary(boolean engine, boolean connection) {

        ConnectionData data() {
            return connection ? new ConnectionData(ConnectionData.DECLARED.sessionSettings(), "planted")
                    : ConnectionData.DECLARED;
        }
    }
}
