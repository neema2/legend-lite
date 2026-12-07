// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compat.EngineProjectAudience;
import com.legend.compat.Harness;
import com.legend.compat.HarnessDoor;
import com.legend.compat.UpstreamTestBodies;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.edition.Edition;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A DOOR'S CODE IS TYPED IN ITS DOOR'S EDITION (build 4 of the one-edition program, 2026-12-04; the audit of build 4,
 * fix 1). Until build 4 the planner refused a query typed in an edition other than its style's
 * ({@code PlanEnv.refuseAnothersEdition}), so a door admitting in the wrong upstream edition (legend-engine's door
 * admitting through legend-pure's {@code asPures}, say) failed at planning. The style carries no edition now, and the
 * three compatibility doors plan with one value of connection data ({@link PureText#EDGE_CONNECTION}), so nothing at
 * planning can tell them apart: this test pins each door's admit to its edition, read off the typed query
 * ({@code specs().edition()}, the edition the type-checker typed the code in), never off a style.
 *
 * <p>Every admit a door hands code through: the tests' harness's three doors, for a query (a PCT case) and for a test
 * body under each harness; legend-engine's project door ({@link EngineProjectAudience}); legend-engine's API door
 * ({@link EngineComparisons}); legend-pure's door ({@link PureComparisons}); the test-body readers
 * ({@link UpstreamTestBodies}); and lite's routes, which type a query as {@link Compiler#query} does (no admit: lite's
 * own edition, the compiler's).
 */
class DoorEditionsTest {

    private static final String MODEL = """
            Class x::Firm { name: String[1]; }
            ###Relational
            Database x::DB ( Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
            ###Mapping
            Mapping x::M ( *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME } )
            ###Connection
            RelationalDatabaseConnection x::Conn
            {
                store: x::DB;
                type: DuckDB;
                specification: LocalH2 { testDataSetupCSV: 'default\\nFIRM\\nID,NAME\\n1,Acme\\n'; };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ env: x::Conn ] ]; }
            """;

    private static final ModelContext CTX = Compiler.compileModel(MODEL);

    /** A query with no comparison across types, so every door admits it. */
    private static final String QUERY = "|x::Firm.all()->project([f|$f.name], ['name'])";

    /** A test body, the same. */
    private static final String BODY = "{|meta::pure::functions::asserts::assertEquals(2, 1 + 1);}";

    private record Admit(String name, String code, UnaryOperator<TypedQuery> admit, Edition edition) {
        Edition typedIn() {
            return admit.apply(Compiler.query(CTX, code)).specs().edition();
        }
    }

    private static List<Admit> admits() {
        List<Admit> out = new ArrayList<>(List.of(
                new Admit("EngineProjectAudience.read", BODY, EngineProjectAudience::read, Edition.ENGINE),
                new Admit("EngineProjectAudience.admitted", BODY, EngineProjectAudience.INSTANCE::admitted,
                        Edition.ENGINE),
                new Admit("EngineComparisons.asTheDatabases", QUERY, EngineComparisons::asTheDatabases, Edition.ENGINE),
                new Admit("PureComparisons.asPures", QUERY, PureComparisons::asPures, Edition.PURE),
                new Admit("UpstreamTestBodies.admitted", BODY, UpstreamTestBodies::admitted, Edition.ENGINE),
                new Admit("UpstreamTestBodies.admittedForPure", BODY, UpstreamTestBodies::admittedForPure, Edition.PURE),
                // lite's routes (server.LiteV1Planning): Compiler.query, no admit
                new Admit("lite's routes (Compiler.query)", QUERY, UnaryOperator.identity(), Edition.LITE)));
        for (HarnessDoor door : HarnessDoor.values()) {
            Edition edition = switch (door) {
                case LITE -> Edition.LITE;
                case PURE -> Edition.PURE;
                case ENGINE -> Edition.ENGINE;
            };
            out.add(new Admit("HarnessDoor." + door + ".admittedQuery", QUERY, door::admittedQuery, edition));
            for (Harness harness : Harness.values()) {
                out.add(new Admit("HarnessDoor." + door + ".admittedBody(" + harness + ")", BODY,
                        typed -> door.admittedBody(typed, harness), edition));
            }
        }
        return out;
    }

    @Test
    void eachDoorsAdmitTypesTheCodeInItsDoorsEdition() {
        List<String> wrong = new ArrayList<>();
        for (Admit a : admits()) {
            Edition typedIn = a.typedIn();
            if (typedIn != a.edition()) {
                wrong.add(a.name() + ": typed in " + typedIn + ", its door's edition is " + a.edition());
            }
        }
        assertEquals(List.of(), wrong, "a door admits its code in another door's edition");
    }

    // (legend-engine's API door's own typing of a query from its text, EngineComparisons.query, package-private: the
    // core's edge test EngineComparisonsEditionTest's, as no outer test may reach the core's package-private code)

    /** Every admit sets its door's connection data, the door-input seam (2026-12-06, PlanStyle deleted; the independent
     *  audit's 4b): a compatibility door's admit legend-engine's, one value for both doors -- the edition is what tells
     *  them apart -- and lite's routes the connection as the model declares it, the product's settings and its model
     *  name. A route that types a query through its door's admit cannot plan it on another's data. */
    @Test
    void eachDoorsAdmitSetsItsConnectionData() {
        List<String> wrong = new ArrayList<>();
        for (Admit a : admits()) {
            com.legend.database.Target target = Compiler.executesOn(a.admit().apply(Compiler.query(CTX, a.code())).context(),
                    "x::RT");
            List<String> expected = a.edition() == Edition.LITE
                    ? List.of(String.valueOf(com.legend.model.ConnectionData.PRODUCT_SESSION_SETTINGS), "x::Conn")
                    : List.of(String.valueOf(PureText.ENGINE_CONNECTION_DATA.sessionSettings()),
                            String.valueOf(PureText.ENGINE_CONNECTION_DATA.objectReferenceName()));
            List<String> measured = List.of(String.valueOf(target.sessionSettings()), target.objectReferenceName());
            if (!expected.equals(measured)) {
                wrong.add(a.name() + ": " + measured);
            }
        }
        assertEquals(List.of(), wrong, "an admit plans on another door's connection data");
    }
}
