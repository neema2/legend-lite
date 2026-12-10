// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.CrossTypeComparisons;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.edition.Editions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * P4 (the one-edition program's proof, 2026-12-02): CODE OF TWO EDITIONS TYPED TOGETHER (the user, 2026-12-01: "Will
 * this way work when we want to mix project editions"). A query legend-engine's door admits calls a function of a lite
 * project ({@code lib}) and one of a legend-engine project ({@code app}, {@code t}); each body means what its own
 * edition says, inside the same store query and the same plan, and a lambda the query wrote into a lite body stays the
 * query's code. Nothing after the type-checker is told: the typed tree carries each body's own functions.
 */
class EditionMixingTest {

    private static final String MODEL = EngineTablePlacementTest.MODEL + String.join("\n",
            "###Pure",
            "function lib::firstThree(s: String[1]): String[1] { $s->substring(1, 3) }",
            "function lib::loose(a: Integer[1]): Boolean[1] { $a == 1.5 }",
            "function app::loose(a: Integer[1]): Boolean[1] { $a == 1.5 }",
            "function lib::keep<T>(r: Relation<T>[1], f: Function<{T[1]->Boolean[1]}>[1]): Relation<T>[1]"
                    + " { $r->filter($f) }",
            "function lib::ones<T>(r: Relation<T>[1]): Relation<T>[1] { $r->filter(x | $x.n == 1.5) }",
            "function app::withText<T>(r: Relation<T>[1], s: String[1]): Relation<T>[1]"
                    + " { $r->filter(x | $s->trim()->length() > 0) }",
            "");

    private static final ModelContext CTX = Compiler.compileModel(MODEL);

    /** legend-engine's door, its query's code in legend-engine's edition and {@code lib}'s in {@code lib}'s. */
    private static Editions engineWithLib(Edition lib) {
        return new Editions(Edition.ENGINE, Map.of("lib", lib));
    }

    private static String planned(String query, Editions editions) {
        return Compiler.query(CTX, query).inEditions(editions).withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::RT").sql();
    }

    private static String extend(String function) {
        return "|" + EngineTablePlacementTest.TABLE + "->extend(~a: r|" + function + "($r.NAME->toOne()))"
                + "->select(~[a])->from(t::RT)";
    }

    @Test
    @DisplayName("in one store query, legend-engine's function is the database's substring and a lite project's is"
            + " Pure's")
    void eachBodyMeansItsOwnEditionsSubstring() {
        String engines = extend("t::firstThree");
        String lites = extend("lib::firstThree");
        // legend-engine's project's body: as legend-engine's door plans it alone
        assertEquals(planned(engines, Editions.all(Edition.ENGINE)), planned(engines, engineWithLib(Edition.LITE)));
        // the lite project's body: Pure's substring, as in legend-pure's edition, not the database's
        assertNotEquals(planned(lites, Editions.all(Edition.ENGINE)), planned(lites, engineWithLib(Edition.LITE)));
        assertEquals(planned(lites, engineWithLib(Edition.PURE)), planned(lites, engineWithLib(Edition.LITE)));
        // and the two bodies, one text apart, are two statements apart
        assertNotEquals(planned(engines, engineWithLib(Edition.LITE)), planned(lites, engineWithLib(Edition.LITE)));
    }

    @Test
    @DisplayName("a function's compile check is its own edition's, whichever door admits the query")
    void eachBodyIsCheckedInItsOwnEdition() {
        SpecCompiler engineDoor = new SpecCompiler(CTX, engineWithLib(Edition.LITE));
        RuntimeException refused = assertThrows(RuntimeException.class,
                () -> engineDoor.compile(CTX.findFunction("lib::loose").get(0)));
        assertTrue(refused.getMessage().contains("compares Integer with Float"), refused.getMessage());
        assertDoesNotThrow(() -> engineDoor.compile(CTX.findFunction("app::loose").get(0)));

        SpecCompiler litesDoor = new SpecCompiler(CTX, new Editions(Edition.LITE, Map.of("app", Edition.ENGINE)));
        assertThrows(RuntimeException.class, () -> litesDoor.compile(CTX.findFunction("lib::loose").get(0)));
        assertDoesNotThrow(() -> litesDoor.compile(CTX.findFunction("app::loose").get(0)));
    }

    /** P10: lite's query, a legend-engine library ({@code lib}), planned at lite's own door. */
    private static String litesDoor(String query, Edition lib) {
        return Compiler.query(CTX, query).inEditions(new Editions(Edition.LITE, Map.of("lib", lib))).plan("t::RT").sql();
    }

    @Test
    @DisplayName("P10: legend-engine's code called from a lite query answers as legend-engine would at the same place:"
            + " Pure's substring in a let that reads no store, the database's inside a store query")
    void legendEnginesCodeInALiteQueryIsPlacedByTheProgramsShape() {
        String inALet = "{|let x = lib::firstThree('abcdef'); " + EngineTablePlacementTest.TABLE
                + "->filter(r|$r.NAME == $x)->from(t::RT);}";
        String inTheStore = extend("lib::firstThree");
        // a let that reads no store: legend-engine runs it in its own Java, Pure's meaning -- as lite's own substring
        assertEquals(litesDoor(inALet, Edition.LITE), litesDoor(inALet, Edition.ENGINE));
        // inside a store query: the database's SUBSTRING over the arguments as given
        assertNotEquals(litesDoor(inTheStore, Edition.LITE), litesDoor(inTheStore, Edition.ENGINE));
    }

    @Test
    @DisplayName("an argument the caller wrote into a body of another edition stays the caller's code (the audit's B2)")
    void aCallersArgumentStaysItsAuthorsEdition() {
        String query = "|#TDS\nn\n1\n#->app::withText(' a '->trim())";
        String engines = com.legend.builtin.Pure.Lite.TRIM_AS_THE_DATABASE;
        String pures = "meta::pure::functions::string::trim";
        // a lite query: its own trim is Pure's; the legend-engine body's trim is legend-engine's
        assertEquals(List.of(engines, pures), EditionRowsTest.calledIn(Compiler.query(CTX, query)
                .inEditions(new Editions(Edition.LITE, Map.of("app", Edition.ENGINE))), engines, pures).stream()
                .sorted().toList());
    }

    @Test
    @DisplayName("a body typed into its call is its function's edition's; a lambda the query wrote into it, the"
            + " query's")
    void aCallersLambdaStaysItsAuthorsEdition() {
        String tds = "|#TDS\nn\n1\n#";
        // the lite body's own comparison, answered where the call stands (its columns the caller's): lite's mistake,
        // refused at legend-engine's door too; legend-engine's own body sends it as written
        RuntimeException refused = assertThrows(RuntimeException.class, () -> Compiler.query(CTX, tds + "->lib::ones()")
                .inEditions(engineWithLib(Edition.LITE)).withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::RT"));
        assertTrue(refused.getMessage().contains("Integer") && refused.getMessage().contains("Float"),
                refused.getMessage());
        assertDoesNotThrow(() -> Compiler.query(CTX, tds + "->lib::ones()").inEditions(Editions.all(Edition.ENGINE))
                .withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::RT"));
        // the query's lambda inside the lite body: legend-engine's comparison, as written
        assertEquals(List.of(), CrossTypeComparisons.in(Compiler.query(CTX, tds + "->lib::keep(x | $x.n == 1.5)")
                .inEditions(engineWithLib(Edition.LITE)).body()));
        // and, the other way about, lite's query's lambda inside a body of legend-engine's: lite's mistake
        assertEquals(1, CrossTypeComparisons.in(Compiler.query(CTX, tds + "->lib::keep(x | $x.n == 1.5)")
                .inEditions(new Editions(Edition.LITE, Map.of("lib", Edition.ENGINE))).body()).size());
    }
}
