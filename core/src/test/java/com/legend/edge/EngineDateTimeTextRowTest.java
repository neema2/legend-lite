// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.model.ConnectionDefinition.DatabaseType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A DATETIME'S TEXT INSIDE A STORE QUERY AT LEGEND-ENGINE'S DOOR IS A ROW OF ITS TABLE (the edition program's step 8,
 * 2026-11-26; the user's rulings of that day, "agreed on float/date text for engine", "datetime for engine should use
 * engines database form", and for a literal "match engine for engine"): legend-engine writes {@code toString} as
 * {@code cast(%s as varchar)} on every database it has, a literal's too, so the database's own text of the timestamp
 * is its answer. {@link EngineTable} holds the row, on every database legend-engine has
 * ({@link PureText#ENGINE_DATABASES}). Planned here for every database lite implements, read as SQL (no database is
 * run): where the row answers, the statement is the very one that prints the same value declared an abstract Date,
 * the plain cast, and a literal's is no longer its written text; a value outside any store query, a day, and every
 * database legend-engine does not have keep the door's plan as written.
 */
class EngineDateTimeTextRowTest {

    /** A table with a timestamp and a day, and a runtime on {@code type}. */
    private static String model(DatabaseType type) {
        return String.join("\n",
                "###Relational\nDatabase f::DB ( Table T ( ID INTEGER PRIMARY KEY, AT TIMESTAMP, DAY DATE ) )",
                "###Pure\nClass f::Trade { id: Integer[1]; }",
                "###Mapping\nMapping f::M ( f::Trade: Relational { ~mainTable [f::DB]T id: [f::DB]T.ID } )",
                "###Connection\nRelationalDatabaseConnection f::Conn { store: f::DB; type: " + type.name()
                        + "; specification: LocalH2 { }; auth: DefaultH2; }",
                "###Runtime\nRuntime f::RT { mappings: [f::M]; connections: [ f::DB: [ c: f::Conn ] ]; }");
    }

    private static final String TABLE = "#>{f::DB.T}#";

    /** The databases a relational connection can name and lite implements. */
    private static List<DatabaseType> planned() {
        List<DatabaseType> out = new ArrayList<>();
        for (DatabaseType type : com.legend.database.Databases.implemented()) {
            try {
                Compiler.compileModel(model(type));
                out.add(type);
            } catch (com.legend.parser.ParseException notAConnectionsType) {
                // a database a relational connection cannot name (a document store)
                assertTrue(notAConnectionsType.getMessage().contains(type.name()), notAConnectionsType.getMessage());
            }
        }
        return out;
    }

    private static String engines(ModelContext c, String query) {
        return PureV1Routes.asLegendEngine(Compiler.query(c, query)).withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("f::RT").sql();
    }

    private static String asWritten(ModelContext c, String query) {
        // lite's own toString, as written with no row: the query typed in lite's edition (Compiler.query's), with
        // legend-engine's connection data (B1a, 2026-12-06: until then TypedQuery.unchecked, deleted; these queries compare
        // nothing across types)
        return Compiler.query(c, query).withConnectionData(EngineTablePlacementTest.AS_WRITTEN).plan("f::RT").sql();
    }

    private static String printed(String value) {
        return "|" + TABLE + "->extend(~a: r|" + value + "->toString())->from(f::RT)";
    }

    @Test
    void aDateTimesToStringIsTheDatabasesCastWhereLegendEngineHasTheDatabase() {
        List<DatabaseType> planned = planned();
        assertTrue(planned.containsAll(PureText.ENGINE_DATABASES), "every database legend-engine has is planned: "
                + planned);
        assertTrue(planned.size() > PureText.ENGINE_DATABASES.size(), "and one it does not have: " + planned);
        for (DatabaseType type : planned) {
            ModelContext c = Compiler.compileModel(model(type));
            String column = printed("$r.AT->toOne()");
            String literal = printed("%2014-01-01T00:00:00.000+0000");
            // a day's text is no DateTime's: no row
            String day = printed("$r.DAY->toOne()");
            assertEquals(asWritten(c, day), engines(c, day), type + " " + day);
            if (!PureText.ENGINE_DATABASES.contains(type)) {
                // where legend-engine has no such database the row settles on legend-pure's text: a column's the call's
                // own rule, a literal its written text (dateTimeTextAsPure), which lite's own toString, as written with
                // no row, does not print (census C11, 2026-12-03: until then lite's toString printed it too)
                assertEquals(asWritten(c, column), engines(c, column), type + " " + column);
                assertNotEquals(asWritten(c, literal), engines(c, literal), type + " " + literal);
                assertTrue(engines(c, literal).contains("2014-01-01T00:00:00.000+0000"), type + ": " + engines(c, literal));
                assertTrue(!asWritten(c, literal).contains("+0000"), type + ": " + asWritten(c, literal));
                continue;
            }
            assertNotEquals(asWritten(c, column), engines(c, column), type + " " + column);
            // the row's statement casts the column to text and writes nothing around the cast: the database's own
            // text of it, on every database legend-engine has (the user's ruling of 2026-11-29 on decision D10:
            // "why can't we just do a cheap format on each database that matches what engine does?"). Until that day
            // the statement was the one that prints the value declared an abstract Date, which on Snowflake and
            // BigQuery is lite's own text of a date-time, a format call
            String sent = engines(c, column);
            assertTrue(java.util.regex.Pattern.compile("[, ]CAST\\([^()]*AT[^()]* AS [A-Za-z]+(\\([A-Za-z]+\\))?\\) AS ",
                    java.util.regex.Pattern.CASE_INSENSITIVE)
                    .matcher(sent).find(), type + ": " + sent);
            assertTrue(!sent.contains("TO_CHAR") && !sent.contains("FORMAT_DATETIME") && !sent.contains("REGEXP_REPLACE"),
                    type + ": " + sent);
            // a literal is cast too, as legend-engine casts the timestamp it writes for one: its written text, which
            // legend-pure prints and legend-engine does not, is not in the statement (lite's own toString, as written
            // with no row, prints lite's text of it since census C11, 2026-12-03: its written text until then)
            assertNotEquals(asWritten(c, literal), engines(c, literal), type + " " + literal);
            assertTrue(!engines(c, literal).contains("+0000"), type + ": " + engines(c, literal));
            // outside any store query legend-engine's own Java prints: no row, the door's plan as written
            String host = "{|let x = %2014-01-01T10:20:30.250+0000->adjust(1,"
                    + " meta::pure::functions::date::DurationUnit.HOURS)->cast(@DateTime)->toString(); " + TABLE
                    + "->filter(r|$r.ID->toOne()->toString() == $x)->from(f::RT);}";
            assertEquals(asWritten(c, host), engines(c, host), type + " " + host);
        }
    }
}
