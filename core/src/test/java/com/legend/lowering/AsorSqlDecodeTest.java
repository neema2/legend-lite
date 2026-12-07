// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.model.AsorRef;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

/**
 * THE PRODUCT'S OBJECT REFERENCE DECODES IN SQL (2026-12-06, PlanStyle deleted; the independent audit's MUST-FIX 1).
 * The product's reference names its connection by its model name ({@code store::Conn}, the user's ruling on S362),
 * where it named none (an empty segment) until then; the SQL decoder ({@code AsorReaders}' framing regex) read a
 * connection segment that was a JSON object or empty, so the product's own reference decoded to empty segments
 * on DuckDB and SQLite (red before the fix: {@code {"pathToMapping":"","pkMap":null,"setId":""}}). Here a reference
 * the product spells ({@link AsorRef#ref}) is read in SQL from a column by the decode natives the resolver plans,
 * {@code asorDecodePkMap} and {@code asorPkValue}, on each in-process database: every segment back, or the
 * database's dialect refuses the decoding by name (H2: no {@code from_base64()}).
 */
class AsorSqlDecodeTest {

    static final String MODEL = """
            ###Pure
            Class test::Item { id: Integer[1]; name: String[1]; }
            Class test::Holder { ref: String[1]; }

            ###Relational
            Database store::DB
            (
                Table T_ITEM (ID INTEGER PRIMARY KEY, NAME VARCHAR(50))
                Table T_REF (REF VARCHAR(400) PRIMARY KEY)
            )
            ###Mapping
            Mapping test::M
            (
                test::Item: Relational
                {
                    ~mainTable [store::DB] T_ITEM
                    id: [store::DB] T_ITEM.ID,
                    name: [store::DB] T_ITEM.NAME
                }
                test::Holder: Relational
                {
                    ~mainTable [store::DB] T_REF
                    ref: [store::DB] T_REF.REF
                }
            )
            ###Connection
            RelationalDatabaseConnection store::Conn { store: store::DB; CONNECTION }
            ###Runtime
            Runtime test::RT { mappings: [ test::M ]; connections: [ store::DB: [ environment: store::Conn ] ]; }
            ###Data
            Data test::D
            {
              Relational
              #{
                default.T_ITEM:
                  'ID,NAME\\n1,one\\n22,two\\n';
                default.T_REF:
                  'REF\\nTHEREF\\n';
              }#
            }
            """;

    @Test
    void theProductsReferenceDecodesInSqlToItsSegmentsAndItsKey() {
        String setId = com.legend.model.SetId.defaultFor("test::Item");
        String ref = AsorRef.ref("test::M", setId, setId, "store::Conn", "{\"pk$_0\":22}");
        java.util.Map<String, String> measured = new java.util.TreeMap<>();
        for (TestBackend backend : TestBackends.inProcess()) {
            String model = MODEL.replace("CONNECTION", backend.connectionBody()).replace("THEREF", ref);
            try {
                Lean.Result map = Lean.service(model, "test::Holder.all()->project([h | meta::legend::lite::asorDecodePkMap("
                        + "$h.ref, '{\"" + setId + "\":[\"ID\"]}')], ['pk'])", "test::RT");
                assertEquals("{\"pathToMapping\":\"test::M\",\"pkMap\":{\"ID\":22},\"setId\":\"" + setId + "\"}",
                        String.valueOf(map.rows().get(0).get(0)).replace(" ", ""), backend.name());
                Lean.Result key = Lean.service(model, "test::Holder.all()->project([h | "
                        + "meta::legend::lite::asorPkValue($h.ref, 0)->cast(@Integer)], ['pk'])", "test::RT");
                assertEquals("22", String.valueOf(key.rows().get(0).get(0)), backend.name());
                measured.put(backend.name(), "decoded");
            } catch (com.legend.sql.DialectCapability e) {
                assertTrue(String.valueOf(e.getMessage()).startsWith("decodeBase64 reached "), e.getMessage());
                measured.put(backend.name(), "refused");
            }
        }
        assertEquals("decoded", measured.get(TestBackends.platform().name()), "the platform's database decodes it");
        assertEquals(java.util.Map.of("duckdb", "decoded", "h2", "refused", "sqlite", "decoded"), measured);
    }
}
