// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.Property;
import com.legend.error.LegendCompileException;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE CATALOG LISTS A CLASS THAT DOES NOT COMPILE (census F10a, the user's ruling of 2026-12-07: "Agree, we should add
 * to the catalog"; docs/records/build-g1-fallbacks-2026-12-07/BUILD.md section 1): in a tolerant model, a class whose
 * property's type resolves to nothing is listed by its declaration, its stored properties and the property mappings it
 * owns among them; a read of what did not compile (the property's type) is refused by name where it is read, the
 * compiler's own refusal; and for a model that compiles, the rows are the compiled classes' stored properties.
 */
class CatalogListsUncompiledClassTest {

    private static final String STORE_AND_MAPPING = """
            ###Relational
            Database t::Db
            (
              Table T (ID INTEGER PRIMARY KEY, Y VARCHAR(20))
            )
            ###Mapping
            Mapping t::M
            (
              t::A: Relational
              {
                ~mainTable [t::Db]T
                y: [t::Db]T.Y
              }
            )
            """;

    private static final String UNCOMPILED = """
            ###Pure
            Class t::B
            {
              x: t::Unknown[1];
              y: String[1];
            }
            Class t::A extends t::B
            {
            }
            """ + STORE_AND_MAPPING;

    private static final String COMPILED = UNCOMPILED.replace("t::Unknown", "Integer");

    private static ModelContext tolerant(String model) {
        return Compiler.buildModule(Compiler.parseSources(List.of(new Compiler.ModelSource("m.pure", model))).model())
                .context();
    }

    private static Set<List<String>> rows(String table, ModelContext ctx) {
        return new java.util.LinkedHashSet<>(MetamodelSeeds.rows(table, ctx));
    }

    @Test
    void aClassThatDoesNotCompileIsListedByItsDeclaration_andAReadOfItsTypeIsRefusedByName() {
        ModelContext ctx = tolerant(UNCOMPILED);
        // the class does not compile: the compiler refuses it by name, naming the type it cannot resolve
        LegendCompileException refused = assertThrows(LegendCompileException.class, () -> ctx.findClass("t::B"));
        assertTrue(String.valueOf(refused.getMessage()).contains("Unknown"), refused.getMessage());
        // ... and the catalog lists it: its stored properties, the mapped property's owner
        Set<List<String>> properties = rows("properties", ctx);
        assertTrue(properties.contains(List.of("t::B", "x")), properties.toString());
        assertTrue(properties.contains(List.of("t::B", "y")), properties.toString());
        List<List<String>> mapped = MetamodelSeeds.rows("property_mappings", ctx).stream()
                .filter(r -> "y".equals(r.get(4))).toList();
        assertEquals(1, mapped.size(), mapped.toString());
        assertEquals("t::B", mapped.get(0).get(3), "the property mapping's owner: the class that declares y");
        // a query reading the property whose type did not compile is refused by name where it is read
        LegendCompileException read = assertThrows(LegendCompileException.class,
                () -> Compiler.query(ctx, "|t::A.all()->map(a | $a.x)").resultType());
        assertTrue(String.valueOf(read.getMessage()).contains("Unknown"), read.getMessage());
    }

    @Test
    void forAModelThatCompiles_theRowsAreTheCompiledClassesStoredProperties() {
        ModelContext ctx = tolerant(COMPILED);
        for (String fqn : List.of("t::A", "t::B")) {
            Set<String> compiled = new TreeSet<>();
            for (Property p : ctx.findClass(fqn).orElseThrow().properties()) {
                if (p instanceof Property.Stored) {
                    compiled.add(p.name());
                }
            }
            Set<String> listed = new TreeSet<>();
            for (List<String> row : rows("properties", ctx)) {
                if (row.get(0).equals(fqn)) {
                    listed.add(row.get(1));
                }
            }
            assertEquals(compiled, listed, fqn);
        }
        assertFalse(rows("properties", ctx).isEmpty());
        assertEquals("t::B", MetamodelSeeds.rows("property_mappings", ctx).stream()
                .filter(r -> "y".equals(r.get(4))).findFirst().orElseThrow().get(3));
    }

}
