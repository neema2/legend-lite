// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * THE FACTS AN SQL-TEXT ASSERT'S ROWS LEG IS REPLAYED UNDER, as the door read them (the one-seam program's build 1,
 * 2026-12-04): the enumerations the referee decodes, the temp tables a golden reads and an in-list's seed, which the
 * door's record carries ({@code SqlTextAtTheDoor.Judged}) and the referee is handed.
 *
 * <p>Until build 1 this was AN ENGINE-TEXT ASSERT'S APPEAL AS DATA (docs/PLAN_AS_DATA_2026_11_07.md 2.7, 2026-11-08):
 * a record planned with the old arm's assert and held by the test plan by verdict, decided after the body's run. Its
 * number, kind, contract words and planned reads went with the arm and the hold.
 */
public final class Appeal {

    private Appeal() {
    }

    /**
     * The enumerations the referee decodes, read from the model at planning (the plan-as-data design's slice 4, hole 1,
     * 2026-11-08: until then the referee was handed the compiled model and read them at the appeal's decision).
     *
     * @param enums      the enumeration types among our rows' column types and the root class's properties: a column
     *                   of one of these types is an enumeration's
     * @param decodes    each enumeration's decode under the assert's mapping, a source value to the value's name (the
     *                   identity where the mapping maps none); absent where the mapping cannot decode it, and empty
     *                   where there is no mapping
     * @param properties the root class's properties of an enumeration type (inherited ones too, the most derived
     *                   winning), each to its enumeration
     */
    public record Enums(List<String> enums, Map<String, Map<String, String>> decodes, Map<String, String> properties) {
        public static final Enums NONE = new Enums(List.of(), Map.of(), Map.of());

        /** The enumerations the product read from the model at planning (census C2, 2026-11-17). */
        public static Enums of(com.legend.testexecutionplan.EnumFacts f) {
            return new Enums(f.enums(), f.decodes(), f.properties());
        }

        public Enums {
            enums = List.copyOf(enums);
            Map<String, Map<String, String>> d = new LinkedHashMap<>();
            decodes.forEach((k, v) -> d.put(k, Collections.unmodifiableMap(new LinkedHashMap<>(v))));
            decodes = Collections.unmodifiableMap(d);
            properties = Collections.unmodifiableMap(new LinkedHashMap<>(properties));
        }
    }

    /** A temp table the golden reads: its name, its values' kind, its values. */
    public record TempTable(String name, String kind, List<String> values) {
        public TempTable {
            values = List.copyOf(values);
        }
    }

    /** The in-list seed of the golden's one numbered temp table; {@code zone}, the connection's zone its date-time values
     *  (UTC as written) are seeded in, or none. */
    public record InListSeed(String kind, List<String> values, @com.legend.base.Nullable String zone) {
        public InListSeed {
            values = List.copyOf(values);
        }
    }
}
