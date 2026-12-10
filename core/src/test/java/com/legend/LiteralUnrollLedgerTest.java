// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.Runfile;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * WORLD_MAP §4 / TENET_CHARTER C6.2 — the unroll COMPARES, it never
 * COMPUTES. This pins the exact set of natives {@code LiteralUnroll} folds
 * over literals: every entry decides something visible in the program text
 * (list shape over a spelled list, identity of two spelled scalars of one
 * kind, a short-circuit on a spelled boolean). Adding a native that
 * produces a NEW value (toLower, plus, arithmetic, cross-kind equality) is
 * a tenet violation, not an optimization — the database computes it
 * through a residual CASE. Moving this set is a reviewed design decision.
 */
@Tag("guardrail")
class LiteralUnrollLedgerTest {

    private static final Set<String> COMPARE_ONLY = Set.of(
            "instanceOf", "equal", "eq", "not", "and", "or", "in",
            "isEmpty", "isNotEmpty", "at",
            "toOne", "toOneMany", "first", "last",
            // the tail of a spelled list is list shape (as at/first/last);
            // so is the concatenation of two spelled lists (WORLD_MAP §4
            // names it; batch 55b: preOrderTraversal over a spelled tree)
            "tail", "init", "concatenate",
            // zip over two spelled lists is the spelled list of their pairs
            "zip",
            // batch 54 (WORLD_MAP §4 list shape / spelled maps): the size of
            // a spelled collection, same-kind membership (as `in`), and a
            // spelled map's pairs and lookup by a spelled key — structure
            // only, no new scalar value is computed
            "size", "contains", "keyValues", "get", "defaultIfEmpty",
            // a spelled-true assert is a no-op; an enumeration's values are
            // its declaration; dynamicNew over spelled keys is the instance literal
            "assert", "enumValues", "dynamicNew", "isTrue",
            // assertInstanceOf over a conforming literal = assert(true)
            "assertInstanceOf",
            // spelled-integer compares (same-kind identity, as equal/eq)
            "greaterThan", "lessThan", "greaterThanEqual", "lessThanEqual",
            // a spelled pair(a, b) IS an instance literal (first/second)
            "pair",
            // the map literal's constructor is a SHAPE test inside the get
            // fold (is the receiver a spelled newMap with spelled keys?);
            // it folded since batch 74 but the ledger's pattern matched only
            // `is(c, …)` and this fold's variable is `nm` — the pattern that
            // reads the generated overload groups (step 2, 2026-09-26) sees
            // every fold, so the row is written down now
            "newMap",
            // batch 74: sqlNull is a SHAPE test inside the equality fold
            // (is the operand the TDS null carrier?) — it produces no value
            "sqlNull");

    @Test
    @DisplayName("LiteralUnroll folds compare-only natives (the pinned set)")
    void foldSetIsCompareOnly() throws Exception {
        String src = Files.readString(Runfile.property("core.literal_unroll"));
        // since execution plan step 2 (2026-09-26) a fold names the catalog's
        // generated overload GROUPS (`is(c, Pure.AT_COLLECTION_SIZE)`), never a
        // spelling; the pinned set stays the bare names, read off the group's
        // own declarations — through the catalog, never a second spelling
        // since step 6B's slice 7 (2026-11-28) a fold of a comparison names its FAMILY (`is(c, Comparisons.EQUAL)`,
        // builtin.Comparisons): lite's function and the compatibility doors' beside it, read here by the name the
        // family goes by (Comparisons.name), so a door's function is the comparison it stands for and no new name
        Matcher m = Pattern.compile("is\\(\\w+, ((?:(?:Pure\\.AT_|Comparisons\\.)\\w+(?:, )?)+)\\)").matcher(src);
        Set<String> found = new TreeSet<>();
        while (m.find()) {
            for (String group : m.group(1).split(", ")) {
                Class<?> owner = group.startsWith("Pure.") ? com.legend.builtin.Pure.class
                        : com.legend.builtin.Comparisons.class;
                @SuppressWarnings("unchecked")
                java.util.List<com.legend.model.FunctionId> ids = (java.util.List<com.legend.model.FunctionId>)
                        owner.getField(group.substring(group.indexOf('.') + 1)).get(null);
                for (var id : ids) {
                    var d = java.util.Objects.requireNonNull(com.legend.builtin.Pure.nativeFunctionById(id.qualified()));
                    String name = com.legend.builtin.Comparisons.name(d.qualifiedName());
                    found.add(name.substring(name.lastIndexOf(':') + 1));
                }
            }
        }
        // a fold that reads a call as its code wrote it (L4 of the one-edition plan of record, 2026-12-03: legend-engine's
        // toOne of an empty list is a function of its own the edition's typer writes, read back as toOne by the call's
        // note of what its code wrote, TypedNativeCall.writtenId, since builtin.WrittenAs went, 2026-12-03): the group
        // named the same way, so the fold is still in the set and not hidden by the new form
        Matcher w = Pattern.compile("Pure\\.AT_(\\w+)\\.contains\\(c\\.writtenId\\(\\)\\)")
                .matcher(src);
        while (w.find()) {
            @SuppressWarnings("unchecked")
            java.util.List<com.legend.model.FunctionId> ids = (java.util.List<com.legend.model.FunctionId>)
                    com.legend.builtin.Pure.class.getField("AT_" + w.group(1)).get(null);
            for (var id : ids) {
                var d = java.util.Objects.requireNonNull(com.legend.builtin.Pure.nativeFunctionById(id.qualified()));
                found.add(d.qualifiedName().substring(d.qualifiedName().lastIndexOf(':') + 1));
            }
        }
        // the TYPED form (upstream boundary batch 4b): a fold keyed on a
        // NativeFn family member — resolve the constant to its bare name
        // through the enum itself, never a second spelling
        Matcher t = Pattern.compile("NativeFn\\.(\\w+)\\.of\\(c\\.callee\\(\\)\\.id\\(\\)\\)"
                + "\\.orElse\\(null\\) == com\\.legend\\.builtin\\.NativeFn\\.(\\w+)\\.(\\w+)").matcher(src);
        while (t.find()) {
            @SuppressWarnings({"unchecked", "rawtypes"})
            Enum<?> member = Enum.valueOf((Class<Enum>) Class.forName(
                    "com.legend.builtin.NativeFn$" + t.group(2)), t.group(3));
            found.add(((com.legend.builtin.NativeFn.Member) member).bareName());
        }
        assertEquals(new TreeSet<>(COMPARE_ONLY), found,
                "LiteralUnroll's fold set moved — WORLD_MAP §4: the unroll compares,"
                        + " the database computes; a value-producing fold is not admitted");
    }
}
