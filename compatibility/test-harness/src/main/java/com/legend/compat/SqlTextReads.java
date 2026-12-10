// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/** The corpus's door's reads of a typed read and of the model, moved from the test planner (its
 *  {@code AssertVerdicts.unpagedRead} and {@code JudgmentFacts.enumsOf}) with the {@code EngineTextPlanning} facade
 *  deleted -- the one-seam program's build 1 and its audit, 2026-12-04, fix 3; counted by the equality ledger where it
 *  landed, as it was where it stood (a move lowers nothing). */
final class SqlTextReads {

    private SqlTextReads() {
    }

    /** The rows {@code read} reads WITHOUT its tail page (batch 0.5b; from the test planner's
     *  {@code AssertVerdicts.unpagedRead}): the same read with the first page node reached through order-preserving
     *  tails ({@code limit}, {@code take}, {@code drop}, {@code slice}) replaced by its source -- our unpaged population
     *  for the referee's page-membership verdict; null where the chain carries no page at its tail. Typed-tree
     *  navigation and rebuild, nothing evaluated. */
    static @com.legend.base.Nullable TypedSpec unpagedRead(TypedSpec read) {
        if (read instanceof com.legend.compiler.spec.typed.TypedLimit l) {
            return l.source();
        }
        if (read instanceof com.legend.compiler.spec.typed.TypedDrop d) {
            return d.source();
        }
        if (read instanceof com.legend.compiler.spec.typed.TypedSlice sl) {
            return sl.source();
        }
        boolean wrapper = read instanceof com.legend.compiler.spec.typed.TypedFrom
                || read instanceof com.legend.compiler.spec.typed.TypedFilter
                || read instanceof com.legend.compiler.spec.typed.TypedProject
                || read instanceof com.legend.compiler.spec.typed.TypedSelect
                || read instanceof com.legend.compiler.spec.typed.TypedRename
                || read instanceof com.legend.compiler.spec.typed.TypedDistinct
                || read instanceof com.legend.compiler.spec.typed.TypedSort
                || read instanceof com.legend.compiler.spec.typed.TypedSortBy
                || read instanceof com.legend.compiler.spec.typed.TypedMap
                || read instanceof com.legend.compiler.spec.typed.TypedPropertyAccess
                || read instanceof com.legend.compiler.spec.typed.TypedCast
                || read instanceof com.legend.compiler.spec.typed.TypedNavigate;
        if (read instanceof TypedNativeCall c) {
            wrapper = com.legend.compiler.spec.OrderView.ORDER_PRESERVING.contains(c.callee().qualifiedName())
                    && !c.args().isEmpty();
        }
        if (!wrapper || read.children().isEmpty()) {
            return null;
        }
        TypedSpec inner = unpagedRead(read.children().get(0));
        if (inner == null) {
            return null;
        }
        List<TypedSpec> kids = new java.util.ArrayList<>(read.children());
        kids.set(0, inner);
        return read.withChildren(kids);
    }

    /** The enumerations the referee decodes for rows under {@code mappingFqn} and {@code classFqn} whose columns are of
     *  the types {@code columnTypes} (from the test planner's {@code JudgmentFacts.enumsOf}): each enumeration among the
     *  column types and the class's enumeration properties (its superclasses' after), each decoded under the mapping --
     *  a source value to its value's name, or the identity where the mapping maps none. Read from the model. */
    static com.legend.testexecutionplan.EnumFacts enumsOf(com.legend.compiler.element.ModelContext ctx,
            @com.legend.base.Nullable String mappingFqn, @com.legend.base.Nullable String classFqn,
            java.util.Collection<String> columnTypes) {
        java.util.Set<String> enums = new java.util.LinkedHashSet<>();
        for (String t : columnTypes) {
            if (ctx.findEnum(t).isPresent()) {
                enums.add(t);
            }
        }
        java.util.Map<String, String> properties = new java.util.LinkedHashMap<>();
        if (mappingFqn != null && classFqn != null) {
            enumProperties(ctx, classFqn, properties, new java.util.HashSet<>());
            enums.addAll(properties.values());
        }
        java.util.Map<String, java.util.Map<String, String>> decodes = new java.util.LinkedHashMap<>();
        if (mappingFqn != null) {
            for (String e : enums) {
                java.util.Map<String, String> decode = decodeOf(ctx, mappingFqn, e);
                if (decode != null) {
                    decodes.put(e, decode);
                }
            }
        }
        return new com.legend.testexecutionplan.EnumFacts(List.copyOf(enums), decodes, properties);
    }

    /** {@code classFqn}'s properties of an enumeration type into {@code out} (a name already there is a more derived
     *  class's), then its superclasses'. */
    private static void enumProperties(com.legend.compiler.element.ModelContext ctx, String classFqn,
            java.util.Map<String, String> out, java.util.Set<String> visited) {
        if (!visited.add(classFqn)) {
            return;
        }
        ctx.findClass(classFqn).ifPresent(c -> {
            for (com.legend.compiler.element.Property p : c.properties()) {
                if (p.type() instanceof com.legend.compiler.element.type.Type.EnumType et) {
                    out.putIfAbsent(p.name(), et.fqn());
                }
            }
            for (String superFqn : c.superClassFqns()) {
                enumProperties(ctx, superFqn, out, visited);
            }
        });
    }

    /** {@code enumFqn} decoded under {@code mappingFqn}: a source value to the value's name; null where the mapping's
     *  enumeration mapping reads another enumeration's value, or the enumeration is unknown. */
    private static java.util.@com.legend.base.Nullable Map<String, String> decodeOf(
            com.legend.compiler.element.ModelContext ctx, String mappingFqn, String enumFqn) {
        var em = com.legend.plan.EnumMappings.of(ctx, mappingFqn, enumFqn);
        if (em == null) {
            var en = ctx.findEnum(enumFqn).orElse(null);
            if (en == null) {
                return null;
            }
            java.util.Map<String, String> id = new java.util.LinkedHashMap<>();
            for (String v : en.values()) {
                id.put(v, v);
            }
            return id;
        }
        java.util.Map<String, String> dec = new java.util.LinkedHashMap<>();
        for (var vm : em.valueMappings()) {
            for (var sv : vm.sourceValues()) {
                switch (sv) {
                    case com.legend.model.EnumerationMapping.SourceValue.StringValue str ->
                            dec.put(str.value(), vm.enumValue());
                    case com.legend.model.EnumerationMapping.SourceValue.IntegerValue n ->
                            dec.put(String.valueOf(n.value()), vm.enumValue());
                    case com.legend.model.EnumerationMapping.SourceValue.EnumRef ignored -> {
                        return null;
                    }
                }
            }
        }
        return dec;
    }
}
