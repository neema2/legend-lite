package com.legend.compat;

/** SCRATCH (the honest-verdicts spike, 2026-12-05; never lands): the root class's declared property types, by class
 *  FQN, carried to the referee beside {@link Appeal.Enums} when {@code -Dhonest.t1d=true}. Not plan data. */
public final class HonestScratch {
    private HonestScratch() {
    }

    public static final boolean T1D = Boolean.getBoolean("honest.t1d");

    private static final java.util.Map<String, java.util.Map<String, String>> PROPERTY_TYPES =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** {@code classFqn}'s properties (its superclasses' after, a derived class's name winning) to their type names. */
    static void record(com.legend.compiler.element.ModelContext ctx, @com.legend.base.Nullable String classFqn) {
        if (!T1D || classFqn == null || PROPERTY_TYPES.containsKey(classFqn)) {
            return;
        }
        java.util.Map<String, String> out = new java.util.LinkedHashMap<>();
        collect(ctx, classFqn, out, new java.util.HashSet<>());
        PROPERTY_TYPES.put(classFqn, out);
    }

    private static void collect(com.legend.compiler.element.ModelContext ctx, String classFqn,
            java.util.Map<String, String> out, java.util.Set<String> visited) {
        if (!visited.add(classFqn)) {
            return;
        }
        ctx.findClass(classFqn).ifPresent(c -> {
            for (com.legend.compiler.element.Property p : c.properties()) {
                out.putIfAbsent(p.name(), p.type().typeName());
            }
            for (String s : c.superClassFqns()) {
                collect(ctx, s, out, visited);
            }
        });
    }

    public static java.util.Map<String, String> propertyTypes(@com.legend.base.Nullable String classFqn) {
        return classFqn == null ? java.util.Map.of() : PROPERTY_TYPES.getOrDefault(classFqn, java.util.Map.of());
    }
}
