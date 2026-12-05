package com.legend.testexec;

/** SCRATCH (the honest-verdicts spike, 2026-12-05; never lands): print-only counters behind {@code -Dhonest.*}. */
public final class HonestCount {
    private HonestCount() {
    }

    /** {@code -Dhonest.t2s=true}: each order-free rewrite, tie reordering and multiset-only pass. */
    public static final boolean T2S = Boolean.getBoolean("honest.t2s");

    public static void t2s(String what) {
        if (T2S) {
            System.out.println("[honest] t2s " + what);
        }
    }

    /** {@code -Dhonest.t1d=true}: a grid's cells against its own declared column types (prints only). */
    public static final boolean T1D = Boolean.getBoolean("honest.t1d");

    public static void t1dGrid(String side, java.util.List<Object> cells, java.util.List<String> kinds) {
        if (!T1D || kinds.isEmpty()) {
            return;
        }
        java.util.Set<String> seen = new java.util.TreeSet<>();
        for (int i = 0; i < cells.size(); i++) {
            Object v = cells.get(i);
            String k = kinds.get(i % kinds.size());
            if (v == null) {
                continue;
            }
            String kind = k.substring(k.lastIndexOf(':') + 1);
            boolean ok = switch (kind) {
                case "Integer" -> v instanceof Long || v instanceof Integer || v instanceof java.math.BigInteger;
                case "Float" -> v instanceof Double || v instanceof Float;
                case "Decimal" -> v instanceof java.math.BigDecimal;
                case "Number" -> v instanceof Number;
                case "String" -> v instanceof String;
                case "Boolean" -> v instanceof Boolean;
                default -> true;
            };
            if (!ok && seen.add(kind + "<-" + v.getClass().getSimpleName())) {
                System.out.println("[honest] t1d grid " + side + " col " + (i % kinds.size()) + " declared " + kind
                        + " holds " + v.getClass().getSimpleName() + " '" + v + "'");
            }
        }
    }

    /** {@code -Dhonest.t2s=true} order counter for a grid compare that passes only as a multiset. */
    public static void t2sGrid(boolean multisetOnly) {
        if (multisetOnly) {
            t2s("judge TdsCompare.grids rows pass only as a multiset");
        }
    }
}
