// SPIKE (temporary, scratch branch claude/spike-referee-leaks-f4703r): never lands.
package com.legend.compat;

/** Per-test events the referee spikes record (spikes 2 and 3). */
public final class SpikeLog {
    private SpikeLog() {}

    /** the running test, set by the corpus harness */
    public static volatile java.util.function.Supplier<String> TEST = () -> "<unattributed>";

    public static final java.util.concurrent.ConcurrentHashMap<String,
            java.util.concurrent.atomic.LongAdder> EVENTS = new java.util.concurrent.ConcurrentHashMap<>();

    /** per test, the referee's reports in order: "R:name:OUTCOME" / "D:name:reason" */
    public static final java.util.concurrent.ConcurrentHashMap<String, java.util.List<String>> REPORTS =
            new java.util.concurrent.ConcurrentHashMap<>();

    public static void event(String key) {
        EVENTS.computeIfAbsent(key + " " + TEST.get(), k -> new java.util.concurrent.atomic.LongAdder()).increment();
    }

    public static void report(String r) {
        REPORTS.computeIfAbsent(TEST.get(), k -> java.util.Collections.synchronizedList(new java.util.ArrayList<>()))
                .add(r);
    }
}
