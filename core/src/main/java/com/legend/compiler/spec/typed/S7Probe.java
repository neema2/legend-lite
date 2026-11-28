// TEMPORARY PROBE (slice 7 research, 2026-11-28). NEVER COMMITTED TO A PRODUCT BRANCH.
package com.legend.compiler.spec.typed;

import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Where each native call was MADE and whether the type-checker's hook saw it, kept beside the node by identity, and
 * counters the lowering fills. Dumped at JVM exit to $S7PROBE_DIR, else $TEST_UNDECLARED_OUTPUTS_DIR, else
 * /tmp/s7probe.
 */
public final class S7Probe {

    private S7Probe() {
    }

    /** A call's provenance: shared by a node and every rebuild of it. */
    public static final class Origin {
        public final String made;
        public volatile String typer = "-";

        Origin(String made) {
            this.made = made;
        }
    }

    private static final class Ref extends WeakReference<Object> {
        private final int hash;

        Ref(Object o, @com.legend.base.Nullable ReferenceQueue<Object> q) {
            super(o, q);
            hash = System.identityHashCode(o);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(@com.legend.base.Nullable Object other) {
            if (this == other) {
                return true;
            }
            Object mine = get();
            return other instanceof Ref r && mine != null && mine == r.get();
        }
    }

    private static final ReferenceQueue<Object> QUEUE = new ReferenceQueue<>();
    private static final ConcurrentHashMap<Ref, Origin> ORIGINS = new ConcurrentHashMap<>();
    /** The node whose stamp was read last on this thread: a hand rebuild reads it right before it constructs. */
    static final ThreadLocal<TypedNativeCall> LAST = new ThreadLocal<>();

    private static final StackWalker WALKER = StackWalker.getInstance();

    private static void drain() {
        for (Object dead = QUEUE.poll(); dead != null; dead = QUEUE.poll()) {
            ORIGINS.remove(dead);
        }
    }

    /** Called by the canonical constructor. */
    static void made(TypedNativeCall node, Object callee) {
        drain();
        TypedNativeCall last = LAST.get();
        LAST.remove();
        // frames: [0] made, [1] canonical <init>, then maybe more <init> (the 3/4-argument forms), then the maker
        String[] site = WALKER.walk(s -> {
            String[] out = new String[2];
            int inits = 0;
            StringBuilder where = new StringBuilder();
            int kept = 0;
            for (StackWalker.StackFrame f : (Iterable<StackWalker.StackFrame>) s::iterator) {
                String cls = f.getClassName();
                if (cls.equals(S7Probe.class.getName())) {
                    continue;
                }
                if (cls.equals(TypedNativeCall.class.getName()) && f.getMethodName().equals("<init>")) {
                    inits++;
                    continue;
                }
                if (kept < 4) {
                    String simple = cls.substring(cls.lastIndexOf('.') + 1);
                    String pkg = cls.startsWith("com.legend.") ? cls.substring("com.legend.".length(),
                            Math.max("com.legend.".length(), cls.lastIndexOf('.'))) : cls;
                    if (kept == 0) {
                        where.append(pkg).append('/');
                    } else {
                        where.append(" <- ");
                    }
                    where.append(simple).append('.').append(f.getMethodName()).append(':').append(f.getLineNumber());
                    kept++;
                } else {
                    break;
                }
            }
            out[0] = Integer.toString(inits);
            out[1] = where.toString();
            return out;
        });
        boolean fiveArgs = "1".equals(site[0]);
        if (fiveArgs && last != null && last.callee() == callee) {
            Origin from = of(last);
            if (from != null) {
                ORIGINS.put(new Ref(node, QUEUE), from);
                return;
            }
        }
        ORIGINS.put(new Ref(node, QUEUE), new Origin((fiveArgs ? "5:" : "new:") + site[1]));
    }

    /** {@code now} is {@code was} rebuilt. */
    public static <T> T inherit(TypedNativeCall was, T now) {
        if (now instanceof TypedNativeCall n && n != was) {
            Origin from = of(was);
            if (from != null) {
                ORIGINS.put(new Ref(n, QUEUE), from);
            }
        }
        return now;
    }

    public static @com.legend.base.Nullable Origin of(TypedNativeCall node) {
        return ORIGINS.get(new Ref(node, null));
    }

    /** The type-checker's hook saw {@code node} in code of state {@code whose}. */
    public static void typed(Object node, String whose) {
        if (node instanceof TypedNativeCall n) {
            Origin o = of(n);
            if (o != null) {
                o.typer = whose;
            }
        }
    }

    // ---- counters -------------------------------------------------------------------------------------------------

    private static final ConcurrentHashMap<String, long[]> COUNTS = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, String> EXAMPLES = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Integer> DETAILS = new ConcurrentHashMap<>();
    private static final java.util.List<String> DETAIL_LINES = java.util.Collections.synchronizedList(
            new java.util.ArrayList<>());

    public static String test() {
        return System.getProperty("legend.test.current", "?");
    }

    public static void count(String key) {
        COUNTS.computeIfAbsent(key, k -> new long[1])[0]++;
        EXAMPLES.compute(key, (k, was) -> {
            String t = test();
            if (was == null) {
                return t;
            }
            return was.split(" \\| ").length >= 3 || was.contains(t) ? was : was + " | " + t;
        });
    }

    /** One detail line under {@code key}, at most {@code cap} of them. */
    public static void detail(String key, int cap, String line) {
        int n = DETAILS.merge(key, 1, Integer::sum);
        if (n <= cap) {
            DETAIL_LINES.add(key + "\t" + test() + "\t" + line.replace('\n', ' ').replace('\t', ' '));
        }
    }

    public static String describe(TypedNativeCall call) {
        Origin o = of(call);
        return (o == null ? "?\t?" : o.made + "\t" + o.typer) + "\t" + (call.pos() == null ? "nopos" : "pos")
                + "\t" + (call.outsideStoreField() ? "outside" : "inside");
    }

    public static String clip(Object o, int n) {
        String s = String.valueOf(o);
        return s.length() <= n ? s : s.substring(0, n) + "...(" + s.length() + ")";
    }

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(S7Probe::dump));
    }

    private static void dump() {
        try {
            String dir = System.getenv("S7PROBE_DIR");
            if (dir == null || dir.isEmpty()) {
                dir = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
            }
            if (dir == null || dir.isEmpty()) {
                dir = "/tmp/s7probe";
            }
            java.nio.file.Path d = java.nio.file.Path.of(dir);
            java.nio.file.Files.createDirectories(d);
            String tag = System.getProperty("s7probe.tag", System.getenv().getOrDefault("TEST_TARGET", "run"))
                    .replaceAll("[^A-Za-z0-9_.-]", "_") + "-" + ProcessHandle.current().pid();
            StringBuilder counts = new StringBuilder();
            for (Map.Entry<String, long[]> e : new java.util.TreeMap<>(COUNTS).entrySet()) {
                counts.append(e.getValue()[0]).append('\t').append(e.getKey()).append('\t')
                        .append(EXAMPLES.getOrDefault(e.getKey(), "")).append('\n');
            }
            java.nio.file.Files.writeString(d.resolve("s7probe-counts-" + tag + ".tsv"), counts.toString());
            StringBuilder details = new StringBuilder();
            synchronized (DETAIL_LINES) {
                for (String l : DETAIL_LINES) {
                    details.append(l).append('\n');
                }
            }
            java.nio.file.Files.writeString(d.resolve("s7probe-details-" + tag + ".tsv"), details.toString());
        } catch (Throwable t) {
            System.err.println("[s7probe] dump failed: " + t);
        }
    }
}
