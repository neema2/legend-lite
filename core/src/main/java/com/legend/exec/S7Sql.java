// TEMPORARY PROBE (slice 7 research, 2026-11-28). NEVER COMMITTED TO A PRODUCT BRANCH.
package com.legend.exec;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Every statement sent, per running test: how many, how long, and one digest of their texts in order. */
final class S7Sql {

    private S7Sql() {
    }

    private static final ConcurrentHashMap<String, long[]> SIZES = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, MessageDigest> DIGESTS = new ConcurrentHashMap<>();
    private static final boolean FULL = System.getenv("S7PROBE_SQL_FULL") != null;
    private static final StringBuilder TEXTS = new StringBuilder();

    static void sent(String text) {
        String test = System.getProperty("legend.test.current", "?");
        long[] n = SIZES.computeIfAbsent(test, k -> new long[2]);
        synchronized (n) {
            n[0]++;
            n[1] += text.length();
            MessageDigest md = DIGESTS.computeIfAbsent(test, k -> {
                try {
                    return MessageDigest.getInstance("SHA-256");
                } catch (java.security.NoSuchAlgorithmException e) {
                    throw new IllegalStateException(e);
                }
            });
            md.update(text.getBytes(StandardCharsets.UTF_8));
            md.update((byte) 0);
        }
        if (FULL) {
            synchronized (TEXTS) {
                TEXTS.append("### ").append(test).append('\n').append(text).append('\n');
            }
        }
    }

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(S7Sql::dump));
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
            StringBuilder out = new StringBuilder();
            for (Map.Entry<String, long[]> e : new java.util.TreeMap<>(SIZES).entrySet()) {
                MessageDigest md = DIGESTS.get(e.getKey());
                StringBuilder hex = new StringBuilder();
                if (md != null) {
                    for (byte b : md.digest()) {
                        hex.append(String.format(java.util.Locale.ROOT, "%02x", b));
                    }
                }
                out.append(e.getKey()).append('\t').append(e.getValue()[0]).append('\t').append(e.getValue()[1])
                        .append('\t').append(hex).append('\n');
            }
            java.nio.file.Files.writeString(d.resolve("s7probe-sql-" + tag + ".tsv"), out.toString());
            if (FULL) {
                synchronized (TEXTS) {
                    java.nio.file.Files.writeString(d.resolve("s7probe-sqltext-" + tag + ".txt"), TEXTS.toString());
                }
            }
        } catch (Throwable t) {
            System.err.println("[s7sql] dump failed: " + t);
        }
    }
}
