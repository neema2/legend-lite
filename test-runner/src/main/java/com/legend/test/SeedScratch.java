package com.legend.test;

/** SCRATCH (the private-seeds spike, 2026-12-05; never lands). {@code -Dscratch.seeds=FILE} ("fqn TAB statement" per
 *  line): a test's rows, prepended to its body as typed {@code executeInDb} statements over the corpus's test
 *  connection. {@code -Dscratch.private=effects} gives a body that writes a private workspace (rule 1). */
final class SeedScratch {
    private SeedScratch() {
    }

    static final boolean PRIVATE_EFFECTS = "effects".equals(System.getProperty("scratch.private", ""));

    /** Rule 3: a body whose shape STARTS with an effect (it writes before it reads) gets a private workspace. */
    static final boolean PRIVATE_LEADING_EFFECT = "leading-effect".equals(System.getProperty("scratch.private", ""));

    private static final java.util.Map<String, java.util.List<String>> SEEDS = load();

    private static java.util.Map<String, java.util.List<String>> load() {
        String f = System.getProperty("scratch.seeds");
        java.util.Map<String, java.util.List<String>> m = new java.util.HashMap<>();
        if (f == null || f.isBlank()) {
            return m;
        }
        for (String file : f.split(",")) {
            try {
                for (String line : java.nio.file.Files.readAllLines(java.nio.file.Path.of(file))) {
                    int tab = line.indexOf('\t');
                    if (tab > 0) {
                        m.computeIfAbsent(line.substring(0, tab), k -> new java.util.ArrayList<>())
                                .add(line.substring(tab + 1).trim());
                    }
                }
            } catch (java.io.IOException e) {
                throw new IllegalStateException(e);
            }
        }
        return m;
    }

    static boolean seeded(String fqn) {
        return SEEDS.containsKey(fqn);
    }

    /** {@code body} with this test's rows first, each an {@code executeInDb} over the test connection. */
    static java.util.List<com.legend.protocol.spec.ValueSpecification> prepend(String fqn,
            java.util.List<com.legend.protocol.spec.ValueSpecification> body) {
        java.util.List<String> rows = SEEDS.get(fqn);
        if (rows == null) {
            return body;
        }
        java.util.List<com.legend.protocol.spec.ValueSpecification> out = new java.util.ArrayList<>();
        for (String sql : rows) {
            if (sql.startsWith("PURE:")) {
                // rule 2: a Pure statement as written (a read whose runtime carries the rows as inline CSV)
                out.addAll(com.legend.parser.SpecParser.parseCodeBlock(sql.substring(5),
                        com.legend.parser.GrammarLevel.LEGEND_ENGINE));
                continue;
            }
            String lit = "'" + sql.replace("\\", "\\\\").replace("'", "\\'") + "'";
            String stmt = "meta::relational::metamodel::execute::executeInDb(" + lit
                    + ", meta::external::store::relational::tests::testRuntime()"
                    + "->meta::core::runtime::connectionByElement(meta::relational::tests::db)"
                    + "->cast(@meta::external::store::relational::runtime::TestDatabaseConnection))";
            out.add(com.legend.parser.SpecParser.parse(stmt, com.legend.parser.GrammarLevel.LEGEND_ENGINE));
        }
        out.addAll(body);
        System.out.println("[honest] seeded-body " + fqn + " rows=" + rows.size());
        return out;
    }
}
