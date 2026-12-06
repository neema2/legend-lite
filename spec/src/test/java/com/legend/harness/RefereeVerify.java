// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.harness;

import com.legend.testexecutionplan.TypedSide;
import com.legend.testexecutionplan.Row;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The ADVISORY SECOND TARGET (#67), the replay referee's verification: golden engine SQL executes on the referee's
 * database ({@code testbackend.com.legend.testbackend.RefereeBackend.instance()}, the engine's own) over the SAME raw seed statements the test ran
 * (recorded verbatim at the RawSqlBoundary, in the referee's spelling BY DEFINITION), and its rows verify against the
 * rows our pipeline produced on the corpus lane's database. Row-set equality is the contract; a divergence is an honest
 * FAIL naming both sides. The referee's driver is a TEST-SCOPED dependency of the corpus harness only: without it
 * {@link #ready()} is false, leaving golden-SQL asserts advisory exactly as before. (Named H2Verify until 2026-10-17, the
 * dialect program's Phase 6: the referee's database and its sessions are its test backend's, this class the comparison,
 * which names none.)
 */
public final class RefereeVerify {

    private RefereeVerify() {
    }

    /** The referee's statement labels (exec's census, opened by step 9's S8, 2026-11-30: exec's enum named them until
     *  then): replaying the engine's golden SQL and its seeds; its H2 mirror replaying the seed ledger. (REFEREE_OURS,
     *  the referee running our plan or text for rows: deleted 2026-12-04 by the one-seam program's build 1 and its second
     *  audit -- our rows are read on the body's session as any side's, and nothing labelled one since.) */
    public static final com.legend.exec.StatementOrigin REFEREE_GOLDEN =
            com.legend.exec.StatementOrigin.named("REFEREE_GOLDEN");
    public static final com.legend.exec.StatementOrigin MIRROR_SEED = com.legend.exec.StatementOrigin.named("MIRROR_SEED");

    /** Verification could not run (driver absent, seed replay failed,
     * golden text not executable) — the caller stays advisory. */
    public static final class Unverifiable extends RuntimeException {
        /** FAULT (Phase 0.6): the referee's OWN machinery failed — our
         * seed ledger would not replay, an extension function we ship is
         * missing — as opposed to a modeled GAP in what the golden can be
         * judged on. A fault never lets the text stand in for rows. */
        private final boolean fault;

        public Unverifiable(String msg, @com.legend.base.Nullable Throwable cause) {
            this(msg, cause, false);
        }

        public Unverifiable(String msg, @com.legend.base.Nullable Throwable cause, boolean fault) {
            super(msg, cause);
            this.fault = fault;
        }

        public boolean fault() {
            return fault;
        }

        /** A golden-execution SQLException is OUR fault when the golden
         * called an engine extension function the referee is supposed to
         * ship ({@code legend_h2_extension_*}); otherwise the golden itself
         * cannot run here (unformatted text, quoted identifiers over an
         * unquoted schema, …) — a named gap. */
        public static Unverifiable goldenExecution(java.sql.SQLException e) {
            String m = String.valueOf(e.getMessage());
            return new Unverifiable("golden execution: " + m, e,
                    m.contains("LEGEND_H2_EXTENSION_"));
        }
    }

    private static final boolean READY = com.legend.testbackend.RefereeBackend.instance().available();

    public static boolean ready() {
        return READY;
    }

    /** Per-test M1 verdict attribution (the UNVERIFIABLE_CENSUS
     * pattern extended to the PASS side): every text-match/rescue/
     * exec-fail records its test, and the corpus runner dumps the
     * sorted roster to {@code target/h2-verdicts.txt} UNCONDITIONALLY
     * every sweep (the query-histogram idiom — no env flags). Built
     * because a 19-test floor drop was UNATTRIBUTABLE: the counters
     * said how many, nothing said which. */
    public static final java.util.concurrent.ConcurrentHashMap<String,
            java.util.concurrent.atomic.LongAdder> VERDICT_ROSTER =
            new java.util.concurrent.ConcurrentHashMap<>();

    public static void verdict(String kind) {
        VERDICT_ROSTER.computeIfAbsent(kind + " " + CURRENT_TEST.get(),
                k -> new java.util.concurrent.atomic.LongAdder()).increment();
    }

    /** Per-reason UNVERIFIABLE census (H2_BACKEND.md §12 step 13): every
     * replay decline funnels through {@link #decline}, keyed by a
     * CANONICAL bucket — the declared-gap registry asserts against these
     * counts on full sweeps (growth in a registered bucket = FAIL). */
    public static final java.util.concurrent.ConcurrentHashMap<String,
            java.util.concurrent.atomic.LongAdder> UNVERIFIABLE_CENSUS =
            new java.util.concurrent.ConcurrentHashMap<>();

    /** The ONE decline funnel: prints (the frozen System.err site) and
     * counts under the canonical bucket. */
    /** An ARRAY-valued scalar cell's element list, or null when the
     * value is no collection carrier. Two carrier arrivals (the old runner's
     * Eval.flatten, hoisted here for the file cap): the native
     * {@code java.sql.Array} (DuckDB), and the JSON carrier's byte[]
     * text on a list-less backend (§2b — H2 hands JSON back as bytes;
     * only a JSON-array lexeme parses, anything else stays opaque). */
    public static java.util.@com.legend.base.Nullable List<Object> carrierList(
            Object v) {
        if (v instanceof java.sql.Array arr) {
            try {
                // Arrays.asList: NULL ELEMENTS survive (SQL NULL cells).
                // One-carrier rule (documented-debts 2026-08-18): raw
                // driver elements convert like every other egress leaf —
                // this was the LAST path leaking java.sql.Timestamp
                java.util.List<Object> out = new java.util.ArrayList<>();
                for (Object e : (Object[]) arr.getArray()) {
                    out.add(e instanceof java.sql.Timestamp ts
                            ? ts.toLocalDateTime() : e);
                }
                return out;
            } catch (java.sql.SQLException e) {
                throw new IllegalStateException(e);
            }
        }
        if (v instanceof byte[] b) {
            String text = new String(b,
                    java.nio.charset.StandardCharsets.UTF_8);
            if (text.startsWith("[")
                    && com.legend.sql.Json.parse(text)
                            instanceof java.util.List<?> l) {
                return new java.util.ArrayList<>(l);
            }
        }
        return null;
    }

    /** The test currently executing — set by the corpus runner so a
     *  decline names its test (correctness lane C1: 154 anonymous
     *  declines were unactionable). */
    public static final ThreadLocal<String> CURRENT_TEST =
            ThreadLocal.withInitial(() -> "<unattributed>");

    /** Per-test ORDER census (Phase 0.5, audit §10 item 5), keyed
     * {@code tag + ' ' + test}; the harness prints it and pins each tag's
     * SET against a committed register. Two tags, both COMPILE-TIME facts
     * of the verdict's chain, never of the run:
     * {@code unordered-chain} — the chain has no sort, so the rows are
     * compared as a multiset (SQL arrival order is not a contract);
     * {@code ordered-keys-unmappable} — the chain IS sorted but the compared
     * output cannot carry its keys, and the two sides differ in sequence
     * (the counted residue; one whose sides are equal in sequence is
     * {@link #ORDERED_IN_SEQUENCE}, verified, since 2026-11-20).
     * Until 2026-09-10 the first tag was {@code unordered-leniency}: fired
     * only when the two sides' rows ALSO arrived in different orders — a
     * run- and platform-dependent event (DuckDB's parallel scan order), so
     * its count flapped 104–109 across runs and platforms and its ceiling
     * broke the first Windows CI run. Tagging the CHAIN makes the census the
     * same number on every platform (USER 2026-09-10). */
    public static final java.util.concurrent.ConcurrentHashMap<String,
            java.util.concurrent.atomic.LongAdder> ORD_CENSUS =
            new java.util.concurrent.ConcurrentHashMap<>();

    private static void ord(String tag) {
        ORD_CENSUS.computeIfAbsent(tag + " " + CURRENT_TEST.get(),
                k -> new java.util.concurrent.atomic.LongAdder()).increment();
    }

    public static void decline(String reason) {
        System.err.println("[h2-unverifiable] replay declined ["
                + CURRENT_TEST.get() + "]: " + reason);
        UNVERIFIABLE_CENSUS.computeIfAbsent(bucketOf(reason),
                k -> new java.util.concurrent.atomic.LongAdder()).increment();
    }

    /** A referee FAULT (Phase 0.6): counted under its own prefix so the
     * harness can pin FAULTS AT ZERO apart from the modeled gaps. */
    public static void fault(String reason) {
        System.err.println("[h2-fault] referee FAULT [" + CURRENT_TEST.get() + "]: " + reason);
        UNVERIFIABLE_CENSUS.computeIfAbsent("FAULT " + bucketOf(reason),
                k -> new java.util.concurrent.atomic.LongAdder()).increment();
    }

    /** Per-test LENIENCY census (Phase 0.6, audit §10 item 6): every
     * comparison that held only through a declared relaxation — the float
     * 10-significant-digit rounding, the microsecond floor — keyed
     * {@code tag + ' ' + test}; the harness prints it and pins ceilings.
     * (The graph compare's fan-out collapse and stitch-key drop already
     * count on {@link #VERDICT_ROSTER}.) */
    public static final java.util.concurrent.ConcurrentHashMap<String,
            java.util.concurrent.atomic.LongAdder> LENIENCY_CENSUS =
            new java.util.concurrent.ConcurrentHashMap<>();

    // ---- SPIKE 4 (temporary, scratch branch): per-test firings and a strict switch per leniency ----
    public static final java.util.concurrent.ConcurrentHashMap<String,
            java.util.concurrent.atomic.LongAdder> SPIKE = new java.util.concurrent.ConcurrentHashMap<>();
    public static final java.util.Set<String> STRICT = java.util.Set.of(
            (System.getenv().getOrDefault("LEGEND_REFEREE_STRICT", "") + ","
                    + System.getProperty("legend.referee.strict", "")).split("[, ]+"));
    public static void spike(String key) {
        SPIKE.computeIfAbsent(key + " " + CURRENT_TEST.get(),
                k -> new java.util.concurrent.atomic.LongAdder()).increment();
    }
    /** fires leniency {@code code}; answers whether to apply it (false when strict) */
    public static boolean lenient(String code) {
        spike("fire " + code);
        return !STRICT.contains(code);
    }
    public static boolean strict(String code) {
        return STRICT.contains(code);
    }
    /** ROUND 2: the declared type of a root class's property (set by the corpus harness) and the root of the compare */
    public static volatile java.util.function.BiFunction<String, String, String> PROP_TYPE = (c, k) -> null;
    public static final ThreadLocal<String> CURRENT_ROOT = new ThreadLocal<>();

    private static @com.legend.base.Nullable String declaredFamily(@com.legend.base.Nullable String declared) {
        if (declared == null) {
            return null;
        }
        return switch (declared) {
            case "Integer", "Decimal" -> "exact";
            case "Float" -> "approx";
            default -> declared.startsWith("Decimal(") ? "exact" : null;
        };
    }

    private static boolean jdbcText(int j) {
        return j == java.sql.Types.VARCHAR || j == java.sql.Types.CHAR || j == java.sql.Types.LONGVARCHAR
                || j == java.sql.Types.NVARCHAR || j == java.sql.Types.NCHAR || j == java.sql.Types.CLOB;
    }

    private static boolean jdbcBool(int j) {
        return j == java.sql.Types.BOOLEAN || j == java.sql.Types.BIT;
    }

    /** ROUND 2: the golden column's kind against OUR DECLARED type: L4a (number family, concrete numeric declared),
     *  L4n (non-numeric dropping: text Boolean, String against a number, number against text). path = tab|graph|gpop */
    static String declaredCheck(String path, @com.legend.base.Nullable String declared, int jdbc, String cell) {
        if (declared == null && !cell.equals("<null>")) {
            spike("L4-undeclared-" + path + " golden-" + delivered(jdbc) + "/text=" + jdbcText(jdbc));
        }
        if (declared == null || cell.equals("<null>")) {
            return cell;
        }
        String df = declaredFamily(declared);
        String gk = delivered(jdbc);
        if (df != null && gk != null && !df.equals(numFamily(gk))) {
            spike("L4a-" + path + " declared-" + declared + "/golden-" + gk);
            if (!lenient("L4a")) {
                return "<strict L4a: declared " + declared + " vs golden " + gk + ">";
            }
        }
        String nonNum = null;
        if (declared.equals("Boolean") && jdbcText(jdbc)) {
            nonNum = "Boolean/golden-text";
        } else if (declared.equals("String") && gk != null) {
            nonNum = "String/golden-" + gk;
        } else if (df != null && jdbcText(jdbc)) {
            nonNum = declared + "/golden-text";
        } else if (declared.equals("String") && jdbcBool(jdbc)) {
            nonNum = "String/golden-boolean";
        }
        if (nonNum != null) {
            spike("L4n-" + path + " " + nonNum);
            if (!lenient("L4n")) {
                return "<strict L4n: " + nonNum + ">";
            }
        }
        return cell;
    }

    private static String numFamily(@com.legend.base.Nullable String kind) {
        return kind == null ? null : kind.equals("Float") ? "approx" : "exact";
    }

    private static void leniency(String tag) {
        LENIENCY_CENSUS.computeIfAbsent(tag + " " + CURRENT_TEST.get(),
                k -> new java.util.concurrent.atomic.LongAdder()).increment();
    }

    /** Canonical census bucket: the decline CHANNEL plus the failure's
     * leading words — stable across runs (no identifiers/row values),
     * specific enough to key registry rows. */
    private static String bucketOf(String reason) {
        String r = reason;
        for (String ch : new String[]{"replay/verify failed: ",
                "seed replay: ", "golden execution: "}) {
            int i = r.indexOf(ch);
            if (i >= 0) {
                r = r.substring(0, i + ch.length() - 2) + "/"
                        + r.substring(i + ch.length());
            }
        }
        // strip statement tails and volatile identifiers
        int cut = r.indexOf(";");
        if (cut > 0) {
            r = r.substring(0, cut);
        }
        return r.length() > 70 ? r.substring(0, 70) : r;
    }

    /** The JSON carrier has NO temporal types — a Date-family element
     * arrives as its ISO text. The DECLARED pure type drives the
     * decode back (never value sniffing on non-temporal roots): ISO
     * date-time text to Timestamp, bare dates to java.sql.Date.
     *
     * <p>F6.3 contract: the ONE caller is the byte[] JSON-carrier branch
     * of Eval.flatten — the arrival whose carrier genuinely cannot hold
     * a temporal (probe 2026-08-17: DuckDB sweep 0 firings, h2 sweep 71,
     * every one the JSON_ARRAYAGG collection carrier). It must never run
     * side-agnostically over arbitrary result values: a String where a
     * Date is declared on any other path is a typing bug that must reach
     * wireEquals's refusal, not a repair. */
    public static java.util.List<Object> coerceTemporal(
            java.util.List<Object> vals,
            com.legend.compiler.element.type.Type t) {
        if (!(t == com.legend.compiler.element.type.Type.Primitive.DATE
                || t == com.legend.compiler.element.type.Type.Primitive
                        .DATE_TIME
                || t == com.legend.compiler.element.type.Type.Primitive
                        .STRICT_DATE)) {
            return vals;
        }
        java.util.List<Object> out = new java.util.ArrayList<>(vals.size());
        for (Object v : vals) {
            if (v instanceof String s
                    && s.matches("\\d{4}-\\d{2}-\\d{2}(T[\\d:.]+)?")) {
                // one-carrier rule (documented-debts 2026-08-18): the
                // decode lands on java.time, matching the Executor's
                // timestamp carrier — a Timestamp here made the two
                // compare sides box-diverge on identical instants
                out.add(s.contains("T")
                        ? java.time.LocalDateTime.parse(s)
                        : java.time.LocalDate.parse(s));
            } else {
                out.add(v);
            }
        }
        return out;
    }

    /** ENUM-typed frames compare through the SAME decode the frame
     * ran: some queries select the RAW source code (the engine decodes
     * post-SQL) while the frame carries decoded names — the caller
     * supplies the per-column source->name map (c46, the enum-decode
     * replay rung). A column with NO derivable map keeps the counted
     * decline. Shared precheck of the {@link ReplayReferee} verify
     * entry points (Graph frames decode per-key instead). */
    /** An enumeration's column ({@code enumColumns}, read off the model where the referee is called) with no decode
     *  table cannot be replayed: refused as unverifiable. */
    static void enumPrecheck(java.util.Set<Integer> enumColumns,
            java.util.Map<Integer, java.util.Map<String, String>> enumDecode) {
        for (int i : enumColumns) {
            if (!enumDecode.containsKey(i)) {
                throw new Unverifiable(
                        "enum-decoded column (post-transform rows)", null);
            }
        }
    }

    /** The engine-H2 spellings of "the current instant" in a golden:
     * {@code now()}, {@code current_timestamp}/{@code current_date}/
     * {@code current_time} (H2 keywords, no parens), {@code today()}. */
    private static final java.util.regex.Pattern NOW_RELATIVE =
            java.util.regex.Pattern.compile(
                    "(?i)\\bnow\\s*\\(\\s*\\)|\\bcurrent_(?:timestamp|date|time)\\b"
                    + "|\\btoday\\s*\\(");

    /** Does the golden PROJECT a distance to the current instant — a
     * {@code datediff(...)} in the select list (before the top-level
     * FROM, paren depth 0) whose arguments spell {@link #NOW_RELATIVE}?
     * That value IS the gap between "now" and a stored time, so it moves
     * with every unit boundary the two executions straddle. Other
     * projected uses of the instant are instant-INVARIANT in practice
     * ({@code now()->adjust(1, DAYS) > now()} is always true —
     * tdsProject testProjectEnumFromOpenVariable row-verifies) and
     * predicate uses select the same rows seconds apart; both keep their
     * row verdict. */
    static boolean instantInSelectList(String sql) {
        int depth = 0;
        int n = sql.length();
        int fromAt = n;
        for (int i = 0; i < n; i++) {
            char c = sql.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && (c == 'f' || c == 'F') && i + 4 <= n
                    && sql.regionMatches(true, i, "from", 0, 4)
                    && (i == 0 || !Character.isLetterOrDigit(sql.charAt(i - 1)))
                    && (i + 4 == n || !Character.isLetterOrDigit(sql.charAt(i + 4)))) {
                fromAt = i;
                break;
            }
        }
        String selectList = sql.substring(0, fromAt);
        java.util.regex.Matcher dd = java.util.regex.Pattern
                .compile("(?i)\\bdatediff\\s*\\(").matcher(selectList);
        while (dd.find()) {
            int open = dd.end() - 1;
            int d = 0;
            for (int i = open; i < selectList.length(); i++) {
                char c = selectList.charAt(i);
                if (c == '(') {
                    d++;
                } else if (c == ')') {
                    d--;
                    if (d == 0) {
                        if (NOW_RELATIVE.matcher(selectList.substring(open, i)).find()) {
                            return true;
                        }
                        break;
                    }
                }
            }
        }
        return false;
    }

    /** Kind dispatch for the golden compare: flat frames positionally,
     * the Graph frame by label ({@link ReplayReferee}-called — the
     * comparison policy seam). */
    static @com.legend.base.Nullable String compareFrame(Statement st,
            String goldenSql, TypedSide ours,
            java.util.Map<Integer, java.util.Map<String, String>> enumDecode,
            java.util.function.Function<String, java.util.Map<String, String>> graphEnumProp,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts)
            throws SQLException {
        if (facts.population() != null) {
            // a PAGED chain (batch 0.5b): the page's contents over ties or
            // over an unsorted chain are the database's arrival order, not a
            // contract (witness testPaginatedByVendor: golden [22|John|
            // Johnson] vs ours [12|John|Hill] on `order by firstName offset 0
            // fetch 4`). What IS defined: every golden page row is a member
            // of OUR unpaged population and the page sizes agree — the
            // PAGE-MEMBERSHIP verdict, judged below in goldenRowsCompare.
        } else if (PAGINATED.matcher(goldenSql).find()) {
            // a page the typed chain does not expose at its tail (a page
            // under an aggregate, or inside a helper): no population to
            // judge against — DECLINE BEFORE COMPARING (Phase 0.5; until
            // batch 129 this fired only AFTER a computed divergence and
            // turned it into a decline, a rescue path)
            throw new Unverifiable("paginated golden without a typed tail page:"
                    + " page contents depend on the arrival/tie order", null);
        }
        // (batch 69a, 2026-09-05: the forced-isolation VALUE-frame guard
        // is GONE. Re-measured with the fixture read: the forced golden
        // for testQualifierWithOperation yields 'PeterTest' + three
        // 'Test' because it LEFT-joins the isolated, filtered employee
        // subselect onto firmTable — one value per firm, the firms
        // without a matching Smith contributing `[] + 'Test'` = 'Test'
        // (pure's plus(String[*]) ignores an empty operand). That IS
        // pure's answer; our one-row frame INNER-joins the filtered
        // navigation and drops the three parents — a divergence of
        // OURS, and the ledger says so now.)
        if (instantInSelectList(goldenSql)) {
            // A golden that PROJECTS the current instant is TWO INSTANTS
            // by construction: the referee replays it later than our
            // pipeline executed, so a dateDiff(x, now(), MINUTES) column
            // flips at every minute boundary the two executions straddle
            // (foundation probe 2026-09-01: the five sqlstring
            // dateDiff-to-now goldens row-verified in three same-tree
            // sweeps and dropped ONE different member in the next two —
            // HOURS once, MINUTES once). No clock pin removes that race;
            // the row verdict is non-reproducible by definition, so it
            // declines BY NAME (counted; §3.7 makes TEXT the contract —
            // byte-identical spelling still passes, deterministically).
            // A predicate use (WHERE/ON x < now()) stays row-verified:
            // the rows it selects do not move between two instants
            // seconds apart, and four such goldens verified reliably
            // (the first cut declined them too — an over-broad regex
            // cost four flips and an M1 verify; the select-list
            // datediff scan is the precise notion).
            throw new Unverifiable(
                    "datediff-to-now golden: referee replay and our execution"
                    + " are two instants — row verdict non-reproducible", null);
        }
        return ours instanceof TypedSide.Graph g
                ? goldenGraphCompare(st, goldenSql, g, graphEnumProp, facts)
                : goldenRowsCompare(st, goldenSql, ours, enumDecode, facts);
    }

    /**
     * OUR CELL AS THE COMPARE SPELLS IT, HOLDING OUR DECLARED KIND (the honest-verdicts build's part 1, T1, 2026-12-05).
     * {@link #norm} spells a cell by its value alone -- {@code 1}, {@code 1.0D} and a Float {@code 1.0} are one spelling
     * -- because the golden's cells are H2's JDBC classes, not Pure's types (H2 2.1's DECFLOAT arithmetic, legend-engine's
     * text Booleans). Our cell is spelled so only where it holds the kind its column's declared type (the plan's, {@code
     * declared}) names; else it is spelled as the mismatch it is, which no golden cell spells, so the compare itself
     * diverges -- no second comparison. An Integer is told from a Decimal and a Float; an open type (Number, the
     * abstract Date, Any) takes the kind its column holds ({@code held}, one kind a column: the equality rule's "a type
     * only a column gives"). One case is legend-engine's own meaning, the SQL-text door being legend-engine's alone: a
     * String column's cell is what the database delivers (an integer where a String property is mapped to an INT
     * column: {@code Account.number}), so a String column takes the kind the golden's own column delivers
     * ({@code goldenJdbc}). A type this spelling does not know fails by name (invariant 4).
     */
    static String ours(@com.legend.base.Nullable Object v, String declared, int goldenJdbc, String[] held, int column) {
        if (v == null) {
            return norm(null);
        }
        String integral = v instanceof Long || v instanceof Integer || v instanceof Short || v instanceof Byte
                || v instanceof java.math.BigInteger ? "Integer" : null;
        String number = integral != null ? integral : v instanceof Double || v instanceof Float ? "Float"
                : v instanceof BigDecimal ? "Decimal" : null;
        String date = v instanceof com.legend.values.PureDateLiteral d
                ? d instanceof com.legend.values.PureDateLiteral.StrictDate ? "StrictDate"
                        : d.precision().atLeast(com.legend.values.PureDateLiteral.Precision.HOUR) ? "DateTime"
                                : d.getClass().getSimpleName()
                : null;
        String kind = switch (declared) {
            case "Integer" -> integral;
            case "Float", "Decimal" -> declared.equals(number) ? number : null;
            case "Number" -> number;
            case "String" -> v instanceof String ? "String" : number != null && number.equals(delivered(goldenJdbc))
                    ? number : null;
            case "Boolean" -> v instanceof Boolean ? "Boolean" : null;
            case "StrictDate", "DateTime" -> declared.equals(date) ? date : null;
            case "Date" -> date;
            case "StrictTime" -> v instanceof com.legend.values.PureTimeLiteral ? "StrictTime" : null;
            case "Any" -> number != null ? number : date != null ? date : v.getClass().getSimpleName();
            default -> declared.startsWith("Decimal(") ? "Decimal".equals(number) ? number : null
                    // an enumeration's value: the name the referee decodes to (a column typed by a qualified name the
                    // door's enumerations do not hold is refused by name at the door, enumsHeld)
                    : declared.contains("::") ? v instanceof String ? declared : null
                    : unknownType(declared);
        };
        if (kind != null && List.of("Number", "Date", "Any").contains(declared)) {
            if (held[column] == null) {
                held[column] = kind;
            } else if (!held[column].equals(kind)) {
                kind = null;
            }
        }
        if (kind != null && number != null && delivered(goldenJdbc) != null
                && !number.equals(delivered(goldenJdbc))) {
            boolean family = !numFamily(number).equals(numFamily(delivered(goldenJdbc)));
            spike("L4-tab-kind " + number + "/golden-" + delivered(goldenJdbc) + "/declared-" + declared);
            if (family && !lenient("L4")) {
                return "<strict L4: ours " + number + " vs golden " + delivered(goldenJdbc) + " " + v + ">";
            }
        }
        if (kind != null) {
            return declaredCheck("tab", declared, goldenJdbc, norm(v));
        }
        return kind != null ? norm(v)
                : "<ours: " + v.getClass().getSimpleName() + " '" + v + "' is not the " + declared + " our plan declares"
                        + (held[column] == null ? "" : ", its column holding " + held[column]) + ">";
    }

    /** The kind of number the golden's column delivers, by its JDBC type, or none. */
    private static @com.legend.base.Nullable String delivered(int jdbc) {
        return switch (jdbc) {
            case java.sql.Types.INTEGER, java.sql.Types.BIGINT, java.sql.Types.SMALLINT, java.sql.Types.TINYINT ->
                    "Integer";
            case java.sql.Types.DOUBLE, java.sql.Types.FLOAT, java.sql.Types.REAL -> "Float";
            case java.sql.Types.DECIMAL, java.sql.Types.NUMERIC -> "Decimal";
            default -> null;
        };
    }

    private static String unknownType(String declared) {
        throw new IllegalStateException("the referee's spelling of our cell: our column is declared '" + declared
                + "', a type it does not know (a new type of the plan's: add its arm)");
    }

    /** offset/fetch/limit spellings in a golden. */
    private static final java.util.regex.Pattern PAGINATED =
            java.util.regex.Pattern.compile(
                    "(?i)\\bfetch\\s+(?:next|first)\\b|\\boffset\\s+\\d+\\s+rows?\\b|\\blimit\\s+\\d+");

    /** Engine bookkeeping aliases in a class-mapped golden select —
     * selected by the engine only to ASSEMBLE instances, never
     * observable on the result the assert's own test verifies. The
     * spellings are the engine's own generation convention (relational
     * mapping select generation): {@code pk_$i} instance identity —
     * union set implementations suffix the member ({@code pk_0_1});
     * {@code u_type} the union member discriminator (drives WHICH
     * class instantiates); {@code k_businessDate}/{@code
     * k_processingDate} the milestoning-context constants; the
     * milestoning period columns ({@code from_z/thru_z/in_z/out_z},
     * union-suffixed too) ride golden selects to build temporal
     * instance state — the frame's instances never carry them (their
     * coordinate is the reserved businessDate/processingDate
     * property, see the frame-side twin in goldenGraphCompare). */
    private static boolean bookkeepingAlias(String label) {
        return label.matches("pk_\\d+(_\\d+)*")
                // both engine spellings: union mappings emit u_type,
                // modelJoin's materialized-subselect goldens U_TYPE
                || label.equalsIgnoreCase("u_type")
                || label.matches("(from_z|thru_z|in_z|out_z)(_\\d+)*")
                || label.equals("k_businessDate")
                || label.equals("k_processingDate");
    }

    /** GRAPH-frame row verification (V7 diff-noreplay burndown): a
     * class-mapped query's frame is the instance array the DATABASE
     * built — flat json objects keyed by mapped property name, which
     * are exactly the golden's DATA aliases. Comparison: golden rows
     * and json objects as order-insensitive multisets over the golden's
     * data aliases (bookkeeping columns excluded by the engine's own
     * spelling, {@link #bookkeepingAlias}); the alias set and the json
     * key set must agree EXACTLY. Temporal cells decode TYPE-driven
     * from the golden's JDBC column type (the json carrier has no
     * temporals — same rule as {@link #coerceTemporal}), never by value
     * sniffing. Every structural surprise — nesting, key skew,
     * enum-typed property (frame carries decoded names, golden the raw
     * codes) — throws {@link Unverifiable}: a COUNTED decline, never a
     * guessed compare. */
    private static @com.legend.base.Nullable String goldenGraphCompare(Statement st,
            String goldenSql, TypedSide.Graph g,
            java.util.function.Function<String,
                    java.util.Map<String, String>> enumProp,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts) {
        java.util.TreeSet<String> keys = new java.util.TreeSet<>();
        List<java.util.Map<String, Object>> objs = flatObjects(g, keys);
        // the PAGE-MEMBERSHIP population (batch 0.5b): our unpaged frame,
        // flattened the same way; its keys are the page's keys
        List<java.util.Map<String, Object>> populationObjs = null;
        if (facts.population() != null) {
            if (!(facts.population() instanceof TypedSide.Graph pg)) {
                throw new Unverifiable("paginated graph golden: population is"
                        + " not a graph frame", null);
            }
            populationObjs = flatObjects(pg, new java.util.TreeSet<>());
        }
        // per-key enum decode (the tabular per-column decode's
        // label-mapped twin): null = not an enum property; an EMPTY map
        // = enum whose mapping is underivable — the counted decline
        // stands (never a guessed decode); non-empty = the golden's raw
        // source codes decode to the names the frame carries.
        java.util.Map<String, java.util.Map<String, String>> keyDecode =
                new java.util.HashMap<>();
        for (String k : keys) {
            var dec = enumProp.apply(k);
            if (dec != null) {
                if (dec.isEmpty()) {
                    throw new Unverifiable(
                            "enum-decoded column (post-transform rows)",
                            null);
                }
                keyDecode.put(k, dec);
            }
        }
        List<Cells> theirs = new ArrayList<>();
        // full golden rows (EVERY column, pk identity included),
        // parallel to {@code theirs} — the row-13 collapse's key: two
        // rows identical INCLUDING their pk are the same instance
        // assembled twice by join fan-out; same pk with ANY differing
        // cell keeps both rows and stays a loud divergence
        List<Cells> fullRows = new ArrayList<>();
        boolean hasPk = false;
        List<String> dataLabels = new ArrayList<>();
        java.util.Set<String> temporal = new java.util.HashSet<>();
        java.util.Map<String, Integer> jdbcByLabel = new java.util.HashMap<>();
        com.legend.exec.StatementOrigin.count(REFEREE_GOLDEN);
        try (ResultSet rs = st.executeQuery(goldenSql)) {
            var md = rs.getMetaData();
            int n = md.getColumnCount();
            int[] dataIdx = new int[n];
            int dc = 0;
            for (int i = 1; i <= n; i++) {
                String label = md.getColumnLabel(i);
                if (bookkeepingAlias(label)) {
                    if (!lenient("L5")) {
                        throw new Unverifiable("spike strict L5: golden bookkeeping column " + label, null);
                    }
                    hasPk |= label.matches("pk_\\d+(_\\d+)*");
                    continue;
                }
                jdbcByLabel.put(label, md.getColumnType(i));
                dataLabels.add(label);
                dataIdx[dc++] = i;
                int jt = md.getColumnType(i);
                if (jt == java.sql.Types.DATE || jt == java.sql.Types.TIME
                        || jt == java.sql.Types.TIMESTAMP
                        || jt == java.sql.Types.TIMESTAMP_WITH_TIMEZONE) {
                    temporal.add(label);
                }
            }
            java.util.TreeSet<String> labelSet = new java.util.TreeSet<>(dataLabels);
            if (labelSet.size() != dataLabels.size()) {
                throw new Unverifiable(
                        "duplicate data alias in golden select", null);
            }
            // EMPTY frame: no instances, so no keys to match — the
            // verdict is the golden's row count (data rows only: a
            // golden row that is all-NULL across data columns is the
            // engine's client-side SQLNull drop — no instance arises
            // from it, relationalMappingExecution.pure:480)
            if (objs.isEmpty()) {
                int dataRows = 0;
                while (rs.next()) {
                    for (String lbl : dataLabels) {
                        // index recomputed below for the non-empty path;
                        // here a linear label read suffices
                        if (rs.getObject(lbl) != null) {
                            dataRows++;
                            break;
                        }
                    }
                }
                return dataRows == 0 ? null
                        : "h2-advisory divergence: golden SQL on H2 gave "
                                + dataRows + " data row(s), our pipeline"
                                + " gave 0 instances";
            }
            // frame-side twin of the k_* exclusion: the reserved
            // milestoning coordinates (businessDate/processingDate) on
            // the instance are the query's temporal CONTEXT echoed
            // back; when the golden never selects an alias of that
            // name, they are not queried data. A class property that
            // genuinely maps one keeps it — the golden then selects
            // the alias and the sets already agree.
            for (String ctx : new String[]{"businessDate",
                    "processingDate"}) {
                if (keys.contains(ctx) && !labelSet.contains(ctx)) {
                    if (lenient("L6")) {
                        keys.remove(ctx);
                    }
                }
            }
            // ONE-DIRECTIONAL key rule (sql-exec burn 2026-08-30): every
            // FRAME key must appear in the golden — a frame property the
            // golden never selects is OUR bug and stays the loud decline.
            // GOLDEN-ONLY aliases are the engine's ASSEMBLY PLUMBING
            // (association stitch keys zzfirmId/yyID, physical key
            // spellings ACC_NUM beside acctNum, milestoning
            // snapshotDate_N coordinates, sort keys) — the OBJECT is the
            // observable and our frame IS the fetch tree by
            // construction, so they drop, COUNTED on the verdict roster.
            if (!labelSet.containsAll(keys)) {
                throw new Unverifiable("graph keys mismatch golden aliases:"
                        + " golden " + labelSet + " vs frame " + keys, null);
            }
            if (!keys.containsAll(labelSet)) {
                verdict("golden-stitch-keys-dropped");
                if (!lenient("L7")) {
                    throw new Unverifiable("spike strict L7: golden-only aliases " + labelSet + " vs frame " + keys,
                            null);
                }
            }
            // both sides tuple over the SAME sorted key order
            List<String> sorted = new ArrayList<>(keys);
            // §7: the sort-key indexes address the shared tuple order
            // (ordered queries only; underivable/absent keys decline)
            int[] keyIdx = facts.ordered()
                    ? sortKeyIndexes(sorted, facts.sortKeys()) : null;
            List<Cells> theirKeys = new ArrayList<>();
            List<Cells> mineKeys = new ArrayList<>();
            java.util.Map<String, Integer> byLabel = new java.util.HashMap<>();
            for (int j = 0; j < dataLabels.size(); j++) {
                byLabel.put(dataLabels.get(j), dataIdx[j]);
            }
            while (rs.next()) {
                String[] cells = new String[sorted.size()];
                int ci = 0;
                for (String k : sorted) {
                    String cell = norm(rs.getObject(byLabel.get(k)));
                    var dec = keyDecode.get(k);
                    cells[ci++] = dec == null ? cell
                            : dec.getOrDefault(cell, cell);
                }
                theirs.add(new Cells(cells));
                if (keyIdx != null) {
                    theirKeys.add(keyTuple(cells, keyIdx));
                }
                String[] full = new String[n];
                for (int i = 1; i <= n; i++) {
                    full[i - 1] = norm(rs.getObject(i));
                }
                fullRows.add(new Cells(full));
            }
            List<Cells> mine = new ArrayList<>();
            for (java.util.Map<String, Object> obj : objs) {
                String[] cells = graphCells(obj, sorted, temporal);
                for (int ki = 0; ki < sorted.size(); ki++) {
                    Object ov = obj.get(sorted.get(ki));
                    Integer gj = jdbcByLabel.get(sorted.get(ki));
                    String gk = gj == null ? null : delivered(gj);
                    String ok = ov instanceof Long || ov instanceof Integer || ov instanceof java.math.BigInteger
                            ? "Integer" : ov instanceof Double || ov instanceof Float ? "Float"
                            : ov instanceof BigDecimal ? "Decimal" : null;
                    if (gk != null && ok != null && !gk.equals(ok)) {
                        spike("L4-graph-kind " + ok + "/golden-" + gk);
                        if (!numFamily(gk).equals(numFamily(ok)) && !lenient("L4")) {
                            cells[ki] = "<strict L4 graph: ours " + ok + " vs golden " + gk + ">";
                        }
                    }
                    if (gj != null) {
                        cells[ki] = declaredCheck("graph", PROP_TYPE.apply(String.valueOf(CURRENT_ROOT.get()),
                                sorted.get(ki)), gj, cells[ki]);
                    }
                }
                mine.add(new Cells(cells));
                if (keyIdx != null) {
                    mineKeys.add(keyTuple(cells, keyIdx));
                }
            }
            // Row-13 adjudication (SQLTEXT charter §6.1, landed
            // 2026-09-01): on an EXTENT-SUBSET query (pure guarantees
            // each instance at most once) whose golden carries the
            // engine's pk identity stamp, golden rows identical across
            // EVERY column (pk included) are one instance
            // re-manufactured per joined row (engine default emission
            // leaves fan legs unfiltered — testQualifierQueryWithOr:
            // 7x (1,'Firm X') where pure answers once; its own asserts
            // pin nothing, assertSize(values->at(0),1) sizes a single
            // element). Collapse GOLDEN-side only, then the SAME
            // strict compare — an over-duplicating pipeline on OUR
            // side still diverges loudly. The collapse preserves
            // first-occurrence order, so it composes with the §7
            // ordered path below.
            List<Cells> collapsed = null;
            List<Cells> collapsedKeys = null;
            if (facts.extentSubset() && hasPk) {
                java.util.Set<Cells> seenFull = new java.util.HashSet<>();
                collapsed = new ArrayList<>();
                collapsedKeys = keyIdx == null ? null : new ArrayList<>();
                for (int i = 0; i < theirs.size(); i++) {
                    if (seenFull.add(fullRows.get(i))) {
                        collapsed.add(theirs.get(i));
                        if (collapsedKeys != null) {
                            collapsedKeys.add(theirKeys.get(i));
                        }
                    }
                }
            }
            if (collapsed != null && !theirs.equals(collapsed)) {
                spike("L8-collapse-available");
            }
            if (strict("L8")) {
                collapsed = null;
            }
            if (populationObjs != null && lenient("L9")) {
                // the PAGE-MEMBERSHIP verdict on an instance frame: the
                // golden page (fan-out collapsed when the extent-subset fact
                // allows) vs our page's size, every golden row a member of
                // our unpaged population
                List<Cells> population = new ArrayList<>();
                for (java.util.Map<String, Object> obj : populationObjs) {
                    String[] pc = graphCells(obj, sorted, temporal);
                    for (int ki = 0; ki < sorted.size(); ki++) {
                        Integer gj = jdbcByLabel.get(sorted.get(ki));
                        if (gj != null) {
                            pc[ki] = declaredCheck("gpop", PROP_TYPE.apply(String.valueOf(CURRENT_ROOT.get()),
                                    sorted.get(ki)), gj, pc[ki]);
                        }
                    }
                    population.add(new Cells(pc));
                }
                l9Shape("graph", facts.ordered(), keyIdx, mine, population);
                if (collapsed != null) {
                    spike("fire L8-page");
                }
                return pageMembership(collapsed != null ? collapsed : theirs, mine,
                        population);
            }
            // §7 RATIFIED (flip landed 2026-09-01): ordered instance
            // queries compare IN ORDER, ties grouped (orderedVerdict).
            // Unordered — and ordered rows without usable tie
            // boundaries (keyIdx null, counted) — keep the multiset
            // compare.
            if (facts.ordered() && keyIdx != null) {
                if (orderedVerdict(theirs, mine, theirKeys,
                        mineKeys) == null) {
                    return null;
                }
                if (collapsed != null && orderedVerdict(collapsed, mine,
                        collapsedKeys, mineKeys) == null) {
                    verdict("golden-fanout-collapsed"); spike("fire L8");
                    return null;
                }
                return divergence(theirs, mine);
            }
            if (facts.ordered()) {
                // the keys unmappable: the two sides IN SEQUENCE (the user, 2026-11-20 ~13:10, "Yes need to do result
                // order next") -- equal rows in equal order prove the orders agree, a tie's included; a difference
                // FAILS BY NAME (the honest-verdicts build's part 5, 2026-12-05): no key here tells a tie's order from a
                // wrong one, and a sorted chain is never compared as a multiset (S131 leaves a sort's ties free, not its
                // order) -- until then it rode the multiset compare, counted (used 0 times, the spike's measure)
                boolean collapsedInSequence = collapsed != null && collapsed.equals(mine);
                if (theirs.equals(mine) || collapsedInSequence) {
                    ord(ORDERED_IN_SEQUENCE);
                    if (!theirs.equals(mine)) {
                        verdict("golden-fanout-collapsed"); spike("fire L8");
                    }
                    return null;
                }
                ordFallback();
                return unmappableOrder(theirs, mine);
            } else {
                ord("unordered-chain");
            }
            List<Cells> sortedTheirs = new ArrayList<>(theirs);
            Collections.sort(sortedTheirs);
            Collections.sort(mine);
            if (sortedTheirs.equals(mine)) {
                return null;
            }
            if (collapsed != null) {
                Collections.sort(collapsed);
                if (collapsed.equals(mine)) {
                    verdict("golden-fanout-collapsed"); spike("fire L8");
                    return null;
                }
            }
            return divergence(sortedTheirs, mine);
        } catch (SQLException e) {
            throw Unverifiable.goldenExecution(e);
        }
    }

    /** Run the golden SELECT on {@code st}, compare rows with the frame
     * as ORDER-INSENSITIVE multisets of normalized cells (shared by the
     * replay referee and the session-direct verify). */
    private static @com.legend.base.Nullable String goldenRowsCompare(Statement st,
            String goldenSql, TypedSide tab,
            java.util.Map<Integer, java.util.Map<String, String>> enumDecode,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts)
            throws SQLException {
                List<Cells> theirs = new ArrayList<>();
                int[] theirsCols = {0};
                // VALUE frames (Collection/Scalar) compare at the
                // OBSERVABLE boundary: a [*]-valued query flattens
                // per-root collections, so the engine's raw NULL row
                // (empty collection under a preserved root) never
                // reaches .values — the engine's own assert is the
                // receipt (testChainedUnionsWithMapAggregation,
                // testUnionWithExtends.pure:291 asserts ONE value while
                // its golden SQL returns that value plus a NULL row).
                // GOLDEN-side only, single-column NULL rows only: our
                // pipeline drops these in-DB (egress null-drop, Blocker
                // 1), so a lane that wrongly KEEPS a null still fails.
                boolean valueFrame =
                        !(tab instanceof TypedSide.Tabular);
                // §7: an ORDERED query resolves its sort-key column
                // INDEXES against the frame schema up front (positional
                // arity with the golden is asserted below, so the same
                // indexes address both sides). Underivable keys or a
                // key the compared output does not carry = counted
                // decline — never a guessed tie policy.
                int[] keyIdx = facts.ordered()
                        ? sortKeyIndexes(tab.columns().stream()
                                .map(c -> c.name()).toList(), facts.sortKeys())
                        : null;
                List<Cells> theirKeys = new ArrayList<>();
                com.legend.exec.StatementOrigin.count(REFEREE_GOLDEN);
                int[] goldenJdbc;
                try (ResultSet rs = st.executeQuery(goldenSql)) {
                    int n = rs.getMetaData().getColumnCount();
                    theirsCols[0] = n;
                    goldenJdbc = new int[n];
                    for (int i = 1; i <= n; i++) {
                        goldenJdbc[i - 1] = rs.getMetaData().getColumnType(i);
                    }
                    while (rs.next()) {
                        boolean allNull = true;
                        String[] cells = new String[n];
                        for (int i = 1; i <= n; i++) {
                            Object raw = rs.getObject(i);
                            allNull &= raw == null;
                            String cell = norm(raw);
                            // raw source code -> decoded name, the same
                            // transform the compared frame ran (0-based
                            // frame column = 1-based JDBC index - 1)
                            var dec = enumDecode.get(i - 1);
                            cells[i - 1] = dec == null ? cell
                                    : dec.getOrDefault(cell, cell);
                        }
                        if (valueFrame && n == 1 && allNull) {
                            continue;
                        }
                        theirs.add(new Cells(cells));
                        if (keyIdx != null) {
                            theirKeys.add(keyTuple(cells, keyIdx));
                        }
                    }
                } catch (SQLException e) {
                    throw Unverifiable.goldenExecution(e);
                }
                if (theirsCols[0] != tab.columns().size()) {
                    if (theirsCols[0] == 1 && goldenSql.toLowerCase(
                            java.util.Locale.ROOT).startsWith("select distinct")) {
                        // the POPULATION statement of the engine's
                        // two-statement in-list plan (select distinct X
                        // → tempTableForIn_<var>): our one-statement plan
                        // has no counterpart — a plan-STRUCTURE contract,
                        // named (batch 67)
                        throw new Unverifiable("population statement of a"
                                + " chained plan — no counterpart statement"
                                + " in our one-statement plan", null);
                    }
                    // our frame carries harness-added columns (driver
                    // PKs, order keys) the golden never selects — an
                    // ARITY gap is a layer difference, not a divergence
                    throw new Unverifiable("column arity differs: golden "
                            + theirsCols[0] + " vs frame "
                            + tab.columns().size(), null);
                }
                List<Cells> mine = new ArrayList<>();
                List<Cells> mineKeys = new ArrayList<>();
                // our cells hold OUR declared kinds (ours, part 1 of the honest-verdicts build)
                String[] held = new String[tab.columns().size()];
                for (Row r : tab.rows()) {
                    String[] cells = new String[r.values().size()];
                    for (int i = 0; i < r.values().size(); i++) {
                        cells[i] = ours(r.values().get(i), tab.columns().get(i).pureType(), goldenJdbc[i], held, i);
                    }
                    mine.add(new Cells(cells));
                    if (keyIdx != null) {
                        mineKeys.add(keyTuple(cells, keyIdx));
                    }
                }
                // §7 RATIFIED (flip landed 2026-09-01, blast radius
                // measured first: 2 ordered-query leniency passes, both
                // the ASC-nulls placement defect, burned by the
                // nulls-low emission fix in the same slice): an ORDERED
                // query's row order is CONTRACT — compare IN ORDER,
                // ties grouped (orderedVerdict). Unordered queries —
                // and ordered rows without usable tie boundaries
                // (keyIdx null, counted residue) — keep the multiset
                // compare (the 103 measured unordered leniency passes
                // are incidental backend order, legitimate forever).
                if (facts.population() != null && lenient("L9")) {
                    // the population our page is drawn from, spelled as our page is: each cell in OUR declared kind
                    // (ours, one kind a column across the page and its population; the audit's S2, 2026-12-05)
                    TypedSide pop = facts.population();
                    if (pop.columns().size() != tab.columns().size()) {
                        throw new Unverifiable("population arity differs: page " + tab.columns().size()
                                + " vs population " + pop.columns().size(), null);
                    }
                    List<Cells> population = new ArrayList<>();
                    for (Row r : pop.rows()) {
                        String[] cells = new String[r.values().size()];
                        for (int i = 0; i < r.values().size(); i++) {
                            cells[i] = ours(r.values().get(i), pop.columns().get(i).pureType(), goldenJdbc[i], held, i);
                        }
                        population.add(new Cells(cells));
                    }
                    l9Shape("tab", facts.ordered(), keyIdx, mine, population);
                    return pageMembership(theirs, mine, population);
                }
                if (facts.ordered() && keyIdx != null) {
                    return orderedVerdict(theirs, mine, theirKeys,
                            mineKeys);
                }
                if (facts.ordered()) {
                    // the keys unmappable: the two sides IN SEQUENCE (the user, 2026-11-20 ~13:10) -- equal rows in
                    // equal order prove the orders agree, a tie's included; a difference FAILS BY NAME (part 5, above)
                    if (theirs.equals(mine)) {
                        ord(ORDERED_IN_SEQUENCE);
                        return null;
                    }
                    ordFallback();
                    return unmappableOrder(theirs, mine);
                } else {
                    // F2.4 / §7: an UNORDERED query's rows compare as a
                    // multiset — tagged by the CHAIN, pinned as an exact
                    // register by the harness
                    ord("unordered-chain");
                }
                Collections.sort(theirs);
                Collections.sort(mine);
                if (theirs.equals(mine) || residuePaired(theirs, mine)) {
                    return null;
                }
                return divergence(theirs, mine);
    }

    /** A referee ROW: its normalized cells, compared cell by cell — never a
     * joined text (audit §4y: a '|' inside a cell no longer garbles a
     * compare; the ordering is lexicographic by cell for the multiset
     * verdicts). {@link #toString()} spells the diagnostic form. */
    record Cells(List<String> cells) implements Comparable<Cells> {
        Cells(String... cells) {
            this(List.of(cells));
        }

        Cells {
            cells = List.copyOf(cells);
        }

        @Override
        public int compareTo(Cells o) {
            int n = Math.min(cells.size(), o.cells.size());
            for (int i = 0; i < n; i++) {
                int c = cells.get(i).compareTo(o.cells.get(i));
                if (c != 0) {
                    return c;
                }
            }
            return Integer.compare(cells.size(), o.cells.size());
        }

        @Override
        public String toString() {
            return String.join("|", cells);
        }
    }

    /** THE ONE FLOAT LENIENCY, pairwise (2026-09-20): two equal-sized row
     * lists match when every row left over after exact matching pairs with a
     * leftover of the other side cell for cell ({@link #unpaired}). */
    static boolean residuePaired(List<Cells> golden, List<Cells> ours) {
        return golden.size() == ours.size() && unpaired(golden, ours).isEmpty();
    }

    /** The golden rows with NO partner in {@code ours} (a multiset): exact
     * matching first, then each leftover golden row against the leftover
     * rows of {@code ours} cell for cell — a cell equal as text, or two
     * decimal-point numbers within the judges' 2-ULP rule. Counted as
     * {@code float-2ulp} when the pairing decided. */
    private static List<Cells> unpaired(List<Cells> golden, List<Cells> ours) {
        java.util.Map<Cells, Integer> pool = new java.util.HashMap<>();
        for (Cells row : ours) {
            pool.merge(row, 1, Integer::sum);
        }
        List<Cells> leftGolden = new ArrayList<>();
        for (Cells g : golden) {
            Integer n = pool.get(g);
            if (n == null || n == 0) {
                leftGolden.add(g);
            } else {
                pool.put(g, n - 1);
            }
        }
        if (leftGolden.isEmpty()) {
            return leftGolden;
        }
        List<Cells> leftOurs = new ArrayList<>();
        for (var e : pool.entrySet()) {
            for (int i = 0; i < e.getValue(); i++) {
                leftOurs.add(e.getKey());
            }
        }
        List<Cells> missing = new ArrayList<>();
        boolean paired = false;
        List<Cells> leftGoldenAll = new ArrayList<>(leftGolden);
        for (Cells g : leftGolden) {
            int hit = -1;
            for (int i = 0; i < leftOurs.size() && hit < 0; i++) {
                if (rowEquals2Ulp(g, leftOurs.get(i))) {
                    hit = i;
                }
            }
            if (hit < 0) {
                missing.add(g);
            } else {
                leftOurs.remove(hit);
                paired = true;
            }
        }
        if (paired && missing.isEmpty()) {
            leniency("float-2ulp");
            if (!lenient("L2")) {
                return leftGoldenAll;
            }
        }
        return missing;
    }

    private static boolean rowEquals2Ulp(Cells a, Cells b) {
        List<String> x = a.cells();
        List<String> y = b.cells();
        if (x.size() != y.size()) {
            return false;
        }
        for (int i = 0; i < x.size(); i++) {
            if (!cellEquals2Ulp(x.get(i), y.get(i))) {
                return false;
            }
        }
        return true;
    }

    /** Two cells: equal as text, or two number spellings within 2 ULP of
     * each other when at least one is a decimal-point (floating) spelling.
     * Two INTEGRAL spellings compare as text only — the epoch-millis
     * lesson. One integral spelling beside a floating one is a double
     * whose {@link #norm} stripped its zero scale (H2's cbrt(27) = 3.0
     * prints {@code 3}; x86_64 libm answers {@code 3.0000000000000004}, one
     * ULP away — the Linux CI catch of 2026-09-20). */
    static boolean cellEquals2Ulp(String a, String b) {
        if (a.equals(b)) {
            return true;
        }
        if (a.indexOf('.') < 0 && b.indexOf('.') < 0) {
            return false;
        }
        try {
            // the ONE home of the rule (Equality, §5a)
            return com.legend.compat.CompiledPureHostForms.withinUlps(Double.parseDouble(a), Double.parseDouble(b));
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /** Resolve the {@link #SORT_KEYS} names to indexes in
     * {@code columnNames} (exact match first, case-insensitive
     * fallback — TDS labels vs mapped-property spellings). NULL = the
     * §7 strict path has no tie boundaries here — underivable keys
     * (computed sort expressions) or keys the compared output does not
     * carry (sort-then-rename, non-projected keys). The compare then
     * holds the two sides IN SEQUENCE, a difference failing by name
     * (part 5 of the honest-verdicts build, 2026-12-05: until then the
     * multiset verdict, counted under LL_ORD_COUNT). */
    private static int @com.legend.base.Nullable [] sortKeyIndexes(
            List<String> columnNames, @com.legend.base.Nullable List<String> keys) {
        if (keys == null) {
            return null;
        }
        int[] idx = new int[keys.size()];
        for (int k = 0; k < keys.size(); k++) {
            int at = columnNames.indexOf(keys.get(k));
            if (at < 0) {
                for (int i = 0; i < columnNames.size(); i++) {
                    if (columnNames.get(i).equalsIgnoreCase(keys.get(k))) {
                        at = i;
                        break;
                    }
                }
            }
            if (at < 0) {
                return null;
            }
            idx[k] = at;
        }
        return idx;
    }

    /** An ORDERED query whose sort keys the compared output does not carry, verified IN SEQUENCE: both sides' rows
     *  equal in order (2026-11-20, the user's "Yes need to do result order next": until then every such query rode the
     *  multiset verdict, counted as {@code ordered-keys-unmappable}). Printed by the harness, not pinned: the pinned
     *  residue is the queries whose sequences differ. */
    static final String ORDERED_IN_SEQUENCE = "ordered-in-sequence";

    /** The counted §7 residue: an ORDERED query whose strict compare
     * had no usable tie boundaries, and whose two sides differ in
     * sequence (a tie's order or a wrong one, which no key here tells
     * apart): it fails by name since part 5 of the honest-verdicts build
     * ({@link #unmappableOrder}), counted still. */
    private static void ordFallback() {
        ord("ordered-keys-unmappable");
    }

    /** An ORDERED chain whose sort keys the compared output does not carry, the two sides different in sequence: a
     *  divergence by name (the honest-verdicts build's part 5, 2026-12-05), never the multiset compare it rode until
     *  then -- no key here tells a tie's order from a wrong one, and the referee does not guess which. */
    private static String unmappableOrder(List<Cells> theirs, List<Cells> mine) {
        return "ordered chain whose sort keys our rows do not carry, and the two sides differ in sequence (no key tells"
                + " a tie's order from a wrong one): " + divergence(theirs, mine);
    }

    private static Cells keyTuple(String[] cells, int[] keyIdx) {
        String[] k = new String[keyIdx.length];
        for (int j = 0; j < keyIdx.length; j++) {
            k[j] = cells[keyIdx[j]];
        }
        return new Cells(k);
    }

    /** The §7 IN-ORDER verdict with TIE GROUPS: both sides' sort-key
     * sequences must agree POSITIONALLY (order is contract); full rows
     * compare as multisets WITHIN each maximal run of equal
     * consecutive keys (rows tied on the sort key have no defined
     * relative order on either backend —
     * testSortByLambdaMultiple's two Johns). */
    private static @com.legend.base.Nullable String orderedVerdict(
            List<Cells> theirs, List<Cells> mine,
            List<Cells> theirKeys, List<Cells> mineKeys) {
        if (theirs.size() != mine.size()
                || !theirKeys.equals(mineKeys)) {
            return divergence(theirs, mine);
        }
        int i = 0;
        while (i < theirs.size()) {
            int j = i + 1;
            while (j < theirKeys.size()
                    && theirKeys.get(j).equals(theirKeys.get(i))) {
                j++;
            }
            List<Cells> a = new ArrayList<>(theirs.subList(i, j));
            List<Cells> b = new ArrayList<>(mine.subList(i, j));
            Collections.sort(a);
            Collections.sort(b);
            if (!a.equals(b) && !residuePaired(a, b)) {
                return divergence(theirs, mine);
            }
            i = j;
        }
        return null;
    }

    /** A graph frame's objects, flattened one level ({@code keys} collects
     * every property name); nesting is a counted decline. */
    private static List<java.util.Map<String, Object>> flatObjects(
            TypedSide.Graph g, java.util.TreeSet<String> keys) {
        Object parsed = com.legend.sql.Json.parse(g.json());
        if (!(parsed instanceof List<?> arr)) {
            throw new Unverifiable("graph frame is not a json array", null);
        }
        List<java.util.Map<String, Object>> objs = new ArrayList<>();
        for (Object o : arr) {
            if (!(o instanceof java.util.Map<?, ?> m)) {
                throw new Unverifiable("graph nesting in result frame", null);
            }
            java.util.Map<String, Object> flat = new java.util.LinkedHashMap<>();
            for (var e : m.entrySet()) {
                if (e.getValue() instanceof java.util.Map
                        || e.getValue() instanceof List) {
                    throw new Unverifiable("graph nesting in result frame", null);
                }
                flat.put((String) e.getKey(), e.getValue());
                keys.add((String) e.getKey());
            }
            objs.add(flat);
        }
        return objs;
    }

    /** One object's cells over the shared key order, {@link #norm}-spelled;
     * temporal keys decode the json carrier's ISO text first. */
    private static String[] graphCells(java.util.Map<String, Object> obj,
            List<String> sorted, java.util.Set<String> temporal) {
        String[] cells = new String[sorted.size()];
        int ci = 0;
        for (String k : sorted) {
            Object v = obj.get(k);
            if (v instanceof String s && temporal.contains(k)) {
                // type-driven temporal decode (golden JDBC type): the json
                // carrier spells the engine convention — ISO text, 'T'
                // separator, 9-digit nanos
                try {
                    v = s.contains("T")
                            ? java.time.LocalDateTime.parse(s)
                            : (Object) java.time.LocalDate.parse(s);
                } catch (java.time.format.DateTimeParseException x) {
                    // unexpected spelling: compare raw, loudly
                }
            }
            cells[ci++] = norm(v);
        }
        return cells;
    }

    /** The PAGE-MEMBERSHIP verdict (batch 0.5b): the golden page and our
     * page have the same size, and every golden row is a member of OUR
     * unpaged population (as a multiset — a duplicated row needs a
     * duplicate). The golden page is spelled by {@link #norm}; our page and
     * our population by {@link #ours}, each cell in the kind our plan
     * declares for its column (one kind a column across both; the
     * confirming audit's S5, 2026-12-05). Counted on the verdict roster as
     * its own kind. */
    /** ROUND 2: a page's shape: over an unsorted chain, over unmappable keys, or sorted with/without a tie at its
     *  boundary (the page's last key shared by a population row the page leaves out) */
    private static void l9Shape(String path, boolean ordered, int @com.legend.base.Nullable [] keyIdx, List<Cells> page,
            List<Cells> population) {
        String shape;
        if (!ordered) {
            shape = "unsorted-chain";
        } else if (keyIdx == null) {
            shape = "sorted-keys-unmappable";
        } else if (page.isEmpty()) {
            shape = "sorted-empty-page";
        } else {
            Cells last = keyTuple(page.get(page.size() - 1).cells().toArray(new String[0]), keyIdx);
            long inPage = page.stream().filter(r -> keyTuple(r.cells().toArray(new String[0]), keyIdx).equals(last))
                    .count();
            long inPop = population.stream()
                    .filter(r -> keyTuple(r.cells().toArray(new String[0]), keyIdx).equals(last)).count();
            java.util.Set<Cells> seen = new java.util.HashSet<>();
            boolean anyTie = population.stream().anyMatch(r -> !seen.add(keyTuple(r.cells().toArray(new String[0]),
                    keyIdx)));
            shape = inPop > inPage ? "sorted-tie-at-boundary" : anyTie ? "sorted-ties-inside" : "sorted-no-ties";
        }
        spike("L9-shape " + shape + " " + path + " page=" + page.size() + " pop=" + population.size());
    }

    private static @com.legend.base.Nullable String pageMembership(List<Cells> theirs,
            List<Cells> mine, List<Cells> population) {
        if (theirs.size() != mine.size()) {
            return "page-membership divergence: golden page has " + theirs.size()
                    + " row(s), ours " + mine.size();
        }
        // every golden page row a member of our unpaged population (a
        // multiset — a duplicated row needs a duplicate), the 2-ULP pairing
        // over the leftovers
        List<Cells> missing = unpaired(theirs, population);
        if (!missing.isEmpty()) {
            return "page-membership divergence: golden page row(s) not in our"
                    + " unpaged population (" + population.size() + " rows): "
                    + head(missing);
        }
        verdict("page-membership"); spike("decided L9");
        return null;
    }

    /** The one divergence tail (both compare paths). The old
     * "row-cardinality skew" decline that lived here was ADJUDICATED
     * and burned (SQLTEXT charter §6.1, 2026-09-01): our lowering
     * introduces zero uncommanded dedup — the engine's extra rows are
     * its one-object-per-row algebra (RelationalResult.java, zero
     * distinct/dedup/pk sites) fanning out over unfiltered join legs,
     * unpinned by its own asserts. Instance frames now resolve it via
     * the graph compare's EXTENT_SUBSET pk-collapse (a real row
     * verdict); everywhere else — value/tabular frames, where pure
     * semantics PRESERVES duplicates — a duplication difference is a
     * REAL divergence and fails loudly. */
    private static String divergence(List<Cells> theirs,
            List<Cells> mine) {
        return "h2-advisory divergence: golden SQL on H2 gave "
                + theirs.size() + " row(s), our pipeline gave "
                + mine.size() + " row(s); " + diffRows(theirs, mine);
    }

    /** The first 5 rows, readable; where there are more, their count and a digest of EVERY row beside them, so a pin
     *  of the message holds the whole list, in any order (the audit's S4, 2026-12-05: a pin of the head alone held 5 of
     *  7 rows). The digest is the sum of the rows' own SHA-256s, modulo 2^256: the same rows in any order give the same
     *  sum, a row twice is counted twice, and nothing is reordered. */
    static String head(List<Cells> rows) {
        String shown = rows.subList(0, Math.min(rows.size(), 5)).toString();
        if (rows.size() <= 5) {
            return shown;
        }
        java.math.BigInteger sum = java.math.BigInteger.ZERO;
        try {
            for (Cells r : rows) {
                byte[] d = java.security.MessageDigest.getInstance("SHA-256")
                        .digest(r.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                sum = sum.add(new java.math.BigInteger(1, d));
            }
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is a JDK algorithm", e);
        }
        String hex = sum.mod(java.math.BigInteger.ONE.shiftLeft(256)).toString(16);
        return shown + " (and " + (rows.size() - 5) + " more; all " + rows.size() + " rows' sha256 sum "
                + hex.substring(0, Math.min(16, hex.length())) + ")";
    }

    /** The DIFFERING rows (multiset difference, both directions, 5 max
     * each) — a divergence whose first rows agree used to truncate to
     * two identical-looking heads. */
    private static String diffRows(List<Cells> theirs, List<Cells> mine) {
        List<Cells> onlyTheirs = new ArrayList<>(theirs);
        for (Cells m : mine) {
            onlyTheirs.remove(m);
        }
        List<Cells> onlyMine = new ArrayList<>(mine);
        for (Cells t : theirs) {
            onlyMine.remove(t);
        }
        return "golden-only " + head(onlyTheirs)
                + ", ours-only " + head(onlyMine);
    }

    /** The raw-source -> enum-name decode from {@code mappingFqn}'s
     * EnumerationMapping for {@code enumFqn}; null when underivable —
     * a cross-enum source value keeps the WHOLE map underivable (a
     * partial map would half-decode). */
    static java.util.@com.legend.base.Nullable Map<String, String> decodeOf(
            com.legend.compiler.element.ModelContext ctx, String mappingFqn,
            String enumFqn) {
        var em = com.legend.plan.EnumMappings.of(ctx, mappingFqn,
                enumFqn);
        if (em == null) {
            // NO enumeration mapping anywhere in the mapping (nor its
            // includes): real pure decodes the source value BY NAME — the
            // raw column value IS the enum name (a derived enum column
            // such as dayOfWeek() likewise). The decode is the identity
            // over the enum's values; an unknown enum keeps the decline.
            var en = ctx.findEnum(enumFqn).orElse(null);
            if (en == null) {
                return null;
            }
            var id = new java.util.LinkedHashMap<String, String>();
            for (String v : en.values()) {
                id.put(v, v);
            }
            return id;
        }
        var dec = new java.util.LinkedHashMap<String, String>();
        for (var vm : em.valueMappings()) {
            for (var sv : vm.sourceValues()) {
                switch (sv) {
                    case com.legend.model.EnumerationMapping.SourceValue
                            .StringValue s ->
                            dec.put(s.value(), vm.enumValue());
                    case com.legend.model.EnumerationMapping.SourceValue
                            .IntegerValue n ->
                            dec.put(String.valueOf(n.value()),
                                    vm.enumValue());
                    case com.legend.model.EnumerationMapping.SourceValue
                            .EnumRef ignored -> {
                        return null;
                    }
                }
            }
        }
        return dec;
    }

    /** One normalization for BOTH sides: JDBC drivers disagree on exact
     * numeric/temporal classes; the database-level VALUE is the
     * contract. */

    /** The shared TDG row referee tail: header (projection) equality,
     * then ORDER-INSENSITIVE row equality under the cell canon. */
    static @com.legend.base.Nullable String multisetCompare(
            List<Cells> golden, List<Cells> ourRows) {
        Cells gCols = golden.get(0);
        Cells oCols = ourRows.get(0);
        if (!gCols.equals(oCols)) {
            // DIFFERENT projections for the same step — a DEMAND
            // divergence, not a row divergence: named residue
            throw new Unverifiable("projection differs: golden "
                    + gCols + " vs ours " + oCols, null);
        }
        List<Cells> g = new java.util.ArrayList<>(golden);
        List<Cells> o = new java.util.ArrayList<>(ourRows);
        java.util.Collections.sort(g);
        java.util.Collections.sort(o);
        return g.equals(o) || residuePaired(g, o) ? null
                : "tdg-replay: golden rows " + (golden.size() - 1)
                        + " vs ours " + (ourRows.size() - 1)
                        + " — first diff at " + firstDiff(g, o);
    }

    /** A chained fetch's LIVE-SESSION transcript rows (the generator's
     * per-fetch capture) rendered in the {@link #rawRows} shape — same
     * header row, same name-sorted columns, same cell canon — so both
     * referee sides speak one spelling. */
    public static List<Cells> transcriptRows(List<String> cols,
            List<List<Object>> rows) {
        int n = cols.size();
        String[] names = new String[n];
        for (int i = 0; i < n; i++) {
            names[i] = cols.get(i).toLowerCase(java.util.Locale.ROOT);
        }
        Integer[] order = nameOrder(names);
        List<Cells> out = new java.util.ArrayList<>(rows.size() + 1);
        out.add(header(names, order));
        for (List<Object> row : rows) {
            String[] cells = new String[n];
            for (int k = 0; k < n; k++) {
                int i = order[k];
                cells[k] = names[i] + '=' + norm(row.get(i));
            }
            out.add(new Cells(cells));
        }
        return out;
    }

    /** The {@code <cols>} header row: the name-sorted column names. */
    private static Cells header(String[] names, Integer[] order) {
        String[] hdr = new String[names.length + 1];
        hdr[0] = "<cols>";
        for (int k = 0; k < names.length; k++) {
            hdr[k + 1] = names[order[k]];
        }
        return new Cells(hdr);
    }


    /** The ONE column-ordering policy for the TDG row referee (rawRows
     * and transcriptRows both render through it — two-sided by
     * construction): indices sorted by lowercased column NAME. */
    private static Integer[] nameOrder(String[] names) {
        Integer[] order = new Integer[names.length];
        for (int i = 0; i < names.length; i++) {
            order[i] = i;
        }
        java.util.Arrays.sort(order,
                java.util.Comparator.comparing(i -> names[i]));
        return order;
    }

    /** Rows as NAME-SORTED {@code col=val|...} strings plus one
     * {@code <cols>} header row — column ORDER is not a fetch contract,
     * column IDENTITY is (a projection mismatch compares as unequal
     * header rows, never a garbled cell compare). */
    static List<Cells> rawRows(Statement st, String sql, com.legend.exec.StatementOrigin origin)
            throws SQLException {
        List<Cells> out = new java.util.ArrayList<>();
        com.legend.exec.StatementOrigin.count(origin);
        try (ResultSet rs = st.executeQuery(sql)) {
            var md = rs.getMetaData();
            int n = md.getColumnCount();
            String[] names = new String[n];
            for (int i = 0; i < n; i++) {
                names[i] = md.getColumnLabel(i + 1).toLowerCase(java.util.Locale.ROOT);
            }
            Integer[] order = nameOrder(names);
            out.add(header(names, order));
            while (rs.next()) {
                String[] cells = new String[n];
                for (int k = 0; k < n; k++) {
                    int i = order[k];
                    cells[k] = names[i] + '=' + norm(rs.getObject(i + 1));
                }
                out.add(new Cells(cells));
            }
        }
        return out;
    }

    private static String firstDiff(List<Cells> g, List<Cells> o) {
        int n = Math.min(g.size(), o.size());
        for (int i = 0; i < n; i++) {
            if (!g.get(i).equals(o.get(i))) {
                return "[" + g.get(i) + "] vs [" + o.get(i) + "]";
            }
        }
        return g.size() > n ? "golden extra [" + g.get(n) + "]"
                : o.size() > n ? "ours extra [" + o.get(n) + "]" : "?";
    }

    static String norm(Object v) {
        if (v == null) {
            return "<null>";
        }
        if (v instanceof Boolean b) {
            return b.toString();
        }
        if (v instanceof Number) {
            try {
                BigDecimal d = new BigDecimal(v.toString());
                // INTEGRAL values compare EXACTLY — the old blanket
                // MathContext(10) made two epoch-millis differing in the
                // last 3 digits compare EQUAL (H2_BACKEND.md §12 step 3:
                // a silent false PASS on BOTH sides of the referee).
                if (d.stripTrailingZeros().scale() <= 0) {
                    return d.stripTrailingZeros().toPlainString();
                }
                // FLOATING values spell EXACTLY; the ONE float leniency is
                // the judges' own 2-ULP rule, applied pairwise to residual
                // rows (residuePaired) — never a digit count (the ten-digit
                // normalization deleted 2026-09-20, docs/DATABASE_MODE_HOMEWORK
                // §4y: it hid H2's DECFLOAT arithmetic from the referee)
                return d.stripTrailingZeros().toPlainString();
            } catch (NumberFormatException e) {
                return v.toString();
            }
        }
        // temporal CARRIERS canonicalize before any toString — the
        // Executor hands PureDateLiteral (THE wire temporal) while the
        // H2 replay side reads raw Timestamps. DERIVED (V10a): BOTH
        // sides of this seam are DB reads, and the engine convention
        // (fromSQLTimestamp %09d) makes every DB temporal a full
        // nine-digit value — component equality of two DB reads IS
        // instant equality, so the instant-level funnel here is the
        // engine's own semantics for this seam, not a leniency.
        if (v instanceof com.legend.values.PureDateLiteral pd) {
            if (pd.precision().atLeast(
                    com.legend.values.PureDateLiteral.Precision.HOUR)) {
                v = pd.toInstantFloor();
            } else {
                return pd.canonicalText();
            }
        }
        if (v instanceof java.sql.Timestamp ts) {
            v = ts.toLocalDateTime();
        }
        if (v instanceof java.time.LocalDateTime ldt) {
            String s = ldt.toLocalDate() + " "
                    + String.format(java.util.Locale.ROOT, "%02d:%02d:%02d",
                            ldt.getHour(), ldt.getMinute(),
                            ldt.getSecond());
            // MICROSECOND floor, same class as the float 10-digit rule
            // above: DuckDB TIMESTAMP is microsecond BY STORAGE while H2
            // holds nanos — digits 7-9 of an H2 golden cell cannot exist
            // on our side of the referee (witness: testLessThan seed
            // '15:22:23.123456789' vs our read '…123456'). Divergence at
            // micro or coarser still fails. A rule of the referee's
            // comparison, not one lane's database (2026-10-17, the dialect
            // program's Phase 6): it fires on the H2 lane too, where both
            // sides are H2 (7 tests on each lane, MinimalCorpusTest's
            // leniency ceilings), so a per-database precision would
            // change H2's verdicts.
            int nano = ldt.getNano() / 1000 * 1000;
            if (nano != ldt.getNano()) {
                leniency("micro-floor");
                String side = StackWalker.getInstance().walk(fr -> fr.map(StackWalker.StackFrame::getMethodName)
                        .filter(m -> m.equals("ours") || m.equals("graphCells") || m.equals("goldenRowsCompare")
                                || m.equals("goldenGraphCompare") || m.equals("verifyNorm"))
                        .findFirst().orElse("other"));
                spike("L3-side " + side + " " + ldt);
                if (!lenient("L3")) {
                    nano = ldt.getNano();
                }
            }
            if (nano != 0) {
                s += ("." + String.valueOf(1_000_000_000L + nano)
                        .substring(1)).replaceAll("0+$", "");
            }
            return s;
        }
        String s = v.toString();
        // timestamp spellings: trim trailing fractional zeros and the
        // bare '.0' second fraction ('2015-08-26 00:00:00.0' ==
        // '2015-08-26 00:00:00')
        if (s.matches("\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}\\.\\d+")) {
            // only the FRACTION loses its trailing zeros (and a bare '.'):
            // the old `\.?0+$` also ate the seconds of a fraction-less
            // '…00:00:10' → '…00:00:1' (audit referee.md §3)
            s = s.replaceAll("0+$", "").replaceAll("\\.$", "");
        }
        return s;
    }
}
