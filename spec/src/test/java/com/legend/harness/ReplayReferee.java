// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.harness;

import com.legend.testexecutionplan.TypedSide;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/**
 * THE REPLAY REFEREE (SQLTEXT_ROW_VERDICT_CHARTER §8 slice 1): the ONE
 * named harness service owning the referee SESSION machinery — the
 * family-mirror lifecycle, the seed-ledger application (incremental
 * cursor + poison), the fresh-replay fallback — and the verify
 * entry points that orchestrate golden-SQL row verification over it.
 * Before this class the machinery was statics spread across
 * Runner/RefereeVerify with the mirror-or-fresh session acquisition
 * duplicated four times. {@link RefereeVerify} keeps COMPARISON POLICY
 * only (the §6 normalization inventory, the census instruments).
 *
 * <p>Also the harness's implementation of the platform SPI
 * {@link com.legend.compat.SqlReplayReferee} ({@code INSTANCE}),
 * registered per run beside the AssertListener; the platform's
 * verdict arms (charter §8 slice 3) read it off ExecEnv.
 */
public final class ReplayReferee implements com.legend.compat.SqlReplayReferee {
    /** Row-verdict outcomes by SPI entry — DISPLAY only (the harness prints it). */
    public static final java.util.concurrent.ConcurrentHashMap<String,
            java.util.concurrent.atomic.LongAdder> OUTCOMES = new java.util.concurrent.ConcurrentHashMap<>();

    /** The raw-SQL ledger of the execution this referee serves (Phase 2b):
     * the harness creates it per test, hands it to the executor through
     * {@code ExecuteOptions}, and to this referee — the seeds the goldens
     * replay over. One referee per test; the mirror stays run-wide. */
    private final com.legend.compat.RawLedger.Recorder recorder;

    public ReplayReferee(com.legend.compat.RawLedger.Recorder recorder) {
        this.recorder = recorder;
    }

    private static final java.util.concurrent.atomic.AtomicInteger COUNTER =
            new java.util.concurrent.atomic.AtomicInteger();

    // =================================================================
    // INCREMENTAL FAMILY MIRROR (task #112 follow-up): the corpus runner
    // keeps ONE live H2 per family session and verification applies
    // only the ledger statements not yet mirrored — the fresh-replay
    // path re-ran the family's WHOLE history per verification (O(n^2)).
    // A statement H2 rejects POISONS the mirror for the rest of the
    // family: under fresh replay every later test re-hit the same
    // statement in its ledger prefix, so the decline set is identical.
    // =================================================================
    private static final class MirrorState {
        final Connection conn;
        int applied;
        @com.legend.base.Nullable String poison;
        boolean suspended;

        MirrorState(Connection conn) {
            this.conn = conn;
        }
    }

    private static @com.legend.base.Nullable MirrorState MIRROR;

    /** Install the family session's live mirror (runner-owned): a referee session
     * ({@code com.legend.testbackend.RefereeBackend.instance().openReferee}), so it carries the engine's
     * extension functions, as every replay does (F6.7: the incremental mirror is the
     * DEFAULT path for corpus sweeps, and golden SQL calling the engine's
     * extension functions once declined verification on it). */
    public static void mirrorBegin(Connection mirror) {
        MIRROR = new MirrorState(mirror);
    }

    /** Detach the mirror (the runner closes the connection). */
    public static void mirrorEnd() {
        MIRROR = null;
    }

    /** A PRIVATE-session test's recording is not the family ledger —
     * its verification must use the fresh-replay path. */
    public static void mirrorSuspend(boolean suspended) {
        if (MIRROR != null) {
            MIRROR.suspended = suspended;
        }
    }

    // =================================================================
    // THE ATOMIC-ATTEMPT PROTOCOL (effectful cutover): one owner for
    // "execute an effect-bearing body against the family-session WORLD
    // — session connection + seed ledger + mirror — atomically". The
    // txn is CALLER policy on a connection the harness owns (the
    // platform stays policy-free: it executes on the connection state
    // it is handed). Today's caller is WholeTestFlip; at cutover the
    // call site moves to the runner and these verbs move with it —
    // the protocol survives as failure hygiene for the shared family
    // session either way.
    // =================================================================

    /** Open the attempt: transaction on, world position marked. */
    public com.legend.compat.RawLedger.Recorder.Mark
            beginAttempt(Connection conn) throws SQLException {
        conn.setAutoCommit(false);
        ATTEMPT_GOLDENS.clear();
        ATTEMPT_SQL_GOLDENS.clear();
        return recorder.mark();
    }

    private static String flat(String sql) {
        return sql.replace("\n", "").replace("\t", "");
    }

    /** The attempt's generator-fetch goldens by hop index (the walk's
     * TDG_GOLDENS, attempt-scoped): a chained hop's ancestor temps
     * materialize from these. Cleared per attempt. */
    private static final java.util.Map<Integer, String> ATTEMPT_GOLDENS =
            new java.util.HashMap<>();

    /** Commit the attempt: the world advances (ledger entries stand,
     * mirror cursor position stays honest — it applied real state). */
    public static void commitAttempt(Connection conn) throws SQLException {
        conn.commit();
        conn.setAutoCommit(true);
    }

    /** Roll the WORLD back to the mark — the one invariant of the
     * failure path: session transaction rolled back, ledger truncated
     * to the mark (unrecordLast, range edition), and a mirror whose
     * cursor ran ahead mid-body DETACHED (H2 cannot roll back; the
     * family's remaining verifies ride the fresh-replay path over the
     * truncated ledger — correct, slower, failure-path only; the
     * runner still owns and closes the connection). Returns true when
     * a detach happened (the caller censuses it). Throws when the
     * session rollback itself fails — world state unknown, the caller
     * must stay LOUD. */
    public boolean rollbackAttempt(Connection conn,
            com.legend.compat.RawLedger.Recorder.Mark mark)
            throws SQLException {
        conn.rollback();
        conn.setAutoCommit(true);
        recorder.truncateTo(mark);
        MirrorState mirror = MIRROR;
        // the mirror's cursor and the mark are both in SEED space (batch 132)
        if (mirror != null && mirror.applied > mark.seeds()) {
            MIRROR = null;
            return true;
        }
        return false;
    }

    /** Work to run on a seeded referee {@link Statement}. */
    interface Work<T> {
        T run(Statement st) throws SQLException;
    }

    /** A session policy: the fresh in-memory database name and the
     * FAILURE SPELLINGS — decline reasons are census keys, preserved
     * verbatim from the four pre-extraction sites. A null
     * {@code seedFailPrefix} lets a fresh-path seed failure ride the
     * outer {@code freshFailPrefix} catch (the TDG spelling). */
    record Session(String freshDbName,
            @com.legend.base.Nullable String seedFailPrefix,
            String mirrorFailPrefix, String freshFailPrefix) {
    }

    static final Session VERIFY_SESSION = new Session(
            "advisory", "seed replay: ", "h2 connection: ",
            "h2 connection: ");

    static final Session TDG_SESSION = new Session(
            "tdgreplay", null, "golden replay: ", "golden fresh replay: ");

    /**
     * THE ONE oracle-session acquisition (previously duplicated across
     * verify/freshVerify/tdgSqlReplay/tdgChainedReplay): a live family
     * mirror (not suspended) gets the INCREMENTAL ledger replay and
     * poison discipline; otherwise a fresh in-memory H2 replays the
     * full recorded history (extensions + seeds). {@code work} runs on
     * the seeded statement either way.
     */
    static <T> T onReferee(java.util.@com.legend.base.Nullable List<com.legend.compat.RawLedger.Raw> seeds,
            Session session, Work<T> work) {
        MirrorState mirror = MIRROR;
        if (mirror != null && !mirror.suspended) {
            if (mirror.poison != null) {
                throw new RefereeVerify.Unverifiable(mirror.poison, null, true);
            }
            try (Statement st = mirror.conn.createStatement()) {
                applyPendingSeeds(mirror, st, seeds);
                return work.run(st);
            } catch (SQLException e) {
                throw new RefereeVerify.Unverifiable(session.mirrorFailPrefix()
                        + e.getMessage(), e);
            }
        }
        int id = COUNTER.getAndIncrement();
        try (Connection referee = com.legend.testbackend.RefereeBackend.instance()
                        .openReferee(session.freshDbName() + id);
                Statement st = referee.createStatement()) {
            for (com.legend.compat.RawLedger.Raw seed : seeds == null ? List.<com.legend.compat.RawLedger.Raw>of() : seeds) {
                if (session.seedFailPrefix() == null) {
                    replay(st, seed);
                } else {
                    try {
                        replay(st, seed);
                    } catch (SQLException e) {
                        throw new RefereeVerify.Unverifiable(
                                session.seedFailPrefix()
                                        + e.getMessage(), e, true);
                    }
                }
            }
            return work.run(st);
        } catch (SQLException e) {
            throw new RefereeVerify.Unverifiable(session.freshFailPrefix()
                    + e.getMessage(), e);
        }
    }

    /** The mirror's incremental seed replay (verify + the TDG replay
     * share it — never a twin). */
    private static void applyPendingSeeds(MirrorState mirror, Statement st,
            java.util.@com.legend.base.Nullable List<com.legend.compat.RawLedger.Raw> seeds) {
        List<com.legend.compat.RawLedger.Raw> ledger = seeds == null ? List.of() : seeds;
        while (mirror.applied < ledger.size()) {
            try {
                replay(st, ledger.get(mirror.applied));
            } catch (SQLException e) {
                mirror.poison = "seed replay: " + e.getMessage();
                throw new RefereeVerify.Unverifiable(mirror.poison, e, true);
            }
            mirror.applied++;
        }
    }

    /**
     * One ledger entry replayed on the referee: a statement's text (each
     * of its statements, split where a line ends in {@code ;}), or a
     * FILE'S LOAD (B2b, 2026-11-11): the file's verified bytes written to
     * a copy of the referee's own, its statements sent with each {@code ?}
     * the copy's path (H2's {@code CSVREAD} reads it, as the plan's own
     * database read its copy), the undo run on every exit, the copy
     * deleted. No Java reads the file's cells.
     */
    private static void replay(Statement st, com.legend.compat.RawLedger.Raw seed) throws SQLException {
        com.legend.compat.RawLedger.FileRead read = seed.read();
        if (read == null) {
            for (String one : seed.sql().split(";\\s*\n|;\\s*$")) {
                if (one.isBlank()) {
                    continue;
                }
                com.legend.exec.StatementOrigin.count(RefereeVerify.MIRROR_SEED);
                st.execute(one);
            }
            return;
        }
        java.nio.file.Path copy;
        try {
            copy = java.nio.file.Files.createTempFile("legend-referee-", ".csv");
            java.nio.file.Files.write(copy, read.bytes());
        } catch (java.io.IOException e) {
            throw new SQLException("the referee's copy of a file: " + e.getMessage(), e);
        }
        try {
            try {
                for (String one : read.statements()) {
                    com.legend.exec.StatementOrigin.count(RefereeVerify.MIRROR_SEED);
                    try (java.sql.PreparedStatement ps = st.getConnection().prepareStatement(one)) {
                        if (ps.getParameterMetaData().getParameterCount() == 1) {
                            ps.setString(1, copy.toString());
                        }
                        ps.execute();
                    }
                }
            } finally {
                for (String undo : read.after()) {
                    com.legend.exec.StatementOrigin.count(RefereeVerify.MIRROR_SEED);
                    st.execute(undo);
                }
            }
        } finally {
            try {
                java.nio.file.Files.deleteIfExists(copy);
            } catch (java.io.IOException e) {
                throw new SQLException("the referee's copy of a file, not deleted: " + e.getMessage(), e);
            }
        }
    }

    // =================================================================
    // VERIFY ENTRY POINTS (moved from RefereeVerify; comparison policy —
    // compareFrame and the §6 inventory — stays there)
    // =================================================================

    public static @com.legend.base.Nullable String verify(
            java.util.@com.legend.base.Nullable List<com.legend.compat.RawLedger.Raw> seeds,
            java.util.@com.legend.base.Nullable List<String> extraSeeds,
            String goldenSql,
            TypedSide ours,
            java.util.Map<Integer, java.util.Map<String, String>> enumDecode,
            java.util.Set<Integer> enumColumns,
            java.util.function.Function<String, java.util.Map<String, String>> graphEnumProp,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts) {
        if (!RefereeVerify.ready()) {
            throw new RefereeVerify.Unverifiable("h2 driver not on classpath",
                    null);
        }
        RefereeVerify.enumPrecheck(enumColumns, enumDecode);
        MirrorState mirror = MIRROR;
        if (mirror != null && !mirror.suspended) {
            // INCREMENTAL path: extras run OUTSIDE the cursor (§9a) —
            // failures decline THIS verify only, never poison the mirror
            return onReferee(seeds, VERIFY_SESSION, st -> {
                for (String x : extraSeeds == null ? List.<String>of()
                        : extraSeeds) {
                    try {
                        com.legend.exec.StatementOrigin.count(RefereeVerify.MIRROR_SEED);
                        st.execute(x);
                    } catch (SQLException e) {
                        throw new RefereeVerify.Unverifiable("seed replay: "
                                + e.getMessage(), e);
                    }
                }
                return RefereeVerify.compareFrame(st, goldenSql, ours, enumDecode,
                        graphEnumProp, facts);
            });
        }
        // FRESH path: per-verify extras append to the replayed history
        java.util.List<com.legend.compat.RawLedger.Raw> all = seeds;
        if (extraSeeds != null && !extraSeeds.isEmpty()) {
            all = new java.util.ArrayList<>(seeds == null
                    ? List.of() : seeds);
            for (String x : extraSeeds) {
                all.add(new com.legend.compat.RawLedger.Raw(x, false));
            }
        }
        java.util.List<com.legend.compat.RawLedger.Raw> allSeeds = all;
        return onReferee(allSeeds, VERIFY_SESSION,
                st -> RefereeVerify.compareFrame(st, goldenSql, ours, enumDecode,
                        graphEnumProp, facts));
    }

    /** Route by the session backend: an H2 session verifies DIRECTLY
     * (the database already holds every table the test built —
     * model-driven DDL included, which the seed-replay referee can miss
     * as "Table not found"); anything else replays the recorded seeds
     * into the referee. {@code extraSeeds} (§9a cursor fix, 2026-08-30):
     * PER-VERIFY synthesized statements (tempTableForIn derivations)
     * that must NEVER advance the family mirror's incremental cursor. */
    public static @com.legend.base.Nullable String verifyAuto(
            java.util.@com.legend.base.Nullable List<com.legend.compat.RawLedger.Raw> seeds,
            java.util.@com.legend.base.Nullable List<String> extraSeeds,
            String goldenSql, TypedSide ours,
            java.util.Map<Integer, java.util.Map<String, String>> enumDecode,
            java.util.Set<Integer> enumColumns,
            java.util.function.Function<String, java.util.Map<String, String>> graphEnumProp,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts)
            throws SQLException {
        // SPIKE D3 (2026-12-03, throwaway): the golden never runs on the run's own session -- the H2 lane replays it
        // on the referee's copy (the mirror, the ledger replayed), as the DuckDB lane does; verifyOnSession unused
        return verify(seeds, extraSeeds, goldenSql, ours, enumDecode, enumColumns,
                graphEnumProp, facts);
    }

    /**
     * The SESSION-direct golden verify (parity workstream 1): the
     * golden SELECT runs read-only on the session connection and
     * compares against our rows exactly like the replay path.
     */
    public static @com.legend.base.Nullable String verifyOnSession(
            Connection session, String goldenSql, TypedSide ours,
            java.util.Map<Integer, java.util.Map<String, String>> enumDecode,
            java.util.Set<Integer> enumColumns,
            java.util.function.Function<String, java.util.Map<String, String>> graphEnumProp,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts) {
        RefereeVerify.enumPrecheck(enumColumns, enumDecode);
        try (Statement st = session.createStatement()) {
            return RefereeVerify.compareFrame(st, goldenSql, ours, enumDecode,
                    graphEnumProp, facts);
        } catch (SQLException e) {
            throw new RefereeVerify.Unverifiable("session golden execution: "
                    + e.getMessage(), e);
        }
    }

    /** TDG 49er replay (docs/TDG_LANE_CHARTER.md residue): BOTH sides
     * are FETCH texts — the GOLDEN rides the ordinary family-mirror H2
     * route (pending seeds applied), OURS runs on the ambient session;
     * rows compare ORDER-INSENSITIVELY under the shared cell canon
     * (two-sided comparison policy: neither side's incidental row order
     * is contract — the fetches carry no ORDER BY). null = VERIFIED
     * match; text = REAL divergence; Unverifiable = the caller's
     * counted decline. */
    public static @com.legend.base.Nullable String tdgSqlReplay(
            java.util.@com.legend.base.Nullable List<com.legend.compat.RawLedger.Raw> seeds,
            String goldenSql, Connection session, String ourSql) {
        if (!RefereeVerify.ready()) {
            throw new RefereeVerify.Unverifiable("h2 driver not on classpath",
                    null);
        }
        // ORDER-INSENSITIVE compare is GATED on a compile-time fact
        // (harness discipline C2.3): generator fetches carry no ORDER BY
        // on either side — an ordered text names its own decline
        if (goldenSql.toLowerCase(java.util.Locale.ROOT).contains("order by")
                || ourSql.toLowerCase(java.util.Locale.ROOT).contains("order by")) {
            throw new RefereeVerify.Unverifiable("ordered fetch — multiset"
                    + " compare not applicable", null);
        }
        // CHAINED fetches join the generator's tdg_N_* temp tables —
        // dropped in its finally, unreplayable standalone (sequence
        // replay = unmodeled residue, named)
        if (ourSql.contains("tdg_") || goldenSql.contains("tdg_")) {
            throw new RefereeVerify.Unverifiable("chained fetch — generator"
                    + " temp tables not replayable", null);
        }
        List<RefereeVerify.Cells> ourRows;
        // a SECOND READER of the session (its backend's readerOn): the
        // ambient connection may hold an open streaming result mid-walk.
        // TXN-AWARE (transactional flip attempt): a second reader is a
        // SEPARATE snapshot-isolated transaction context — the attempt's
        // uncommitted writes are invisible there. When the session
        // carries an open transaction (autoCommit off = a flip attempt;
        // the walk never does this) the read runs on the session
        // connection itself, inside its own transaction.
        try {
            if (!session.getAutoCommit()) {
                try (Statement st = session.createStatement()) {
                    ourRows = RefereeVerify.rawRows(st, ourSql, RefereeVerify.REFEREE_OURS);
                }
            } else {
                try (Connection reader = com.legend.testbackend.TestBackends.of(session).readerOn(session);
                        Statement st = reader.createStatement()) {
                    ourRows = RefereeVerify.rawRows(st, ourSql, RefereeVerify.REFEREE_OURS);
                }
            }
        } catch (SQLException e) {
            throw new RefereeVerify.Unverifiable("our-side replay: "
                    + e.getMessage(), e);
        }
        List<RefereeVerify.Cells> golden = onReferee(seeds, TDG_SESSION,
                st -> RefereeVerify.rawRows(st, goldenSql, RefereeVerify.REFEREE_GOLDEN));
        return RefereeVerify.multisetCompare(golden, ourRows);
    }

    /** The CHAINED-fetch golden replay (live-session refereeing, census
     * §10o leg 1): a chained golden references its parent's
     * {@code testDataGen_Temp_*} table — an ENGINE-session artifact the
     * mirror does not hold. The engine's own mechanics (testDataGeneration
     * .pure chained arm) fill that temp with the PARENT fetch's rows,
     * i.e. the parent GOLDEN's result — so the synthesis materializes
     * each ancestor temp on the mirror FROM ITS OWN GOLDEN, root-first,
     * then executes this hop's golden and referees against our
     * live-session transcript rows. Golden-side only — fully
     * independent of our side. {@code ancestors} = {tempName, goldenSql}
     * pairs root-first. */
    public static @com.legend.base.Nullable String tdgChainedReplay(
            java.util.@com.legend.base.Nullable List<com.legend.compat.RawLedger.Raw> seeds,
            List<String[]> ancestors, String goldenSql,
            List<RefereeVerify.Cells> oursRows) {
        if (!RefereeVerify.ready()) {
            throw new RefereeVerify.Unverifiable("h2 driver not on classpath",
                    null);
        }
        List<RefereeVerify.Cells> golden = onReferee(seeds, TDG_SESSION,
                st -> goldenWithTemps(st, ancestors, goldenSql));
        return RefereeVerify.multisetCompare(golden, oursRows);
    }

    /** Materialize the ancestor temps (root-first; a self-join chain
     * reuses the engine's per-root temp NAME, so a repeat materializes
     * through a stage swap — the stage reads the OLD temp before it
     * drops, exactly the engine's sequential create/insert/drop
     * discipline), execute the hop's golden, and ALWAYS drop what was
     * created — the family mirror is shared state. */
    private static List<RefereeVerify.Cells> goldenWithTemps(Statement st,
            List<String[]> ancestors, String goldenSql)
            throws SQLException {
        java.util.LinkedHashSet<String> created =
                new java.util.LinkedHashSet<>();
        try {
            for (String[] a : ancestors) {
                String name = a[0];
                String sql = a[1];
                if (created.contains(name)) {
                    com.legend.exec.StatementOrigin.count(RefereeVerify.REFEREE_GOLDEN);
                    st.execute("create table TDG_TEMP_STAGE as " + sql);
                    com.legend.exec.StatementOrigin.count(RefereeVerify.REFEREE_GOLDEN);
                    st.execute("drop table " + name);
                    com.legend.exec.StatementOrigin.count(RefereeVerify.REFEREE_GOLDEN);
                    st.execute("alter table TDG_TEMP_STAGE rename to "
                            + name);
                } else {
                    com.legend.exec.StatementOrigin.count(RefereeVerify.REFEREE_GOLDEN);
                    st.execute("drop table if exists " + name);
                    com.legend.exec.StatementOrigin.count(RefereeVerify.REFEREE_GOLDEN);
                    st.execute("create table " + name + " as " + sql);
                    created.add(name);
                }
            }
            return RefereeVerify.rawRows(st, goldenSql, RefereeVerify.REFEREE_GOLDEN);
        } finally {
            for (String name : created) {
                try {
                    com.legend.exec.StatementOrigin.count(RefereeVerify.REFEREE_GOLDEN);
                    st.execute("drop table if exists " + name);
                } catch (SQLException ignored) {
                    // cleanup best-effort; the next use drops-if-exists
                }
            }
            try {
                com.legend.exec.StatementOrigin.count(RefereeVerify.REFEREE_GOLDEN);
                st.execute("drop table if exists TDG_TEMP_STAGE");
            } catch (SQLException ignored) {
                // same
            }
        }
    }

    // =================================================================
    // THE PLATFORM SPI (SQLTEXT charter §2)
    // =================================================================

    /** The row verdict (charter §3.5d-6): golden replay + the §6/§7
     * comparison policy, outcomes as DATA. The enum decode derives
     * from the ARM-supplied mapping/class facts (the producer's own
     * children — never AST re-discovery here). Declines COUNT through
     * the one funnel ({@link RefereeVerify#decline}). */
    @Override
    public com.legend.compat.SqlReplayReferee.RowVerdict verify(
            com.legend.executionplan.ExecutionPlan.Target on, String goldenSql,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            com.legend.compat.Appeal.Enums enums) {
        com.legend.compat.SqlReplayReferee.RowVerdict v = verify0(on, goldenSql, ours, mappingFqn, rootClassFqn, facts, enums);
        OUTCOMES.computeIfAbsent("verify " + v.outcome(), k -> new java.util.concurrent.atomic.LongAdder()).increment();
        return v;
    }

    public com.legend.compat.SqlReplayReferee.RowVerdict verify0(
            com.legend.executionplan.ExecutionPlan.Target on, String goldenSql,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            com.legend.compat.Appeal.Enums enums) {
        // the STATIC extent-subset fact of the verified chain (computed on
        // the platform's typed chain — a class extent through subset-
        // preserving ops) arms the graph compare's pk-collapse exactly as
        // the old runner's walk lane armed it (deleted in batch 115)
        return verify(on, goldenSql, ours, mappingFqn, rootClassFqn,
                facts, enums, List.of());
    }

    /** The engine-session temp tables of a golden, materialized on the
     * referee for this verify (batch 65 — the walk's literalTempSeeds
     * behind the SPI): PER-VERIFY statements, never the mirror's cursor
     * (verifyAuto's extraSeeds). */
    @Override
    public com.legend.compat.SqlReplayReferee.RowVerdict verify(
            com.legend.executionplan.ExecutionPlan.Target on, String goldenSql,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            com.legend.compat.Appeal.Enums enums,
            List<com.legend.compat.SqlReplayReferee.TempTable> temps) {
        com.legend.compat.SqlReplayReferee.RowVerdict v = verify1(on, goldenSql, ours, mappingFqn, rootClassFqn, facts, enums, temps);
        OUTCOMES.computeIfAbsent("verify8 " + v.outcome(), k -> new java.util.concurrent.atomic.LongAdder()).increment();
        spikeD3(temps.isEmpty() ? "verify" : "verify-temps" + temps.stream().map(t -> ":" + t.kind()).toList(), v);
        return v;
    }

    public com.legend.compat.SqlReplayReferee.RowVerdict verify1(
            com.legend.executionplan.ExecutionPlan.Target on, String goldenSql,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            com.legend.compat.Appeal.Enums enums,
            List<com.legend.compat.SqlReplayReferee.TempTable> temps) {
        try {
            List<String> seeds = tempSeeds(temps);
            // a POPULATION temp (batch 67): the engine's two-statement
            // in-list plan fills tempTableForIn_<let> with its population
            // statement's rows — the attempt's most recent `select
            // distinct` golden, remembered below
            for (var t : temps) {
                if (t.kind().startsWith("population")) {
                    String pop = null;
                    for (int i = ATTEMPT_SQL_GOLDENS.size() - 1; i >= 0; i--) {
                        if (ATTEMPT_SQL_GOLDENS.get(i).toLowerCase(java.util.Locale.ROOT)
                                .startsWith("select distinct")) {
                            pop = ATTEMPT_SQL_GOLDENS.get(i);
                            break;
                        }
                    }
                    if (pop == null) {
                        throw new RefereeVerify.Unverifiable("population temp "
                                + t.name() + ": no population golden asserted"
                                + " before this statement", null);
                    }
                    seeds = new java.util.ArrayList<>(seeds == null ? List.of() : seeds);
                    seeds.add("DROP TABLE IF EXISTS " + t.name());
                    seeds.add("CREATE LOCAL TEMPORARY TABLE " + t.name()
                            + " (ColumnForStoringInCollection "
                            + (t.kind().endsWith("integer") ? "BIGINT" : "VARCHAR(1024)")
                            + ")");
                    seeds.add("INSERT INTO " + t.name() + " " + pop);
                }
            }
            ATTEMPT_SQL_GOLDENS.add(goldenSql);
            refusedOnTheSystemDatabase(on);
            return verifyArmed(goldenSql, ours, mappingFqn,
                    rootClassFqn, enums, seeds, facts);
        } catch (RefereeVerify.Unverifiable u) {
            return outcome("verdict-arm: ", u);
        } finally {
        }
    }

    /** The ONE funnel from a referee refusal to an outcome (Phase 0.6): a
     * modeled GAP is a counted DECLINE (the arm's text policy applies); a
     * FAULT of the referee's own machinery is counted apart and never
     * lets the text stand in. No broad catch remains in the referee — a
     * bug in the compare propagates and fails the test. */
    private static com.legend.compat.SqlReplayReferee.RowVerdict outcome(String arm,
            RefereeVerify.Unverifiable u) {
        String m = arm + u.getMessage();
        if (u.fault()) {
            RefereeVerify.fault(m);
            return com.legend.compat.SqlReplayReferee.RowVerdict.fault(String.valueOf(u.getMessage()));
        }
        RefereeVerify.decline(m);
        return com.legend.compat.SqlReplayReferee.RowVerdict.declined(String.valueOf(u.getMessage()));
    }

    /** Every golden verified in the attempt, in order — a later
     * statement's population temp fills from the earlier one. Cleared
     * per attempt. */
    private static final List<String> ATTEMPT_SQL_GOLDENS =
            new java.util.ArrayList<>();

    /** The golden PLAN replay (batch 66): {@link PlanReplay} runs the
     * plan's nodes in order on this referee (Allocation values fetched
     * here, template operations evaluated by the engine's published
     * bodies) and the final node's filled SQL replays for rows. */
    @Override
    public com.legend.compat.SqlReplayReferee.RowVerdict verifyPlan(
            com.legend.executionplan.ExecutionPlan.Target on, String goldenPlan,
            java.util.Map<String, List<String>> bindings,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            com.legend.compat.Appeal.Enums enums) {
        com.legend.compat.SqlReplayReferee.RowVerdict v = verifyPlan0(on, goldenPlan, bindings, ours, mappingFqn, rootClassFqn, facts, enums);
        OUTCOMES.computeIfAbsent("verifyPlan " + v.outcome(), k -> new java.util.concurrent.atomic.LongAdder()).increment();
        spikeD3("verifyPlan", v);
        return v;
    }

    /** SPIKE D3, MEASUREMENT ONLY (stderr; never a verdict): one replay's entry, route and outcome, by test. */
    private static void spikeD3(String entry, com.legend.compat.SqlReplayReferee.RowVerdict v) {
        String d = String.valueOf(v.detail()).replace('\n', ' ').replace('\t', ' ');
        System.err.println("[spike-d3]\t" + RefereeVerify.CURRENT_TEST.get() + "\t" + entry + "\t" + v.outcome()
                + "\t" + (d.length() > 300 ? d.substring(0, 300) : d));
    }

    public com.legend.compat.SqlReplayReferee.RowVerdict verifyPlan0(
            com.legend.executionplan.ExecutionPlan.Target on, String goldenPlan,
            java.util.Map<String, List<String>> bindings,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            com.legend.compat.Appeal.Enums enums) {
        // allocation tables materialized on the referee for THIS replay —
        // dropped after the verdict (the family mirror is shared state)
        List<String> allocTables = new java.util.ArrayList<>();
        try {
            // a driver failure on the referee is already Unverifiable (onReferee's bracket); the SPI's rows contract
            // declares no SQLException since 2026-10-30 (D69)
            String sql = PlanReplay.finalSql(goldenPlan, bindings, this::rows, (name, allocSql, labels) -> {
                // the placeholder's columns read BARE downstream
                // (`"tdsvar_0_1".eID`): the table is created with bare
                // names so the referee folds them exactly as the engine's
                // realized relation does; a non-identifier label keeps
                // its quotes. Column METADATA only — the rows stay in the
                // database.
                StringBuilder cols = new StringBuilder();
                for (String l : labels) {
                    cols.append(cols.length() > 0 ? ", " : "")
                            .append(l.matches("[A-Za-z_][A-Za-z0-9_]*")
                                    ? l : '"' + l + '"');
                }
                try {
                    execute("drop table if exists " + name);
                    execute("create table " + name + "(" + cols + ") as "
                            + allocSql);
                } catch (SQLException e) {
                    throw new RefereeVerify.Unverifiable("plan-text: allocation"
                            + " table '" + name + "': " + e.getMessage(), e);
                }
                allocTables.add(name);
                return "select * from " + name;
            });
            refusedOnTheSystemDatabase(on);
            return verifyArmed(sql, ours, mappingFqn, rootClassFqn,
                    enums, null, facts);
        } catch (RefereeVerify.Unverifiable u) {
            return outcome("verdict-arm-plan: ", u);
        } finally {
            for (String name : allocTables) {
                try {
                    execute("drop table if exists " + name);
                } catch (SQLException ignored) {
                    // cleanup best-effort; the next replay drops-if-exists
                }
            }
        }
    }

    /** H2 statements creating a golden's temp tables from their Pure
     * literal values: drop-first (re-runnable on the live mirror), the
     * engine's own column name, the literal kind's H2 type. */
    static @com.legend.base.Nullable List<String> tempSeeds(
            List<com.legend.compat.SqlReplayReferee.TempTable> temps) {
        if (temps.isEmpty()) {
            return null;
        }
        List<String> out = new java.util.ArrayList<>();
        for (var t : temps) {
            String colType = switch (t.kind()) {
                case "date" -> "DATE";
                case "datetime" -> "TIMESTAMP";
                case "integer" -> "BIGINT";
                default -> "VARCHAR(1024)";
            };
            out.add("DROP TABLE IF EXISTS " + t.name());
            out.add("CREATE LOCAL TEMPORARY TABLE " + t.name()
                    + " (ColumnForStoringInCollection " + colType + ")");
            for (String v : t.values()) {
                String lit = switch (t.kind()) {
                    case "date" -> "DATE '" + v + "'";
                    // pure date literals are UTC; H2's TIMESTAMP parser
                    // takes the bare form
                    case "datetime" -> "TIMESTAMP '"
                            + v.replaceAll("(\\+0000|Z)$", "").replace('T', ' ')
                            + "'";
                    case "integer" -> v;
                    default -> "'" + v.replace("'", "''") + "'";
                };
                out.add("INSERT INTO " + t.name() + " VALUES (" + lit + ")");
            }
        }
        return out;
    }

    private com.legend.compat.SqlReplayReferee.RowVerdict verifyArmed(
            String goldenSql,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            com.legend.compat.Appeal.Enums enums,
            @com.legend.base.Nullable List<String> extraSeeds,
            com.legend.compat.SqlReplayReferee.ReplayFacts facts) {
        java.util.Map<Integer, java.util.Map<String, String>> enumDecode =
                new java.util.LinkedHashMap<>();
        // a column is an enumeration's where its type -- the plan's spelling, an FQN -- names one in the model (the
        // plan-as-data design's step 1, 2026-11-08: the judged side carries a type name, no compiler type)
        java.util.Set<Integer> enumColumns = new java.util.LinkedHashSet<>();
        // the enumerations are the plan's data, read from the model at planning (hole 1, 2026-11-08): the referee is
        // handed no model
        if (!(ours instanceof TypedSide.Graph)) {
            for (int i = 0; i < ours.columns().size(); i++) {
                String type = ours.columns().get(i).pureType();
                if (!enums.enums().contains(type)) {
                    continue;
                }
                enumColumns.add(i);
                if (mappingFqn != null) {
                    var dec = enums.decodes().get(type);
                    if (dec != null) {
                        enumDecode.put(i, dec);
                    }
                }
            }
        }
        java.util.function.Function<String,
                java.util.Map<String, String>> enumProp = key -> {
            if (mappingFqn == null || rootClassFqn == null) {
                return null;
            }
            String enumFqn = enums.properties().get(key);
            if (enumFqn == null) {
                return null;
            }
            return enums.decodes().getOrDefault(enumFqn, java.util.Map.of());
        };
        try {
            String r = verifyAuto(
                    recorder.seeds(),
                    extraSeeds, goldenSql, ours, enumDecode, enumColumns, enumProp, facts);
            return r == null
                    ? com.legend.compat.SqlReplayReferee.RowVerdict.match()
                    : com.legend.compat.SqlReplayReferee.RowVerdict
                            .diverged(r);
        } catch (RefereeVerify.Unverifiable u) {
            return outcome("verdict-arm: ", u);
        } catch (java.sql.SQLException e) {
            // the session itself failed us (metadata, statement): a FAULT
            String m = "verdict-arm: " + String.valueOf(e.getMessage()).replace('\n', ' ');
            RefereeVerify.fault(m);
            return com.legend.compat.SqlReplayReferee.RowVerdict.fault(m);
        }
    }

    /** Rows for a SQL text on the seeded referee (the recorded ledger
     * applies exactly as the verify paths apply it). Raw
     * {@code getObject} cells — comparison policy normalizes, never
     * the referee. Consumed by the platform's verdict arms (charter §8
     * slice 3); any failure surfaces as the referee declining. */
    /** One statement on the seeded referee (DDL for a replay's allocation
     * tables — same session and ledger discipline as {@link #rows}). */
    private void execute(String sql) throws SQLException {
        onReferee(recorder.seeds(),
                VERIFY_SESSION, st -> {
                    com.legend.exec.StatementOrigin.count(RefereeVerify.REFEREE_GOLDEN);
                    st.execute(sql);
                    return Boolean.TRUE;
                });
    }

    /** The driver's connection beneath the body's session, for the referee's own JDBC on it ({@code TestSessions}:
     *  the test side's, D70). A session the test side did not make -- the system database's, a product-owned session
     *  a body reading the metamodel store is routed to -- is DECLINED, never refereed: the referee has no connection
     *  to send on (the D70 audit's finding; until D70 the session answered for its connection). */
    /** SPIKE D5: the referee is handed the target our rows were read on, never a session. A side read on the
     *  graph's system database is DECLINED, never refereed, in the words the session's route used (the D70 audit's
     *  finding: the system database's session is the product's own). */
    private static void refusedOnTheSystemDatabase(com.legend.executionplan.ExecutionPlan.Target on) {
        if (on.database() instanceof com.legend.executionplan.ExecutionPlan.Database.System) {
            throw new RefereeVerify.Unverifiable("referee: the side's session is the product's own (the system"
                    + " database's route): no connection to send on", null);
        }
    }


    @Override
    public com.legend.compat.SqlReplayReferee.RefereeRows rows(String sql) {
        return onReferee(recorder.seeds(),
                VERIFY_SESSION, st -> {
                    try (java.sql.ResultSet rs = st.executeQuery(sql)) {
                        var md = rs.getMetaData();
                        int n = md.getColumnCount();
                        java.util.List<String> labels =
                                new java.util.ArrayList<>(n);
                        java.util.List<Integer> types =
                                new java.util.ArrayList<>(n);
                        for (int i = 1; i <= n; i++) {
                            labels.add(md.getColumnLabel(i));
                            types.add(md.getColumnType(i));
                        }
                        java.util.List<java.util.List<Object>> rows =
                                new java.util.ArrayList<>();
                        while (rs.next()) {
                            java.util.List<Object> row =
                                    new java.util.ArrayList<>(n);
                            for (int i = 1; i <= n; i++) {
                                row.add(rs.getObject(i));
                            }
                            rows.add(row);
                        }
                        return new com.legend.compat.SqlReplayReferee
                                .RefereeRows(labels, types, rows);
                    }
                });
    }
}
