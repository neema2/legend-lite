// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.executionplan.DatabaseType;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

/**
 * THE execution-side entry to a SESSION (docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md C3b): the product
 * name a database's JDBC driver reports (what a handed session is checked against), how a declared connection is
 * opened, and a private in-memory instance of a database (the platform's engine, the system database). Each answer is
 * the database's connector's ({@link Connectors}, the dialect program's Phase 5, 2026-10-16: until then this class held
 * a switch of every database for each); this class decides nothing by a database of its own. Upstream's counterpart is
 * the Java {@code ConnectionManagerSelector} and its per-type {@code DatabaseManager}s.
 *
 * <p>THE ONE WAY IN (D70, 2026-10-30, the seam's step A): a session is made here and nowhere else. A connection the
 * caller opened enters as {@link #owned} (closed with the session) or {@link #borrowed} (never closed here); a session
 * is shared as a {@link #view} (closing the view closes nothing); the openers ({@code open} of a URL,
 * {@link #openPrivate} and the rest) return owned sessions. {@link Session} is an abstract class whose constructor and
 * whose one door to the driver's connection are package-private: no class outside this package can be a session, and
 * nothing outside it reaches a connection through one (the pass-along hole the D69 audit named, closed by the Java
 * access rules); a holder of a view can learn which session it views ({@link #identity}: an opaque token) and nothing
 * more. Until D70 the seam offered ten ways in across two classes, and the server's resolver and the test backends
 * implemented sessions of their own over raw connections. A product session OWNS its connection: {@link #owned} is
 * called by the openers alone, and {@link #borrowed} by no product class
 * ({@code ArchitectureTest.theProductBorrowsNoConnection}) -- a connection wrapped twice would be two sessions with
 * two memos, and a declared seed (DROP IF EXISTS, CREATE) re-run on the second would silently drop what the first
 * wrote; the test side, which holds raw connections, keeps one session per connection ({@code TestSessions}).
 *
 * <p>The SQL a database is written in is the plan side's ({@code com.legend.database.Databases}); this class never
 * renders.
 */
public final class Sessions {
    private Sessions() {
    }

    /** A session handed to execution for a target (the driver's {@code com.legend.exec.SessionSource} since D72, 2026-10-30): closing it releases it -- for a session the caller owns,
     *  nothing; for one the source opened, whatever that source's lease says. Its state ({@link SessionState}: the
     *  seeds established on it, the database's reported column types, the session statements run, D66) is the owning
     *  session's own, one per connection, shared by every {@link #view} of it -- until D70 a process-wide weak map
     *  keyed by the driver's connection held it, because a connection was wrapped as a session anew at every call.
     *  A session is made by this class alone (D70): the constructor and {@link #connection()} are package-private. */
    public abstract static class Session implements AutoCloseable {
        /** This session's identity ({@link Sessions#identity}): an opaque token, so a holder of a view can tell
         *  which session it views and reach nothing of it (the D70 audit: the owner itself would be a closing
         *  session in a view-holder's hands). */
        private final Object token = new Object();

        /** One request at a time on a kept session ({@link Sessions#locked}): its views' lock. */
        final java.util.concurrent.locks.ReentrantLock requests = new java.util.concurrent.locks.ReentrantLock();

        Session() {
        }

        /** The token of the session this one is: its own, or the owner's for a view. */
        Object identity() {
            return token;
        }

        /** The driver's connection beneath this session: the seam's alone. A session whose database speaks no JDBC
         *  (a connector's own, MongoDB's) refuses by name. */
        abstract Connection connection();

        /** The folder this session's database reads a load's file from, where the database's own settings name one (a
         *  server that reads files only from its import folder): a fact of the connection, given where the session is
         *  made ({@link #owned(Connection, FileFolder)}); null for none -- the runner's copy is then a private
         *  temporary file. Never the plan's: a deployment fact (G4). */
        abstract @com.legend.base.Nullable FileFolder fileFolder();

        /** What a body driver established on this session ({@link SessionState}): the seeds it ran, the database's
         *  reported column types per statement, whether a write ran since, the session statements run -- facts that
         *  live exactly as long as the session, however many views of it are taken (B1b; D70: the owner's). */
        public abstract SessionState state();

        /** The statements this session runs for the plan runner ({@link Statements}): JDBC's, over
         *  {@link #connection()}, unless the session's database speaks none -- a connector's session gives its own
         *  (2026-10-17, docs/MONGODB_PLAN_2026_10_16.md D12). Taken inside a plan's run alone (THE WALL's rule 3,
         *  {@link com.legend.base.RunScope#statement}, 2026-11-06): the one door to a session's statements. */
        public final Statements statements() {
            com.legend.base.RunScope.statement("a session's statements");
            return statementsOf();
        }

        /** This session's statements, unguarded: the session's own form (JDBC's; a view's its owner's; a connector's
         *  its own), reached through {@link #statements} alone -- and by the owner's transaction bracket. Each sends a
         *  plan's text as it is: no per-execution comment is written in front of it (C1, 2026-11-12, the user's ruling
         *  of 2026-11-10, "Agree with all": the execution id is bound plan data, ExecutionPlan.Sql#stamp). */
        Statements statementsOf() {
            return new JdbcStatements(connection(), state());
        }

        /** {@code work} in one transaction on this session ({@link Statements#inTransaction}: a caller's open one
         *  joined): the body driver's bracket for a program that writes or stages rows (the doors, 2026-10-29: a
         *  session's own fact, reached without its statements, which only the plan runner takes). The owner's act,
         *  as an open is: refused while this thread plans (THE WALL's rule 2). */
        public <T> T inTransaction(java.util.function.Supplier<T> work) {
            com.legend.base.RunScope.opening("a transaction bracket");
            return statementsOf().inTransaction(work);
        }

        /** Whether a send on this session owns its transaction ({@link Statements#ownsTransaction}). The owner's
         *  question: refused while this thread plans. */
        public boolean ownsTransaction() {
            com.legend.base.RunScope.opening("a transaction's owner asked");
            return statementsOf().ownsTransaction();
        }

        @Override
        public abstract void close();
    }

    /**
     * The one folder a database reads a load's file from, named by the database's own settings (the warehouse's
     * {@code --import}; A2b, the user's "A2b okay" of 2026-12-10, under their ruling of 2026-11-10: "the server fences
     * by default: its startup settings name the folders"). Where a session has one, the runner stages a load's copy as
     * a fresh private file inside it, and the database reads that absolute path; where it has none, the copy is a
     * private temporary file. The copy is owner-only (rw------- where the file system is POSIX; on Windows the
     * folder's ACL decides), so the database must run as the runner's own OS user
     * on the same machine (a server elsewhere cannot read the runner's file: unsupported, its read fails; refusing it by
     * name is a follow-up of A2b's). Absolute
     * and normalized, or refused by name.
     */
    public record FileFolder(java.nio.file.Path path) {
        public FileFolder {
            if (!path.isAbsolute()) {
                throw new IllegalArgumentException("a database's file folder is named absolutely: " + path);
            }
            path = path.normalize();
        }
    }

    /** A session over a JDBC connection: the owning one, whose state is the connection's. */
    private static final class Jdbc extends Session {
        private final Connection c;
        private final boolean owning;
        private final SessionState state = new SessionState();
        private final @com.legend.base.Nullable FileFolder folder;

        Jdbc(Connection c, boolean owning, @com.legend.base.Nullable FileFolder folder) {
            this.c = c;
            this.owning = owning;
            this.folder = folder;
        }

        @Override
        @com.legend.base.Nullable FileFolder fileFolder() {
            return folder;
        }

        @Override
        Connection connection() {
            return c;
        }

        @Override
        public SessionState state() {
            return state;
        }

        @Override
        public void close() {
            if (!owning) {
                return;
            }
            try {
                c.close();
            } catch (SQLException e) {
                throw RaisedErrors.connectionError(e);
            }
        }
    }

    /** A non-closing view of a session: the owner's connection, state, version and statements. */
    private static final class View extends Session {
        private final Session owner;

        View(Session owner) {
            this.owner = owner;
        }

        @Override
        Connection connection() {
            return owner.connection();
        }

        @Override
        Object identity() {
            return owner.identity();
        }

        @Override
        @com.legend.base.Nullable FileFolder fileFolder() {
            return owner.fileFolder();
        }

        @Override
        public SessionState state() {
            return owner.state();
        }

        @Override
        Statements statementsOf() {
            return owner.statementsOf();
        }

        @Override
        public void close() {
            // a view: the owner closes
        }
    }

    /** A session OPENED ON FIRST USE (THE WALL, 2026-11-06): {@code open} runs when the session's connection is first
     *  reached -- a statement taken, inside a plan's run (rule 3) -- never when the session is made, so a planner may
     *  name it (the graph's system database, {@code SystemDatabase}) and open nothing (rule 2). Its state is its own
     *  from the start; closing it closes what it opened, if anything. */
    public static Session lazy(java.util.function.Supplier<Session> open) {
        return new Lazy(open);
    }

    /** {@link #lazy}'s session. */
    private static final class Lazy extends Session {
        private final java.util.function.Supplier<Session> open;
        private final SessionState state = new SessionState();
        /** The session beneath, once opened (set once). */
        private final java.util.concurrent.atomic.AtomicReference<@com.legend.base.Nullable Session> opened =
                new java.util.concurrent.atomic.AtomicReference<>();

        Lazy(java.util.function.Supplier<Session> open) {
            this.open = open;
        }

        /** Whether this session was closed: it opens nothing after (the final audit, 2026-11-06). */
        private final java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();

        /** The session beneath, opened now if it is not yet; refused once this session is closed. */
        synchronized Session opened() {
            if (closed.get()) {
                throw new IllegalStateException("a session opened on first use, reached after it was closed");
            }
            Session o = opened.get();
            if (o == null) {
                o = open.get();
                opened.set(o);
            }
            return o;
        }

        /** The session beneath where it was opened, else null (nothing opened by asking). */
        @com.legend.base.Nullable Session ifOpened() {
            return opened.get();
        }

        @Override
        @com.legend.base.Nullable FileFolder fileFolder() {
            // asked inside a run, where a load's file is staged: the session beneath is open by then
            return opened().fileFolder();
        }

        @Override
        Connection connection() {
            return opened().connection();
        }

        @Override
        public SessionState state() {
            return state;
        }

        @Override
        public synchronized void close() {
            closed.set(true);
            Session o = ifOpened();
            if (o != null) {
                o.close();
            }
        }
    }

    /** A session that OWNS {@code connection}: closing it closes the connection (a close that fails is a
     *  {@link com.legend.error.DataError}). */
    public static Session owned(Connection connection) {
        return new Jdbc(connection, true, null);
    }

    /** {@link #owned(Connection)}, its database reading a load's file from {@code folder} ({@link FileFolder}): the
     *  folder its own settings name, given by whoever configured the connection to it. */
    public static Session owned(Connection connection, FileFolder folder) {
        return new Jdbc(connection, true, folder);
    }

    /** A session over a connection its caller keeps: closing it closes nothing. One session per connection is the
     *  caller's to keep (D70): a second session over the same connection has a state of its own. */
    public static Session borrowed(Connection connection) {
        return new Jdbc(connection, false, null);
    }

    /** {@link #borrowed(Connection)}, its database reading a load's file from {@code folder} ({@link FileFolder}). */
    public static Session borrowed(Connection connection, FileFolder folder) {
        return new Jdbc(connection, false, folder);
    }

    /** A non-closing view of {@code session}: the same connection, state and version; closing it closes nothing
     *  (the program entry's, the test runners': D68). */
    public static Session view(Session session) {
        return new View(session);
    }

    /** A view of a KEPT session (a project's database, a lane's shared one) that serves one request at a time
     *  (docs/DATA_DELIVERY_DESIGN_2026_11_10.md §3 rule 4, A4): it takes the owner's lock when made and lets it go when
     *  closed, so two requests never run statements on one connection at once (two payloads' tables dropped and made
     *  over each other: the correctness audit's S8). Reentrant: a request's nested views of its own session wait on
     *  nothing. */
    static Session locked(Session owner) {
        return locked(owner, LOCK_WAIT_SECONDS);
    }

    /**
     * How long a request waits for a kept session another request holds, in seconds, before it is refused by name (the
     * Arrow data path's P0, decision 9, "Lock-wait timeout", accepted by the owner 2026-12-09 "as a stopgap. It goes
     * once each read has its own connection and lite's API has a 'busy, retry later' status (#171)."). Since P0 a
     * request's answer streams while it holds its kept database, so a client that stops reading holds that database;
     * without a bound every request queued behind it held a server thread, and a full pool stopped the whole server. A
     * refused request frees its thread. The system catalog's turn waits the same ({@code SystemDatabase}). Public for
     * one reader: {@code server.WriteStallTest}, which holds the server's {@code --write-stall} ceiling ({@code
     * server.WriteStall.CEILING}) equal to it (the owner's review of P0's pull request, 2026-12-09, item 3: the server
     * reaches no runtime library, so it cannot read this; the tie by a test proposed by the contributor 2026-12-10,
     * awaiting the owner's ruling).
     */
    public static final long LOCK_WAIT_SECONDS = 30;

    /** {@link #locked(Session)}, waiting at most {@code waitSeconds} (a test's shorter wait). */
    static Session locked(Session owner, long waitSeconds) {
        Session root = owner;
        while (root instanceof View v) {
            root = v.owner;
        }
        return new Locked(owner, root.requests, waitSeconds);
    }

    /** {@code lock} taken, waiting at most {@code waitSeconds}, else refused by name: {@code what} is busy. */
    static void take(java.util.concurrent.locks.ReentrantLock lock, long waitSeconds, String what) {
        try {
            if (!lock.tryLock(waitSeconds, java.util.concurrent.TimeUnit.SECONDS)) {
                throw new IllegalStateException(what + " is busy: another request has held it for " + waitSeconds
                        + " s (it serves one request at a time, and a request's answer streams while it holds it)");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for " + what, e);
        }
    }

    /** {@link #locked}'s view: the lock held from its making to its first close. */
    private static final class Locked extends Session {
        private final Session owner;
        private final java.util.concurrent.locks.ReentrantLock lock;
        private final java.util.concurrent.atomic.AtomicBoolean held = new java.util.concurrent.atomic.AtomicBoolean(true);

        Locked(Session owner, java.util.concurrent.locks.ReentrantLock lock, long waitSeconds) {
            take(lock, waitSeconds, "a kept database");
            this.owner = owner;
            this.lock = lock;
        }

        @Override
        Connection connection() {
            return owner.connection();
        }

        @Override
        Object identity() {
            return owner.identity();
        }

        @Override
        @com.legend.base.Nullable FileFolder fileFolder() {
            return owner.fileFolder();
        }

        @Override
        public SessionState state() {
            return owner.state();
        }

        @Override
        Statements statementsOf() {
            return owner.statementsOf();
        }

        @Override
        public void close() {
            // a view: the owner closes; the request's lock goes
            if (held.compareAndSet(true, false)) {
                lock.unlock();
            }
        }
    }

    /** The identity of the session {@code session} is or views: an opaque token, the same for every view of one
     *  session and for the session itself, and nothing else -- not the session, whose close is its owner's. A test
     *  harness keeps its own connection per session it opened by this ({@code TestSessions}: the corpus's SQL-text replay
     *  and fixture asides send their own JDBC on the body's connection); the product asks nothing of it. */
    public static Object identity(Session session) {
        return session.identity();
    }

    /** Whether {@code session}'s connection is closed -- or unanswerable, which only a broken connection produces;
     *  treating it live would cache the wreck (the handle stores' liveness test). A session over no JDBC connection
     *  (a connector's own) is never closed by this test: none is kept in a handle store. */
    public static boolean closed(Session session) {
        Session s = session;
        while (s instanceof View || s instanceof Locked) {
            s = s instanceof View v ? v.owner : ((Locked) s).owner;
        }
        if (s instanceof Lazy l) {
            Session o = l.ifOpened();
            if (o == null) {
                return false;   // nothing opened: nothing closed (asking opens nothing)
            }
            return closed(o);
        }
        if (!(s instanceof Jdbc jdbc)) {
            return false;
        }
        try {
            return jdbc.c.isClosed();
        } catch (SQLException e) {
            return true;
        }
    }

    /** The product name the driver of {@code session} reports: the handle a refusal names. */
    static String product(Session session) {
        return product(session.connection());
    }

    /** Opens a session on a system connection: the HOST's to configure, apart from every runtime's (the platform holds
     *  no server credential, C3b) -- a server engine's system database lives in it (the driver's {@code SystemDatabase} since D72). */
    @FunctionalInterface
    public interface Opener {
        Connection open() throws SQLException;
    }

    /** The session {@code opener} opens, owned: a failure of the open is a {@link com.legend.error.DataError}. */
    public static Session open(Opener opener) {
        com.legend.base.RunScope.opening("a session opened");
        try {
            return owned(opener.open());
        } catch (SQLException e) {
            throw RaisedErrors.connectionError(e);
        }
    }

    /** Does {@code type} have a private in-process instance ({@link #openPrivate})? A server engine has none: its
     *  system database is on a system connection the host configures ({@link Opener}). */
    public static boolean inProcess(DatabaseType type) {
        return Connectors.of(type).inProcess();
    }

    /** The product name the JDBC driver of {@code type} reports ({@code DatabaseMetaData.getDatabaseProductName}). */
    public static String jdbcProduct(DatabaseType type) {
        return Connectors.of(type).jdbcProduct();
    }

    /** {@code session} is a session on {@code declared}: a session on another database is refused, never
     *  reinterpreted (D67, 2026-10-30: the execution front door holds no connection). */
    public static void check(Session session, DatabaseType declared) {
        com.legend.base.RunScope.statement("a session's check");
        check(session.connection(), declared);
    }

    /** {@link #check(Session, DatabaseType)} of the driver's connection (the seam's). */
    static void check(Connection session, DatabaseType declared) {
        String product = product(session);
        if (!jdbcProduct(declared).equals(product)) {
            throw new com.legend.error.NotImplementedException("the query executes on " + declared
                    + " but the session is " + product + " — dialect/connection mismatch");
        }
    }

    /** Whether the session commits each statement itself, so a transaction is its holder's to open: a caller that
     *  turned autocommit off (the corpus harness brackets an effect body as one attempt, committed on a pass and
     *  rolled back on a failure) holds it; a script's bracket must not nest inside, and a failure is the caller's to
     *  unwind. */
    static boolean ownsTransaction(Connection session) {
        try {
            return session.getAutoCommit();
        } catch (SQLException e) {
            throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
        }
    }

    /**
     * {@code work} in one transaction of {@code session} (the writes design's L0, §4): when the session commits each
     * statement itself, autocommit is turned off, the work's statements commit together, and on any failure they roll
     * back, autocommit restored either way; when the caller turned autocommit off, the transaction is the caller's:
     * joined, neither committed nor rolled back here (the parity harnesses roll every write case back). {@code state}
     * is the session's: a rollback clears its memo of the session statements (D66).
     */
    static <T> T inTransaction(Connection session, SessionState state, java.util.function.Supplier<T> work) {
        if (!ownsTransaction(session)) {
            return work.get();
        }
        try {
            session.setAutoCommit(false);
        } catch (SQLException e) {
            throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
        }
        T out;
        // the seam's own transaction: the session statements are remembered inside it (J6), its rollback clears them
        state.ownTransactionBegan();
        try {
            out = work.get();
            session.commit();
        } catch (RuntimeException | Error failure) {
            unwind(session, state, failure);
            throw failure;
        } catch (SQLException e) {
            com.legend.error.DataError failure = RaisedErrors.dataError(e, java.util.List.of(), () -> JdbcStatements.held(session, state, e));
            unwind(session, state, failure);
            throw failure;
        } finally {
            state.ownTransactionEnded();
        }
        try {
            session.setAutoCommit(true);
        } catch (SQLException e) {
            throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
        }
        return out;
    }

    /** A run's turn on the process's system CATALOG begins (docs/SYSTEM_CATALOG_DESIGN_2026_11_08.md 4.5, L4b,
     *  2026-11-09): autocommit off, so what the run registers there -- its model's rows -- stays inside one transaction
     *  that {@link #endTurn} rolls back. Its holder's act ({@code SystemDatabase}), refused while this thread plans. */
    static void beginTurn(Session session) {
        com.legend.base.RunScope.opening("a catalog's turn");
        try {
            session.connection().setAutoCommit(false);
        } catch (SQLException e) {
            throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
        }
        session.state().turnBegan();
    }

    /** A run's turn on the catalog ends: its transaction rolled back -- whatever the run registered or read -- and
     *  autocommit restored; the session's memo forgets what ran inside it (a registration, a session statement). */
    static void endTurn(Session session) {
        com.legend.base.RunScope.opening("a catalog's turn");
        session.state().rolledBack();
        session.state().turnEnded();
        try {
            Connection c = session.connection();
            c.rollback();
            c.setAutoCommit(true);
        } catch (SQLException e) {
            throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
        }
    }

    /** The transaction rolled back and autocommit restored after {@code failure}; a failure of either is suppressed
     *  into it, so the work's own failure is the one reported. */
    private static void unwind(Connection session, SessionState state, Throwable failure) {
        // a session statement run inside the transaction may be undone with it (Postgres's SET is transactional): the
        // session's memo forgets them, and the next statement runs them again (D66) -- before the rollback, whose own
        // failure would leave the transaction's fate unknown
        state.rolledBack();
        try {
            session.rollback();
        } catch (SQLException e) {
            failure.addSuppressed(e);
        }
        try {
            session.setAutoCommit(true);
        } catch (SQLException e) {
            failure.addSuppressed(e);
        }
    }

    /** The database product {@code session} reports (its connector reads it). */
    private static String product(Connection session) {
        try {
            return Connectors.product(session);
        } catch (SQLException e) {
            throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
        }
    }

    /** How a declared connection is opened, as its database's connector answers: a JDBC URL opened fresh per use, or an
     *  in-memory database whose identity the opener keeps (its tables persist across uses — the server's feature). */
    public sealed interface Opening {
        /** A database reached by URL; each use opens (and its lease closes) a connection. */
        record Url(String url) implements Opening {
        }

        /** An in-memory database a connector keeps by name: the user's name where the declaration gives one, else one
         *  the opener makes. */
        record Named(DatabaseConnector.NamedMemory memory, @com.legend.base.Nullable String name) implements Opening {
        }

        /** An in-memory database that lives exactly as long as its ONE connection: the opener keeps that connection
         *  ({@link #openHeld}, {@code connector}'s private instance) for as long as the database's tables must
         *  persist. */
        record Held(DatabaseConnector connector) implements Opening {
        }
    }

    /** The opening for {@code def}: its database's connector's, from its specification, with its authentication
     *  checked first: one that carries a credential is refused by name, never ignored (no session the platform opens
     *  reads one yet). */
    public static Opening openingFor(com.legend.executionplan.Connection def) {
        if (!def.authentication().credentialFree()) {
            throw new com.legend.error.NotImplementedException(def.authentication().getClass().getSimpleName()
                    + " authentication is not implemented (connection '" + def.qualifiedName() + "')");
        }
        return Connectors.of(def.databaseType()).opening(def);
    }

    /** Opens {@code url}, the URL {@code connector}'s opening built for a DECLARED database (a file, a server), as the
     *  connection declares it: the user's database, never modified -- its target declares no settings or the
     *  database's own ({@code DatabaseSettings.THE_DATABASES_OWN}), and one that declares settings to write is refused
     *  by name (the third re-audit's MUST-FIX 2, 2026-11-12: the C final audit's J1 wrote H2's on the URL, and H2
     *  applies them to the whole open database, every other client's null order with it). A failure of the open is a
     *  {@link com.legend.error.DataError}, as every opener's is since D70. */
    public static Session open(Opening.Url url, DatabaseConnector connector,
            com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings) {
        com.legend.base.RunScope.opening("a session opened");
        if (settings != null && !settings.theDatabasesOwn()) {
            throw new IllegalStateException("a " + connector.type() + " database a connection declares is opened as"
                    + " declared and never modified, and the plan's target declares settings to write on it "
                    + settings.required() + ": a planner defect");
        }
        try {
            return opened(DriverManager.getConnection(url.url()), settings);
        } catch (SQLException e) {
            throw RaisedErrors.connectionError(e);
        }
    }

    /** {@code connection}, opened by this platform with {@code settings} written where the database is opened (the
     *  plan's target's; null for none): owned, its state holding them, so the session is not read back for them
     *  ({@code JdbcStatements.check}; the C checkpoint's SHOULD-FIX 3, 2026-11-12). */
    private static Session opened(Connection connection, com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings) {
        Session session = owned(connection);
        session.state().settingsHeld(settings);
        return session;
    }

    /** Opens a session on {@code named}'s in-memory database {@code name}, which outlives it, with {@code settings}. */
    public static Session openNamed(Opening.Named named, String name, com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings) {
        com.legend.base.RunScope.opening("a session opened");
        try {
            return opened(named.memory().openNamed(name, settings), settings);
        } catch (SQLException e) {
            throw RaisedErrors.connectionError(e);
        }
    }

    /** Opens a session on {@code named}'s in-memory database {@code name}, which lives only while a connection to
     *  it is open: its opener keeps one, and when that one closes with no other open, the database is gone. */
    public static Session openKept(Opening.Named named, String name, com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings) {
        com.legend.base.RunScope.opening("a session opened");
        try {
            return opened(named.memory().openKept(name, settings), settings);
        } catch (SQLException e) {
            throw RaisedErrors.connectionError(e);
        }
    }

    /** Opens another session on the kept database {@code name} ({@link #openKept}), which must still be open: one
     *  whose keeper closed is gone, and connecting fails by name rather than making an empty database of that name. */
    public static Session joinKept(Opening.Named named, String name, com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings) {
        com.legend.base.RunScope.opening("a session opened");
        try {
            return opened(named.memory().joinKept(name, settings), settings);
        } catch (SQLException e) {
            throw RaisedErrors.connectionError(e);
        }
    }

    /** Opens the in-memory database a {@link Opening.Held} opening names: it lives as long as this session. */
    public static Session openHeld(Opening.Held held, com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings) {
        com.legend.base.RunScope.opening("a session opened");
        try {
            return opened(held.connector().openPrivate(settings), settings);
        } catch (SQLException e) {
            throw RaisedErrors.connectionError(e);
        }
    }

    /** A PRIVATE in-memory database of {@code type}, gone when this session closes (the system database, the
     *  platform's engine), made with {@code settings} (the plan's target's; null for none); a type with none is refused
     *  by name. */
    public static Session openPrivate(DatabaseType type, com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings) {
        com.legend.base.RunScope.opening("a session opened");
        try {
            return opened(Connectors.of(type).openPrivate(settings), settings);
        } catch (SQLException e) {
            throw RaisedErrors.connectionError(e);
        }
    }
}
