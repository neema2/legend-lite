// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * THE system database of a graph (user ruling 2026-09-02; exec's since slice 5, 2026-11-09, the driver's from D72 -- keyed by the
 * graph's store key the plan names, never the compiled graph, since hole 2; it holds its sessions through the seam's
 * public doors): the
 * metamodel rows live in a database of their own, SEPARATE from every user
 * connection &mdash; one per graph per database engine, written ONCE, by the
 * plan's own seed step the first time a plan of that graph reads the metamodel
 * ({@code SystemCatalog.seeds}, run by the plan runner and recorded on the session;
 * the walker-deletion program, 2026-11-03: until then this holder wrote it as it
 * opened the session, a send outside every plan), the current
 * one of its engine until a run names another graph's (hole 2, 2026-11-09). Nothing is seeded per
 * execution any more: the executor ROUTES a store-reading body to this
 * connection (the corpus re-seeded ~20 tables of a corpus-sized graph on
 * every store-reading test &mdash; docs/GATES.md, 2026-09-02 budget entry).
 *
 * <p>The GRAPH's rows are a pure function of the compiled graph, derived
 * once per table by the planner ({@code SystemCatalog.seeds}). Nothing else is ever written: a
 * query's constructed instances ({@code ^DynaFunction(...)} trees) ride
 * the query itself as inline relations.
 *
 * <p>The engine is the database the query's runtime DECLARES where the platform runs it in process (an H2
 * lane keeps exercising the metamodel queries on H2 &mdash; the 21-kind
 * union hang was an H2 finding), the platform's own for a server, opened private by {@link Sessions}; the
 * connection is the ONE in-memory database of that engine.
 *
 * <p>Every system database is IN PROCESS (B4, 2026-11-11, the user's ruling: every statement reading the system
 * metamodel store runs on the process's in-process catalog, whatever database holds the user's data -- the planner
 * names the catalog of the runtime's engine where the platform runs it in process, the platform's own engine's for a
 * server, {@code SystemCatalog.engine}). The host's system connection for a server engine, and the store as that
 * session's temporary tables, are deleted (census M5, M6).
 */
public final class SystemDatabase {

    /** The CATALOG of each engine (L4b, 2026-11-09; the plan-as-data design's hole 2): the key it is made with -- the
     *  platform's content and its ONCE loads' identities, the same for every plan on the engine -- and its session. Made
     *  once a process, never replaced (B4, 2026-11-11: a target naming another key on the engine is refused by name,
     *  where a graph's own system database was replaced until then). Found by the plan's own target, never the compiled
     *  model. */
    private static final Map<com.legend.executionplan.DatabaseType, Held> CURRENT = new HashMap<>();

    /** A catalog's session, made with its target's ONCE loads -- the store's tables and the platform's rows -- and taken
     *  by one run at a time ({@link #turn}), each run's registration inside a transaction rolled back when its leases
     *  close. */
    static final class Held {
        final String key;
        final Sessions.Session session;
        final java.util.concurrent.locks.ReentrantLock turn = new java.util.concurrent.locks.ReentrantLock();
        /** Guarded by {@link #turn}: the catalog's ONCE loads ran ({@code made}), or failed part-way ({@code broken}). */
        boolean made;
        boolean broken;
        /** Guarded by {@link #turn}: the last run's turn was LEFT OPEN -- its transaction not rolled back, its
         *  registrations (the model's rows) in place -- for the next run that names exactly the same registrations;
         *  any other run rolls it back before its own turn begins ({@link #leases(java.util.Set)}). */
        boolean kept;

        Held(String key, Sessions.Session session) {
            this.key = key;
            this.session = session;
        }
    }

    private SystemDatabase() {
    }

    /** A run's leases of the system databases its plan names; closed when the run ends. The run does not say which
     *  registrations it makes, so its turn is rolled back when it ends, and it reads no other run's rows. */
    public static Leases leases() {
        return new Leases(null);
    }

    /** {@link #leases()} for a run that says which registrations its plan makes on the catalog ({@code identities}:
     *  the plan's loads on the system database, {@code TestPlan.catalogRegistrations}): its rows may be left in place
     *  for the next run that names the same ({@link Leases}). */
    public static Leases leases(java.util.Set<String> identities) {
        java.util.Set<Record> keys = new java.util.LinkedHashSet<>();
        for (String identity : identities) {
            keys.add(PlanRunner.memoKey(identity));
        }
        return new Leases(java.util.Collections.unmodifiableSet(keys));
    }

    /** One run's leases: its turns on the catalogs its steps reach, held until {@link #close} and rolled back then. */
    public static final class Leases implements AutoCloseable {
        private final List<Held> turns = new ArrayList<>();
        /** The turns of {@link #turns} whose target runs a load of the run's own as the turn begins
         *  (PER_ACQUISITION): never left open, their load would run again over its own rows. */
        private final java.util.Set<Held> ownLoads = new java.util.HashSet<>();
        /** The registrations the run's plan makes on the catalog, as memo keys; null where the run does not say
         *  ({@link #leases()}). Told once, before the run takes any turn. */
        private final java.util.@com.legend.base.Nullable Set<Record> registering;

        /*
         * THE MODEL'S ROWS, REGISTERED ONCE FOR THE RUNS THAT SHARE THEM (the user, 2026-11-29, of the relational
         * corpus on DuckDB: 226 of its 2,613 tests took 82% of the lane's nine minutes, each registering the same
         * model's rows in the catalog and rolling them back -- 9,746 statements; "Take it now on own branch"). A run
         * that says which registrations its plan makes ({@code identities}: the plan's loads on the system database,
         * {@code TestPlan.catalogRegistrations}) lets the catalog leave its turn OPEN when it ends -- the rows in
         * place, nothing rolled back -- and lets the next run that names exactly the same registrations read them
         * where they are: its registration steps find the session's memo and send nothing
         * ({@code PlanRunner.seed}). A run that names others, or none, or does not say ({@link #leases()}), rolls the
         * open turn back before its own begins, as every run did until this.
         *
         * <p>What keeps it sound: the comparison is by the loads' identities, which are their content's; a run only
         * reads the catalog (a query's constructed instances ride the query); a statement that fails in a turn rolls
         * the transaction back at once and the memo forgets ({@code SessionState.inTurn}), so a turn is left open only
         * where the memo still holds exactly what the run named; one run holds the turn at a time, as before.
         */
        private Leases(java.util.@com.legend.base.Nullable Set<Record> registering) {
            this.registering = registering;
        }

        /**
         * The process's CATALOG {@code target} names -- its engine, which the platform runs in process, and its ONCE
         * loads (any other target refused by name: B4, 2026-11-11) -- OPENED ON FIRST USE ({@link Sessions#lazy}) as the
         * engine's private database and made with those loads once, then this run's turn taken on it: one run at a
         * time, inside a transaction rolled back when the run ends ({@link #close};
         * docs/SYSTEM_CATALOG_DESIGN_2026_11_08.md 4.5). The same session for the same target. The holder writes
         * nothing of its own: every row is a load of the plan's.
         */
        public Sessions.Session sessionFor(com.legend.executionplan.ExecutionPlan.Target target) {
            if (!(target.database() instanceof com.legend.executionplan.ExecutionPlan.Database.System system)) {
                throw new IllegalArgumentException("a system database's lease for " + target.database());
            }
            com.legend.executionplan.DatabaseType engine = system.type();
            if (!Sessions.inProcess(engine)) {
                throw new IllegalStateException("a system database on " + engine + ": the process's catalog is made on"
                        + " a database the platform runs in process");
            }
            // the catalog is named by what it is made with (its ONCE loads): a product query's model registration
            // (PER_ACQUISITION, L4's product half) is the run's own, run in its turn, and names no other catalog
            StringBuilder key = new StringBuilder(system.graphKey());
            boolean made = false;
            for (var load : target.loads()) {
                if (load.cadence() == com.legend.executionplan.ExecutionPlan.Load.Cadence.ONCE) {
                    key.append(' ').append(load.identity());
                    made = true;
                }
            }
            if (!made) {
                throw new IllegalStateException("a system database's target with no load that makes the catalog ("
                        + target.database() + "): the process's catalog is made by its target's ONCE load");
            }
            Held current;
            synchronized (SystemDatabase.class) {
                current = CURRENT.get(engine);
                if (current == null) {
                    current = new Held(key.toString(), Sessions.lazy(() -> openPrivate(engine, target.settings())));
                    CURRENT.put(engine, current);
                } else if (!current.key.equals(key.toString())) {
                    throw new IllegalStateException("a second catalog on " + engine + ": the process's catalog is made"
                            + " once, by " + current.key + ", and a target names " + key);
                }
            }
            if (!turns.contains(current)) {
                take(current, target);
            }
            return current.session;
        }

        /** This run's turn on {@code catalog}: one run at a time (a run nested in another on this thread refused by name:
         *  its rollback would undo the outer's registration), the catalog made first if it is not, then a transaction
         *  begun. */
        private void take(Held catalog, com.legend.executionplan.ExecutionPlan.Target target) {
            if (catalog.turn.isHeldByCurrentThread()) {
                throw new IllegalStateException("a run on the system catalog inside another run's turn on it, on one"
                        + " thread: its rollback would undo the other's registration");
            }
            catalog.turn.lock();
            boolean taken = false;
            try {
                if (catalog.broken) {
                    throw new IllegalStateException("the system catalog's loads failed when it was made, and are not run"
                            + " again (some of their steps ran)");
                }
                if (!catalog.made) {
                    catalog.broken = true;
                    for (var load : target.loads()) {
                        if (load.cadence() == com.legend.executionplan.ExecutionPlan.Load.Cadence.ONCE) {
                            PlanRunner.establishOn(load, catalog.session);
                        }
                    }
                    catalog.broken = false;
                    catalog.made = true;
                }
                boolean own = target.loads().stream().anyMatch(load -> load.cadence()
                        == com.legend.executionplan.ExecutionPlan.Load.Cadence.PER_ACQUISITION);
                if (catalog.kept) {
                    // the last run's turn is still open, its registrations in place: this run reads them where it
                    // names exactly those and runs no load of its own; any other run rolls them back first
                    catalog.kept = false;
                    java.util.Set<Record> named = registering;
                    if (!own && named != null && !named.isEmpty() && catalog.session.state().registeredAre(named)) {
                        turns.add(catalog);
                        taken = true;
                        return;
                    }
                    catalog.broken = true;
                    Sessions.endTurn(catalog.session);
                    catalog.broken = false;
                }
                Sessions.beginTurn(catalog.session);
                turns.add(catalog);
                if (own) {
                    ownLoads.add(catalog);
                }
                taken = true;
                // the run's own loads (a product query's model registration, PER_ACQUISITION; L4's product half,
                // 2026-11-10): inside the turn, rolled back with it -- no other run sees them
                // (a switch EXPRESSION, so javac holds it to every cadence: the B checkpoint's tenets audit, LOW 3,
                // 2026-11-11 -- the statement it replaced passed a host's own load by in silence)
                for (var load : target.loads()) {
                    boolean perRun = switch (load.cadence()) {
                        case ONCE -> false;
                        case PER_ACQUISITION -> true;
                        case BEFORE_STEP, AT_STEP, PER_TRANSACTION -> throw new IllegalStateException("a "
                                + load.cadence() + " load on the catalog's target: a program's step, never the"
                                + " target's");
                        case HOST_SESSION -> throw new IllegalStateException("a host's own load (HOST_SESSION) on the"
                                + " catalog's target: a host's root load, which exec never runs");
                    };
                    if (perRun) {
                        PlanRunner.establishOn(load, catalog.session);
                    }
                }
            } finally {
                if (!taken) {
                    catalog.turn.unlock();
                }
            }
        }

        @Override
        public void close() {
            java.util.Set<Record> named = registering;
            endTurns(turns, session -> {
                Held catalog = heldOf(session);
                if (named != null && !named.isEmpty() && !ownLoads.contains(catalog)
                        && session.state().inTurn() && session.state().registeredAre(named)) {
                    // the run's registrations are in place and are exactly what its plan named: left for the next
                    // run that names the same (registering); the turn's lock is released all the same
                    catalog.kept = true;
                    return;
                }
                Sessions.endTurn(session);
            });
            ownLoads.clear();
        }

        private Held heldOf(Sessions.Session session) {
            for (Held h : turns) {
                if (h.session == session) {
                    return h;
                }
            }
            throw new IllegalStateException("a turn ended on a session this run holds no turn on");
        }
    }

    /**
     * Every turn of {@code turns} ended by {@code end} -- its transaction rolled back -- and released, whatever any end
     * throws (the B checkpoint's correctness audit, C8, 2026-11-11: until then a failure other than a
     * {@code DataError} left the remaining turns locked, the list uncleared and the catalog not marked): a turn whose end
     * failed may hold the run's rows still, so its catalog is broken, never read again; the first failure is thrown once
     * every turn is released, each later one suppressed into it.
     */
    static void endTurns(List<Held> turns, java.util.function.Consumer<Sessions.Session> end) {
        Throwable failed = null;
        try {
            for (Held h : turns) {
                try {
                    end.accept(h.session);
                } catch (Throwable e) {
                    // a turn not rolled back leaves rows behind: the catalog is broken, never read again
                    h.broken = true;
                    if (failed == null) {
                        failed = e;
                    } else {
                        failed.addSuppressed(e);
                    }
                } finally {
                    h.turn.unlock();
                }
            }
        } finally {
            turns.clear();
        }
        if (failed instanceof RuntimeException r) {
            throw r;
        }
        if (failed instanceof Error e) {
            throw e;
        }
        if (failed != null) {
            throw new IllegalStateException("a catalog's turn did not end", failed);
        }
    }

    private static Sessions.Session openPrivate(com.legend.executionplan.DatabaseType engine,
            com.legend.executionplan.ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings) {
        try {
            return Sessions.openPrivate(engine, settings);
        } catch (com.legend.error.DataError e) {
            throw new IllegalStateException("system database: cannot open the "
                    + engine + " session", e);
        }
    }
}
