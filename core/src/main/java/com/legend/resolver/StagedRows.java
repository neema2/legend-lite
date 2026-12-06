// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedTableReference;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The let of a program's staged rows (lite's {@code stage}, docs/WRITES_DESIGN_2026_10_18.md §8, leg 6): what the
 * statements after {@code let s = rows->stage()} read for {@code $s}, once execution has computed the rows into a
 * temporary table of the session -- that table, a relation of the staged rows' columns. A physical reference,
 * minted here with the resolver's other table reads; execution names the table and the store.
 */
public final class StagedRows {

    private StagedRows() {
    }

    /** {@code let name} bound to the session's temporary table {@code table}, a relation of the staged rows' columns
     *  ({@code rows}), each named as its projection named it (delimited, so its case holds on a database that folds
     *  an undelimited name); {@code store} is the store the table is read under, {@code letInfo} the let's type. */
    public static TypedLet boundTo(String name, String table, ExprType rows, String store, ExprType letInfo) {
        Set<String> columns = new LinkedHashSet<>(columns(rows));
        return new TypedLet(name, new TypedTableReference(store, table, rows, true, null, columns, false, Map.of(),
                false, false), letInfo);
    }

    /** A staged RAW GRID's let (the planner-driver seam program's S3c, 2026-10-30): bound to {@code read}, the raw read
     *  of its temporary table the session's dialect wrote (a plain {@code SELECT *} of it), carried as the grid's own
     *  text is and store-free as the grid was, so it runs on the session the rows were staged on. */
    public static TypedLet gridBoundTo(String name, String read,
            com.legend.compiler.spec.typed.TypedRawSqlRelation grid, ExprType letInfo) {
        return new TypedLet(name, new com.legend.compiler.spec.typed.TypedRawSqlRelation(read, grid.database(),
                grid.info()), letInfo);
    }

    /** A HELD VALUE's let (the let-order fix, 2026-12-06): bound to the one cell of {@code table}, the temporary table
     *  its value was computed into at its turn -- a planned statement's value ({@link
     *  com.legend.compiler.spec.typed.TypedPlannedValue}), read where the let is read as a scalar subquery of the
     *  table. */
    public static TypedLet valueBoundTo(String name, String table, ExprType letInfo) {
        return new TypedLet(name, new com.legend.compiler.spec.typed.TypedPlannedValue(
                com.legend.sql.SqlSelect.starOf(new com.legend.sql.SqlSource.Table(table, table, java.util.List.of(),
                        false, Map.of(), com.legend.sql.NameQuoting.BARE)), letInfo), letInfo);
    }

    /** The temporary table a HELD VALUE's let is computed into at its turn: the let's name and its place in the body,
     *  so the program's planner that makes it and the asserts' planners that read it name one table, planned apart. */
    public static String valueTable(String let, int place) {
        return table(let) + "_value" + place;
    }

    /** Whether {@code let}'s value is ONE value a cell holds: a primitive, to one or zero-or-one (a held value's
     *  kind; a list, an object or rows are not). */
    public static boolean oneCell(TypedLet let) {
        return let.info().type() instanceof Type.Primitive && !let.info().multiplicity().isMany();
    }

    /** Whether {@code value} reads a table of the database: a store's table, or a class's rows (its tables the
     *  mapping's), through the user functions it calls. */
    public static boolean readsTheDatabase(com.legend.compiler.spec.typed.TypedSpec value,
            com.legend.compiler.spec.SpecCompiler specs) {
        Touched t = touched(value, specs, new java.util.HashMap<>(), false);
        return t.any() || !t.tables().isEmpty();
    }

    /** The temporary table a RAW GRID let read after a later effect is staged into on the program road (the walk
     *  deletion, 2026-11-06): the let's name and its place in the body, so the test door that stages it and the
     *  asserts' planners that read it name one table, planned apart. */
    public static String gridTable(String let, int place) {
        return table(let) + "_grid" + place;
    }

    /** The temporary table of the session a staged let's rows are held in: the let's name under a prefix of the
     *  platform's own, so no table of a store is named. */
    public static String table(String let) {
        return "legend_stage_" + let;
    }

    /** The rows {@code let s = rows->stage()} stages, or null for any other statement. */
    public static com.legend.compiler.spec.typed.@com.legend.base.Nullable TypedSpec rowsOf(
            com.legend.compiler.spec.typed.TypedSpec statement) {
        if (!(statement instanceof TypedLet let)) {
            return null;
        }
        com.legend.compiler.spec.typed.TypedSpec rhs = let.value();
        while (rhs instanceof com.legend.compiler.spec.typed.TypedFrom rf) {
            rhs = rf.source();
        }
        return rhs instanceof com.legend.compiler.spec.typed.TypedNativeCall sc
                && com.legend.builtin.Pure.Lite.STAGE.equals(sc.callee().qualifiedName()) ? sc.args().get(0) : null;
    }

    /** {@code let}, a staged let ({@link #rowsOf}), binding its rows themselves, its {@code stage()} dropped under its
     *  {@code from()}s: the let a reader splices where nothing can change its rows between the let and the read (rows
     *  of the process's catalog alone, which a run never writes: the B checkpoint's correctness audit, C9,
     *  2026-11-11). A let that stages nothing refused by name. */
    public static TypedLet unstaged(TypedLet let) {
        return new TypedLet(let.name(), unstaged(let.value()), let.info());
    }

    private static com.legend.compiler.spec.typed.TypedSpec unstaged(com.legend.compiler.spec.typed.TypedSpec value) {
        if (value instanceof com.legend.compiler.spec.typed.TypedFrom f) {
            return f.withSource(unstaged(f.source()), f.info());
        }
        if (value instanceof com.legend.compiler.spec.typed.TypedNativeCall call
                && com.legend.builtin.Pure.Lite.STAGE.equals(call.callee().qualifiedName())) {
            return call.args().get(0);
        }
        throw new IllegalStateException("a staged let whose value is no stage() call: " + value);
    }

    /** The store a staged let's table is read under: the one store its rows read ({@code resolved}, the rows' body),
     *  else (rows of no table) the one {@code runtime} binds; the session's temporary table is that store's
     *  connection's. */
    public static String storeOf(java.util.List<com.legend.compiler.spec.typed.TypedSpec> resolved,
            com.legend.compiler.element.ModelContext ctx, @com.legend.base.Nullable String runtime) {
        Set<String> stores = new java.util.TreeSet<>();
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> work = new java.util.ArrayDeque<>(resolved);
        while (!work.isEmpty()) {
            com.legend.compiler.spec.typed.TypedSpec n = work.poll();
            if (n instanceof TypedTableReference tr) {
                stores.add(tr.store());
            }
            work.addAll(n.children());
        }
        if (stores.size() == 1) {
            return stores.iterator().next();
        }
        Set<String> bound = runtime == null ? Set.of()
                : ctx.findRuntime(runtime).map(rt -> rt.connectionBindings().keySet()).orElse(Set.of());
        if (stores.isEmpty() && bound.size() == 1) {
            return bound.iterator().next();
        }
        throw new com.legend.error.NotImplementedException("rows staged (stage) that read " + stores + " under a"
                + " runtime binding " + bound + ": a staged let's table is one store's");
    }

    /**
     * A program's lets checked against its writes (PR #67's review, 2026-10-22). A let's value is computed where the
     * let is read, if it is read at all (the body compiler and the plan maker inline it), where a staged let's rows
     * are computed at its turn. So, by name:
     * <ul>
     *   <li>a let whose value writes a store table is refused: its write would run where the let is read, or never
     *       ({@code let k = rows->write(t); ...} had written nothing);</li>
     *   <li>a let whose value reads a table a later write changes, read after that write, is refused: it would read
     *       the rows as the write left them, not as they were at the let; staged rows are those;</li>
     *   <li>a let whose value reads the database, read after a later database effect (an {@code executeInDb}, a
     *       temporary table, a load: the test road's), is refused unless it is exempt ({@link #heldAtItsTurn}): one
     *       value a cell holds ({@code LetPlanner.Kind.STAGED_VALUE}, computed into a temporary table at the let), a
     *       lambda (as Pure), or a frame -- which is NOT held: its readers splice its chain again, so it is still read
     *       after the effect, as before this fix (refusing it waits on a corpus measurement, a follow-up). Pure
     *       binds it at the let; spliced past the effect, it read the rows the effect left (the let-order fix,
     *       2026-12-06: {@code let before = count(); executeInDb(insert); assertEquals(1, $before)} answered 2).</li>
     * </ul>
     * A read of a class, a class write and a user function's write are taken to touch every table (their tables are
     * the mapping's, known after the store resolver).
     */
    public static void refuseLetsTheWritesChange(java.util.List<com.legend.compiler.spec.typed.TypedSpec> body,
            com.legend.compiler.spec.SpecCompiler specs) {
        java.util.Map<String, PlainLet> lets = new java.util.HashMap<>();
        // the statements that WRITE, in order (most bodies have none); each let remembers how many of them it has
        // been held against, so a let and a write are compared once, at the let's first read after the write (until
        // 2026-11-29 every read of a let asked every statement between the let and the read, written or not)
        java.util.List<Write> writes = new java.util.ArrayList<>();
        java.util.Map<com.legend.model.FunctionId, Boolean> memo = new java.util.HashMap<>();
        // the place of the last statement with a database effect so far (an executeInDb, a temporary table's make or
        // drop, a load), or -1 (the let-order fix, 2026-12-06)
        int lastEffect = -1;
        java.util.Map<com.legend.model.FunctionId, Boolean> effectMemo = new java.util.HashMap<>();
        for (int j = 0; j < body.size(); j++) {
            com.legend.compiler.spec.typed.TypedSpec stmt = body.get(j);
            boolean plainLet = stmt instanceof TypedLet && rowsOf(stmt) == null && j < body.size() - 1;
            if (plainLet && stmt instanceof TypedLet let) {
                if (com.legend.compiler.spec.StatementEffects.writesStore(let.value(), specs, memo)) {
                    throw new com.legend.error.NotImplementedException("the let '" + let.name() + "' has a write for"
                            + " its value: a let's value is computed where the let is read, if it is read at all, so"
                            + " its write would run there or never; write it as a statement of its own");
                }
                // (the writes before the let are none of its concern: held against them from the start)
                lets.put(let.name(), new PlainLet(touched(let.value(), specs, new java.util.HashMap<>(), false),
                        com.legend.compiler.spec.typed.FreeVars.of(let.value()), writes.size(), j,
                        heldAtItsTurn(let)));
                if (com.legend.compiler.spec.StatementEffects.containsEffect(let.value(), specs, effectMemo)) {
                    lastEffect = j;
                }
                continue;
            }
            // a read site: each let it reads, and the lets their values read, computed here
            java.util.ArrayDeque<String> work = new java.util.ArrayDeque<>(
                    com.legend.compiler.spec.typed.FreeVars.of(stmt));
            Set<String> seen = new java.util.HashSet<>();
            while (!work.isEmpty()) {
                String name = work.poll();
                PlainLet read = lets.get(name);
                if (read == null || !seen.add(name)) {
                    continue;
                }
                if (!read.heldAtItsTurn() && read.at() < lastEffect
                        && (read.reads().any() || !read.reads().tables().isEmpty())) {
                    throw new com.legend.error.NotImplementedException("the let '" + name + "' reads the database,"
                            + " and statement " + (j + 1) + " reads it after the database effect at statement "
                            + (lastEffect + 1) + ": Pure binds a let's value at the let, and lite holds one at its turn"
                            + " only where it is one value (a primitive, to one); read it before the effect, or stage"
                            + " rows (let " + name + " = rows->meta::legend::lite::stage()) for the rows as they were"
                            + " at the let");
                }
                for (int w = read.held(); w < writes.size(); w++) {
                    int k = writes.get(w).at();
                    if (writes.get(w).touched().meets(read.reads())) {
                        throw new com.legend.error.NotImplementedException("the let '" + name + "' reads rows the"
                                + " write at statement " + (k + 1) + " changes, and statement " + (j + 1) + " reads it"
                                + " after that write: a let's value is computed where the let is read, so it would"
                                + " read the rows as the write left them; stage them (let " + name + " = rows"
                                + "->meta::legend::lite::stage()) for the rows as they were at the let");
                    }
                }
                if (read.held() < writes.size()) {
                    lets.put(name, read.heldAgainst(writes.size()));
                }
                work.addAll(read.uses());
            }
            if (com.legend.compiler.spec.StatementEffects.writesStore(stmt, specs, memo)) {
                writes.add(new Write(j, touched(stmt, specs, new java.util.HashMap<>(), true)));
            } else if (com.legend.compiler.spec.StatementEffects.containsEffect(stmt, specs, effectMemo)) {
                lastEffect = j;
            }
        }
    }

    /** A statement that writes: its place, and the tables it writes. */
    private record Write(int at, Touched touched) {
    }

    /** A let whose value is inlined where it is read: the tables its value reads, the variables its value reads
     *  (the lets before it), how many of the program's writes so far it has been held against (those before it, at
     *  first), its place, and whether a read after a database effect reads the value of its turn ({@link
     *  #heldAtItsTurn}). */
    private record PlainLet(Touched reads, Set<String> uses, int held, int at, boolean heldAtItsTurn) {
        PlainLet heldAgainst(int writes) {
            return new PlainLet(reads, uses, writes, at, heldAtItsTurn);
        }
    }

    /** Whether a read of {@code let} after a database effect is exempt from the refusal: one value a cell holds
     *  (computed at its turn, so the read reads what its turn held); a lambda (a function, whose body reads the
     *  database where it is applied, in Pure too: {@code let q = {|T.all()}; ...; execute($q, ...)}); or an execute
     *  call's frame. A frame is NOT held at its turn (its readers splice its chain again: LetPlanner's FRAME, the test
     *  kinds' frame splice), so {@code let r = execute(...); executeInDb(insert); assert($r...)} still reads after the
     *  insert, as before the let-order fix -- a difference from Pure, exempted here only until a corpus measurement
     *  lets frames be refused (a follow-up of docs/records/let-order-2026-12-06). */
    private static boolean heldAtItsTurn(TypedLet let) {
        com.legend.compiler.spec.typed.TypedSpec value = let.value();
        while (value instanceof com.legend.compiler.spec.typed.TypedFrom rf) {
            value = rf.source();
        }
        return oneCell(let) || value instanceof com.legend.compiler.spec.typed.TypedLambda
                || value instanceof com.legend.compiler.spec.typed.TypedNativeCall ec
                && com.legend.builtin.NativeFn.Handle.runsAFrame(ec.callee().id());
    }

    /** The tables a term reads ({@code writes} false) or writes ({@code writes} true), each {@code store.table};
     *  {@code any} when they are not known before the store resolver (a class, a class write, a user function's). */
    private record Touched(Set<String> tables, boolean any) {
        static final Touched NONE = new Touched(Set.of(), false);

        boolean meets(Touched other) {
            boolean touches = any || !tables.isEmpty();
            boolean otherTouches = other.any || !other.tables.isEmpty();
            return (any && otherTouches) || (other.any && touches)
                    || tables.stream().anyMatch(other.tables::contains);
        }
    }

    private static Touched touched(com.legend.compiler.spec.typed.TypedSpec term,
            com.legend.compiler.spec.SpecCompiler specs,
            java.util.Map<com.legend.model.FunctionId, Touched> memo, boolean writes) {
        Set<String> tables = new java.util.TreeSet<>();
        boolean any = false;
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> work = new java.util.ArrayDeque<>();
        work.add(term);
        while (!work.isEmpty()) {
            com.legend.compiler.spec.typed.TypedSpec n = work.poll();
            if (writes) {
                if (n instanceof com.legend.compiler.spec.typed.TypedWrite w && w.destination().isPresent()
                        && w.destination().get() instanceof TypedTableReference tr) {
                    tables.add(tr.store() + "." + tr.table());
                } else if (n instanceof com.legend.compiler.spec.typed.TypedStoreWrite sw) {
                    tables.add(sw.table().store() + "." + sw.table().table());
                } else if (com.legend.compiler.spec.StatementEffects.isStoreWrite(n)) {
                    any = true;   // a class write: its table is its mapping's
                }
            } else if (n instanceof TypedTableReference tr) {
                tables.add(tr.store() + "." + tr.table());
            } else if (n instanceof com.legend.compiler.spec.typed.TypedGetAll) {
                any = true;   // a class's rows: its tables are its mapping's
            }
            if (n instanceof com.legend.compiler.spec.typed.TypedUserCall uc
                    && com.legend.builtin.Subsumed.of(uc.callee().qualifiedName()).isEmpty()) {
                Touched callee = memo.get(uc.callee().id());
                if (callee == null) {
                    memo.put(uc.callee().id(), new Touched(Set.of(), true));   // in progress: a cycle touches any
                    Set<String> inner = new java.util.TreeSet<>();
                    boolean innerAny = false;
                    try {
                        for (com.legend.compiler.spec.typed.TypedSpec s : specs.compile(uc.callee()).body()) {
                            Touched t = touched(s, specs, memo, writes);
                            inner.addAll(t.tables());
                            innerAny |= t.any();
                        }
                    } catch (com.legend.error.TypeInferenceException e) {
                        innerAny = true;   // an un-typeable callee cannot run; taken to touch any table
                    }
                    callee = new Touched(inner, innerAny);
                    memo.put(uc.callee().id(), callee);
                }
                tables.addAll(callee.tables());
                any |= callee.any();
            }
            work.addAll(n.children());
        }
        return new Touched(tables, any);
    }

    /** The staged rows' columns ({@code rows}, a relation), in order, as their projection names them: the session's
     *  temporary table's, which the statements after read by these names (writes leg 4, 2026-10-20: a dialect whose
     *  database folds a stored column's name names the table's columns so). */
    public static java.util.List<String> columns(ExprType rows) {
        return Objects.requireNonNull(Type.schemaView(rows.type()), "staged rows are a relation").columns().stream()
                .map(Type.Column::name).toList();
    }
}
