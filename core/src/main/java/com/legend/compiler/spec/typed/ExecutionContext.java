// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.platform.Feature;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.protocol.spec.ValueSpecification;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * The EXECUTION CONTEXT of a query as a VALUE (docs/EXECUTION_CONTEXT_DESIGN
 * _2026_09_06.md): what a {@code from(mapping, runtime)}, an {@code execute},
 * an {@code executionPlan} or an {@code executeLegendQuery} binds the
 * enclosed program to. Bound ONCE by the special form's rule through
 * {@link Reader#read}, read everywhere else as fields — no consumer walks a
 * runtime expression for a shape.
 *
 * @param mapping        the mapping the program compiles against (a reference)
 * @param runtime        a NAMED runtime (a reference), when the runtime is one
 * @param chainMappings  ModelChainConnection mappings — an M2M mapping's ~src
 *                       classes resolve THROUGH these, outermost first
 * @param jsonSources    class FQN → JsonModelConnection data url
 * @param sqlSetups      LocalH2 {@code testDataSetupSqls} blobs, in order —
 *                       the engine runs them when it establishes the
 *                       connection, before the query
 * @param csvSetups      {@code testDataSetupCsv} blocks with the store they seed
 * @param connectionName the connection instance's plan-text reading ({@link PlanConnection}), null when the
 *                       runtime carries no connection instance
 * @param quoteIdentifiers the connection's quoteIdentifiers flag
 * @param timeZone       the connection's timeZone, null when absent
 * @param databaseType   the connection's DatabaseType name, null when the
 *                       runtime carries no connection instance
 * @param connectionInstance the first relational connection INSTANCE under
 *                       the runtime value (the plan surface spells its
 *                       datasource), null when none
 * @param storeFqn       the first ConnectionStore's element store, null when none
 * @param driverTablePk  the engine's {@code addDriverTablePkForProject} execution option
 *                       (RelationalExecutionContext): projections gain their driver
 *                       table's primary-key columns
 * @param postProcessors the connection's SQL post-processors (engine
 *                       sqlQueryPostProcessors / MapperPostProcessor): the table
 *                       renames, CTE extraction, the nonExecutable pass — IR
 *                       passes applied over the frame's lowered plan
 */
public record ExecutionContext(Optional<TypedPackageableRef> mapping,
                               Optional<TypedPackageableRef> runtime,
                               List<String> chainMappings,
                               Map<String, String> jsonSources,
                               List<String> sqlSetups,
                               List<CsvSetup> csvSetups,
                               @com.legend.base.Nullable PlanConnection connectionName,
                               boolean quoteIdentifiers,
                               @com.legend.base.Nullable String timeZone,
                               @com.legend.base.Nullable String databaseType,
                               @com.legend.base.Nullable TypedNewInstance connectionInstance,
                               @com.legend.base.Nullable String storeFqn,
                               boolean driverTablePk,
                               List<com.legend.compiler.element.type.Type.Column> importDataFlowColumns,
                               PostProcessors postProcessors,
                               java.util.Set<Feature> features) {
    /** The connection post-processor facts of one frame: {@code tableReplace}
     * renames (TableNameMapper), whether CTE extraction is installed, whether
     * the nonExecutable pass is installed. */
    public record PostProcessors(Map<String, String> tableReplace, boolean extractCtes,
                                 boolean nonExecutable) {
        public static final PostProcessors NONE = new PostProcessors(Map.of(), false, false);

        public PostProcessors {
            tableReplace = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(tableReplace));
        }

    }

    /** A {@code testDataSetupCsv} block with the DATABASE it seeds (the
     * enclosing connection store's {@code element}; null when no store is
     * in view). */
    public record CsvSetup(String csv, @com.legend.base.Nullable String dbFqn) {
    }

    public ExecutionContext {
        chainMappings = List.copyOf(chainMappings);
        jsonSources = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(jsonSources));
        sqlSetups = List.copyOf(sqlSetups);
        csvSetups = List.copyOf(csvSetups);
        importDataFlowColumns = List.copyOf(importDataFlowColumns);
    }

    /** Whether an execute call's ExecutionContext argument asks for the
     * engine's {@code importDataFlow} option (a literal flag on a
     * RelationalExecutionContext instance, let-bound or literal). */
    public static boolean importDataFlowRequested(@com.legend.base.Nullable TypedSpec contextArg,
            java.util.function.UnaryOperator<TypedSpec> bind) {
        return ContextReading.contextFlag("importDataFlow", contextArg, bind);
    }

    /** This context with the importDataFlow RESULT COLUMNS (the union's
     * primary-key threads the executed projection gains; empty = off). */
    public ExecutionContext withImportDataFlowColumns(
            List<com.legend.compiler.element.type.Type.Column> cols) {
        return cols.equals(importDataFlowColumns) ? this
                : new ExecutionContext(mapping, runtime, chainMappings, jsonSources, sqlSetups,
                        csvSetups, connectionName, quoteIdentifiers, timeZone, databaseType,
                        connectionInstance, storeFqn, driverTablePk, cols, postProcessors, features);
    }

    /** This context with its setup SQL {@code setups} in place of its own (the one-seam program's spike A, 2026-12-03:
     *  the one entry the tests' harness's step after inlining needs to hand back legend-engine's H2 setup SQL in the
     *  text of the database the session runs). */
    public ExecutionContext withSqlSetups(List<String> setups) {
        return setups.equals(sqlSetups) ? this
                : new ExecutionContext(mapping, runtime, chainMappings, jsonSources, setups,
                        csvSetups, connectionName, quoteIdentifiers, timeZone, databaseType,
                        connectionInstance, storeFqn, driverTablePk, importDataFlowColumns, postProcessors, features);
    }

    /** A connection instance as the typer reads it: its class's simple name, and its DatabaseType's name, or null
     *  when the body computes the type -- unknown here, never assumed (invariant 4). */
    public record PlanConnection(String className, @com.legend.base.Nullable String type) {
        // (planText, legend-engine's plan text line for it: moved to the edge's EnginePlans, 2026-11-18, the edge
        // audit's J40 -- the fact stays, its engine spelling is the edge's printer's)
    }

    /** No binding at all (a from() the resolver scopes from its outer context). */
    public static final ExecutionContext NONE = of(Optional.empty(), Optional.empty());

    /** References only — nothing to read off a value. */
    public static ExecutionContext of(Optional<TypedPackageableRef> mapping,
            Optional<TypedPackageableRef> runtime) {
        return new ExecutionContext(mapping, runtime, List.of(), Map.of(), List.of(),
                List.of(), null, false, null, null, null, null, false, List.of(), PostProcessors.NONE, java.util.Set.of());
    }

    /** References plus a chain (a wrapper envelope inheriting a resolver context). */
    public static ExecutionContext of(Optional<TypedPackageableRef> mapping,
            Optional<TypedPackageableRef> runtime, List<String> chainMappings,
            Map<String, String> jsonSources) {
        return new ExecutionContext(mapping, runtime, chainMappings, jsonSources,
                List.of(), List.of(), null, false, null, null, null, null, false, List.of(), PostProcessors.NONE, java.util.Set.of());
    }

    /** This context with the given mapping reference. */
    public ExecutionContext withMapping(Optional<TypedPackageableRef> m) {
        return new ExecutionContext(m, runtime, chainMappings, jsonSources, sqlSetups,
                csvSetups, connectionName, quoteIdentifiers, timeZone, databaseType,
                connectionInstance, storeFqn, driverTablePk, importDataFlowColumns, postProcessors, features);
    }

    /** This context with the given runtime reference. */
    public ExecutionContext withRuntime(Optional<TypedPackageableRef> r) {
        return new ExecutionContext(mapping, r, chainMappings, jsonSources, sqlSetups,
                csvSetups, connectionName, quoteIdentifiers, timeZone, databaseType,
                connectionInstance, storeFqn, driverTablePk, importDataFlowColumns, postProcessors, features);
    }

    /** This context with more chain mappings appended (the query-side
     * {@code withChainedMappings} channel joins the runtime's). */
    public ExecutionContext plusChain(List<String> more) {
        if (more.isEmpty()) {
            return this;
        }
        List<String> merged = new ArrayList<>(chainMappings);
        more.stream().filter(m -> !merged.contains(m)).forEach(merged::add);
        return new ExecutionContext(mapping, runtime, merged, jsonSources, sqlSetups,
                csvSetups, connectionName, quoteIdentifiers, timeZone, databaseType,
                connectionInstance, storeFqn, driverTablePk, importDataFlowColumns, postProcessors, features);
    }

    /** This context with the execution OPTIONS read off an execute call's
     * ExecutionContext argument (the engine's exeCtx overload). */
    public ExecutionContext withOptions(@com.legend.base.Nullable TypedSpec contextArg,
            java.util.function.UnaryOperator<TypedSpec> bind) {
        boolean pk = ContextReading.contextFlag("addDriverTablePkForProject", contextArg, bind);
        ExecutionContext out = pk == driverTablePk ? this
                : new ExecutionContext(mapping, runtime, chainMappings, jsonSources, sqlSetups,
                        csvSetups, connectionName, quoteIdentifiers, timeZone, databaseType,
                        connectionInstance, storeFqn, pk, importDataFlowColumns, postProcessors, features);
        return out.withFeatures(ContextReading.contextFeatures(contextArg, bind));
    }

    /** The execute-call context argument's feature flags folded in (an
     *  {@code ExecutionOptionContext}'s {@code FeatureFlagOption.flags}). */
    /** The flags {@code withFeatureFlags} calls inside a query body carry
     *  (the engine's second carrier; ContextReading.treeFeatures). */
    public static java.util.Set<Feature> treeFeatures(java.util.List<TypedSpec> body) {
        return ContextReading.treeFeatures(body);
    }

    public ExecutionContext withFeatures(java.util.Set<Feature> more) {
        if (more.isEmpty() || features.containsAll(more)) {
            return this;
        }
        java.util.Set<Feature> all = java.util.EnumSet.noneOf(Feature.class);
        all.addAll(features);
        all.addAll(more);
        return new ExecutionContext(mapping, runtime, chainMappings, jsonSources, sqlSetups,
                csvSetups, connectionName, quoteIdentifiers, timeZone, databaseType,
                connectionInstance, storeFqn, driverTablePk, importDataFlowColumns, postProcessors,
                java.util.Collections.unmodifiableSet(new java.util.LinkedHashSet<>(all)));
    }

    // (withPostProcessors and PostProcessors.withNonExecutable: gone 2026-11-18, the edge audit's J40 -- legend-engine's
    // nonExecutable post-processor is set by the edge's SQL-text arm alone, through the canonical constructor)

    /** This context with an INHERITED chain when it declares none of its own
     * (a nested from() under a plan execution re-evaluated as a value). */
    public ExecutionContext inheritingChain(List<String> outerChain) {
        return chainMappings.isEmpty() && !outerChain.isEmpty()
                ? new ExecutionContext(mapping, runtime, outerChain, jsonSources,
                        sqlSetups, csvSetups, connectionName, quoteIdentifiers,
                        timeZone, databaseType, connectionInstance, storeFqn, driverTablePk, importDataFlowColumns, postProcessors, features)
                : this;
    }

    /** The from() envelopes under a statement, in tree order — the ONE walk
     * that finds execution contexts (the statement channel establishes each
     * context's setups before the statement runs). */
    public static List<TypedFrom> froms(TypedSpec statement) {
        List<TypedFrom> out = new ArrayList<>();
        ArrayDeque<TypedSpec> work = new ArrayDeque<>();
        work.add(statement);
        while (!work.isEmpty()) {
            TypedSpec t = work.poll();
            if (t instanceof TypedFrom fr) {
                out.add(fr);
            }
            work.addAll(t.children());
        }
        return out;
    }

    // =====================================================================
    // The reader — the only code that knows the runtime value's shape
    // =====================================================================

    /** The language of raw text written for a CONNECTION argument ({@code executeInDb}'s, its helpers inlined and
     *  its lets bound): the database it declares (decision D2, {@link #declaredDatabase}). Refused by name when it
     *  cannot be read, never assumed. */
    public static String rawLanguage(TypedSpec connection) {
        String db = declaredDatabase(connection, reader());
        if (db == null) {
            throw unknownLanguage("executeInDb");
        }
        return db;
    }

    /** The language of the setup SQL this context's connection carries: the database it declares (decision D2).
     *  Refused by name when it cannot be read, never assumed. */
    public String rawLanguage() {
        if (databaseType == null) {
            throw unknownLanguage("setup SQL");
        }
        return databaseType;
    }

    /** {@code what}'s raw text over a connection whose database cannot be read: its language is unknown (D2). */
    static com.legend.error.NotImplementedException unknownLanguage(String what) {
        return new com.legend.error.NotImplementedException(what + " over a connection whose declared database is not"
                + " statically readable: the language of its text is unknown (decision D2)");
    }

    /** The database a CONNECTION argument declares (that type's name), read statically through {@code reader} (its
     *  helper bodies, its let bindings): the value, or a zero-parameter function answering it
     *  ({@code executeInDbToTDS}'s); null when it cannot be read. The language of raw text written for that
     *  connection (decision D2). */
    public static @com.legend.base.Nullable String declaredDatabase(TypedSpec connection, Reader reader) {
        TypedSpec c = connection;
        if (c instanceof TypedLambda l && l.parameters().isEmpty() && !l.body().isEmpty()) {
            c = l.body().get(l.body().size() - 1);
        }
        return reader.read(Optional.empty(), c).databaseType();
    }

    /** A reader with defaults (the only minting of one outside this class:
     * typed-HIR constructors belong to the compiler layers). */
    public static Reader reader() {
        return new Reader();
    }

    /** Reads a context off a runtime ARGUMENT. The argument is a reference,
     * a constructed instance, a let-bound variable (chased through
     * {@link #bind}) or a helper call (its body read raw through
     * {@link #overloads} — at typing nothing is inlined yet; an inlined value
     * needs neither). Field names of the engine's runtime classes are
     * spelled here and nowhere else. */
    public record Reader(
            /** The functions a name declares, for helper calls met in the value: their RAW bodies (typing time). */
            Function<String, List<com.legend.compiler.element.TypedFunction>> overloads,
            /** Chases a variable met in the value to its binding (a let). */
            UnaryOperator<TypedSpec> bind,
            /** Canonicalizes a class name read from an unchecked helper body. */
            UnaryOperator<String> canon,
            /** The database a COPIED connection seeds (structural resolution). */
            Function<TypedCopyInstance, @com.legend.base.Nullable String> dbOfCopy) {

        public Reader() {
            this(f -> List.of(), UnaryOperator.identity(), UnaryOperator.identity(),
                    cp -> null);
        }

        public Reader overloads(Function<String, List<com.legend.compiler.element.TypedFunction>> f) {
            return new Reader(f, bind, canon, dbOfCopy);
        }

        public Reader bind(UnaryOperator<TypedSpec> b) {
            return new Reader(overloads, b, canon, dbOfCopy);
        }

        public Reader canon(UnaryOperator<String> c) {
            return new Reader(overloads, bind, c, dbOfCopy);
        }

        public Reader dbOfCopy(Function<TypedCopyInstance, @com.legend.base.Nullable String> d) {
            return new Reader(overloads, bind, canon, d);
        }

        public ExecutionContext read(Optional<TypedPackageableRef> mapping,
                @com.legend.base.Nullable TypedSpec runtimeArg) {
            return new ContextReading(overloads, bind, canon, dbOfCopy).read(mapping, runtimeArg);
        }

        /** The inline CSV test data {@code runtimeArg} carries: what {@link #read} answers as its context's
         *  {@code csvSetups}, read alone. */
        public List<CsvSetup> csvSetups(TypedSpec runtimeArg) {
            return new ContextReading(overloads, bind, canon, dbOfCopy).csvSetups(runtimeArg);
        }

    }
}
