package com.legend.lowering;

import com.legend.builtin.Pure;
import com.legend.compiler.element.ClassLayouts;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.FoldStrategy;
import com.legend.compiler.spec.typed.TypedAggCol;
import com.legend.compiler.spec.typed.TypedAggregate;
import com.legend.compiler.spec.typed.TypedAsOfJoin;
import com.legend.compiler.spec.typed.TypedCBoolean;
import com.legend.compiler.spec.typed.TypedCDate;
import com.legend.compiler.spec.typed.TypedCDecimal;
import com.legend.compiler.spec.typed.TypedCFloat;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedColSpec;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedCollectionRelation;
import com.legend.compiler.spec.typed.TypedConcatenate;
import com.legend.compiler.spec.typed.TypedCopyInstance;
import com.legend.compiler.spec.typed.TypedDistinct;
import com.legend.compiler.spec.typed.TypedDrop;
import com.legend.compiler.spec.typed.TypedEnumValue;
import com.legend.compiler.spec.typed.TypedExtend;
import com.legend.compiler.spec.typed.TypedExtendAgg;
import com.legend.compiler.spec.typed.TypedExtendWindow;
import com.legend.compiler.spec.typed.TypedFilter;
import com.legend.compiler.spec.typed.TypedFlatten;
import com.legend.compiler.spec.typed.TypedFold;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedFuncCol;
import com.legend.compiler.spec.typed.TypedGroupBy;
import com.legend.compiler.spec.typed.TypedIf;
import com.legend.compiler.spec.typed.TypedJoin;
import com.legend.compiler.spec.typed.TypedJoinSlot;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedLimit;
import com.legend.compiler.spec.typed.TypedMap;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedNavigate;
import com.legend.compiler.spec.typed.TypedNewInstance;
import com.legend.compiler.spec.typed.TypedOver;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedPivot;
import com.legend.compiler.spec.typed.TypedProject;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedRename;
import com.legend.compiler.spec.typed.TypedSelect;
import com.legend.compiler.spec.typed.TypedSerializeGraph;
import com.legend.compiler.spec.typed.TypedSlice;
import com.legend.compiler.spec.typed.TypedSort;
import com.legend.compiler.spec.typed.TypedSortBy;
import com.legend.compiler.spec.typed.TypedSourceUrl;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedTableReference;
import com.legend.compiler.spec.typed.TypedTds;
import com.legend.compiler.spec.typed.TypedUserCall;
import com.legend.compiler.spec.typed.TypedViewRelation;
import com.legend.compiler.spec.typed.TypedVariable;
import com.legend.compiler.spec.typed.TypedWrite;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
import com.legend.error.NotImplementedException;
import com.legend.sql.OutputCol;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;
import com.legend.sql.SqlUnion;
import com.legend.sql.SqlWith;
import com.legend.values.PureDateLiteral;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import com.legend.lowering.Resolvers.ColumnResolver;
import com.legend.lowering.Resolvers.Resolution;
import com.legend.lowering.Resolvers.UnfoldableRef;
import static com.legend.lowering.Resolvers.Resolution.attempt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;
/**
 * Phase I &mdash; relation-pipeline lowering (M2 scope: table/TDS sources +
 * filter/select/rename/sort/slicing/distinct; mappings and class sources are
 * Phase H). One exhaustive dispatch per {@code TypedSpec} kind; every fold
 * decision is {@link Fold}'s; scalar natives are {@link Scalars}'.
 */
public final class Lowerer {

    private int aliasCounter = 0;

    private int tdsCounter;

    /**
     * The CANONICAL class-value layout resolver (ClassLayouts, supplied by the
     * driver): declared stored properties in declaration order — a struct's
     * fields come from the MODEL, never from an instance's value set. Empty
     * when no model rides along (unit tests over pure-relational queries);
     * class values then keep hitting the loud walls.
     */
    private final Function<Type,
            Optional<List<Type.Column>>> classLayout;

    /** Whether a class FQN exists in the driving model (layoutless-LUB detection). */
    private final Predicate<String> classExists;

    /** The canonical layout of a class-typed value (CollectionRelations). */
    Optional<List<Type.Column>> classLayout(Type t) {
        return classLayout.apply(t);
    }

    /** Layout-typing arm ({@link LayoutTypes}) — carries the
     * recursive-layout cycle guard. */
    private final LayoutTypes layoutTypes;

    /** What executes each declaration this lowering meets (untangle step 4a). */
    private final com.legend.platform.ImplementationTable implementations;

    /** No class layouts: a lowering over the given declarations alone. */
    public Lowerer(com.legend.platform.ImplementationTable implementations) {
        this(t -> Optional.empty(), f -> false, implementations);
    }

    public Lowerer(Function<Type, Optional<List<Type.Column>>> classLayout, Predicate<String> classExists,
            com.legend.platform.ImplementationTable implementations) {
        this.classLayout = classLayout;
        this.classExists = classExists;
        this.layoutTypes = new LayoutTypes(classLayout, classExists);
        this.implementations = implementations;
    }

    /** SQL type of a value, seeing through class layouts (structs) before {@link PureSql}. */
    SqlType sqlTypeOf(Type t) {
        return layoutTypes.sqlTypeOf(t);
    }

    /**
     * Enclosing lambda scopes for CORRELATED nesting: when a relation query is
     * lowered INSIDE a lambda (a correlated subquery), the outer lambda's
     * resolver is pushed here so the inner predicate can reference outer rows.
     */
    // relationDepth (the F10 3b "lane flag") DELETED 2026-08-24: the
    // slice-1-3 audit found it WRITE-ONLY — no reader ever landed (the
    // hetero-literal claim it was to gate stayed parked), so the
    // counter, its try/finally, and its mutable-field allowlist row
    // were dead state carried by a stale justification (the unwind
    // ledger row the 2026-08-24 review ordered; the boundary IS the
    // lane when the claim returns).

    private final ArrayDeque<ColumnResolver>
            enclosing = new ArrayDeque<>();

    /** Reads in flight on an enclosing row's behalf: a correlated read, written once in its subquery, which no
     *  pass's fold budget counts ({@link Fold.Budget}; the budget is the pass's own reads'). A refusal on such a read
     *  would fail the INNER pass, whose isolation cannot change an outer row's expression. */
    private int correlatedReads;

    /** The raw grids whose rows the statement reads as their cells ({@link #cellGrids(List)}: each by its authored
     *  text and language), computed once over the whole body before any of it is lowered; null before. */
    private java.util.@com.legend.base.Nullable Set<String> cellGrids;

    /** How deep the lowering is inside a raw grid report's input ({@link #gridReport}): that grid is read as itself. */
    private int reportInputs;

    /** The connection's time zone DateTime literals spell in (engine
     * convertDateToSqlString: the dbTimeZone, default GMT) — batch 86. */
    private @com.legend.base.Nullable String dbTimeZone;

    /** How the target's database computes with a Float literal (register S20, built 2026-11-17, Phase 5b): the
     *  target dialect's, passed by the planner as data (the lowering imports no dialect); a user's Float literal is
     *  built with it, asked only where one is lowered (naming the target can need the runtime's database); none (no
     *  target named) refuses one by name. */
    private java.util.function.Supplier<com.legend.sql.SqlExpr.FloatLit.@com.legend.base.Nullable Kind> floatLiteralKind =
            () -> null;

    public Lowerer withFloatLiteralKind(
            java.util.function.Supplier<com.legend.sql.SqlExpr.FloatLit.@com.legend.base.Nullable Kind> kind) {
        this.floatLiteralKind = kind;
        return this;
    }

    public Lowerer withDbTimeZone(@com.legend.base.Nullable String zone) {
        this.dbTimeZone = zone;
        return this;
    }

    /** Query-level let bindings ({@code |let a = ...; ...$a...}), lowered once. */
    private final Map<String, SqlExpr> letBindings = new HashMap<>();

    /** Pre-bind a free variable to an execution-plan TEMPLATE parameter
     * ({@code ${name}} — the plan printer's vocabulary): the variable
     * resolves through the ordinary let-binding channel. */
    /** VERBATIM equality under the mapping's own definition (NullSemantics.verbatim). */
    private boolean verbatimEquality;
    /** A filter's correlated EXISTS over a to-many join may be written as a join to the distinct keys, where the plan
     *  style's forms choose ({@link LoweringForms#existsJoin}): the planner's own fact of the statement (the edge audit's
     *  J19; a LoweringShape's field until J40, 2026-11-18, when the shape's forms became the plan style's alone). */
    private boolean existsJoinable;
    /** The query's execution feature flags (FeatureRules): builder-style like
     *  the style; LEGACY_SQL_NULL_UNSAFE_EQUALS selects the verbatim equality
     *  form (plain {@code =}) at the four scalar sites. */
    private java.util.Set<com.legend.platform.Feature> features = java.util.Set.of();
    private boolean legacyNullUnsafeEquals;

    /** Lite's own planning options (PlanOption): DETERMINISTIC_AS_OF keeps one right row per as-of match. */
    private boolean deterministicAsOf;

    public Lowerer withOptions(java.util.Set<com.legend.platform.PlanOption> options) {
        this.deterministicAsOf = options.contains(com.legend.platform.PlanOption.DETERMINISTIC_AS_OF);
        return this;
    }

    public Lowerer withFeatures(java.util.Set<com.legend.platform.Feature> features) {
        FeatureRules.requireConsumed(features);
        this.features = features.isEmpty() ? java.util.Set.of() : java.util.EnumSet.copyOf(features);
        this.legacyNullUnsafeEquals = features.contains(
                com.legend.platform.Feature.LEGACY_SQL_NULL_UNSAFE_EQUALS);
        return this;
    }

    // (relationTexts, the plan style's relation-text facet (the separation census's B17, 2026-11-17): gone 2026-11-25,
    // stage B's B2b S5c -- a relation's toString and toCSV are lite's own texts (ProductRelationText, S5a and S5b), and
    // a TDS's csv lite's CSV as toCSV(t) writes it since the user's ruling of 2026-11-25 (S405), legend-engine's text
    // of a last step the doors' Java printer's)

    /** An execution's trace text in a TDS cell (the separation census's B8 (ii), 2026-11-17): the plan style's
     *  {@code traceText}, the id in the product's. A Lowerer no planner handed a style refuses one by name. */
    private java.util.function.Function<SqlExpr, SqlExpr> traceText = id -> {
        throw new IllegalStateException("an execution's trace text in a TDS cell: a Lowerer no planner handed a plan"
                + " style (PlanEnv.configure) has none");
    };

    /** The plan style's trace text ({@code style.traceText}). */
    public Lowerer withTraceText(java.util.function.Function<SqlExpr, SqlExpr> style) {
        this.traceText = style;
        return this;
    }

    /** The plan style's text facets and plain raises (the separation census's B8 and B7, 2026-11-17): the texts only
     *  legend-pure writes ({@link PureOnlyTexts}), asked only when a native's rule meets one, with that call's own
     *  refusal; a DateTime's text in a message and a list's text, the style's forms of the two-form {@link DateTimeTexts}
     *  and {@link ListTexts}; and THE DOOR'S EDITION'S TABLE ({@link EditionTable}): the rows, and the checks its
     *  audience does not write, where a check is the operation alone, the database's own error passing through (the
     *  edge's pure/v1 style, legend-engine's census class A, inside a store query). A Lowerer no planner handed a style
     *  has none and refuses by name when a rule asks (the audit's K6, 2026-11-17: no implicit "no edge" default, G7);
     *  the product's is {@link Styled#PRODUCT}, chosen explicitly. */
    private @com.legend.base.Nullable Styled styled;

    /** The planner's style's text facets and plain raises ({@code PlanEnv.styled}). */
    public Lowerer withStyled(Styled style) {
        this.styled = style;
        return this;
    }

    /** The style's text facets a native's rule reads ({@link Styled}). */
    private Styled styled() {
        Styled s = styled;
        if (s == null) {
            throw new IllegalStateException("a native's text facets and plain raises: a Lowerer no planner handed a"
                    + " plan style (PlanEnv.configure, or withStyled(Styled.PRODUCT) explicitly) has none");
        }
        return s;
    }

    /** legend-engine's result envelope ({@link ResultEnvelopes}, Phase 6's B5, 2026-11-17): the plan style's facet,
     *  asked only when an {@code executeLegendQuery} envelope is lowered, with its refusal. A Lowerer no planner handed a
     *  style refuses it the same way. */
    private java.util.function.Function<java.util.function.Supplier<? extends RuntimeException>, ResultEnvelopes>
            resultEnvelopes = refusal -> {
                throw refusal.get();
            };

    /** The plan style's result-envelope facet, {@code style} its request ({@code (refusal) -> style.facet(..)}). */
    public Lowerer withResultEnvelopes(
            java.util.function.Function<java.util.function.Supplier<? extends RuntimeException>, ResultEnvelopes> style) {
        this.resultEnvelopes = style;
        return this;
    }

    /** The result-envelope facet, the product's refusal {@code refusal}. */
    ResultEnvelopes resultEnvelopes(java.util.function.Supplier<? extends RuntimeException> refusal) {
        return resultEnvelopes.apply(refusal);
    }

    /** A RELATION READ MORE THAN ONCE IS WRITTEN ONCE (2026-11-04, {@link SharedRelations}): a let's value is one node
     *  of the statement's tree wherever its name is read, and it lowers once, a common table expression ({@code
     *  __let<n>}) at the statement's head that each read names. Off where the shape asks
     *  (the shape's form, {@link LoweringForms#relations}) and where the frame extracts the statement's subqueries as its own expressions (the engine's
     *  cteExtractionPostProcessor: {@link #sharingRelations}). */
    private boolean shareRelations = true;
    /** While a statement lowers ({@link #lower(List)}): its shared relations; null between statements. */
    private @com.legend.base.Nullable SharedRelations.Frame sharing;

    /** Whether a relation the statement reads more than once is written once ({@code on}), or at each read as
     *  legend-engine writes it: a frame whose post-processor extracts the statement's subqueries as common table
     *  expressions of its own spelling. */
    public Lowerer sharingRelations(boolean on) {
        this.shareRelations = on;
        return this;
    }

    /** {@code spec}, a relation the statement reads more than once: lowered the first time it is read, its rows a
     *  common table expression of the statement's head; each read the expression by name. Written where it stands at
     *  each read instead: a relation whose order the statement keeps (an ORDER BY at its top: a sort before a
     *  positional read; a union's members, which a graph envelope serializes in their order, {@link
     *  UnionSerialOrder}; a common table expression carries no order), and a bare read of one source (a raw grid, a
     *  table: no larger than a reference to it, and a raw grid's report reads the grid as it is written). */
    private SqlSelect sharedRead(SharedRelations.Frame frame, TypedSpec spec) {
        SqlSource.Cte cte = frame.read.get(spec);
        if (cte == null) {
            SqlSelect body;
            frame.lowering.add(spec);
            try {
                body = relation(spec);
            } finally {
                frame.lowering.remove(spec);
            }
            if (!body.orderBy().isEmpty() || UnionSerialOrder.surfaces(body) || SharedRelations.bare(body)) {
                frame.nodes.remove(spec);
                return body;
            }
            String name = SqlWith.SHARED_PREFIX + frame.written.size();
            frame.written.add(new SqlWith.Cte(name, body));
            cte = new SqlSource.Cte(name, name, body.outputs());
            frame.read.put(spec, cte);
        }
        return SqlSelect.starOf(new SqlSource.Cte(cte.name(), nextAlias(), cte.outputs()));
    }

    /** The equalities standing as POSITIVE CONDITIONS ({@link #asCondition}), by node, while their condition is
     *  lowered. */
    private final java.util.Set<TypedSpec> positiveConditions =
            java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());

    /**
     * {@code condition} is lowered as a POSITIVE CONDITION -- a filter's, a join's, an {@code exists}'s, an
     * {@code if}'s: there the database's "no value" for a comparison one side of which is empty and Pure's false are
     * one answer (the row is not taken, the branch is not chosen), so the equalities it is made of are left as they
     * are written. Those are the equalities reached from {@code condition} through {@code &&} and {@code ||} alone.
     * Every other equality is answered for its empty side where it is written ({@link #written}): a kept value (a
     * column, a query's answer, an aggregate's or a window's input, an operand, a list lambda's result), and
     * anything under a {@code !} or a {@code forAll}, where "no value" is no longer false --
     * {@code filter(r | !($r.nick == 'a' || $r.id == 7))} dropped the row whose nick is empty, where Pure keeps it
     * (so before step 6, and until its closing batch, 2026-11-27).
     *
     * <p>The marks are this condition's alone, taken off once it is lowered: the node may stand elsewhere too (a
     * let's value is one node wherever its name is read).
     */
    private <T> T asCondition(TypedSpec condition, java.util.function.Supplier<T> lowered) {
        return asCondition(condition, condition, lowered);
    }

    /** {@link #asCondition(TypedSpec, java.util.function.Supplier)} where {@code lowered} lowers MORE than the
     *  condition: {@code within} is everything it lowers (a list's {@code exists}: the list too), so a node that
     *  stands in the condition and also outside it (one argument read in the list and in the lambda) has a place
     *  that is no positive one, and is guarded (the final review of the closing batch, S4: counted over the
     *  condition alone, {@code [$b]->exists(x | $x == false || $b)} over {@code $r.nick == 'a'} left the list's
     *  element unguarded). */
    private <T> T asCondition(TypedSpec condition, TypedSpec within, java.util.function.Supplier<T> lowered) {
        java.util.IdentityHashMap<TypedSpec, int[]> positiveAt = new java.util.IdentityHashMap<>();
        countPositive(condition, positiveAt);
        if (positiveAt.isEmpty()) {
            return lowered.get();
        }
        // ONE node may stand at more than one place: the inliner puts a let's value, or an argument, at each of
        // its reads by reference. Only an equality ALL of whose places in this condition are positive is left as
        // written; one that also stands as a value (f(b) = $b || ($b == false) over $r.nick == 'a') is answered
        // for its empty side at every place, which costs the positive place one wrapper and no answer (the
        // architecture audit of step 6: marked by identity alone, the value place went unguarded too)
        java.util.IdentityHashMap<TypedSpec, int[]> places = new java.util.IdentityHashMap<>();
        positiveAt.keySet().forEach(node -> places.put(node, new int[1]));
        countPlaces(within, places);
        List<TypedSpec> marked = new ArrayList<>();
        positiveAt.forEach((node, positive) -> {
            if (positive[0] == java.util.Objects.requireNonNull(places.get(node))[0] && positiveConditions.add(node)) {
                marked.add(node);
            }
        });
        try {
            return lowered.get();
        } finally {
            marked.forEach(positiveConditions::remove);
        }
    }

    /** The equalities reached from {@code condition} through {@code &&} and {@code ||} alone, each with how many
     *  times it is so reached. */
    private void countPositive(TypedSpec condition, java.util.IdentityHashMap<TypedSpec, int[]> out) {
        if (condition instanceof TypedNativeCall n) {
            if (isFamily(n, com.legend.builtin.Comparisons.EQUAL) && n.args().size() == 2) {
                out.computeIfAbsent(n, k -> new int[1])[0]++;
            } else if (isFamily(n, Pure.AT_BOOLEAN_AND) || isFamily(n, Pure.AT_BOOLEAN_OR)) {
                n.args().forEach(a -> countPositive(a, out));
            }
        }
    }

    /** Every place each of {@code counted}'s nodes stands beneath {@code t}, by reference. */
    private static void countPlaces(TypedSpec t, java.util.IdentityHashMap<TypedSpec, int[]> counted) {
        int[] here = counted.get(t);
        if (here != null) {
            here[0]++;
        }
        for (TypedSpec k : t.children()) {
            countPlaces(k, counted);
        }
    }

    /** {@code condition} lowered by {@code columns}, as a positive condition where {@code positive}. */
    private SqlExpr predicate(TypedSpec condition, boolean positive, ColumnResolver columns) {
        return positive ? asCondition(condition, () -> scalar(condition, columns)) : scalar(condition, columns);
    }

    /**
     * {@code call} WRITTEN by its rule over its lowered arguments: the one place the lowering picks a scalar native's
     * rule ({@link Scalars#lower}). Then, for an equality: the mapping's own definition and legend-engine's
     * null-unsafe mode keep the plain {@code =} ({@link NullSemantics#verbatim}); any other is answered for its empty
     * sides as its audience answers ({@link EditionTable#emptySideIsFalse}, {@link Equalities#emptySidesAsPure}).
     * Here, because every position passes here: a window's column and a reducer's input never pass {@link #scalar}.
     */
    private SqlExpr written(TypedNativeCall call, List<SqlExpr> args) {
        SqlExpr result;
        try {
            result = written0(call, args);
        } catch (RuntimeException x) {
            try {
                s7threw(call, args, x);
            } catch (Throwable t) {
                com.legend.compiler.spec.typed.S7Probe.count("PROBE-ERROR\tthrew\t" + t.getClass().getSimpleName());
            }
            throw x;
        }
        try {
            s7probe(call, args, result);
        } catch (Throwable t) {
            com.legend.compiler.spec.typed.S7Probe.count("PROBE-ERROR\t" + t.getClass().getSimpleName() + "\t"
                    + com.legend.compiler.spec.typed.S7Probe.clip(String.valueOf(t.getMessage()), 160));
        }
        return result;
    }

    // ---- PROBE (slice 7 research; never committed) ------------------------------------------------------------------

    private static final java.util.Set<String> S7_FAMILIES = java.util.Set.of(
            "meta::pure::functions::boolean::equal", "meta::pure::functions::boolean::eq",
            "meta::pure::functions::boolean::lessThan", "meta::pure::functions::boolean::lessThanEqual",
            "meta::pure::functions::boolean::greaterThan", "meta::pure::functions::boolean::greaterThanEqual",
            "meta::pure::functions::collection::in", "meta::pure::functions::collection::contains",
            "meta::pure::functions::collection::indexOf", "meta::pure::functions::collection::removeDuplicates",
            Pure.Lite.LESS_THAN_ANY, Pure.Lite.LESS_THAN_EQUAL_ANY, Pure.Lite.GREATER_THAN_ANY,
            Pure.Lite.GREATER_THAN_EQUAL_ANY, Pure.Lite.HAS_SAME_ELEMENTS);

    static String s7door(EditionTable table) {
        String name = table.getClass().getSimpleName();
        if (!name.equals("EngineTable")) {
            return name;
        }
        try {
            java.lang.reflect.Field stamps = table.getClass().getDeclaredField("stamps");
            java.lang.reflect.Field tests = table.getClass().getDeclaredField("testBodies");
            stamps.setAccessible(true);
            tests.setAccessible(true);
            boolean s = stamps.getBoolean(table);
            boolean t = tests.getBoolean(table);
            return "EngineTable." + (s && t ? "TESTS" : s ? "DOOR" : t ? "?" : "PCT");
        } catch (ReflectiveOperationException e) {
            return name + "?";
        }
    }

    private static String s7sides(TypedNativeCall call) {
        StringBuilder b = new StringBuilder();
        for (TypedSpec a : call.args()) {
            if (b.length() > 0) {
                b.append(',');
            }
            String t = a.info().type().typeName();
            b.append(t.substring(t.lastIndexOf(':') + 1)).append(a.info().multiplicity());
        }
        return b.toString();
    }

    /** PROBE: the rule that lowered {@code call} threw. */
    private void s7threw(TypedNativeCall call, List<SqlExpr> args, RuntimeException x) {
        String q = com.legend.builtin.Comparisons.name(call.callee().qualifiedName());
        if (!S7_FAMILIES.contains(q)) {
            return;
        }
        EditionTable table = styled().edition();
        String would = "-";
        com.legend.compiler.spec.typed.S7Probe.Origin o = com.legend.compiler.spec.typed.S7Probe.of(call);
        String typer = o == null ? "?" : o.typer;
        if (table instanceof LiteEditionTable && (typer.endsWith("/Engine") || typer.endsWith("/Pure"))
                && !q.startsWith("meta::legend::lite::")) {
            try {
                Scalars.threeNumberTypesAndWrittenDatePrecision(call, args);
                would = "UPSTREAM-RULE-WOULD-NOT-THROW";
            } catch (RuntimeException y) {
                would = "upstream-rule-throws-too";
            }
        }
        String key = "THREW\t" + s7door(table) + "\t" + q.substring(q.lastIndexOf(':') + 1) + "/" + call.args().size()
                + "\t" + x.getClass().getSimpleName() + "\t" + com.legend.compiler.spec.typed.S7Probe.describe(call)
                + "\t" + would;
        com.legend.compiler.spec.typed.S7Probe.count(key);
        com.legend.compiler.spec.typed.S7Probe.detail(key, 4, com.legend.compiler.spec.typed.S7Probe.clip(
                String.valueOf(x.getMessage()), 300));
    }

    private void s7probe(TypedNativeCall call, List<SqlExpr> args, SqlExpr actual) {
        String q = com.legend.builtin.Comparisons.name(call.callee().qualifiedName());
        if (!S7_FAMILIES.contains(q)) {
            return;
        }
        String place = verbatimEquality ? "verbatim" : legacyNullUnsafeEquals ? "legacyNullUnsafe"
                : positiveConditions.contains(call) ? "positive" : "value";
        com.legend.model.FunctionId id = call.callee().id();
        String whose = com.legend.builtin.Comparisons.emptySideByPlace(id) ? "DOOR'S (legend-engine's equality)"
                : com.legend.builtin.Comparisons.aDoors(id) ? "DOOR'S" : "lite's";
        com.legend.compiler.spec.typed.S7Probe.count("CALL\t" + s7door(styled().edition()) + "\t"
                + com.legend.compiler.spec.typed.S7Probe.describe(call) + "\t" + whose + "\t"
                + (call.outsideStore() ? "outside a store" : "not stamped outside") + "\t" + place);
    }

    private SqlExpr written0(TypedNativeCall call, List<SqlExpr> args) {
        SqlExpr e = Scalars.lower(call, args, features, implementations, styled());
        if (verbatimEquality || legacyNullUnsafeEquals) {
            return NullSemantics.verbatim(true, e);
        }
        if (isFamily(call, Pure.AT_BOOLEAN_EQUAL) && call.args().size() == 2
                && productsOwn(call)) {
            // the product's own == of two lists of one compared kind: the one "same values" instruction over the
            // two side values (step 6B, slice 1); a door's rule keeps its own writing
            WholeComparisons planner = wholeComparisons;
            e = Equalities.asSameValues(call, e, side -> planner == null ? null : planner.sideRows(side),
                    boundSides != null);
        }
        if (boundSides != null && wholeComparisons != null && Equalities.membershipList(call) instanceof TypedSpec list
                && productsOwn(call)
                && wholeComparisons.sideRows(list) instanceof SqlQuery rows) {
            // the product's own contains or in over a list side BOUND ONCE (an assert as the membership it means):
            // the bound rows ride the membership, for a database that has no list membership to read
            e = Equalities.amongRows(e, rows);
        }
        // SPIKE (slice 7, twins): every equality answers for its empty sides as Pure does, but legend-engine's own
        // inside a store query, where its statement leaves the database's answer (the function says so; the stamp
        // says where the call runs)
        return isFamily(call, com.legend.builtin.Comparisons.EQUAL) && call.args().size() == 2
                && (!com.legend.builtin.Comparisons.emptySideByPlace(call.callee().id()) || call.outsideStore())
                ? Equalities.emptySidesAsPure(call, e, positiveConditions.contains(call)) : e;
    }

    /** The list natives whose lambda is read as a positive condition: an element is kept, or found, where it is true. */
    private static final java.util.Set<com.legend.model.FunctionId> POSITIVE_LIST_PREDICATES = java.util.Set.of(
            com.legend.model.FunctionId.of(Pure.EXISTS__T_MANY__FUNCTION_1),
            com.legend.model.FunctionId.of(Pure.FIND__T_MANY__FUNCTION_1));

    /** {@code n}'s arguments lowered (a unary lambda by the binding convention, {@link LambdaBinding}); a list's
     *  {@code exists} or {@code find} reads its lambda's answer as a positive condition ({@link #asCondition}). */
    private List<SqlExpr> nativeArgs(TypedNativeCall n, ColumnResolver columns) {
        if (n.args().size() == 2 && n.args().get(1) instanceof TypedLambda test && !test.body().isEmpty()
                && POSITIVE_LIST_PREDICATES.contains(n.callee().id())) {
            return asCondition(LambdaBinding.last(test), n,
                    () -> LambdaBinding.lowerNativeArgs(n, columns, this::scalar));
        }
        return LambdaBinding.lowerNativeArgs(n, columns, this::scalar);
    }

    /** The planner's answers for comparisons of two whole sides ({@link #withWholeComparisons}); null where no
     *  planner gave any (a lowerer made outside the planner's roads). */
    private @com.legend.base.Nullable WholeComparisons wholeComparisons;

    /** A comparison of two WHOLE sides (computed lists, maps, tables) is answered by {@code planner}'s statement for
     *  it ({@link WholeComparisons}; the edition program's step 6, 2026-11-27): as the body's last statement that
     *  statement is the statement ({@link #wholeAnswer}); inside an expression it is read as one value
     *  ({@link #wholeSides}); so the comparison answers the same wherever it stands. The planner is asked only for
     *  a comparison the door's table named no rule for ({@link Scalars#doorsRule}): it knows nothing of doors. */
    public Lowerer withWholeComparisons(WholeComparisons planner) {
        this.wholeComparisons = planner;
        return this;
    }

    /** {@code hasSameElements} of two sides that are list VALUES of one compared kind, as the instruction over the
     *  two values ({@link Equalities#asSameElements}); null for any other pair (a table has no value, and is never
     *  lowered as one here: the types say first). */
    private @com.legend.base.Nullable SqlExpr sameElementsOfTwoValues(TypedNativeCall n, ColumnResolver columns) {
        if (n.args().size() != 2) {
            return null;
        }
        TypedSpec left = n.args().get(0);
        TypedSpec right = n.args().get(1);
        // (a side the types say holds nothing, the written empty list: the two hold the same elements only where
        // the other is empty too -- Equalities.asSameElements answers it over the two values, with no statement of
        // its own)
        boolean nil = PlatformTypes.isNil(left.info().type()) || PlatformTypes.isNil(right.info().type());
        if (Type.isRelation(left.info().type()) || Type.isRelation(right.info().type())
                || !(nil || SideEqualities.comparedAsValues(left.info().type(), right.info().type())
                        || SideEqualities.heldInOneKind(left, right))) {
            return null;
        }
        WholeComparisons planner = wholeComparisons;
        return Equalities.asSameElements(n, List.of(scalar(left, columns), scalar(right, columns)),
                side -> planner == null ? null : planner.sideRows(side));
    }

    /** Whether {@code call} is lowered by the product's own rule: the door that admitted the code named no rule
     *  for it ({@link Scalars#doorsRule}). The ONE place the lowering's comparison arms ask the door's table
     *  (step 6B part 2: seven arms each asked it themselves). */
    private boolean productsOwn(TypedNativeCall call) {
        // SPIKE (slice 7, twins): read off the call -- a door's comparison is a function of its own
        return !com.legend.builtin.Comparisons.aDoors(call.callee().id());
    }

    /** {@code n}'s two sides of instances of one class as the one "same values" instruction over the two lists
     *  ({@link InstanceEquality#sameInstances}); null for any other pair, and where the door named a rule for the
     *  call (it is lowered by that rule). */
    private @com.legend.base.Nullable SqlExpr sameInstances(TypedNativeCall n, boolean anyOrder,
            ColumnResolver columns) {
        if (instanceKeysOf == null || n.args().size() != 2 || verbatimEquality || legacyNullUnsafeEquals
                || !SideEqualities.comparableInstances(n.args().get(0), n.args().get(1))
                || !productsOwn(n)) {
            return null;
        }
        WholeComparisons planner = wholeComparisons;
        return InstanceEquality.sameInstances(n, anyOrder, instanceKeysOf, this::sqlTypeOf, s -> scalar(s, columns),
                () -> "_iq" + aliasCounter++, side -> planner == null ? null : planner.sideRows(side),
                side -> planner != null && planner.tracksIdentity(side), boundSides != null);
    }

    /** {@code n}, an {@code ==} of two containers a database's own comparison gets wrong (maps, Lists that hold
     *  maps or objects), by what each is compared by ({@link ComparedBy}): one value each, or ({@code many}) lists
     *  of them; null for any other pair, and where the door named a rule for the call. */
    private @com.legend.base.Nullable SqlExpr containers(TypedNativeCall n, ColumnResolver columns, boolean many) {
        if (instanceKeysOf == null || n.args().size() != 2 || verbatimEquality || legacyNullUnsafeEquals
                || !ComparedBy.container(n.args().get(0).info().type())
                || !ComparedBy.container(n.args().get(1).info().type())
                || many != (n.args().get(0).info().multiplicity().isMany()
                        || n.args().get(1).info().multiplicity().isMany())
                || !productsOwn(n)) {
            return null;
        }
        List<SqlExpr> sides = List.of(scalar(n.args().get(0), columns), scalar(n.args().get(1), columns));
        return many ? ComparedBy.sameMany(n, sides, false, this::sqlTypeOf, instanceKeysOf,
                () -> "_cb" + aliasCounter++)
                : ComparedBy.sameOnes(n, sides, this::sqlTypeOf, instanceKeysOf, () -> "_cb" + aliasCounter++);
    }

    /**
     * {@code n}, a {@code contains} or an {@code in} whose collection is ONE List and whose value is a List (step 6B
     * part 2, found by the grid): a written list of one value is that value, so {@code list([1, 1])->in([list([1,
     * 1])])} arrives with the one List as its collection -- which holds that List, never the List's elements. The
     * value is among it where the two Lists are the same. Until this the List was sought among the other's
     * elements: a database error on one database, false on another. Null for any other call.
     */
    private @com.legend.base.Nullable SqlExpr oneListAmongItself(TypedNativeCall n, ColumnResolver columns) {
        TypedSpec list = Equalities.membershipList(n);
        if (list == null || instanceKeysOf == null) {
            return null;
        }
        TypedSpec needle = n.args().get(list == n.args().get(0) ? 1 : 0);
        if (list.info().multiplicity().isMany() || needle.info().multiplicity().isMany()
                || !PlatformTypes.isListCarrier(list.info().type())
                || !PlatformTypes.isListCarrier(needle.info().type()) || !productsOwn(n)) {
            return null;
        }
        SqlExpr held = scalar(list, columns);
        SqlExpr sought = scalar(needle, columns);
        SqlExpr reduced = ComparedBy.sameOnes(list, held, needle, sought, this::sqlTypeOf, instanceKeysOf,
                () -> "_cb" + aliasCounter++);
        return SqlExpr.Call.of(SqlFn.COALESCE, reduced != null ? reduced
                : SqlExpr.Call.of(SqlFn.NULL_SAFE_EQUAL, held, sought), new SqlExpr.BoolLit(false));
    }

    /** {@code n}, a {@code contains}, an {@code in} or an {@code indexOf} over such containers
     *  ({@link ComparedBy#among}); null for any other call, and where the door named a rule for it. */
    private @com.legend.base.Nullable SqlExpr amongContainers(TypedNativeCall n, ColumnResolver columns) {
        if (instanceKeysOf == null || n.args().size() != 2) {
            return null;
        }
        boolean place = "meta::pure::functions::collection::indexOf".equals(n.callee().qualifiedName());
        TypedSpec list = place ? n.args().get(0) : Equalities.membershipList(n);
        if (list == null) {
            return null;
        }
        TypedSpec needle = n.args().get(list == n.args().get(0) ? 1 : 0);
        if (!ComparedBy.container(list.info().type()) || !ComparedBy.container(needle.info().type())
                || !productsOwn(n)) {
            return null;
        }
        return ComparedBy.among(list, scalar(list, columns), needle, scalar(needle, columns), place,
                this::sqlTypeOf, instanceKeysOf, () -> "_cb" + aliasCounter++);
    }

    /** {@code n}, a {@code removeDuplicates}, a {@code distinct} or an {@code isDistinct} over such containers
     *  ({@link ComparedBy#withoutDuplicates}); null for any other call, and where the door named a rule for it. */
    private @com.legend.base.Nullable SqlExpr distinctContainers(TypedNativeCall n, ColumnResolver columns) {
        String callee = n.callee().qualifiedName();
        boolean distinct = "meta::pure::functions::collection::isDistinct".equals(callee);
        if (instanceKeysOf == null || n.args().size() != 1 || !(distinct
                || "meta::pure::functions::collection::removeDuplicates".equals(callee)
                || "meta::pure::functions::collection::distinct".equals(callee))
                || !ComparedBy.container(n.args().get(0).info().type()) || !productsOwn(n)) {
            return null;
        }
        return ComparedBy.withoutDuplicates(n.args().get(0), scalar(n.args().get(0), columns), distinct,
                this::sqlTypeOf, instanceKeysOf, () -> "_cb" + aliasCounter++);
    }

    /** {@code n}'s two sides, each ONE map, compared as values ({@link Equalities#sameMaps}); null for any other
     *  pair, and where the door named a rule for the call. */
    private @com.legend.base.Nullable SqlExpr sameMaps(TypedNativeCall n, ColumnResolver columns) {
        if (n.args().size() != 2 || verbatimEquality || legacyNullUnsafeEquals
                || !PlatformTypes.isMapCarrier(n.args().get(0).info().type())
                || !PlatformTypes.isMapCarrier(n.args().get(1).info().type())
                || n.args().get(0).info().multiplicity().isMany() || n.args().get(1).info().multiplicity().isMany()
                || !productsOwn(n)) {
            return null;
        }
        WholeComparisons planner = wholeComparisons;
        List<com.legend.sql.@com.legend.base.Nullable SqlType> held = new ArrayList<>();
        for (TypedSpec side : n.args()) {
            SqlQuery rows = planner == null ? null : planner.sideRows(side);
            held.add(rows == null ? null : rows.outputs().get(0).type());
        }
        List<SqlExpr> sides = List.of(scalar(n.args().get(0), columns), scalar(n.args().get(1), columns));
        SqlExpr same = Equalities.sameMaps(sides, held);
        if (same != null || instanceKeysOf == null) {
            return same;
        }
        same = InstanceEquality.sameMapsOfInstances(n, sides, held, instanceKeysOf);
        // (any other two maps by the one reduction of containers, which refuses by name what it has no typed
        // comparison for -- never the database's own comparison of two maps)
        return same != null ? same : ComparedBy.sameOnes(n, sides, this::sqlTypeOf, instanceKeysOf,
                () -> "_cb" + aliasCounter++);
    }

    /** {@code n}, a {@code contains} or an {@code in} of an instance among instances of its class, by what an
     *  instance is compared by ({@link InstanceEquality#memberInstances}); null for any other call, and where the
     *  door named a rule for it. */
    private @com.legend.base.Nullable SqlExpr memberInstances(TypedNativeCall n, ColumnResolver columns) {
        if (instanceKeysOf == null || n.args().size() != 2 || Equalities.membershipList(n) == null
                || !SideEqualities.comparableInstances(n.args().get(0), n.args().get(1))
                || !productsOwn(n)) {
            return null;
        }
        WholeComparisons planner = wholeComparisons;
        // (the collection's rows ride wherever it has rows of its own, bound once or not: a database that holds an
        // instance as a JSON text has no membership of instances but among their rows)
        return InstanceEquality.memberInstances(n, instanceKeysOf, this::sqlTypeOf, s -> scalar(s, columns),
                () -> "_iq" + aliasCounter++, side -> planner == null ? null : planner.sideRows(side),
                side -> planner != null && planner.tracksIdentity(side), boundSides != null);
    }

    /** {@code n}, met inside an expression, as the planner's statement for a comparison of two whole sides, one
     *  value; null where the door named a rule for the call (it is lowered by that rule), or the planner has no
     *  statement for it. */
    private @com.legend.base.Nullable SqlExpr wholeSides(TypedNativeCall n) {
        if (wholeComparisons == null || !productsOwn(n)) {
            return null;
        }
        @com.legend.base.Nullable SqlQuery planned = wholeComparisons.insideAnExpression(n);
        return planned == null ? null : new SqlExpr.ScalarSubquery(planned);
    }

    /** {@code body}'s answer where its LAST statement is a comparison of two whole sides ({@code ==},
     *  {@code hasSameElements}, or {@code !} of one) that the product's own rule lowers and the planner plans: the
     *  planner's statement, which IS the statement (no wrapper, nothing pruned or rebound: it is whole as planned).
     *  Null for every other body, which is lowered as it always was. Asked before the lets are lowered: the planner
     *  plans each side with the lets it reads. */
    private @com.legend.base.Nullable SqlQuery wholeAnswer(List<TypedSpec> body) {
        if (wholeComparisons == null || body.isEmpty()) {
            return null;
        }
        TypedSpec root = body.get(body.size() - 1);
        boolean negated = false;
        if (root instanceof TypedNativeCall not && not.args().size() == 1 && isFamily(not, Pure.AT_BOOLEAN_NOT)) {
            negated = true;
            root = not.args().get(0);
        }
        if (!(root instanceof TypedNativeCall comparison) || comparison.args().size() != 2
                || !isFamily(comparison, Pure.AT_BOOLEAN_EQUAL)
                        && !Pure.AT_LEGEND_LITE_HAS_SAME_ELEMENTS.contains(comparison.callee().id())
                || !productsOwn(comparison)) {
            return null;
        }
        return wholeComparisons.asTheStatement(comparison, negated);
    }

    /** A filter's correlated EXISTS over a to-many join is one the plan style's forms may write as a join to the distinct
     *  keys ({@link LoweringForms#existsJoin}; the edge audit's J19: the product's form keeps the EXISTS). */
    public Lowerer withExistsJoinable() {
        this.existsJoinable = true;
        return this;
    }

    /** STREAMING graph root (driver opt-in) — see {@link
     *  StreamingGraphRoot}; nested serializes keep aggregating. */
    private boolean streamingGraphRoot;

    public Lowerer withStreamingGraphRoot() {
        this.streamingGraphRoot = true;
        return this;
    }

    /** F13 site-id minter (driver opt-in, rides an identity layout):
     * {@code __id} mints per construction-site NODE, never per
     * evaluation. Null = a lane with no identity. */
    private @com.legend.base.Nullable Function<Object, String> instanceIdOf;

    /** F13c/D91 — the driver-supplied {@code <<equality.Key>>} resolver
     * (EqualityKeys.resolve over the model): the in-SQL eq/equal arm
     * compiles instance equality from the SAME canon the verdict layer
     * uses. D91 armed it on EVERY lane — a keyed class's equal() is the
     * key relation wherever it lowers; only the IDENTITY pieces (eq,
     * keyless equal) stay verdict-lane-gated via {@code instanceIdOf}
     * and the {@code __id} layout field. */
    private @com.legend.base.Nullable Function<Type,
            com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys>
            instanceKeysOf;

    public Lowerer withInstanceIds(Function<Object, String> ids) {
        this.instanceIdOf = ids;
        return this;
    }

    /** Whether every object carries its identity and its class (the object layout,
     *  docs/OBJECT_IDENTITY_2026_10_20.md §3.1): its ids minted at {@code sites}. */
    private boolean objectIdentity;

    /** Whether a scalar root shows its objects' declared properties alone: the statement executor's value lane reads
     *  the struct whole into its result, where no synthetic field may show (§3.4); the plan path's writers strip them. */
    private boolean declaredEgress;

    public Lowerer withDeclaredEgress() {
        this.declaredEgress = true;
        return this;
    }

    /** The maps around the lowering's current point that lower to a list lambda, outermost first: each one's element
     *  parameter and the variable its position is read from (§3.2). */
    private final java.util.ArrayList<String[]> iterationPositions = new java.util.ArrayList<>();

    /** The position variables an object's id read: their lambdas take the position as a second parameter. */
    private final java.util.Set<String> positionsRead = new java.util.HashSet<>();

    /** The id of the objects {@code node} builds: its evaluation's site, then the position of the element of each map it
     *  is evaluated in (docs/OBJECT_IDENTITY_2026_10_20.md §3.2). Where the product does not track the evaluations
     *  (§4), none: a construction the compiler builds after the inliner (a store row's object, the resolver's, the same
     *  node for every row) and one in a fold's reducer (once for every iteration); reading the identity of such an
     *  object raises by name ({@link CanonicalRenderSql#trackedId}). The statement executor's verdict lane (the legacy
     *  judge, deleted by the plan path program's last step) keeps its id per node there, and reads the positions too. */
    private @com.legend.base.Nullable SqlExpr objectId(TypedSpec node,
            com.legend.compiler.spec.typed.Evaluation evaluation) {
        if (instanceIdOf == null) {
            return null;
        }
        if (objectIdentity && (!evaluation.complete() || !evaluation.tracked())) {
            return new SqlExpr.Cast(new SqlExpr.NullLit(), SqlType.Scalar.VARCHAR, SqlExpr.Reason.DECLARED);
        }
        String id = instanceIdOf.apply(evaluation.complete() ? evaluation.site() : node);
        if (evaluation.iterations().isEmpty()) {
            return new SqlExpr.StringLit(id);
        }
        List<SqlExpr> parts = new java.util.ArrayList<>();
        parts.add(new SqlExpr.StringLit(id + "#"));
        int from = 0;
        for (String element : evaluation.iterations()) {
            int k = from;
            while (k < iterationPositions.size() && !iterationPositions.get(k)[0].equals(element)) {
                k++;
            }
            if (k == iterationPositions.size()) {
                throw new com.legend.error.NotImplementedException("an object built for each element of a map over $"
                        + element + " that does not lower to a list (a relation's rows, a store's) has no identity"
                        + " of its own yet (docs/OBJECT_IDENTITY_2026_10_20.md §4.1)");
            }
            if (parts.size() > 1) {
                parts.add(new SqlExpr.StringLit("."));
            }
            String position = iterationPositions.get(k)[1];
            positionsRead.add(position);
            parts.add(new SqlExpr.Cast(SqlExpr.Column.derived(null, position), SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR));
            from = k + 1;
        }
        return new SqlExpr.Call(SqlFn.CONCAT, parts);
    }

    /** A map's mapper over {@code element}, a list lambda: an object its body builds is built once per element, so its
     *  id reads the element's position, which the lambda then takes as its second parameter
     *  (docs/OBJECT_IDENTITY_2026_10_20.md §3.2; every dialect's list_transform takes it). */
    SqlExpr.Lambda iterating(String element, java.util.function.Supplier<SqlExpr> body) {
        if (instanceIdOf == null) {
            return new SqlExpr.Lambda(List.of(element), body.get());
        }
        String position = "_ix" + aliasCounter++;
        iterationPositions.add(new String[] {element, position});
        SqlExpr b;
        try {
            b = body.get();
        } finally {
            iterationPositions.remove(iterationPositions.size() - 1);
        }
        return new SqlExpr.Lambda(positionsRead.remove(position) ? List.of(element, position) : List.of(element), b);
    }

    /** Every object carries its identity: its id, minted by {@code ids} from its site (docs/OBJECT_IDENTITY_2026_10_20.md
     *  §3.2): the program's {@link ObjectSites}, one per program and shared by every statement of it (B9). */
    public Lowerer withObjectIdentity(Function<Object, String> ids) {
        this.instanceIdOf = ids;
        this.objectIdentity = true;
        return this;
    }

    public Lowerer withInstanceKeys(
            Function<Type, com.legend.compiler.element
                    .@com.legend.base.Nullable EqualityKeys> keys) {
        this.instanceKeysOf = keys;
        return this;
    }

    public Lowerer bindPlanParam(SqlExpr.PlanParam proto) {
        letBindings.put(proto.name(), proto);
        return this;
    }

    /**
     * {@code bound}, a DateTime parameter read on a connection with a time zone, as that zone's wall time: upstream's
     * {@code processDatePlaceHolder} wraps such a placeholder in {@code GMTtoTZ} (dbExtension.pure, a value converted
     * from GMT to the connection's zone, as a literal is: {@link MatchFold#dateLit}) -- here the database converts it
     * ({@code TIMEZONE(zone, TIMEZONE('UTC', p))}, the local-in rule), planned once (the re-audit's B-2, 2026-11-09). A
     * Date parameter there is refused by name: upstream converts a date-time value and leaves a date-only one
     * ({@code PlanDateParameterDateFormat}: the value's shape decides), which one placeholder of a declared type cannot
     * tell apart. Any other expression, and every parameter on a GMT or UTC connection, as it is.
     */
    private @com.legend.base.Nullable SqlExpr zoned(@com.legend.base.Nullable SqlExpr bound) {
        String zone = dbTimeZone;
        if (!(bound instanceof SqlExpr.PlanParam p) || p.declared() == null || zone == null || zone.equals("GMT")
                || zone.equals("UTC")) {
            return bound;
        }
        return switch (p.declared()) {
            case FLOAT, DECIMAL, NUMBER -> bound;
            case DATE -> throw new com.legend.error.NotImplementedException("the Date parameter '" + p.name()
                    + "' on a connection whose time zone is " + zone + ": upstream converts a date-time value to it and"
                    + " leaves a date-only one, which a placeholder of the declared type cannot tell apart");
            case DATE_TIME -> new SqlExpr.Call(SqlFn.TIMEZONE, List.of(new SqlExpr.StringLit(zone),
                    new SqlExpr.Call(SqlFn.TIMEZONE, List.of(new SqlExpr.StringLit("UTC"), bound))));
        };
    }

    /**
     * Lower a typed QUERY BODY: leading {@code let} statements bind their
     * lowered values into query scope (substitution — the lean output has no
     * trace of the lets); the final statement is the query.
     */
    public SqlQuery lower(List<TypedSpec> body) {
        com.legend.base.RunScope.planning("lower a spec");
        // a comparison of two whole sides as the body's answer: the planner's statement for it (wholeAnswer)
        SqlQuery whole = wholeAnswer(body);
        if (whole != null) {
            return whole;
        }
        if (cellGrids == null) {
            cellGrids = cellGrids(body);   // before the lets are lowered (withQueryLets)
        }
        TypedSpec root = withQueryLets(body);
        SqlQuery q;
        if (sharing == null && shareRelations) {
            // a relation read more than once, written once (SharedRelations; J23)
            q = sharedLower(root);
        } else {
            q = lower(root);
        }
        // J-tail: demand-driven subselect column pruning (engine parity —
        // isolated composites enumerate only consumed columns)
        if (scalarRootShape(root)) {
            // P1a (E3, ruled 2026-11-12): what the root's FROM-less select writes more than once, computed once
            // under it (LetBinding); the query as it was where nothing repeats
            q = LetBinding.bindRepeats(q);
        }
        // a count of rows a declared key makes one is 1 (KeyedCounts: the time model's D2), then the unread pruned
        return SubselectPrune.prune(KeyedCounts.fold(q, tableKeys), true);
    }

    /** {@code root} lowered with each relation it reads more than once written once (SharedRelations): the statement's
     *  own names are its query lets and plan parameters, which its head reads as every part of it does. */
    private SqlQuery sharedLower(TypedSpec root) {
        SharedRelations.Frame frame =
                new SharedRelations.Frame(SharedRelations.of(root, new java.util.HashSet<>(letBindings.keySet())));
        sharing = frame;
        try {
            SqlQuery reads = lower(root);   // first: the reads write the expressions
            return SqlWith.prepend(List.copyOf(frame.written), reads);
        } finally {
            sharing = null;
        }
    }

    /**
     * Lower a STORE WRITE's body (docs/WRITES_DESIGN_2026_10_18.md §4, L1): leading {@code let}s bound as
     * {@link #lower(List)} binds them, the last statement a write into a store table, lowered to the DML statement that
     * writes it: {@code rel->write(#>{db.t}#)} the relation's rows inserted into the table's columns of their names
     * ({@link com.legend.sql.SqlDml.InsertSelect}); {@code delete(r | pred)} and {@code update(r | pred, ~[c: r | e])}
     * the predicate and the values read over the table's own row ({@link com.legend.sql.SqlDml.DeleteWhere},
     * {@link com.legend.sql.SqlDml.Update}); {@code rel->merge(#>{db.t}#, ~[keys])} the rows upserted by key
     * ({@link com.legend.sql.SqlDml.Merge}). The statement's count is the database's (the executor's update count).
     */
    public com.legend.sql.SqlDml lowerStoreWrite(List<TypedSpec> body) {
        com.legend.base.RunScope.planning("lower a spec");
        TypedSpec root = withQueryLets(body);
        return switch (root) {
            case TypedWrite w when w.destination().isPresent()
                    && w.destination().get() instanceof TypedTableReference t -> {
                SqlQuery rows = writtenRows(w.source(), t, "write");
                List<String> columns = rows.outputs().stream().map(OutputCol::name).toList();
                yield new com.legend.sql.SqlDml.InsertSelect(schemaOf(t), tableOf(t), quotingOf(t), columns,
                        quotedOf(t, columns), rows);
            }
            case com.legend.compiler.spec.typed.TypedMerge m -> {
                SqlQuery rows = writtenRows(m.source(), m.table(), "merge");
                List<String> columns = rows.outputs().stream().map(OutputCol::name).toList();
                yield new com.legend.sql.SqlDml.Merge(schemaOf(m.table()), tableOf(m.table()), quotingOf(m.table()),
                        columns, quotedOf(m.table(), columns), m.keys().names(), rows, nextAlias(), nextAlias());
            }
            case com.legend.compiler.spec.typed.TypedDelete d -> {
                SqlSelect scan = relation(d.table());
                yield new com.legend.sql.SqlDml.DeleteWhere(schemaOf(d.table()), tableOf(d.table()),
                        quotingOf(d.table()), scanAlias(scan, "delete"), d.table().storedTypes(),
                        overRow(scan, d.where(), "delete", "its predicate"));
            }
            case com.legend.compiler.spec.typed.TypedUpdate u -> {
                SqlSelect scan = relation(u.table());
                List<com.legend.sql.SqlDml.Update.Assignment> set = new ArrayList<>();
                for (var c : u.set().cols()) {
                    set.add(new com.legend.sql.SqlDml.Update.Assignment(c.name(),
                            u.table().quotedColumns().contains(c.name()),
                            overRow(scan, c.fn(), "update", "the value of '" + c.name() + "'")));
                }
                yield new com.legend.sql.SqlDml.Update(schemaOf(u.table()), tableOf(u.table()),
                        quotingOf(u.table()), scanAlias(scan, "update"), u.table().storedTypes(), set,
                        overRow(scan, u.where(), "update", "its predicate"));
            }
            default -> throw new IllegalStateException("not a store write: " + root.getClass().getSimpleName()
                    + " (BodyDriver dispatches only a write into a store table here)");
        };
    }

    /** The rows a write or a merge writes: {@code source} lowered, each of its columns one of {@code t}'s (the checker
     *  types them so, by name: WriteChecker). */
    private SqlQuery writtenRows(TypedSpec source, TypedTableReference t, String op) {
        SqlQuery lowered = lower(source);
        SqlQuery rows = namedColumns(SubselectPrune.prune(lowered, true));
        java.util.Set<String> declared = new java.util.LinkedHashSet<>();
        java.util.Objects.requireNonNull(Type.schemaView(t.info().type()), "a store table's type is a relation")
                .columns().forEach(c -> declared.add(c.name()));
        for (OutputCol c : rows.outputs()) {
            if (!declared.contains(c.name())) {
                throw new IllegalStateException(op + ": the relation's column '" + c.name() + "' is not a column of "
                        + t.store() + "." + t.table() + " " + declared + " (the checker types a write's relation by"
                        + " its destination's columns)");
            }
        }
        return rows;
    }

    /** {@code rows} with each of its columns NAMED in the select, in its relation's order: a statement that takes
     *  rows by position (an INSERT into the columns it lists, a staged table whose columns it names) reads them in
     *  that order, where a star is the database's order of its source's columns, which the model's declaration need
     *  not be (PR #67's review, 2026-10-22: Postgres staged a table declared {@code (ID, NAME)} and made
     *  {@code (NAME, ID)} with each value under the other's name). */
    public SqlQuery namedColumns(SqlQuery rows) {
        com.legend.base.RunScope.planning("lower a spec");
        if (!(rows instanceof SqlSelect s) || !s.projections().isEmpty()) {
            return rows;
        }
        SqlSelect over = s.from() instanceof SqlSource.Join ? isolate(s) : s;
        List<SqlSelect.Projection> named = new ArrayList<>();
        for (OutputCol o : over.outputs()) {
            named.add(new SqlSelect.Projection(SqlExpr.Column.of(over.from().alias(), o), o.name(),
                    new OutputCol(o.name(), o.type(), o.nullable(), OutputCol.Origin.DERIVED)));
        }
        return over.withProjections(named);
    }

    /** A lambda over the table's row ({@code scan}, the table read under one alias) as one expression over that alias:
     *  a delete's or an update's predicate, an update's value. A read the row cannot resolve is the checker's miss. */
    private SqlExpr overRow(SqlSelect scan, TypedLambda lambda, String op, String what) {
        return switch (tryPredicate(scan, lambda, true)) {
            case Resolution.Resolved r -> r.expr();
            case Resolution.Unfoldable u -> throw new IllegalStateException(op + ": " + what + " reads '"
                    + u.column() + "', which the table's row does not hold");
        };
    }

    private static NotImplementedException storeWriteInAPlan(com.legend.compiler.spec.typed.TypedStoreWrite sw) {
        return new NotImplementedException(sw.getClass().getSimpleName() + " into " + sw.table().table() + " is a store"
                + " write, run at execution (lowerStoreWrite), not a value of a query's plan");
    }

    /** The alias of the one table {@code scan} reads (a store table's scan: {@link #relation} of the reference). */
    private static String scanAlias(SqlSelect scan, String op) {
        if (scan.from() instanceof SqlSource.Table table) {
            return table.alias();
        }
        throw new IllegalStateException(op + ": the table's scan reads " + scan.from().getClass().getSimpleName()
                + ", not the table");
    }

    /** The read-only reload's swap being lowered (B2d.2), at most one: its source's tables read from the slice. */
    private final ArrayDeque<com.legend.compiler.spec.typed.TypedTableSwap> swaps = new ArrayDeque<>();

    /** The swap's scans, by alias: the rows each is read from. */
    private final Map<String, SqlQuery> swappedScans = new HashMap<>();

    /** {@code ts}'s source lowered with each table it reads by its typed reference swapped ({@link TableSwaps}). */
    private SqlSelect overSlice(com.legend.compiler.spec.typed.TypedTableSwap ts) {
        if (!swaps.isEmpty()) {
            throw TableSwaps.refused("another reloaded slice");
        }
        swaps.push(ts);
        try {
            return TableSwaps.swapped(relation(ts.source()), ts, swappedScans);
        } finally {
            swaps.pop();
            swappedScans.clear();
        }
    }

    /** {@code source}, a read the reloaded slice cannot answer ({@code what}): itself, or refused by name under a
     *  swap. */
    private <T> T unswapped(T source, String what) {
        if (!swaps.isEmpty()) {
            throw TableSwaps.refused(what + (source instanceof String url ? url : ""));
        }
        return source;
    }

    /** The scan of the typed table {@code t}: a planned frame's CTE where its rows are a frame's (rung 12: the CTE's
     *  columns keep the table's declared spelling, a quoted one quoted at every reader), else the table; under a
     *  reloaded slice's swap, the slice's rows for it ({@link TableSwaps#read}). */
    private SqlSelect tableRead(TypedTableReference t) {
        if (t.frame() != null) {
            unswapped(t, "a planned frame");
            return SqlSelect.starOf(new SqlSource.Cte(t.frame(),
                    com.legend.sql.AliasPrefix.frameReader(t.frame(), nextAlias()),
                    OutputCol.declaredQuoted(outputsOf(t.info(), OutputCol.Origin.PHYSICAL), t.quotedColumns())));
        }
        if (t.call()) {
            unswapped(t, "the tabular function " + t.table());
        }
        // its declared key noted under its alias (keyed: KeyedCounts, PR #81's final review, 2026-11-09)
        SqlSource.Table table = keyed(t, new SqlSource.Table(t.table(), nextAlias(),
                OutputCol.declaredQuoted(outputsOf(t.info(), OutputCol.Origin.PHYSICAL), t.quotedColumns()), t.call(),
                t.storedTypes(), new com.legend.sql.NameQuoting(t.quotedSchema(), t.quotedTable())));
        if (!swaps.isEmpty()) {
            SqlQuery rows = TableSwaps.rows(t, swaps.peek());
            if (rows != null) {
                swappedScans.put(table.alias(), rows);
            }
        }
        return SqlSelect.starOf(table);
    }

    private static @com.legend.base.Nullable String schemaOf(TypedTableReference t) {
        int dot = t.table().indexOf('.');
        return dot < 0 ? null : t.table().substring(0, dot);
    }

    private static String tableOf(TypedTableReference t) {
        int dot = t.table().indexOf('.');
        return dot < 0 ? t.table() : t.table().substring(dot + 1);
    }

    private static com.legend.sql.NameQuoting quotingOf(TypedTableReference t) {
        return new com.legend.sql.NameQuoting(t.quotedSchema(), t.quotedTable());
    }

    private static java.util.Set<String> quotedOf(TypedTableReference t, List<String> columns) {
        java.util.Set<String> quoted = new java.util.LinkedHashSet<>(t.quotedColumns());
        quoted.retainAll(columns);
        return quoted;
    }

    /** {@code body}'s leading lets bound into query scope, its last statement returned with every binder spelled
     *  like a query-scope name renamed: the let prelude every body's lowering shares. */
    private TypedSpec withQueryLets(List<TypedSpec> body) {
        // QUERY SCOPE is one flat map read ahead of every row scope
        // (letBindings: plan parameters, the lets below, lets met in
        // expression position). A binder inside the body spelled like one
        // of those names would be read from it instead of its own scope,
        // so every such binder is renamed first (the Barendregt
        // convention at the lowering boundary, rebuild W0.6 push 2 / E1):
        // the map then never meets a name it does not own.
        java.util.Set<String> queryScope = new java.util.HashSet<>(letBindings.keySet());
        java.util.Set<String> reserved = new java.util.HashSet<>(letBindings.keySet());
        for (TypedSpec st : body) {
            if (st instanceof TypedLet let) {
                queryScope.add(let.name());
                reserved.add(let.name());
            }
            reserved.addAll(com.legend.compiler.spec.typed.FreeVars.lets(st));
        }
        for (int i = 0; i < body.size() - 1; i++) {
            if (!(body.get(i) instanceof TypedLet let)) {
                throw new IllegalStateException(
                        "only let statements may precede the query expression");
            }
            TypedSpec value = com.legend.compiler.spec.typed.TypedSubst
                    .renameBinders(let.value(), reserved, queryScope);
            letBindings.put(let.name(), scalar(value, (var, name) -> {
                throw new IllegalStateException(
                        "a query-level let has no row scope for $" + var);
            }));
        }
        return com.legend.compiler.spec.typed.TypedSubst.renameBinders(body.get(body.size() - 1), reserved, queryScope);
    }

    /** Whether {@code spec} lowers through the scalar root ({@link #lower(TypedSpec)}'s last arm): not a graph, a
     *  concatenation, a relation, or a map over a relation's rows. */
    private static boolean scalarRootShape(TypedSpec spec) {
        if (spec instanceof TypedFrom from) {
            return scalarRootShape(from.source());
        }
        return !(spec instanceof TypedSerializeGraph) && !(spec instanceof TypedConcatenate)
                && !(Type.schemaView(spec.info().type()) instanceof Type.RelationType)
                && !(spec instanceof TypedMap m && CollectionRelations.rowSource(m.source()));
    }

    /** The value of the plan parameter {@code name} (bound by {@link #bindPlanParam}), of {@code type}, as the query
     *  whose value it is: a query that reads the parameter alone (a write plan's count, which the plan binds after
     *  its write runs, docs/WRITES_DESIGN_2026_10_18.md §8, leg 7). */
    public SqlQuery lowerPlanParam(String name, ExprType type) {
        return lower(List.of(new TypedVariable(name, type)));
    }

    /** Whether {@code spec} is a USER {@code toOne()} over a relation (never the conformance {@code trustOne}). */
    private static boolean checkedToOne(TypedSpec spec) {
        return spec instanceof com.legend.compiler.spec.typed.TypedNativeCall tc
                && Pure.isToOneCall(tc.callee().qualifiedName())
                && !Pure.Lite.TRUST_ONE.equals(tc.callee().qualifiedName())
                && tc.args().size() == 1
                && Type.isRelation(tc.args().get(0).info().type());
    }

    /** Lower a typed query to SQL: relation pipelines and scalar roots. */
    public SqlQuery lower(TypedSpec spec) {
        com.legend.base.RunScope.planning("lower a spec");
        if (cellGrids == null) {
            cellGrids = cellGrids(List.of(spec));
        }
        // from() is execution-context metadata, fully consumed by Phase H —
        // the SQL is its source's. (Relation-typed from-roots take the
        // relation() arm below; a GRAPH-typed root needs the unwrap here.)
        if (spec instanceof TypedFrom from) {
            return lower(from.source());
        }
        // The resolved GRAPH envelope keeps its CLASS-typed info (the
        // result-shape contract) but lowers as a relation.
        if (spec instanceof TypedSerializeGraph g) {
            // the value of an engine execute(...) (the splice's mark), the style's form (the audit's J3, 2026-11-17:
            // LoweringForms#executeValues): the product's lite's own root, the array (the user, 2026-11-03: "the right
            // clean thing in lite, the backward-compatible thing in compatibility mode"); the edge's the engine
            // JsonBuilder's cardinality rule, exactly one object bare -- the scalar position's fold (SnapshotEnvelope).
            // The streaming root (one object per row) never folds
            if (g.readThroughExecuteValues() && !streamingGraphRoot) {
                return conformJsonEgress(styled().forms().executeValues(serializeGraph(g, false)));
            }
            return conformJsonEgress(serializeGraph(g, streamingGraphRoot));
        }
        // A terminal concatenate is a BARE set operation — no wrapping SELECT *.
        if (spec instanceof TypedConcatenate c) {
            return union(c);
        }
        // ANY relation-ish root — a table, the .rows collection, or ONE
        // ROW (an at()-pick: a one-row TABULAR, matching ResultShape) —
        // lowers through the relation pipeline; a COLLECTION-shaped root
        // filters empty cells at egress (Fold#collectionRootEgress).
        if (Type.schemaView(spec.info().type()) instanceof Type.RelationType rrt) {
            SqlQuery rows = Fold.collectionRootEgress(relation(spec), rrt,
                    Stamps.isMany(spec), this::nextAlias);
            // a relation's toOne() at the statement's ROOT: the database checks it is exactly one row (D2, the user,
            // 2026-11-07: "sql guard is good"); a toOne nested in a pipeline keeps upstream's look-through
            return checkedToOne(spec) ? ToOneGuard.exactlyOne(rows, this::nextAlias) : rows;
        }
        // relation->map(row|scalar) at the ROOT is the single-column
        // projection (pure: a VALUE collection derived from rows; the
        // Executor's COLLECTION shape reads N rows × 1 column). A
        // COLLECTION-VALUED mapper ($r.values — the row's cells) FLATTENS
        // per pure map semantics: project the cell array, then UNNEST.
        if (spec instanceof TypedMap m
                && CollectionRelations.rowSource(m.source())
                && m.mapper() instanceof TypedLambda ml
                && !Type.isRelation(ml.functionType().result().type())) {
            boolean collectionMapper = ValueCollections.isCollectionMapper(ml);
            Multiplicity colMult = ml.functionType().result().multiplicity();
            SqlSelect proj = Fold.conformValueEgress(
                    Fold.declaredKindEnvelope(
                            relation(ValueCollections.valueColumnProject(
                                    m.source(), ml, spec.info().type(), colMult)),
                            spec.info().type()),
                    LiteralSpelling.ValueLane.MAP_CHANNEL);
            // SCALAR-STAMPED cells (C1) are one element per row ALREADY —
            // the explode is identity, and UNNEST(scalar) does not bind.
            boolean scalarCells = ml.body().get(ml.body().size() - 1)
                    .info().multiplicity()
                            instanceof Multiplicity.Bounded cb
                    && cb.upper() != null && cb.upper() <= 1;
            if (!collectionMapper || scalarCells) {
                // NULL-DROP at COLLECTION egress (shortcut audit §5,
                // relation lane): Fold#cellPresentFiltered.
                if (Stamps.isMany(spec) && Fold.optionalScalarCell(colMult)) {
                    return Fold.cellPresentFiltered(proj, "value",
                            nextAlias());
                }
                return proj;
            }
            String sub = nextAlias();
            return Fold.unnestColumn(new SqlSource.Subselect(proj, sub, null),
                    sub, "value", "value", sqlTypeOf(spec.info().type()));
        }
        return Fold.conformValueEgress(
                Fold.declaredKindEnvelope(scalarRoot(spec), spec.info().type()),
                LiteralSpelling.ValueLane.SCALAR_ROOT);
    }

    /**
     * SCALAR result shape: a FROM-less single-value SELECT. Collections and
     * class roots (COLLECTION/GRAPH shapes) are still honestly unbuilt.
     */
    private SqlSelect scalarRoot(TypedSpec spec) {
        SqlExpr e = requiredOneEgress(spec);
        // KIND-FRAGILE root literals swap to kind-carrying spellings
        // (RootLiterals — the D-arc temporal + X-audit decimal rules)
        if (e == null) {
            e = RootLiterals.swap(spec);
        }
        if (e == null) {
            e = scalar(spec, (var, name) -> {
                throw new IllegalStateException("a scalar query has no row scope for $"
                        + var + "." + name);
            });
        }
        // FIX-EMITTER (contract program): an Any-stamped root travels
        // as variant JSON — an inlined body can leave its RAW value
        // here under the callee's declared Any (the letFn wire lie).
        // When the built expr is judged CONCRETE non-JSON, the emitter
        // RECORDS the representation by boxing; Bottom/Unknown never
        // guess (censused, unboxed). Root scope is FROM-less — no
        // column bindings.
        // the root's SQL type, computed ONCE: the stamp test and the label
        // below both read it (it unfolded a class root's whole nested
        // struct twice, once only to compare it with JSON)
        SqlType rootType = sqlTypeOf(spec.info().type());
        if (declaredEgress && e.type() instanceof com.legend.sql.TypeFact.Typed full
                && !full.type().equals(MixedEncoding.declaredType(full.type()))) {
            e = MixedEncoding.declaredOnly(e);
            rootType = MixedEncoding.declaredType(rootType);
        }
        boolean anyStamp = rootType == SqlType.Scalar.JSON;
        // read unconditionally: a product under ANY stamp (generic/TypeVar dedup results included) must label
        // truthfully -- the TREE carries the carrier through element-preserving ops (the stored type IS the
        // authority, the judge is gone from this site)
        com.legend.sql.TypeFact rootJudge = e.type();
        // (a tagged value -- a mixed selection's winner -- is projected as its tag and slots below, never boxed: O2's D2)
        if (anyStamp && !Stamps.isMany(spec) && !(e instanceof SqlExpr.Tagged)
                && rootJudge instanceof com.legend.sql.TypeFact.Typed t
                && t.type() != SqlType.Scalar.JSON) {
            e = SqlExpr.Call.of(SqlFn.TO_VARIANT, e);
        }
        // a Number-LUB literal mix at a root ([25.0, 1]) is read as its kinds: a tagged list (the DOUBLE-promoted
        // array erased Integer 1 into 1.0 here)
        SqlExpr.TaggedList mixedNumbers = MixedEncoding.mixedNumericLiteral(spec, e);
        if (mixedNumbers != null) {
            e = mixedNumbers;
        }
        // a mixed list (§5a's step B, track L, 2026-10-29): the root is its rows, each a tagged value -- the plan's
        // one column TAGGED<...> with the list's multiplicity
        if (e instanceof SqlExpr.TaggedList tl) {
            if (!Stamps.isMany(spec)) {
                throw new IllegalStateException("a tagged list at a to-one root: " + spec.info());
            }
            return TaggedLists.root(tl, spec, nextAlias());
        }
        // a mixed selection's winner (docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a, 2026-10-23): the root projects
        // its tag and one column per slot; a collection of them is step B's
        if (e instanceof SqlExpr.Tagged tg) {
            if (Stamps.isMany(spec)) {
                throw new com.legend.error.NotImplementedException("a collection of values whose kind the database"
                        + " decides (a mixed max, min, greatest, least or mode, many-valued): not lowered");
            }
            return taggedRoot(tg, spec);
        }
        // the root's label: the pure type's SQL mapping, or an unrefined Number's own numeric slot (the LITERAL
        // spelling label stood here until track L's L2, 2026-10-29: a mixed value is a tagged value now)
        com.legend.sql.SqlType label = rootType;
        if (spec.info().type() == Type.Primitive.NUMBER
                && e.type() instanceof com.legend.sql.TypeFact.Typed nt
                && (nt.type() instanceof com.legend.sql.SqlType.Decimal || nt.type() == SqlType.Scalar.DOUBLE
                        || nt.type() == SqlType.Scalar.BIGINT || nt.type() == SqlType.Scalar.INTEGER
                        || nt.type() == SqlType.Scalar.HUGEINT)) {
            // an unrefined NUMBER root labelled by its cell's own numeric slot, the kind the database answers
            // (the engine reads a Number by its result-set type; the judges refine a Number side by the slot): a
            // Decimal cell is a Decimal to every reader (min([1.0d]) is 1.0D -- the DuckDB PCT lane on the plan
            // route, step 9, 2026-10-18); until then the Number's DOUBLE, which read the cell as a Float
            label = nt.type();
        }
        // COLLECTION roots explode to N rows (the result-shape contract:
        // Executor reads a collection as N rows x 1 column); the carrier
        // COMPACTS first (audit §5 value lane — a pure collection holds
        // no empties), so egress holds a WALL, not a mask.
        if (Stamps.isMany(spec)) {
            // a SCALAR-typed value boxes as its one element first
            // (§4bZ-U leg 2, the subagg lateral): list_filter over a
            // bare scalar cannot BIND (DuckDB binder receipt —
            // 'Invalid LIST argument during lambda function binding');
            // [e] is the bindable, null-dropping form and types
            // through (Array(T) -> T at the UNNEST read). JSON stays
            // unboxed — the variant carrier may hold a list itself.
            if (e.type() instanceof com.legend.sql.TypeFact.Typed bt
                    && !(bt.type() instanceof com.legend.sql.SqlType.Array)
                    && bt.type() != SqlType.Scalar.JSON) {
                e = PureSql.asList(e, false);
            }
            e = SqlExpr.Call.of(SqlFn.UNNEST, e instanceof SqlExpr.CompactList ? e : new SqlExpr.CompactList(e));
        }
        return new SqlSelect(
                List.of(new SqlSelect.Projection(e, "value",
                        new OutputCol("value", label,
                                PureSql.nullable(spec.info().multiplicity())))),
                false, new SqlSource.Dual(),
                null, List.of(), null, null, List.of(), null, null,
                List.of());
    }

    /**
     * A tagged value's egress (docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a): the tag and each candidate computed
     * once in an inner select; the root projects {@code value}, the winner's SLOT INDEX (the tag column, typed
     * {@link SqlType.Tagged}), and one column per slot ({@link SqlType.Tagged#slotColumn}) holding the winner in
     * that slot's own type where the tag names it and NULL elsewhere, a candidate cast to the slot where its own
     * type differs (an Integer literal to BIGINT, a Float literal written as a decimal to DOUBLE). The reader takes
     * the tag, then that slot's column with its own type.
     */
    private SqlSelect taggedRoot(SqlExpr.Tagged tg, TypedSpec spec) {
        String inner = nextAlias();
        List<SqlSelect.Projection> computed = new ArrayList<>();
        computed.add(new SqlSelect.Projection(tg.tag(), "__tag",
                new OutputCol("__tag", SqlType.Scalar.INTEGER, true)));
        List<SqlType> owns = new ArrayList<>();
        for (int k = 0; k < tg.candidates().size(); k++) {
            SqlExpr.Tagged.Candidate c = tg.candidates().get(k);
            SqlType own = c.value().type() instanceof com.legend.sql.TypeFact.Typed t ? t.type() : c.slot();
            owns.add(own);
            computed.add(new SqlSelect.Projection(c.value(), "__c" + k, new OutputCol("__c" + k, own, true)));
        }
        SqlSelect once = new SqlSelect(computed, false, new SqlSource.Dual(), null, List.of(), null, null,
                List.of(), null, null, List.of());
        SqlExpr tag = SqlExpr.Column.of(inner, "__tag", SqlType.Scalar.INTEGER, true, OutputCol.Origin.DERIVED);
        List<SqlType.Tagged.Slot> slots = tg.slots();
        List<SqlSelect.Projection> out = new ArrayList<>();
        List<SqlExpr.Case.When> index = new ArrayList<>();
        for (int k = 0; k < tg.candidates().size(); k++) {
            index.add(new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.EQUAL, tag, new SqlExpr.IntLit(k + 1)),
                    new SqlExpr.IntLit(tg.slotOf(k))));
        }
        // the tag column is TYPED as the tagged carrier by a cast every dialect writes as the identity (the slot is
        // the wire, SqlTyping.reconcileSlot: a label rides on the expression's own type, as LITERAL's does)
        SqlType.Tagged carrier = new SqlType.Tagged(slots);
        out.add(new SqlSelect.Projection(new SqlExpr.Cast(new SqlExpr.Case(index, null, SqlExpr.Reason.CARRIER), carrier, SqlExpr.Reason.CARRIER), "value",
                new OutputCol("value", carrier, PureSql.nullable(spec.info().multiplicity()))));
        for (int i = 0; i < slots.size(); i++) {
            List<SqlExpr.Case.When> whens = new ArrayList<>();
            for (int k = 0; k < tg.candidates().size(); k++) {
                if (tg.slotOf(k) != i) {
                    continue;
                }
                SqlType own = owns.get(k);
                SqlExpr read = SqlExpr.Column.of(inner, "__c" + k, own, true, OutputCol.Origin.DERIVED);
                whens.add(new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.EQUAL, tag, new SqlExpr.IntLit(k + 1)),
                        own.equals(slots.get(i).type()) ? read : new SqlExpr.Cast(read, slots.get(i).type(), SqlExpr.Reason.CARRIER)));
            }
            String name = SqlType.Tagged.slotColumn("value", i);
            out.add(new SqlSelect.Projection(new SqlExpr.Case(whens, null, SqlExpr.Reason.CARRIER), name,
                    new OutputCol(name, slots.get(i).type(), true)));
        }
        return new SqlSelect(out, false, new SqlSource.Subselect(once, inner, null), null, List.of(), null, null,
                List.of(), null, null, List.of());
    }

    /**
     * EGRESS lower bound (multiplicity audit follow-up, slice A): the
     * engine's Java executor checks the FINISHED result's row count
     * against the declared multiplicity ({@code resultSizeRange}) — the
     * one enforcement its in-expression {@code processNoOp} lane never
     * does. Mid-expression, a row-lane {@code toOne} strips to the bare
     * scalar subquery (empty &rarr; NULL, the ADJUDICATED flow); at the
     * STATEMENT ROOT the row count is still visible in the LIST carrier,
     * so a user {@code toOne} over a MANY-stamped operand keeps the list
     * and guards it: 0 rows raises pure's size-0 cast, 1 row holding
     * NULL extracts NULL (the engine counts rows, not values), N rows
     * raises size-N — all with pure's own message. {@code trustOne}
     * (synthesized conformance) never guards, and [0..1]-stamped
     * operands stay flow-adjudicated (a NULL cell and an empty are
     * indistinguishable there, and the engine flows the NULL cell).
     *
     * @return the guarded root expression, or {@code null} when this is
     *         not the required-one egress shape (caller lowers normally)
     */
    private @com.legend.base.Nullable SqlExpr requiredOneEgress(TypedSpec spec) {
        if (!(spec instanceof com.legend.compiler.spec.typed.TypedNativeCall tc
                // the recognizer minus its trustOne member: conformance
                // wraps never guard (the C2 provenance split)
                && Pure.isToOneCall(tc.callee().qualifiedName())
                && !Pure.Lite.TRUST_ONE.equals(tc.callee().qualifiedName())
                && !tc.args().isEmpty()
                && tc.args().get(0).info().multiplicity().isMany())) {
            return null;
        }
        SqlExpr op = scalar(tc.args().get(0), (var, name) -> {
            throw new IllegalStateException("a scalar query has no row scope for $"
                    + var + "." + name);
        });
        // only the exact LIST-collecting shape carries an honest row
        // count; anything else (value-lane lists already CheckedOne'd
        // inside the rule, opaque calls) lowers through the normal path.
        // A COMPACTED carrier (audit §5) recognizes through its wrapper;
        // the guard counts the COMPACTED list — pure's null-free size.
        SqlExpr carrier = op instanceof SqlExpr.CompactList cl
                ? cl.list() : op;
        return Scalars.aggStrip(carrier) != null
                ? new SqlExpr.CheckedOne(op) : null;
    }

    /** The recursions being lowered, by the step's parameter name: the expression the parameter reads
     *  ({@code recurse}, 2026-10-17). */
    private final Map<String, SqlSource.Cte> recursions = new java.util.HashMap<>();

    /** {@code recurse(base, r | step)} as the database's recursive common table expression ({@code WITH RECURSIVE
     *  name AS (base UNION ALL step)}), read as a derived table where the relation stands: the step's parameter
     *  lowers to the expression's own name, so the step reads the previous round's rows; the database stops when a
     *  round yields none. The expression's columns are the base's. */
    private SqlSelect recurse(com.legend.compiler.spec.typed.TypedRecurse r) {
        SqlSelect base = relation(r.source());
        String name = "__walk" + recursions.size();
        List<OutputCol> outputs = base.outputs().stream().map(o -> new OutputCol(o.name(), o.type(), o.nullable(),
                OutputCol.Origin.DERIVED)).toList();
        String param = r.step().parameters().get(0);
        SqlSource.Cte self = new SqlSource.Cte(name, name, outputs);
        SqlSource.Cte before = recursions.put(param, self);
        SqlSelect step;
        try {
            step = relation(LambdaBinding.last(r.step()));
        } finally {
            if (before == null) {
                recursions.remove(param);
            } else {
                recursions.put(param, before);
            }
        }
        SqlQuery expression = SqlWith.prepend(List.of(new SqlWith.Cte(name, new SqlUnion(List.of(base, step), true,
                outputs))), SqlSelect.starOf(new SqlSource.Cte(name, nextAlias(), outputs)), true);
        return SqlSelect.starOf(new SqlSource.Subselect(expression, nextAlias(), null));
    }

    /** Inside a recursion's step, the step's parameter: the expression's own rows, read by name. */
    private SqlSelect recursionSelf(TypedVariable v) {
        SqlSource.Cte self = Objects.requireNonNull(recursions.get(v.name()));
        return SqlSelect.starOf(new SqlSource.Cte(self.name(), nextAlias(), self.outputs()));
    }

    /** {@code lateral(rel, {row | relationOf(row)})}: the lambda's relation body lowers with the row parameter
     *  CORRELATED to the left alias (the enclosing-resolver channel); the database joins it per row via
     *  {@code CROSS JOIN LATERAL}. Schema = T+V (the checker's schema algebra). (The arm's body, moved out of
     *  {@link #relation} at the method-length guardrail, 2026-10-17.) */
    private SqlSelect lateral(TypedNativeCall nc, TypedLambda lam) {
        SqlSelect left = relation(nc.args().get(0));
        SqlSource leftSide = asLeftJoinSide(left);
        String param = lam.parameters().get(0);
        ColumnResolver leftCols = (v, name) ->
                (v == null || v.equals(param))
                        ? resolveOrThrow(SqlSelect.starOf(leftSide), name)
                        : null;
        enclosing.push((v, name) -> {
            SqlExpr r = leftCols.resolve(v, name);
            if (r == null) {
                // NOT this scope's variable: the UnfoldableRef SIGNAL
                // lets scopedResolver continue outward (a hard throw
                // severed the whole enclosing chain behind lateral).
                throw new UnfoldableRef(
                        name == null ? "<whole variable>" : name);
            }
            return r;
        });
        SqlSelect right;
        try {
            right = relation(lam.body().get(lam.body().size() - 1));
        } finally {
            enclosing.pop();
        }
        SqlSource.Join join = new SqlSource.Join(leftSide,
                new SqlSource.Subselect(right, nextAlias(), null),
                SqlSource.Join.Kind.CROSS_LATERAL,
                null);   // CROSS JOIN takes no ON clause
        // star frame: the join's own outputs (left ++ lateral)
        return SqlSelect.starOf(join);
    }

    String nextAlias() {
        return "t" + aliasCounter++;
    }

    // ==================================================================
    // Relation ops
    // ==================================================================

    /** Each table read's declared primary key, by the alias it is read under ({@link KeyedCounts}). */
    private final java.util.Map<String, List<String>> tableKeys = new java.util.HashMap<>();

    /** {@code table}, its key noted under its alias ({@link #tableKeys}). */
    private SqlSource.Table keyed(TypedTableReference t, SqlSource.Table table) {
        if (!t.key().isEmpty()) {
            tableKeys.put(table.alias(), t.key());
        }
        return table;
    }

    SqlSelect relation(TypedSpec spec) {
        // a relation the statement reads more than once: written once, read by name (SharedRelations)
        SharedRelations.Frame frame = sharing;
        if (frame != null && frame.nodes.contains(spec) && !frame.lowering.contains(spec)) {
            return sharedRead(frame, spec);
        }
        // POSITIONAL reads over a relation: at(n) IS slice(n, n+1);
        // first()/head() IS limit 1 — row selection, not value extraction
        if (spec instanceof TypedNativeCall pc
                && !pc.args().isEmpty()
                && Type.relationValued(pc.args().get(0).info())) {
            String fqn = pc.callee().qualifiedName();
            if (fqn.equals("meta::pure::functions::collection::at")
                    && pc.args().size() == 2
                    && pc.args().get(1) instanceof TypedCInteger n) {
                var one = ExprType.one(
                        Type.Primitive.INTEGER);
                return relation(new TypedSlice(
                        pc.args().get(0),
                        new TypedCInteger(
                                n.value().longValue(), one),
                        new TypedCInteger(
                                n.value().longValue() + 1, one),
                        pc.args().get(0).info()));
            }
            if ((fqn.equals("meta::pure::functions::collection::first")
                    || fqn.equals("meta::pure::functions::collection::head"))
                    && pc.args().size() == 1) {
                var one = ExprType.one(
                        Type.Primitive.INTEGER);
                return relation(new TypedLimit(
                        pc.args().get(0),
                        new TypedCInteger(1L, one),
                        pc.args().get(0).info()));
            }
        }
        return switch (spec) {
            case TypedSourceUrl su -> SqlSelect.starOf(
                    new SqlSource.SourceUrl(unswapped(su.url(), "the source URL "), nextAlias(),
                            outputsOf(su.info(), OutputCol.Origin.PHYSICAL),
                            su.records() ? SqlSource.SourceUrl.Form.RECORDS : SqlSource.SourceUrl.Form.ELEMENTS));
            case TypedTableReference t -> tableRead(t);

            case TypedTds tds -> tdsLiteral(tds);
            // a VIEW at relation position: its body lowered flat, a name is not a nesting (the audit's K5, 2026-11-17;
            // the two-form LoweringForms#view, identical in both forms, deleted by the edition's E0c, 2026-11-25)
            case TypedViewRelation v -> relation(v.body());

            case com.legend.compiler.spec.typed.TypedRawSqlRelation raw -> rawGrid(unswapped(raw, "a raw SQL relation"));
            case com.legend.compiler.spec.typed.TypedCatalogGrid g -> catalogGrid(unswapped(g, "a catalog grid"));

            // leg 3.4 step 2: a planned frame, referenced by name (FrameRefs)
            case com.legend.compiler.spec.typed.TypedFrameRef fr -> FrameRefs.reference(this,
                    unswapped(fr, "a planned frame"));
            // a relation read over a reloaded slice's rows (B2d.2): each table it reads by its typed reference swapped
            case com.legend.compiler.spec.typed.TypedTableSwap ts -> overSlice(ts);

            case TypedFilter f -> filter(f);

            // a recursion and, inside its step, the expression its parameter reads (recurse, 2026-10-17)
            case com.legend.compiler.spec.typed.TypedRecurse r -> recurse(r);
            case TypedVariable v when recursions.containsKey(v.name()) -> recursionSelf(v);

            case TypedSelect sel -> Fold.restrictOverWholeRowDistinct(sel) != null
                    ? distinctNarrowTo(relation(Objects.requireNonNull(
                            Fold.restrictOverWholeRowDistinct(sel)).source()),
                            sel.columns(), sel.info())
                    : narrowTo(relation(sel.source()), sel.columns(), sel.info());

            case TypedDistinct d -> distinct(d);
            // lateral(rel, {row | relationOf(row)}): the lambda's relation
            // body lowers with the row param CORRELATED to the left alias
            // (the enclosing-resolver channel); DuckDB joins it per-row via
            // CROSS JOIN LATERAL. Schema = T+V (checker's schema algebra).
            case TypedNativeCall nc when com.legend.builtin.NativeFn.LowererForm
                    .of(nc.callee().id()).orElse(null) == com.legend.builtin.NativeFn.LowererForm.LATERAL
                    && nc.args().size() == 2
                    && nc.args().get(1) instanceof TypedLambda lam -> lateral(nc, lam);
            // relation::variant::flatten(collection, ~col): the collection
            // UNNESTs as the single column (real flatten.pure semantics).
            // (the body moved to CollectionRelations at the file guardrail)
            case TypedCollectionRelation cr ->
                    CollectionRelations.flatten(this, cr, List.copyOf(enclosing));
            // a CLASS-typed collection VALUE in relation position (batch 76:
            // range->map->zip feeding project): the relation of its
            // elements' layout fields, in list order
            // zip AT ROW POSITION: a join on the row number (CollectionRelations.zipRows —
            // plain SQL on every target), never the list vocabulary
            case TypedNativeCall z when CollectionRelations.zipCall(z) && CollectionRelations.rowArms(z) ->
                    CollectionRelations.zipRelation(this, z);
            case TypedSpec cv when CollectionRelations.classValued(this, cv) ->
                    CollectionRelations.explode(this, cv);

            case TypedRename r -> rename(r);

            case TypedSort s -> Sorts.sort(this, s);
            case TypedSortBy sb -> Sorts.sortBy(this, sb);

            case TypedLimit l -> {
                SqlSelect src = relation(l.source());
                yield (Fold.limitFolds(src) ? src : isolate(src)).withLimit(ConstBounds.intOf(l.count()));
            }

            // first()/head() over a RELATION: the first row — LIMIT 1 (the
            // result stays row-typed, one row's TABULAR).
            case TypedNativeCall n when n.args().size() == 1
                    && Type.relationValued(n.args().get(0).info())
                    && (isFamily(n, Pure.AT_RELATION_FIRST, Pure.AT_COLLECTION_FIRST) || isFamily(n, Pure.AT_COLLECTION_HEAD)) -> {
                SqlSelect src = relation(n.args().get(0));
                yield (Fold.limitFolds(src) ? src : isolate(src)).withLimit(1L);
            }

            case TypedDrop d -> {
                SqlSelect src = relation(d.source());
                yield (Fold.offsetFolds(src) ? src : isolate(src)).withOffset(ConstBounds.intOf(d.count()));
            }

            case TypedSlice s -> { // literal slice(0,n) IS take(n) — engine processSlice drops a zero fromRow; paginated's COMPUTED (page-1)*size keeps offset 0 (processPaginated pin)
                SqlSelect src = relation(s.source());
                long start = ConstBounds.intOf(s.start());
                SqlSelect base = Fold.offsetFolds(src) ? src : isolate(src);
                yield (start == 0 && s.start() instanceof com.legend.compiler.spec.typed.TypedCInteger ? base : base.withOffset(start)).withLimit(ConstBounds.intOf(s.stop()) - start);
            }

            case TypedGroupBy g -> groupBy(g);
            case TypedNavigate nav -> navigate(nav);

            case TypedAggregate a -> aggregate(a);

            case TypedExtend e -> extend(relation(e.source()), e.columns(), e.info());

            // project over INSTANCE LITERALS (PCT's ^X(...)->project(~[...])):
            // no store exists — each instance becomes one SELECT over a 1-row
            // anchor, its to-many property paths exploding via LEFT JOIN
            // LATERAL UNNEST (cross-product across columns, real pure; LEFT so
            // an empty array NULLs its column instead of killing the row).
            case TypedProject p when VariantShapes.isInstanceLiteral(p.source()) ->
                    InstanceProjection.lower(p, outputsOf(p.info()),
                            this::scalar, noScope(), this::nextAlias,
                            this::sqlTypeOf);

            case TypedProject p -> project(relation(p.source()),
                    p.columns(), p.info());

            case TypedConcatenate c -> SqlSelect.starOf(
                    new SqlSource.Subselect(union(c), nextAlias(), null));

            case TypedExtendWindow w -> extendWindow(w);

            case TypedJoin j -> join(j);

            case TypedAsOfJoin aj -> asOfJoin(aj);

            case TypedExtendAgg ea -> extendAgg(ea);

            // from(mapping, runtime): execution-context metadata — a Phase-H
            // concern; the relation flows through unchanged.
            case TypedFrom fr -> relation(fr.source());

            // cast(@Relation<(…)>): when EVERY target column exists in the
            // source, the cast is a real projection — surviving columns only,
            // each SQL-CAST where its type changed (String->Integer). Target
            // names ABSENT from the source are the pivot idiom's dynamic
            // columns — those stay type-only (zero SQL footprint).
            case TypedCast c
                    when Type.relationSchema(c.source().info().type())
                            instanceof Type.RelationType srcRow
                    && Type.relationSchema(c.info().type())
                            instanceof Type.RelationType tgtRow ->
                    relationCast(c, srcRow, tgtRow);

            case TypedFlatten fl -> flatten(fl);

            case TypedPivot pv -> Pivots.lower(this, pv);

            // the Typer's `.rows` MARKER (identity over a relation value —
            // the K result frame's row-index/envelope disambiguator): the
            // resolver erases it on resolved paths; this is the defensive
            // FLOOR for G-direct paths (audit 20c H1 — the marker leaked
            // to this switch's default on the plain compile path).
            case TypedPropertyAccess pa
                    when pa.property().equals(com.legend.compiler
                            .element.type.PlatformTypes.ROWS_MARKER)
                    && Type.isRelation(pa.source().info().type()) ->
                    relation(pa.source());

            // STORE-ONLY nodes: reaching the lowerer is not a missing rule —
            // it means the Phase H resolver failed to rewrite them away. Say
            // so, instead of the frontier default's misdiagnosis.
            case TypedJoinSlot js ->
                    throw new NotImplementedException(
                            "TypedJoinSlot (pipeline slot join '" + js.alias()
                          + "') escaped Phase H store resolution — a resolver gap,"
                          + " not a missing lowering rule");

            case TypedNativeCall nc
                    when RelationPredicates.isRelationIdentity(nc) ->
                    relation(nc.args().get(0));

            case TypedNativeCall nc when ValueCollectionOps.isBareSingleColumnSort(nc) ->
                    Sorts.naturalSort(this, nc);

            case TypedNativeCall nc
                    when ValueCollectionOps.relationDistinct(nc) != null ->
                    distinctOf(nc);

            // SANCTIONED frontier default (root package-info invariant is
            // scoped to hiding-prone switches): the not-yet-lowered TypedSpec
            // variants churn every milestone; each throws LOUD and NAMED.
            default -> throw new NotImplementedException("lowering not yet implemented for "
                    + spec.getClass().getSimpleName()
                    + (spec instanceof TypedNativeCall nc2
                            ? " ('" + nc2.callee().qualifiedName()
                                    + "' in relation position)"
                            : ""));
        };
    }

    /** Nested concatenates flatten into ONE multi-branch union. */
    private SqlUnion union(TypedConcatenate c) {
        List<SqlQuery> branches = new ArrayList<>();
        collectBranches(c, branches);
        List<OutputCol> outs = outputsOf(c.info());
        // a VALUE-typed concatenate carries no relation schema: the
        // union's outputs are its branches' own (SqlUnion.ofBranches)
        return outs.isEmpty() ? SqlUnion.ofBranches(branches, true)
                : new SqlUnion(branches, true, outs);
    }

    private void collectBranches(TypedSpec spec, List<SqlQuery> out) {
        if (spec instanceof TypedConcatenate c) {
            collectBranches(c.left(), out);
            collectBranches(c.right(), out);
        } else {
            // a union's branch has no ORDER BY, LIMIT or OFFSET of its own
            // in SQL: a branch that sorts or slices is a subselect
            SqlSelect branch = relation(spec);
            out.add(branch.orderBy().isEmpty() && branch.limit() == null
                    && branch.offset() == null ? branch : isolate(branch));
        }
    }

    /**
     * groupBy: keys + aggregates REPLACE the projection list; the GROUP BY
     * clause carries the key expressions.
     */
    private SqlSelect groupBy(TypedGroupBy g) {
        SqlSelect src = relation(g.source());
        SqlSelect base = Fold.groupByFolds(src) ? src : isolate(src);
        return foldOrIsolate(base, "groupBy", b -> buildGroupBy(b, g));
    }

    private SqlSelect buildGroupBy(SqlSelect base0, TypedGroupBy g) {
        // CALENDAR AGGREGATIONS (task G1): calendar natives in agg maps
        // LEFT-join the fiscal calendar table (twice per distinct
        // date/end/type) before the aggs lower over it
        java.util.Map<TypedAggCol, CalendarAgg.Ctx> calCtx =
                new java.util.IdentityHashMap<>();
        SqlSelect base = CalendarAgg.joinCalendars(base0, g.aggs(), calCtx,
                spec -> scalar(spec, (v, name) -> resolveOrThrow(base0, name)),
                () -> aliasCounter++);
        List<OutputCol> contract = outputsOf(g.info());
        List<SqlExpr> keys = new ArrayList<>(g.keys().size());
        List<SqlSelect.Projection> ps = new ArrayList<>();
        for (TypedGroupBy.GroupKey k : g.keys()) {
            SqlExpr e = k.fn().isPresent()
                    ? scalar(LambdaBinding.last(k.fn().get()), (v, name) -> resolveOrThrow(base, name))
                    : resolveOrThrow(base, k.column());
            // an enum-DECODE key groups on its RAW source (C1.4, engine
            // parity); the projection keeps the decoded name
            SqlExpr key = com.legend.sql.DecodeShapes.sourceExpr(e).orElse(e);
            // a NULL key (a typed empty: a property no class declares) groups
            // as a value of the contract's declared type, CAST(NULL AS t): a
            // constant key is an expression only where it is typed (Postgres,
            // ConstantKeysAsExpressions), and the type is the plan's own
            keys.add(key instanceof SqlExpr.NullLit
                    ? new SqlExpr.Cast(key, Fold.named(contract, k.column()).type(), SqlExpr.Reason.DECLARED)
                    : key);
            // a self-aliased key drops the alias (view-frame goldens)
            ps.add(new SqlSelect.Projection(e,
                    e instanceof SqlExpr.Column c
                            && c.name().equals(k.column()) ? null : k.column(),
                    Fold.named(contract, k.column())));
        }
        AggCols ac = aggCols(base, g.aggs(), calCtx, contract);
        ps.addAll(ac.ps());
        return ac.base().withGroupBy(keys)
                .withProjections(ps);
    }

    /** One envelope lambda lowered STRICTLY against the base select —
     * leaves, subType patches, witnesses, order keys and checked
     * constraints share the rule: read your own row only (an outer-scope
     * fallback could silently supply a same-named parent column, audit
     * L2); a miss is loud naming the site. */
    private SqlExpr envelopeScalar(TypedFuncCol cc, SqlSelect base,
            String what) {
        switch (attempt(() -> scalar(LambdaBinding.last(cc.fn()),
                (v, name) -> resolveOrThrow(base, name)))) {
            case Resolution.Resolved r -> {
                return r.expr();
            }
            case Resolution.Unfoldable u -> throw new IllegalStateException(
                    what + " '" + cc.name() + "' references column '"
                    + u.column() + "', unresolvable in the envelope source");
        }
    }

    /** THE JSON EGRESS CONFORM (§4bZ-V B4): serialized-graph values
     * are BUILT as database JSON — composition needs the real type
     * (nested aggregates feed parent json_object slots, so the value
     * must stay JSON while composing) — and become TEXT exactly once,
     * at the STATEMENT egress where the contract says String. A
     * synth-conformance cast: execution SQL spells the database's own
     * JSON&rarr;text serialization (probed byte-identical on 1.5.0,
     * empty case included), engine TEXT elides it (the CONFORM reason
     * suppression). Identity on non-JSON results. */
    private static SqlSelect conformJsonEgress(SqlSelect s) {
        if (s.projections().size() != 1) {
            return s;
        }
        SqlSelect.Projection p = s.projections().get(0);
        if (!(p.expr().type() instanceof com.legend.sql.TypeFact.Typed t)
                || t.type() != SqlType.Scalar.JSON) {
            return s;
        }
        return s.withProjections(
                List.of(new SqlSelect.Projection(new SqlExpr.Cast(
                        p.expr(), SqlType.Scalar.VARCHAR, SqlExpr.Reason.CONFORM),
                        p.outputName(), p.out())));
    }

    private SqlSelect serializeGraph(TypedSerializeGraph g,
            boolean streamRoot) {
        SqlSelect src = relation(g.source());
        SqlSelect base0 = Fold.groupByFolds(src) ? src : isolate(src);
        SqlSelect[] fr = {base0};
        // no fold pass's resolver (its reads have no isolate-and-retry behind them): the budget refuses nothing
        ColumnResolver own = scopedResolver(base0, g.rowVar(), Fold.Budget.unbounded());
        List<SqlExpr> kv = new ArrayList<>(2 * (g.leaves().size() + g.nested().size()));
        java.util.Set<String> arrayProps = new java.util.LinkedHashSet<>();
        for (TypedFuncCol leaf : g.leaves()) {
            kv.add(new SqlExpr.StringLit(leaf.name()));
            kv.add(GraphAggDecorrelate.apply(fr, Fold.jsonDateWrap(
                    envelopeScalar(leaf, fr[0], "serialize leaf"),
                    Fold.leafResultType(leaf)), this::nextAlias));
        }
        List<SqlExpr.CheckedDefects.Hoist> hoists = new ArrayList<>();
        for (var child : g.nested()) {
            kv.add(new SqlExpr.StringLit(child.property()));
            if (child.node().arrayWrap()) {
                arrayProps.add(child.property());
            }
            if (child.node().inlineChild()) {
                // EMBEDDED child: same-row json object (task #78 H4b)
                kv.add(inlineWrapped(fr, child.node(), hoists, List.of(child.property())));
                continue;
            }
            enclosing.push(own);
            try {   // a CHECKED child rides a lateral envelope (CheckedEnvelope.childTerm)
                kv.add(CheckedEnvelope.childTerm(fr, serializeGraph(child.node(), false),
                        child, hoists, this::nextAlias, List.of()));
            } finally {
                enclosing.pop();
            }
        }
        // includeType: (typeKey, concrete-type) leads each object
        List<SqlExpr> baseKv = kv;
        if (g.typeKeyName() != null && g.classFqn() != null && !g.bareValue()) {
            baseKv = new ArrayList<>();
            baseKv.add(new SqlExpr.StringLit(g.typeKeyName()));
            baseKv.add(new SqlExpr.StringLit(SnapshotEnvelope.typeName(g.classFqn(), g.fqTypePath())));
            baseKv.addAll(kv);
        }
        // bareValue: a to-many PRIMITIVE leaf aggregates raw values.
        // removeNull/removeEmpty: per-key json_object singletons folded
        // through json_merge_patch — RFC 7386 merge REMOVES null-valued
        // keys, which IS the engine's removePropertiesWithNullValues;
        // removeEmptySets maps a child's '[]' aggregate to NULL first.
        SqlExpr obj = g.bareValue() ? kv.get(1)
                : g.removeNullKeys() || g.removeEmptySets()
                        ? SnapshotEnvelope.mergePatchObject(baseKv,
                                arrayProps, g.removeEmptySets())
                        : new SqlExpr.JsonObject(baseKv);
        // ->subType views: DISJOINT members -> ONE CASE over the witnesses;
        // a member's branch serializes fr[0] + subtype fields IN FULL (engine
        // keeps "coordinate":null on member rows); non-members fall through
        if (!g.subTypePatches().isEmpty() && !g.bareValue()) {
            List<SqlExpr.Case.When> whens = new ArrayList<>();
            for (var p : g.subTypePatches()) {
                List<SqlExpr> pkv = new ArrayList<>();
                if (g.typeKeyName() != null) {
                    pkv.add(new SqlExpr.StringLit(g.typeKeyName()));
                    pkv.add(new SqlExpr.StringLit(
                            SnapshotEnvelope.typeName(p.subTypeFqn(), g.fqTypePath())));
                }
                pkv.addAll(kv);
                for (TypedFuncCol leaf : p.leaves()) {
                    pkv.add(new SqlExpr.StringLit(leaf.name()));
                    pkv.add(Fold.jsonDateWrap(
                            envelopeScalar(leaf, fr[0], "subType patch leaf"),
                            Fold.leafResultType(leaf)));
                }
                for (var child : p.children()) {
                    pkv.add(new SqlExpr.StringLit(child.property()));
                    enclosing.push(own);
                    try {
                        pkv.add(CheckedEnvelope.childTerm(fr, serializeGraph(child.node(), false),
                                child, hoists, this::nextAlias, List.of()));
                    } finally {
                        enclosing.pop();
                    }
                }
                SqlExpr member = envelopeScalar(p.member(), fr[0],
                        "subType membership witness");
                whens.add(new SqlExpr.Case.When(member,
                        new SqlExpr.JsonObject(pkv)));
            }
            obj = new SqlExpr.Case(whens, obj, SqlExpr.Reason.CARRIER);
        }
        // CHECKED envelope: {defects: [...], value: obj} — extracted rule
        if (g.checkedConstraints() != null) {
            obj = CheckedEnvelope.wrap(g, obj,
                    cc -> envelopeScalar(cc, fr[0], "checked constraint"), hoists);
        }
        if (g.objectRefPrefix() != null) {   // ASOR {objectReference, value}
            obj = SnapshotEnvelope.asorWrap(g, styled().forms().objectReferenceConnection(), obj,
                    k -> envelopeScalar(k, fr[0], "objectReference pk"));
        }
        SqlSelect envelope = fr[0];
        SqlExpr result;
        if (g.arrayWrap()) {
            List<SqlExpr.JsonArrayAgg.Key> okeys =
                    new ArrayList<>(g.orderKeys().size());
            for (TypedFuncCol k : g.orderKeys()) {
                if (!k.name().startsWith(TypedSerializeGraph.PK_ORDER_PREFIX)) {
                    // union WITNESS key: DESC (TRUE-first), load-bearing
                    okeys.add(new SqlExpr.JsonArrayAgg.Key(
                            envelopeScalar(k, fr[0], "envelope order key"), true));
                    continue;
                }
                // PK determinism key: ASC and BEST-EFFORT — an explicit
                // fr[0] projection resolves normally; a star pass-through
                // resolves against the DRIVING (leftmost) source only (pk
                // spellings collide across tables — never bind a guessed
                // join side). Pruned or ambiguous columns skip, scan order
                // stands.
                String col = k.name().substring(
                        TypedSerializeGraph.PK_ORDER_PREFIX.length());
                boolean explicit = fr[0].projections().stream()
                        .anyMatch(p -> col.equals(p.outputName()));
                SqlExpr pkE = null;
                if (explicit) {
                    if (attempt(() -> scalar(LambdaBinding.last(k.fn()),
                            (v, name) -> resolveOrThrow(fr[0], name)))
                            instanceof Resolution.Resolved r) {
                        pkE = r.expr();
                    }
                } else if (fr[0].projections().isEmpty()
                        || fr[0].projections().stream().anyMatch(
                                p -> p.expr() instanceof SqlExpr.Star)) {
                    pkE = Fold.sourceColumnDriving(fr[0].from(), col);
                }
                if (pkE instanceof SqlExpr.Column pc
                        && !Fold.physicallyRenderable(fr[0].from(), pc)) {
                    pkE = null;   // stale stamping — skip, scan order stands
                }
                if (pkE != null) {
                    okeys.add(new SqlExpr.JsonArrayAgg.Key(pkE, false));
                }
            }
            // UNION-MEMBER serial order (engine contract: union members
            // serialize in BRANCH DECLARATION order — the engine's stitch
            // is serial per member; json_group_array inherits scan order):
            // a UNION ALL under pass-through selects gains a per-branch
            // ordinal projection, NEGATED because the ordered-agg renders
            // DESC (the witness TRUE-first contract). SQL-level only —
            // the typed schema never sees the column.
            SqlSelect withOrd = UnionSerialOrder.inject(fr[0]);
            if (withOrd != null) {
                envelope = withOrd;
                okeys.add(0, new SqlExpr.JsonArrayAgg.Key(
                        resolveOrThrow(envelope, UnionSerialOrder.COLUMN), true));
            }
            if (streamRoot) {
                return StreamingGraphRoot.select(envelope, obj, okeys);
            }
            result = new SqlExpr.JsonArrayAgg(obj, okeys);
        } else {
            result = obj;
        }
        return envelope.withProjections(
                List.of(new SqlSelect.Projection(result, "result",
                        new OutputCol("result",
                                PureSql.type(Type.Primitive.STRING),
                                false))));
    }

    /** An INLINE (embedded) child's json object over the parent select:
     * leaves resolve strictly against the SAME base; inline children
     * recurse; correlated-inside-embedded keeps the subquery. */
    /** An inline child, ARRAY-wrapped when the property is to-many
     * (engine: "authors":[{...}] — the embedded instance rides in a
     * one-element JSON array). */
    /** A CHECKED child inside this embedded object hoists under {@code prefix}. */
    private SqlExpr inlineWrapped(SqlSelect[] fr, TypedSerializeGraph g,
            List<SqlExpr.CheckedDefects.Hoist> hoists, List<String> prefix) {
        SqlExpr obj = inlineChildObject(fr, g, hoists, prefix);
        return g.arrayWrap()
                ? SqlExpr.Call.of(SqlFn.TO_VARIANT, new SqlExpr.ArrayLit(List.of(obj))) : obj;
    }

    private SqlExpr inlineChildObject(SqlSelect[] fr, TypedSerializeGraph g,
            List<SqlExpr.CheckedDefects.Hoist> hoists, List<String> prefix) {
        SqlSelect base = fr[0];
        List<SqlExpr> kv = new ArrayList<>(2 * (g.leaves().size() + g.nested().size()));
        for (TypedFuncCol leaf : g.leaves()) {
            kv.add(new SqlExpr.StringLit(leaf.name()));
            switch (attempt(() -> scalar(LambdaBinding.last(leaf.fn()),
                    (v, name) -> resolveOrThrow(base, name)))) {
                case Resolution.Resolved r -> kv.add(Fold.jsonDateWrap(
                        r.expr(), Fold.leafResultType(leaf)));
                case Resolution.Unfoldable u -> throw new IllegalStateException(
                        "embedded serialize leaf '" + leaf.name()
                                + "' references column '" + u.column()
                                + "', unresolvable in the parent envelope");
            }
        }
        for (var child : g.nested()) {
            kv.add(new SqlExpr.StringLit(child.property()));
            if (child.node().inlineChild()) {
                List<String> path = new ArrayList<>(prefix);
                path.add(child.property());
                kv.add(inlineWrapped(fr, child.node(), hoists, path));
            } else {
                enclosing.push(scopedResolver(base, g.rowVar(), Fold.Budget.unbounded()));
                try {
                    kv.add(CheckedEnvelope.childTerm(fr, serializeGraph(child.node(), false),
                            child, hoists, this::nextAlias, prefix));
                } finally {
                    enclosing.pop();
                }
            }
        }
        return new SqlExpr.JsonObject(kv);
    }

    /** aggregate: whole-relation reduction — aggregates only, no GROUP BY clause. */
    private SqlSelect aggregate(TypedAggregate a) {
        SqlSelect src = relation(a.source());
        SqlSelect base = Fold.groupByFolds(src) ? src : isolate(src);
        return foldOrIsolate(base, "aggregate", b -> {
            AggCols ac = aggCols(b, a.aggs(), null, outputsOf(a.info()));
            return ac.base().withProjections(ac.ps());
        });
    }

    /** Aggregate projections with the union-order obligation applied
     * (Fold.orderUnionAggregate may rebuild the base's union source). */
    private record AggCols(SqlSelect base, List<SqlSelect.Projection> ps) {
    }

    private AggCols aggCols(SqlSelect base, List<TypedAggCol> aggs,
            java.util.@com.legend.base.Nullable Map<TypedAggCol, CalendarAgg.Ctx> cal,
            List<OutputCol> contract) {
        List<SqlSelect.Projection> ps = new ArrayList<>(aggs.size());
        for (TypedAggCol a : aggs) {
            SqlExpr av = aggValue(base, a, cal == null ? null : cal.get(a));
            // §3b: the obligation sees through wrapping Calls
            if (Fold.orderUnionAggregateExpr(base, av)
                    instanceof Fold.OrderedAggExpr oa) {
                base = oa.base();
                av = oa.expr();
            }
            ps.add(new SqlSelect.Projection(av, a.name(),
                    Fold.named(contract, a.name())));
        }
        return new AggCols(base, ps);
    }

    /**
     * One agg column: the map lambda yields the value expression; the reduce
     * lambda's resolved overload names the SQL reducer. A bare-row map
     * ({@code x|$x}) is COUNT(*)-style — no value argument.
     */
    SqlAgg.Reducer aggExpr(SqlSelect base, TypedAggCol a) {
        SqlExpr e = aggValue(base, a);
        if (!(e instanceof SqlAgg.Reducer r)) {
            throw new IllegalStateException("aggregate '" + a.name()
                    + "' composes multiple reducers (wavg) — PIVOT USING"
                    + " takes exactly one");
        }
        return r;
    }

    private SqlExpr aggValue(SqlSelect base, TypedAggCol a) {
        return aggValue(base, a, null);
    }

    /** The aggregate's per-row selector body. A singleton COLLECTION-LITERAL
     * selector (agg(x|[$x.emps.age], y|$y->sum())) unwraps: Pure collection
     * literals flatten — the per-row aggregated value IS the element ([xs]
     * carries no nesting). The wrapper exists for overload dispatch
     * (collection reductions vs to-one identity, the singletonListReductions
     * pin), and the reducer overload is already resolved here — SUM(age),
     * not SUM([age]). */
    private static TypedSpec aggSelectorBody(TypedAggCol a) {
        TypedSpec mapBody = LambdaBinding.last(a.map());
        while (mapBody instanceof TypedCollection stc
                && stc.elements().size() == 1) {
            mapBody = stc.elements().get(0);
        }
        return mapBody;
    }

    private SqlExpr aggValue(SqlSelect base, TypedAggCol a,
            CalendarAgg.@com.legend.base.Nullable Ctx calendar) {
        TypedSpec reduceBody = LambdaBinding.last(a.reduce());
        // A cast WRAPPING the reducer (y|$y->plus()->cast(@Integer)) rides
        // AROUND the SQL aggregate: unwrap, lower the inner reducer, re-wrap
        // by the cast policy (widening/same-type is the assertion no-op —
        // the PCT shapes are Integer->Integer).
        if (reduceBody instanceof TypedCast rc
                && rc.source() instanceof TypedNativeCall) {
            SqlExpr inner = aggValue(base, new TypedAggCol(a.name(), a.map(),
                    new TypedLambda(a.reduce().parameters(),
                            List.of(rc.source()), a.reduce().info()),
                    a.order()));
            return CastPolicy.castByPolicy(inner, rc.source().info().type(), rc.target(), rc.wire(), styled().edition());
        }
        // A CONDITION OVER REDUCERS (y|if($y->count() < 21, |[], |$y->average()): a figure given once its window holds
        // enough values, the DataCube timeseries library's ramp, 2026-10-26) -- each reducer the aggregate it is
        if (reduceBody instanceof TypedIf) {
            return overReducers(base, a, reduceBody);
        }
        if (!(reduceBody instanceof TypedNativeCall call)) {
            throw new IllegalStateException("aggregate reduce must be a native reducer call, got "
                    + reduceBody.getClass().getSimpleName());
        }
        // A SCALAR around the reducer — y|$y->average()->round(), or the
        // reducer inside an arithmetic run (y|$y->sum() * 2 = times([sum(y), 2]))
        SqlExpr around = aroundReducer(base, a, call);
        if (around != null) {
            return around;
        }
        // A SCALAR OVER SEVERAL REDUCERS, no condition (y|$y->max()->toOne() - $y->min()->toOne(): a range, the DataCube
        // timeseries library's overPeriod, 2026-10-27) -- each reducer the aggregate it is, the arithmetic around them
        // the scalar's, as under a condition
        if (Aggregates.reducerOrNull(call.callee()) == null) {
            return overReducers(base, a, reduceBody);
        }
        SqlAgg.Fn fn = Aggregates.reducerFor(call.callee());
        TypedSpec mapBody = aggSelectorBody(a);
        // ORDER-SENSITIVE aggregation (sortBy before joinStrings): the key
        // lowers in the SAME row scope as the map body and rides inside
        // the SQL aggregate (string_agg(x, sep ORDER BY k))
        List<SqlSelect.SortKey> aggOrder = new ArrayList<>(a.order().size());
        for (TypedAggCol.AggOrder o : a.order()) {
            aggOrder.add(new SqlSelect.SortKey(
                    scalar(LambdaBinding.last(o.key()), (v, name) -> resolveOrThrow(base, name)),
                    o.ascending(), Sorts.nullsOf(new TypedSort.TypedSortKey("", o.ascending(),
                            o.nullOrder()), false), null));
        }
        // Reducer EXTRA arguments (joinStrings('_') carries its separator;
        // percentile carries p [+ ascending, continuous]): literal args ride
        // along after the value; variable refs are the reducer's own
        // collection params; anything ELSE is unsupported and must be LOUD.
        List<SqlExpr> extra = new ArrayList<>();
        List<Boolean> flags = new ArrayList<>();
        TypedCast valueCast = null;
        boolean distinctValues = false;
        boolean descending = false;
        for (TypedSpec argSpec : call.args()) {
            if (argSpec instanceof TypedNativeCall dn
                    && dn.callee().qualifiedName().equals(
                            "meta::pure::functions::collection::distinct")
                    && dn.args().size() == 1
                    && dn.args().get(0) instanceof TypedVariable) {
                // y|$y->distinct()->count(): DISTINCT inside the SQL
                // aggregate (engine: count(distinct(col)))
                distinctValues = true;
            } else if (argSpec instanceof TypedCBoolean b) {
                flags.add(b.value());
            } else if (argSpec instanceof TypedCString
                    || argSpec instanceof TypedCInteger
                    || argSpec instanceof TypedCFloat
                    || argSpec instanceof TypedCDecimal
                    // NEGATED numeric literal (uniqueValueOnly(-1)): pure
                    // spells -1 as minus(1) — same literal channel
                    || argSpec instanceof TypedNativeCall neg
                            && neg.args().size() == 1
                            && com.legend.builtin.Pure.AT_MATH_MINUS.contains(neg.callee().id())
                            && (neg.args().get(0) instanceof TypedCInteger
                                    || neg.args().get(0) instanceof TypedCFloat
                                    || neg.args().get(0) instanceof TypedCDecimal)) {
                extra.add(scalar(argSpec, (v, name) -> resolveOrThrow(base, name)));
            } else if (argSpec instanceof TypedNativeCall && rowFree(argSpec)) {
                // a constant the database computes (a library word's parameter made into one, 90 / 100: the frame
                // offset's rule, docs/TS_LIBRARY_DEFINES_THE_LANGUAGE_2026_10_31.md C1) -- it reads no row
                extra.add(scalar(argSpec, (v, name) -> resolveOrThrow(base, name)));
            } else if (argSpec instanceof TypedCast vc
                    && vc.source() instanceof TypedVariable) {
                // $x->cast(@T)->plus(): the grouped VALUES cast before
                // reducing — a value-cast on the aggregated expression.
                valueCast = vc;
            } else if (!(argSpec instanceof TypedVariable)) {
                throw new IllegalStateException("aggregate reducer argument of kind "
                        + argSpec.getClass().getSimpleName()
                        + " is not supported (literals only)");
            }
        }
        Aggregates.AggFlavor flavor = Aggregates.aggFlavor(fn, flags, extra.size());
        fn = flavor.fn();
        descending = flavor.descending();
        // BI-VARIATE map: rowMapper(value, key) decomposes into the SQL
        // aggregate's two arguments — CORR(a, b), ARG_MAX(v, k), ...
        if (mapBody instanceof TypedNativeCall rm
                && com.legend.builtin.NativeFn.LowererForm.isBivariateMap(rm.callee().id())
                && rm.args().size() == 2) {
            if (descending) {
                // this arm returns without the within-group order —
                // reaching it with the flag set would silently drop DESC
                throw new IllegalStateException(
                        "descending percentile over a rowMapper body"
                        + " has no lowering");
            }
            SqlExpr first = scalar(rm.args().get(0), (v, name) -> resolveOrThrow(base, name));
            SqlExpr second = scalar(rm.args().get(1), (v, name) -> resolveOrThrow(base, name));
            if (fn == SqlAgg.Fn.WAVG) {
                // Weighted average: SUM(v*w)/SUM(w) — no single SQL reducer.
                return SqlExpr.Call.of(SqlFn.DIVIDE,
                        new SqlAgg.Reducer(SqlAgg.Fn.SUM,
                                List.of(SqlExpr.Call.of(SqlFn.TIMES, first, second)), false, java.util.List.of()),
                        new SqlAgg.Reducer(SqlAgg.Fn.SUM, List.of(second), false, java.util.List.of()));
            }
            return new SqlAgg.Reducer(fn, List.of(first, second), false, java.util.List.of());
        }
        if (fn == SqlAgg.Fn.WAVG) {
            throw new IllegalStateException(
                    "wavg expects a rowMapper(value, weight) map body");
        }
        if ((distinctValues || fn == SqlAgg.Fn.IS_DISTINCT_MARK)
                && mapBody instanceof TypedVariable) {
            throw new com.legend.error.NotImplementedException(
                    "DISTINCT aggregate over a bare group variable — no value"
                    + " column to deduplicate");
        }
        if (mapBody instanceof TypedVariable && extra.isEmpty()) {
            // MARKER reducers never take the bare COUNT(*)-style return —
            // the marker would escape its contract as literal SQL
            // (audit 23 C-a: uniqueValueOnly/hashCode over a bare row)
            if (fn.marker()) {
                throw new com.legend.error.NotImplementedException(
                        "composed aggregate '" + call.callee().qualifiedName()
                        + "' over a bare group variable — no value column");
            }
            return new SqlAgg.Reducer(fn, List.of(), false, java.util.List.of());
        }
        // count-of-rows desugar (x|$x -> x|1): count(*), count(1) on UNIONs
        if (fn == SqlAgg.Fn.COUNT && mapBody instanceof TypedCInteger one
                && one.value().longValue() == 1 && extra.isEmpty()
                && !distinctValues && valueCast == null
                && !Fold.unionBacked(base.from())) {
            return new SqlAgg.Reducer(fn, List.of(), false, java.util.List.of());
        }
        // CALENDAR native in map position: the value is the CASE over the
        // pre-joined calendar aliases; the fn's VALUE argument aggregates
        if (calendar != null
                && CalendarAgg.calendarCallOf(mapBody)
                        instanceof TypedNativeCall calCall) {
            SqlExpr calVal = scalar(calCall.args().get(3),
                    (v, name) -> resolveOrThrow(base, name));
            return new SqlAgg.Reducer(fn,
                    List.of(CalendarAgg.caseValue(calCall, calendar, calVal)),
                    false, java.util.List.of());
        }
        SqlExpr value = scalar(mapBody, (v, name) -> resolveOrThrow(base, name));
        if (valueCast != null) {
            value = CastPolicy.castByPolicy(value,
                    valueCast.source().info().type(), valueCast.target(), valueCast.wire(), styled().edition());
        }
        // isDistinct over a group: COUNT(DISTINCT x) = COUNT(x) (engine testGroupByIsDistinct)
        if (fn == SqlAgg.Fn.IS_DISTINCT_MARK) {
            if (!extra.isEmpty()) {
                throw new IllegalStateException("isDistinct aggregate with"
                        + " extra arguments — the group form takes none"
                        + " (audit 22a M5: dropped extras rendered the group"
                        + " SQL for a non-group call)");
            }
            return SqlExpr.Call.of(SqlFn.EQUAL,
                    new SqlAgg.Reducer(SqlAgg.Fn.COUNT, List.of(value), true, java.util.List.of()),
                    new SqlAgg.Reducer(SqlAgg.Fn.COUNT, List.of(value), false, java.util.List.of()));
        }
        if (fn == SqlAgg.Fn.UNIQUE_VALUE_ONLY) {
            return CollectionLanes.uniqueValueOnlyAgg(extra, value);
        }
        // hashCode over a group: HASH(LIST(values)) — no single SQL
        // reducer. Signed-64 conformance (pure hashCode is Integer[1])
        // is owned by the DIALECT hashSigned arm — one owner, never a
        // second shift here.
        if (fn == SqlAgg.Fn.HASH_LIST) {
            return SqlExpr.Call.of(SqlFn.HASH,
                    new SqlAgg.Reducer(SqlAgg.Fn.LIST, List.of(value), false, java.util.List.of()));
        }
        // 1-arg joinStrings joins with the EMPTY separator (string-
        // Extension.pure:253) — bare STRING_AGG defaults to COMMA.
        if (fn == SqlAgg.Fn.STRING_AGG && extra.isEmpty()) {
            extra.add(new SqlExpr.StringLit(""));
        }
        // ORDER: an un-ordered group concat has NO order in pure; the
        // product emits none (user ruling 2026-09-20: product SQL carries no
        // ordering it did not ask for). The engine's H2 insertion order the
        // corpus goldens captured is the TEST LANE's to reproduce
        // (StableScanOrder, switched on by the corpus runner only).
        // joinStrings(prefix, sep, suffix): STRING_AGG takes only the
        // separator — prefix/suffix concatenate AROUND the aggregate.
        if (fn == SqlAgg.Fn.STRING_AGG && extra.size() == 3) {
            return SqlExpr.Call.of(SqlFn.CONCAT,
                    SqlExpr.Call.of(SqlFn.CONCAT, extra.get(0),
                            new SqlAgg.Reducer(fn, List.of(value, extra.get(1)),
                                    false, aggOrder)),
                    extra.get(2));
        }
        // a DESCENDING percentile is the SAME reducer over the value's
        // descending within-group order (SQL-standard PERCENTILE_x(p)
        // WITHIN GROUP (ORDER BY v DESC)); each dialect spells it —
        // DuckDB's quantile family takes no order, so its renderer owns
        // the negation / sorted-list encodings
        if (descending) {
            aggOrder = List.of(new SqlSelect.SortKey(value, false, null, null));
        }
        List<SqlExpr> args = new ArrayList<>();
        // NUMERIC CHARTER Rule 1: pure's average is the engine's
        // `avg(1.0 * x)` on EVERY dialect (extensionDefaults.pure:198,
        // dynaFnToSql 'average') — the promotion makes an integer column's
        // average a fraction on backends whose avg keeps the input kind (H2:
        // avg(INT) is an INT; DuckDB already returns DOUBLE); the literal
        // renders bare (Rule 1) so the promotion is the database's own.
        args.add(fn == SqlAgg.Fn.AVG
                ? SqlExpr.Call.of(SqlFn.TIMES, new SqlExpr.FloatLit(1.0), value)
                : value);
        args.addAll(extra);
        SqlExpr red = new SqlAgg.Reducer(fn, args, distinctValues, aggOrder);
        // pure percentile RENDERS AS FLOAT (engine golden 12.0, not 12) —
        // the discrete quantile keeps the input's integer type, so cast
        return fn == SqlAgg.Fn.QUANTILE_DISC
                ? new SqlExpr.Cast(red, SqlType.Scalar.DOUBLE, SqlExpr.Reason.OPERATOR) : red;
    }

    /**
     * extend (append=true) / project (append=false) with computed columns.
     * Column lambdas resolve against the CURRENT select via substitution, so
     * a plain-projection or star select stays flat.
     */
    /** extend(~cols): existing projections stay, computed columns APPEND. */
    private SqlSelect extend(SqlSelect src, List<TypedFuncCol> columns,
                             ExprType info) {
        SqlSelect base = Fold.extendFolds(src) ? src : extendOver(src);
        return computedColumns(base, columns, info, true);
    }

    /** The select an extend that does not fold computes its columns in: {@code src} isolated. Over a truncated
     *  {@code src} (IQ island, 2026-10-16, the landing's review) only when the isolation keeps {@code src}'s rows as
     *  they are read: its names apart without regard to case (a database that reads names so, DuckDB even quoted,
     *  binds two of them to the first) and its whole order carried out ({@link Sorts#keepsOrder}). Else
     *  the extend folds into {@code src} as before that day: the same values, computed for every row its limit
     *  reads. */
    private SqlSelect extendOver(SqlSelect src) {
        if (src.distinct()) {
            return Sorts.isolateOrdered(this, src);
        }
        if (!Fold.namesApartWithoutCase(src)) {
            return src;
        }
        return Sorts.keepsOrder(src) ? Sorts.isolateOrdered(this, src) : src;
    }

    /** project(~cols): the computed columns REPLACE the projection list. */
    private SqlSelect project(SqlSelect src, List<TypedFuncCol> columns,
                              ExprType info) {
        SqlSelect base = Fold.projectionFolds(src) ? src : isolate(src);
        return computedColumns(base, columns, info, false);
    }

    /** Lower computed columns over {@code base}: one attempt, isolate ONCE on
     * an unfoldable ref, then loud (isolation is idempotent for resolution). */
    private SqlSelect computedColumns(SqlSelect base, List<TypedFuncCol> columns,
                                      ExprType info,
                                      boolean keepExisting) {
        String[] miss = new String[2];
        SqlSelect a1 = tryComputedColumns(base, columns, info, keepExisting,
                miss);
        SqlSelect a2 = a1 != null ? a1 : tryComputedColumns(isolate(base),
                columns, info, keepExisting, miss);
        if (a2 != null) {
            return a2;
        }
        throw new IsolationWall("extend/project columns "
                + columns.stream().map(TypedFuncCol::name).toList()
                + " reference names unresolvable even after isolation"
                + (miss[0] == null ? "" : " [col='" + miss[0] + "' ref='" + miss[1] + "']")
                + " over " + base.projections().stream().map(SqlSelect.Projection::alias).toList());
    }

    /** One pass; null when any column's refs would not fold against {@code base}. */
    private @com.legend.base.Nullable SqlSelect tryComputedColumns(SqlSelect base, List<TypedFuncCol> columns,
                                         ExprType info,
                                         boolean keepExisting,
                                         String[] miss) {
        // E2 (JAVA_EVICTION_PLAN): a TO-MANY scalar funcCol EXPLODES ROWS
        // IN SQL — the engine's scalar-stream rule (one row per element,
        // row-major; an EMPTY stream keeps one parent row with a NULL
        // cell — the LEFT LATERAL). The declared TDS column is to-one and
        // the emitted slot matches it; the Executor's host-side explosion
        // (audit A13) is dead. ONE such column per project (engine wall).
        List<TypedFuncCol> manyCols = columns.stream()
                .filter(Fold::isManyScalarCol).toList();
        if (manyCols.size() > 1) {
            throw new com.legend.error.NotImplementedException(
                    "two many-valued TDS columns in one project ('"
                    + manyCols.get(0).name() + "', '"
                    + manyCols.get(1).name()
                    + "') — only single-column row explosion is built");
        }
        if (!manyCols.isEmpty()
                && (!base.groupBy().isEmpty() || base.distinct())) {
            base = isolate(base);
        }
        SqlSelect target = base;
        List<OutputCol> contract = outputsOf(info);
        java.util.Map<String, OutputCol> byContract = Fold.byName(contract);
        // one fold budget for the pass (Fold.Budget): a computed projection written into the columns' reads more
        // than the budget allows makes the pass unfoldable, and the retry over the isolated base reads it by name
        Fold.Budget budget = new Fold.Budget();
        List<SqlSelect.Projection> ps = new ArrayList<>();
        if (keepExisting) {
            // starProjections handles the JOIN-source case (no single alias:
            // bare * over the disjoint-by-invariant sides).
            ps.addAll(starProjections(base));
            // the kept computed projections are each one's first write (Fold.Budget.kept): a read of one in a
            // new column is its second, and costs
            for (SqlSelect.Projection p : base.projections()) {
                if (!(p.expr() instanceof SqlExpr.Column) && p.outputName() != null) {
                    budget.kept(p.outputName());
                }
            }
        }
        for (TypedFuncCol c : columns) {
            TypedSpec cellRoot = LambdaBinding.last(c.fn());
            TypedSpec body = CastPolicy.cellRootUnwrapWire(cellRoot);
            // a STRIPPED wire cast leaves the bare mismatched read —
            // it takes the same engine-compat tag the typeAsDeclared
            // door applies (§4bZ): the unwrap site is the other place
            // that KNOWS the read crossed a declared mismatch
            boolean unwrapped = body != cellRoot;
            // the column lambda's OWN row against the base select; any other
            // variable through the enclosing scopes, as a predicate's
            // (scopedResolver), never the base's same-named column. Until
            // 2026-10-14 every read resolved by name against the base: an
            // enclosing row's column was unfoldable (the tenth line's find,
            // a correlated subquery's `max(x.age) + e.ID`), and one named
            // like a base column would have been the base's, silently.
            // (a column lambda with no parameter -- a constant column -- owns
            // no row: every variable read is an enclosing row's)
            ColumnResolver reads = scopedResolver(base,
                    c.fn().parameters().isEmpty() ? null : c.fn().parameters().get(0), budget);
            switch (attempt(() -> scalar(body, reads))) {
                case Resolution.Resolved r -> {
                    if (manyCols.contains(c)) {
                        Type elemT = Type.schemaView(info.type()) instanceof Type.RelationType rt
                                ? rt.columns().stream()
                                        .filter(cc -> cc.name().equals(c.name()))
                                        .findFirst().map(Type.Column::type)
                                        .orElse(Type.Primitive.STRING)
                                : Type.Primitive.STRING;
                        String lat = nextAlias();
                        target = target.withFrom(new SqlSource.Join(
                                target.from(),
                                Fold.lateralElem(r.expr(),
                                        PureSql.type(elemT),
                                        nextAlias(), lat),
                                SqlSource.Join.Kind.LEFT_LATERAL,
                                new SqlExpr.BoolLit(true)));
                        ps.add(new SqlSelect.Projection(
                                // §E3: LEFT_LATERAL pads with NULL on
                                // an empty array — nullable slot
                                SqlExpr.Column.of(lat, "elem",
                                        PureSql.type(elemT), true,
                                        com.legend.sql.OutputCol.Origin.DERIVED),
                                c.name(), Fold.named(byContract, contract, c.name())));
                        continue;
                    }
                    ps.add(new SqlSelect.Projection(r.expr(), c.name(),
                            Fold.named(byContract, contract, c.name())));
                }
                case Resolution.Unfoldable u -> {
                    miss[0] = c.name();
                    miss[1] = u.column();   // the caller reports the miss
                    return null;
                }
            }
        }
        // the copies the columns write, their rules' included (Fold.overCopied): past the budget, and where the base
        // isolated reads as it did, the retry over the isolated base reads the projection by name (no miss to report:
        // the retry's reads are a subselect's columns)
        if (Fold.overCopied(base, ps) != null) {
            return null;
        }
        return target.withProjections(ps);
    }

    private SqlSelect filter(TypedFilter f) {
        SqlSelect src = relation(f.source());
        boolean windowRef = false;
        SqlExpr predicate = null;
        // the PREDICATE lowers in filter position (NullSemantics
        // null-safe equal arm — engine callingFromFilter); the SOURCE
        // above lowered OUTSIDE the boundary; a CORRELATION filter = mapping join: VERBATIM '='
        boolean prevVerbatim = verbatimEquality;
        verbatimEquality = verbatimEquality || f.stamp() == TypedFilter.Stamp.CORRELATION;
        try {
        if (tryPredicate(src, f.predicate(), true) instanceof Resolution.Resolved r) {
            predicate = r.expr();
        } else if (src.groupBy().isEmpty()) {
            // Window-aware path: refs to window-column aliases substitute the
            // WindowCall itself — QUALIFY admits window expressions.
            WindowPredicate viaProjections = tryWindowPredicate(src, f.predicate());
            if (viaProjections != null && viaProjections.sawWindow()) {
                predicate = viaProjections.expr();
                windowRef = true;
            }
        }
        if (predicate == null) {
            src = isolate(src);
            predicate = predicateOrThrow(src, f.predicate(), "filter", true);
        }
        } finally {
            verbatimEquality = prevVerbatim;
        }
        Fold.FilterSlot slot = Fold.filterSlot(src, windowRef);
        if (slot == Fold.FilterSlot.ISOLATE) {
            src = isolate(src);
            predicate = predicateOrThrow(src, f.predicate(), "filter", true);
            slot = Fold.filterSlot(src, false);
        }
        return switch (slot) {
            case WHERE -> {
                SqlSelect m = src.withWhere(
                        mergeWhere(src.where(), predicate, f.stamp()));
                // the product's EXISTS as lowered, legend-engine's shape a join to the distinct keys (J19, S367)
                yield existsJoinable ? styled().forms().existsJoin(m,
                        new ExistsSites(this::nextAlias, whereZones()::keysWhere)) : m;
            }
            case HAVING -> src.withHaving(src.having() == null ? predicate
                    : Fold.mergeAnd(src.having(), predicate));
            case QUALIFY -> src.withQualify(src.qualify() == null ? predicate
                    : Fold.mergeAnd(src.qualify(), predicate));
            case ISOLATE -> throw new IllegalStateException("unreachable: isolated above");
        };
    }

    /** The scalar-around-the-reducer shape: the ONE reducer among the
     *  operands (direct, or inside an arithmetic run) lowers as the
     *  aggregate, the rest as literals (no row scope), the scalar's rule
     *  applies around it; null for any other shape. */
    private @com.legend.base.Nullable SqlExpr aroundReducer(SqlSelect base, TypedAggCol a,
            TypedNativeCall call) {
        if (Aggregates.reducerOrNull(call.callee()) != null || call.args().isEmpty()) {
            return null;
        }
        List<TypedNativeCall> reducers = new ArrayList<>();
        for (TypedSpec arg : call.args()) {
            for (TypedSpec e : arg instanceof TypedCollection run ? run.elements() : List.of(arg)) {
                if (e instanceof TypedNativeCall rc && Aggregates.reducerOrNull(rc.callee()) != null) {
                    reducers.add(rc);
                }
            }
        }
        if (reducers.size() != 1) {
            return null;
        }
        TypedNativeCall reducer = reducers.get(0);
        SqlExpr inner = aggValue(base, new TypedAggCol(a.name(), a.map(),
                new TypedLambda(a.reduce().parameters(),
                        List.of(reducer), a.reduce().info()),
                a.order()));
        java.util.function.Function<TypedSpec, SqlExpr> operand =
                e -> e == reducer ? inner : scalar(e, noScope());
        List<SqlExpr> wrapped = new ArrayList<>();
        for (TypedSpec arg : call.args()) {
            wrapped.add(arg instanceof TypedCollection run ? listLiteral(run, operand) : operand.apply(arg));
        }
        return written(call, wrapped);
    }

    /** A reduce body of SEVERAL REDUCERS under a condition: each reducer of the reduce's collection lowers as the
     *  aggregate it is (one reducer's agg column, {@link #aggValue}), the condition, its arms and the arithmetic around
     *  them by the scalar's rule -- one CASE, which {@link Windows#windowize} windows reducer by reducer. A read of the
     *  collection other than a reducer's is the scalar rule's error (no row scope). */
    private SqlExpr overReducers(SqlSelect base, TypedAggCol a, TypedSpec e) {
        return switch (e) {
            case TypedNativeCall c when Aggregates.reducerOrNull(c.callee()) != null -> aggValue(base,
                    new TypedAggCol(a.name(), a.map(), new TypedLambda(a.reduce().parameters(), List.of(c), a.reduce().info()),
                            a.order()));
            case TypedIf i -> {
                TypedSpec thenB = PureSql.thunkBody(i.thenBranch());
                TypedSpec elseB = i.elseBranch().map(PureSql::thunkBody).orElse(null);
                yield MixedEncoding.lubCase(i.info().type(), thenB, elseB,
                        asCondition(i.condition(), () -> overReducers(base, a, i.condition())),
                        overReducers(base, a, thenB), elseB == null ? new SqlExpr.NullLit() : overReducers(base, a, elseB));
            }
            case TypedNativeCall c -> {
                List<SqlExpr> args = new ArrayList<>();
                for (TypedSpec arg : c.args()) {
                    args.add(arg instanceof TypedCollection run && !run.elements().isEmpty()
                            ? listLiteral(run, x -> overReducers(base, a, x)) : overReducers(base, a, arg));
                }
                yield written(c, args);
            }
            default -> scalar(e, noScope());
        };
    }

    /** The list literal a collection lowers to — ONE construction site;
     *  the element lowering is the caller's channel (plain or window). */
    static SqlExpr listLiteral(TypedCollection c,
            java.util.function.Function<TypedSpec, SqlExpr> element) {
        return new SqlExpr.ArrayLit(c.elements().stream().map(element).toList());
    }

    /** This lowering's WHERE merges, the style's (L10): made at the first merge, one per lowering. */
    private @com.legend.base.Nullable WhereZones whereZones;

    private WhereZones whereZones() {
        if (whereZones == null) {
            whereZones = styled().forms().whereZones();
        }
        return whereZones;
    }

    private SqlExpr mergeWhere(@com.legend.base.Nullable SqlExpr existing,
            SqlExpr predicate,
            com.legend.compiler.spec.typed.TypedFilter.Stamp stamp) {
        // the style's merge (L10): the product's append, legend-engine's zones (kept for its exists form)
        return whereZones().merge(existing, predicate, stamp);
    }

    /** The isolate-terminal boundary: the select was JUST isolated, so an
     * unfoldable ref can never become foldable — LOUD, never a dropped
     * predicate (the ONE retry contract, shared by filter and whereLambda). */
    private SqlExpr predicateOrThrow(SqlSelect isolated, TypedLambda lambda, String op, boolean positive) {
        return switch (tryPredicate(isolated, lambda, positive)) {
            case Resolution.Resolved r -> r.expr();
            // IQ island, 2026-10-15 (the corpus lane): a miss of an ENCLOSING row's read (its column computed over its
            // row set, a window's, which no scope may write in place) is the enclosing boundary's to cure: it isolates
            // its select, the column becomes a plain one, and the correlated read resolves
            case Resolution.Unfoldable u when u.enclosing() -> throw new UnfoldableRef(u.column(), true);
            case Resolution.Unfoldable u -> throw new IsolationWall(
                    op + " predicate references column '" + u.column()
                            + "', unresolvable even after isolation [param="
                            + lambda.parameters().get(0) + "; pred="
                            + lambda.body().get(lambda.body().size() - 1) + "]");
        };
    }

    private Resolution tryPredicate(SqlSelect select, TypedLambda lambda, boolean positive) {
        String ownVar = lambda.parameters().get(0);
        // post-aggregation: ONLY the lambda's own row reads are the grouped
        // select's projections; a read of any OTHER variable (a correlated
        // child's parent row) is unfoldable here — the filter isolates the
        // group and correlates from outside, the shape the exists-over-group
        // PCT rows already take. Before: the parent's key resolved against
        // the view's own projection, HAVING t.K = t.K (ledger F-AC).
        ColumnResolver columns = select.groupBy().isEmpty()
                ? scopedResolver(select, ownVar)
                : (v, name) -> {
                    if (v != null && !v.equals(ownVar)) {
                        throw new UnfoldableRef(name == null ? "<whole variable>" : name);
                    }
                    return projectionExprOrThrow(select, name);
                };
        return attempt(() -> predicate(LambdaBinding.last(lambda), positive, columns));
    }

    private record WindowPredicate(SqlExpr expr, boolean sawWindow) {
    }

    /** Resolve refs via projections, noting whether any substituted a window call. */
    private @com.legend.base.Nullable WindowPredicate tryWindowPredicate(SqlSelect select, TypedLambda lambda) {
        var saw = new AtomicBoolean();
        String own = lambda.parameters().isEmpty() ? null : lambda.parameters().get(0);
        TypedSpec test = LambdaBinding.last(lambda);
        return switch (attempt(() -> asCondition(test, () -> scalar(test, (v, name) -> {
            if (v != null && own != null && !v.equals(own)) {
                // IQ island, 2026-10-15 (the corpus lane's judged runs: sede-18206): only the lambda's own row reads
                // this select's projections; an enclosing row's read here (a correlated subquery's filter, $r.rn
                // beside the own row's window column $r1.rn) was resolved against this select by name -- the inner
                // window in the outer row's place, ROW_NUMBER() <= ROW_NUMBER(), every row counted. A miss: the
                // caller isolates and resolves it as the enclosing row's
                throw new UnfoldableRef(name == null ? "<whole variable>" : name);
            }
            SqlExpr resolved = projectionExprOrThrow(select, name);
            if (resolved instanceof SqlExpr.WindowCall) {
                saw.set(true);
            }
            return resolved;
        })))) {
            case Resolution.Resolved r -> new WindowPredicate(r.expr(), saw.get());
            case Resolution.Unfoldable u -> null;
        };
    }

    /** A post-aggregation ref: the projection's expression, computed or not. */
    private SqlExpr projectionExprOrThrow(SqlSelect select, @com.legend.base.Nullable String column) {
        if (column == null) {
            // a bare-variable read has no projection to substitute
            throw new UnfoldableRef("<whole variable>");
        }
        for (SqlSelect.Projection p : select.projections()) {
            if (column.equals(p.outputName())) {
                return p.expr();
            }
        }
        throw new UnfoldableRef(column);
    }

    SqlExpr resolveOrThrow(SqlSelect select, @com.legend.base.Nullable String column) {
        // bare-variable read ($var whole): over a SINGLE-COLUMN select the
        // row IS the cell (the encoding's value semantics); wider rows
        // stay unfoldable (isolate-or-loud), never NPE
        if (column == null) {
            column = select.projections().size() == 1
                    ? select.projections().get(0).outputName() : null;
            if (column == null) { throw new UnfoldableRef("<whole variable>"); }
        }
        SqlExpr resolved = Fold.resolveInto(select, column);
        if (resolved == null) {
            throw new UnfoldableRef(column);
        }
        return resolved;
    }

    /** Whether {@code name} of {@code select} is a computed grouping key typed as a Variant (its expression one of the
     *  select's GROUP BY items; a plain column read is never one). */
    private static boolean groupedVariantKey(SqlSelect select, String name, SqlExpr expr) {
        if (select.groupBy().isEmpty() || expr instanceof SqlExpr.Column || !select.groupBy().contains(expr)) {
            return false;
        }
        return select.outputs().stream().anyMatch(o -> o.name().equals(name)
                && o.type() == com.legend.sql.SqlType.Scalar.JSON);
    }

    /** {@code read}, made on an enclosing row's behalf (see {@link #correlatedReads}); a flatten's outer reads
     *  (CollectionRelations) come through here too. */
    <T> T correlated(java.util.function.Supplier<T> read) {
        correlatedReads++;
        try {
            return read.get();
        } finally {
            correlatedReads--;
        }
    }

    /** Lambda-body resolver over {@code select} — the correlation channel.
     * VAR-AWARE: the lambda's OWN param resolves against the own select;
     * OTHER vars try ENCLOSING scopes FIRST (own-select-first silently
     * self-correlates on same-named columns — audit's two wrong-answer
     * regressions); non-own vars missing every scope are UNFOLDABLE. */
    private ColumnResolver scopedResolver(SqlSelect select, @com.legend.base.Nullable String ownVar) {
        return scopedResolver(select, ownVar, new Fold.Budget());
    }

    /** {@code budget}: the pass's fold budget ({@link Fold.Budget}), spent by each own-row read that writes a
     * computed projection in its place; a pass over several column lambdas shares one. */
    private ColumnResolver scopedResolver(SqlSelect select, @com.legend.base.Nullable String ownVar,
                                          Fold.Budget budget) {
        // SNAPSHOT the enclosing scopes at creation: iterating the LIVE
        // deque includes this resolver itself once inner scopes run — any
        // correlated miss then recurses forever (audit: StackOverflow where
        // the contract promises a loud UnfoldableRef).
        var outers = List.copyOf(enclosing);
        return (var, name) -> {
            boolean own = var == null || var.equals(ownVar);
            if (own && attempt(() -> resolveOrThrow(select, name))
                    instanceof Resolution.Resolved o) {
                // a whole-variable read (no name) spends nothing: isolation could not cure its refusal, the
                // isolated base having no projection to read whole
                if (correlatedReads == 0 && name != null) {
                    if (groupedVariantKey(select, name, o.expr())) {
                        // a Variant grouping key read into a computation over its grouped select (2026-10-17,
                        // docs/CYPHER_STUDY_2026_10_15.md §12.71): unfoldable, so the read goes through the isolated
                        // select by name; a dialect may spell a read into a Variant as a subquery, and a subquery
                        // over a grouped expression's columns is no grouped value (Postgres: "subquery uses
                        // ungrouped column")
                        throw new UnfoldableRef(name);
                    }
                    budget.spend(name, o.expr());
                }
                return o.expr();
            }
            if (var != null && var.equals(ownVar)) {
                // the lambda's OWN row is never an enclosing one: a miss
                // (a window column, folded nowhere in place) is unfoldable
                // here, never an enclosing row's same-named column nor a
                // root scope's refusal (2026-10-12, PR #28's review: a
                // map->toOne's pushed scope answered $r.rn with the outer
                // row's rn, and at the root threw "no row scope")
                throw new UnfoldableRef(name == null ? "<whole variable>" : name);
            }
            for (var outer : outers) {
                if (attempt(() -> correlated(() -> outer.resolve(var, name)))
                        instanceof Resolution.Resolved found) {
                    return found.expr();
                }
            }
            // audit 23 C-c: NO own-select last resort for non-own vars —
            // the silent self-correlation resolved an outer row's read
            // against a same-named INNER column (the two regressions in
            // this method's doc-comment). A genuine miss takes the
            // designed UnfoldableRef route (isolate-or-loud). It is an
            // enclosing row's only where an enclosing scope is (2026-10-16,
            // the relational corpus: with none, a plan's open variable --
            // let name = 'ok'; ...filter(f|$f.legalName == $name) -- escaped
            // predicateOrThrow as the signal, past the plan's IllegalState
            // fallback that binds it as a parameter)
            throw new UnfoldableRef(name == null ? "<whole variable>" : name, !outers.isEmpty());
        };
    }

    /**
     * Row-scope resolver: variable/property references to SQL expressions.
     * {@code propOrNull == null} means a bare {@code $var} reference. May
     * throw {@link UnfoldableRef}; callers at TRY boundaries convert via
     * {@link #attempt} (the ONE catch site).
     */
    /** AN ISOLATION WALL (C5-J item 4, 2026-11-15: named, until then an IllegalStateException, so that a caller that
     *  means this condition catches it alone, G7 -- the test road's plan rows, {@code planner.PlanAllocations
     *  .registerPlanRows}): a reference the lowering cannot resolve even after isolating its select -- a computed
     *  column a filter, an extend or project, a group, a select, a rename, a sort ({@code Sorts}, the C5-J audit's
     *  nit) or a relation cast reads, or a join condition's variable that neither side nor an enclosing row holds. Its
     *  message is the wall's, unchanged. */
    public static final class IsolationWall extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        IsolationWall(String message) {
            super(message);
        }
    }

    /**
     * The RELATION-LEVEL try boundary: build the op over the folded select;
     * a computed-column reference (extend'ed expression, window column) is
     * unfoldable in place, so ISOLATE and rebuild — references then resolve
     * to plain columns of the subselect. Loud when isolation cannot cure it.
     */
    private SqlSelect foldOrIsolate(SqlSelect base, String op,
            Function<SqlSelect, SqlSelect> build) {
        try {
            return build.apply(base);
        } catch (UnfoldableRef first) {
            try {
                return build.apply(isolate(base));
            } catch (UnfoldableRef second) {
                throw new IsolationWall(op + " reference '"
                        + second.getMessage() + "' cannot be resolved even after"
                        + " isolation");
            }
        }
    }

    /** select(~cols): narrow the projection list. */
    private SqlSelect narrowTo(SqlSelect src, List<String> columns,
                               ExprType info) {
        SqlSelect base = Fold.projectionFolds(src) ? src : isolate(src);
        return projectColumns(base, columns, info);
    }

    /** distinct(~cols): narrow AND dedup (distinct has its own fold policy). */
    private SqlSelect distinctNarrowTo(SqlSelect src, List<String> columns,
                                       ExprType info) {
        SqlSelect base = Fold.projectionFolds(src) ? src : isolate(src);
        if (!Fold.distinctNarrowFolds(base, columns)) {
            base = isolate(base);
        }
        return projectColumns(base, columns, info).withDistinct();
    }

    /**
     * Project {@code columns} off {@code base}, isolating ONCE if any fails
     * to resolve (then loud — isolation is idempotent for resolution). Two
     * clean attempts, no index-reset restarts.
     */
    private SqlSelect projectColumns(SqlSelect base, List<String> columns,
                                     ExprType info) {
        List<OutputCol> contract = outputsOf(info);
        List<SqlSelect.Projection> ps = Fold.tryProjectAll(base, columns,
                contract, null);
        if (ps == null) {
            base = isolate(base);
            ps = Fold.tryProjectAll(base, columns, contract, null);
            if (ps == null) {
                throw new IsolationWall("select/distinct columns " + columns
                        + " cannot all be resolved even after isolation");
            }
        }
        return base.withProjections(ps);
    }

    /** Single-column relation removeDuplicates (rule owned by
     * ValueCollectionOps.relationDistinct) lowers as TypedDistinct. */
    private SqlSelect distinctOf(TypedNativeCall nc) {
        return distinct(Objects.requireNonNull(
                ValueCollectionOps.relationDistinct(nc)));
    }

    private SqlSelect distinct(TypedDistinct d) {
        // TDS union (the Typer's distinct-over-concatenation desugar):
        // the engine form — subselect(A union B) named by the style's union frame
        // frame, plain outer re-projection of the output columns (SQL
        // UNION dedups; never a distinct wrapper)
        // whole-row iff columns cover the SOURCE schema (output row is narrowed)
        boolean wholeRow = d.columns().isEmpty()
                || d.columns().equals((Type.requireRelationSchema(d.source().info().type()))
                        .columns().stream().map(Type.Column::name).toList());
        if (wholeRow && d.source() instanceof TypedConcatenate tc) {
            SqlUnion u = union(tc);
            SqlUnion dedup = new SqlUnion(u.branches(), false, u.outputs());
            SqlSource.Subselect sub = new SqlSource.Subselect(
                    dedup, nextAlias(), null);
            List<SqlSelect.Projection> projs = new ArrayList<>();
            for (Type.Column c : (Type.requireRelationSchema(d.info().type()))
                    .columns()) {
                projs.add(new SqlSelect.Projection(
                        SqlExpr.Column.of(sub.alias(), u.outputs(),
                                c.name()), c.name(),
                        Fold.named(u.outputs(), c.name())));
            }
            return new SqlSelect(projs, false, sub, null, List.of(), null,
                    null, List.of(), null, null, List.of());
        }
        SqlSelect src = relation(d.source());
        if (!d.columns().isEmpty()) {
            return distinctNarrowTo(src, d.columns(), d.info());
        }
        return (Fold.distinctFolds(src) ? src : isolate(src)).withDistinct();
    }

    /**
     * rename lowers to a FULL explicit projection from the (always-known)
     * output schema &mdash; flat and self-describing; no EXCLUDE gymnastics.
     * Column ORDER is the checker's {@code T-Z+V} (real pure: renamed
     * columns move to the END) &mdash; iterating {@code r.info()} keeps the
     * SQL aligned with the typed schema the executor reads by index.
     */
    private SqlSelect rename(TypedRename r) {
        SqlSelect src = relation(r.source());
        // the engine FRAMES a rename of a PROJECTED source (persontable_0
        // reads the original TDS aliases); an already-framed source
        // absorbs chained renames; a BARE SCAN renames in place (the
        // relation-channel flat pin — nothing projected to frame)
        // a rename of a PROJECTED source is framed (its computed projections read once through the frame, never
        // inlined again: ScaleCostsDuckDbTest's doubling chain stays linear; L10, 2026-11-18, measured -- the product's
        // rule, as legend-engine's SQL frames it too); an already-framed source absorbs chained renames; a bare scan
        // renames in place
        SqlSelect base = Fold.projectionFolds(src)
                && (src.from() instanceof SqlSource.Subselect
                        || src.projections().isEmpty())
                ? src : isolate(src);
        Type.RelationType outSchema = Type.requireRelationSchema(r.info().type());
        // Each output column reverse-maps to the source column it renames.
        Function<String, String> sourceOf = out -> {
            for (TypedRename.ColRename cr : r.renames()) {
                if (cr.to().equals(out)) {
                    return cr.from();
                }
            }
            return out;
        };
        // Pre-pass: if ANY source column would not resolve to a plain column
        // reference in the folded select, isolate ONCE, then project.
        for (Type.Column c : outSchema.columns()) {
            if (Fold.resolveInto(base, sourceOf.apply(c.name())) == null) {
                base = isolate(base);
                break;
            }
        }
        List<SqlSelect.Projection> ps = new ArrayList<>();
        for (Type.Column c : outSchema.columns()) {
            String from = sourceOf.apply(c.name());
            SqlExpr e = Fold.resolveInto(base, from);
            if (e == null) {
                throw new IsolationWall("rename source column '" + from
                        + "' cannot be resolved after isolation");
            }
            ps.add(new SqlSelect.Projection(e, c.name().equals(
                    e instanceof SqlExpr.Column col ? col.name() : null)
                            ? null : c.name(), Fold.slot(c, sqlTypeOf(c.type()))));
        }
        return base.withProjections(ps);
    }

    /** A raw grid's {@code columnNames} (its report's names, in the result's order) or {@code values} (its cells,
     *  row-major, each the database's JSON of the cell) as one list, aggregated in the report's order. */
    private SqlExpr gridReport(TypedPropertyAccess pa) {
        boolean names = "columnNames".equals(pa.property());
        String alias = nextAlias();
        SqlSelect grid;
        reportInputs++;
        try {
            grid = relation(pa.source());
        } finally {
            reportInputs--;
        }
        SqlSource.GridReport report = new SqlSource.GridReport(grid,
                names ? SqlSource.GridReport.Part.COLUMNS : SqlSource.GridReport.Part.CELLS, alias);
        List<SqlSelect.SortKey> order = new java.util.ArrayList<>();
        if (!names) {
            order.add(new SqlSelect.SortKey(SqlExpr.Column.of(alias, report.outputs(), SqlSource.GridReport.ROW),
                    true, null, null));
        }
        order.add(new SqlSelect.SortKey(SqlExpr.Column.of(alias, report.outputs(), SqlSource.GridReport.ORD), true,
                null, null));
        SqlExpr value = SqlExpr.Column.of(alias, report.outputs(), SqlSource.GridReport.VALUE);
        SqlSelect listed = SqlSelect.starOf(report).withProjections(List.of(new SqlSelect.Projection(
                new SqlAgg.Reducer(SqlAgg.Fn.LIST, List.of(value), false, order), null,
                new OutputCol(SqlSource.GridReport.VALUE, new SqlType.Array(names ? SqlType.Scalar.VARCHAR
                        : SqlType.Scalar.JSON), true))));
        return new SqlExpr.ScalarSubquery(listed);
    }

    /** An authored raw read's rows: its text, in the language its connection declares (decision D2). Where the
     *  statement reads THIS grid's rows as their cells ({@code $r.values}, {@link #cellGrids(List)}) and it is not a
     *  report's input, each row is the list of its cells, the row's one column {@code values}
     *  ({@link SqlSource.GridReport.Part#ROWS}: the grid's report, so the plan is keyed on its reported columns), which
     *  any operation over the rows reads by name as it reads any column. */
    private SqlSelect rawGrid(com.legend.compiler.spec.typed.TypedRawSqlRelation raw) {
        SqlSelect grid = SqlSelect.starOf(new SqlSource.RawSql(raw.sql(), nextAlias(), gridOutputs(raw.info()),
                raw.writtenFor()));
        if (reportInputs > 0 || cellGrids == null || !cellGrids.contains(gridKey(raw))) {
            return grid;
        }
        return SqlSelect.starOf(new SqlSource.GridReport(grid, SqlSource.GridReport.Part.ROWS, nextAlias()));
    }

    /** A raw grid's identity: its authored text and the language it is written in (the same text is the same grid). */
    private static String gridKey(com.legend.compiler.spec.typed.TypedRawSqlRelation raw) {
        return raw.writtenFor() + "\u0000" + raw.sql();
    }

    /** The raw grids whose rows {@code body} reads as their cells (the planner-driver seam program's S3c audit,
     *  2026-10-31): a row read as {@code .values} -- a lambda's row ({@code $r.values}: its grids are its operation's
     *  source's, the operation's first child) or a picked one ({@code ->at(0).values}: its grids are its own
     *  expression's) -- names the grids it ranges over, a let followed to its value. A grid whose rows are also read by
     *  a column's name is refused by name: a row read as its cells is the list of them, with no column of its own. */
    private static java.util.Set<String> cellGrids(List<TypedSpec> body) {
        Map<String, TypedSpec> lets = new HashMap<>();
        for (TypedSpec st : body) {
            if (st instanceof TypedLet let) {
                lets.put(let.name(), let.value());
            }
        }
        java.util.Set<String> cells = new java.util.HashSet<>();
        Map<String, String> byName = new HashMap<>();
        for (TypedSpec st : body) {
            scanRowReads(st, null, lets, cells, byName);
        }
        for (String grid : cells) {
            if (byName.containsKey(grid)) {
                throw new com.legend.error.NotImplementedException("a raw grid's row read both as its cells ($r.values)"
                        + " and by a column's name ($r." + byName.get(grid) + "): a row read as its cells is the list"
                        + " of them, with no column of its own");
            }
        }
        return cells;
    }

    private static void scanRowReads(TypedSpec n, @com.legend.base.Nullable TypedSpec parent,
            Map<String, TypedSpec> lets, java.util.Set<String> cells, Map<String, String> byName) {
        if (n instanceof TypedLambda lambda && parent != null && !parent.children().isEmpty()
                && parent.children().get(0) != n) {
            // a lambda over its operation's rows: its parameters range over the operation's source
            for (String param : lambda.parameters()) {
                for (TypedSpec b : lambda.body()) {
                    rowReads(b, param, gridsOf(parent.children().get(0), lets), cells, byName);
                }
            }
        }
        if (n instanceof TypedPropertyAccess pa && !(pa.source() instanceof TypedVariable)
                && lateBoundRow(pa.source())) {
            for (String grid : gridsOf(pa.source(), lets)) {
                if ("values".equals(pa.property())) {
                    cells.add(grid);
                } else {
                    byName.putIfAbsent(grid, pa.property());
                }
            }
        }
        for (TypedSpec c : n.children()) {
            scanRowReads(c, n, lets, cells, byName);
        }
    }

    /** The reads of row {@code param} in {@code n}: {@code values} marks {@code grids} read as cells, any other
     *  property marks them read by name. */
    private static void rowReads(TypedSpec n, String param, java.util.Set<String> grids, java.util.Set<String> cells,
            Map<String, String> byName) {
        if (n instanceof TypedPropertyAccess pa && pa.source() instanceof TypedVariable v && v.name().equals(param)
                && lateBoundRow(v)) {
            for (String grid : grids) {
                if ("values".equals(pa.property())) {
                    cells.add(grid);
                } else {
                    byName.putIfAbsent(grid, pa.property());
                }
            }
        }
        for (TypedSpec c : n.children()) {
            rowReads(c, param, grids, cells, byName);
        }
    }

    /** Whether {@code spec} is ONE row of a raw grid (not a relation of them, not an erased row). */
    private static boolean lateBoundRow(TypedSpec spec) {
        return Type.schemaView(spec.info().type()) instanceof Type.RelationType rt && rt.isLateBound()
                && !rt.isErasedRow() && !Type.relationValued(spec.info());
    }

    /** The raw grids {@code spec} reads (a let followed to its value; a lambda's body is not its rows' source). */
    private static java.util.Set<String> gridsOf(TypedSpec spec, Map<String, TypedSpec> lets) {
        java.util.Set<String> out = new java.util.HashSet<>();
        gridsOf(spec, lets, out, new java.util.HashSet<>());
        return out;
    }

    private static void gridsOf(TypedSpec n, Map<String, TypedSpec> lets, java.util.Set<String> out,
            java.util.Set<String> followed) {
        switch (n) {
            case com.legend.compiler.spec.typed.TypedRawSqlRelation raw -> out.add(gridKey(raw));
            case TypedVariable v when lets.containsKey(v.name()) && followed.add(v.name()) ->
                    gridsOf(lets.get(v.name()), lets, out, followed);
            case TypedLambda ignored -> { }
            default -> n.children().forEach(c -> gridsOf(c, lets, out, followed));
        }
    }

    /** A catalog grid: which grid and its patterns; the dialect reads its database's catalog. */
    private SqlSelect catalogGrid(com.legend.compiler.spec.typed.TypedCatalogGrid g) {
        SqlSource.Catalog.Grid grid = switch (g.grid()) {
            case SCHEMAS -> SqlSource.Catalog.Grid.SCHEMAS;
            case TABLES -> SqlSource.Catalog.Grid.TABLES;
            case COLUMNS -> SqlSource.Catalog.Grid.COLUMNS;
            case PRIMARY_KEYS -> SqlSource.Catalog.Grid.PRIMARY_KEYS;
        };
        return SqlSelect.starOf(new SqlSource.Catalog(grid, g.schemaPattern(), g.tablePattern(), g.columnPattern(),
                nextAlias(), gridOutputs(g.info())));
    }

    /** A grid leaf's outputs: no projection makes them, so its schema does, the late-bound grid's empty (a raw read
     *  stamped or not, a catalog grid's declared). */
    private List<OutputCol> gridOutputs(ExprType info) {
        return outputsOf(info, OutputCol.Origin.DERIVED);
    }

    /** TDS literal → VALUES; empty → one all-NULL row gated by WHERE 1=0 (schema, zero rows). */
    private SqlSelect tdsLiteral(TypedTds tds) {
        Type.RelationType schema = Type.requireRelationSchema(tds.info().type());
        List<String> names = schema.columns().stream().map(Type.Column::name).toList();
        // The _tds alias names the literal's VALUES source (engine parity;
        // the shared counter keeps multiple literals distinct).
        String alias = "_tds" + tdsCounter++;
        if (tds.rows().isEmpty()) {
            List<SqlExpr> nulls = names.stream().map(n -> (SqlExpr) new SqlExpr.NullLit()).toList();
            SqlSource.Values v = new SqlSource.Values(List.of(nulls), names, alias, outputsOf(tds.info()));
            return SqlSelect.starOf(v).withWhere(SqlExpr.Call.of(SqlFn.EQUAL,
                    new SqlExpr.IntLit(1), new SqlExpr.IntLit(0)));
        }
        List<List<SqlExpr>> rows = new ArrayList<>(tds.rows().size());
        for (int r = 0; r < tds.rows().size(); r++) {
            List<String> row = tds.rows().get(r);
            List<SqlExpr> cells = new ArrayList<>(row.size());
            for (int i = 0; i < row.size(); i++) {
                String parameter = tds.parameterAt(r, i);
                if (parameter != null) {
                    // a cell bound when the plan runs (an activity's trace stamp, M3f): the statement's own parameter
                    SqlExpr bound = zoned(letBindings.get(parameter));
                    if (bound == null) {
                        throw new IllegalStateException("a TDS cell is the plan parameter '" + parameter + "', which"
                                + " the statement's lowering does not bind (bindPlanParam)");
                    }
                    // an execution's trace text: the id in the product, legend-engine's comment at the edge (D1.4;
                    // the plan style's two-form hook since B8 (ii), 2026-11-17)
                    cells.add(traceText.apply(bound));
                    continue;
                }
                cells.add(Scalars.tdsCell(row.get(i), schema.columns().get(i).type()));
            }
            rows.add(cells);
        }
        return SqlSelect.starOf(new SqlSource.Values(rows, names, alias, outputsOf(tds.info())));
    }

    // ==================================================================
    // Joins — a structural SOURCE (JoinTree); sides bind per lambda param
    // ==================================================================

    /**
     * USER-facing {@code navigate(~alias: <relation>, {s,t|cond})} — the
     * clean-sheet dynamic navigation over relations: a PREFIXED LEFT join
     * (alias_COL columns), riding the exact TypedJoin machinery; struct
     * reads ({@code $r.alias.COL}) flatten in the scalar path. Class-extent
     * navigates are STORE material and never reach the lowerer.
     */
    private SqlSelect navigate(TypedNavigate nav) {
        Type.RelationType targetRel = Type.relationSchema(nav.target().info().type());
        if (nav.form() != TypedNavigate.Form.PRE_MAP
                || targetRel == null
                || nav.alias().isEmpty()) {
            throw new IllegalStateException("store-only navigate (class-extent"
                    + " target) reached the lowerer — resolver bug");
        }
        String alias = nav.alias().get();
        var srcRow = Type.requireRelationSchema(nav.source().info().type());
        Type.RelationType targetRow = targetRel;
        List<Type.Column> flat = new ArrayList<>(srcRow.columns());
        for (Type.Column c : targetRow.columns()) {
            flat.add(new Type.Column(navFlatColumn(alias, c.name()), c.type(),
                    Multiplicity.Bounded.ZERO_ONE));
        }
        var flatInfo = new ExprType(
                Type.relation(new Type.RelationType(flat)),
                nav.info().multiplicity());
        var leftKind = new TypedEnumValue(
                "meta::pure::functions::relation::JoinKind", "LEFT", nav.info());
        return join(new TypedJoin(nav.source(),
                nav.target(), leftKind, nav.predicate(),
                Optional.of(navSlotPrefix(alias)), null, flatInfo,
                false /* nav-slot synth */));
    }

    /** THE navigate flat-column convention ({@code slot_COL}): mint and
     * read-side reconstruction share this one owner (audit 15 — they were
     * spelled independently, the same drift class JoinIdentity retired). */
    private static String navSlotPrefix(String slot) {
        return slot + "_";
    }

    private static String navFlatColumn(String slot, String col) {
        return navSlotPrefix(slot) + col;
    }

    private SqlSelect join(TypedJoin j) {
        SqlSelect leftSel = relation(j.left());
        // A RENAME-ONLY select (star + plain column renames, no clauses —
        // what a PREFIXED join produces) can HOST further joins flat: its
        // join tree is the left side and its renames carry into the chain's
        // projections; refs to renamed columns in the ON condition
        // substitute to their underlying columns (the resolver's prefix
        // chains stay one flat SELECT — the real engine's shape).
        List<SqlSelect.Projection> leftCarry = null;
        SqlSource left;
        if (j.prefix().isPresent() && SqlProbes.isRenameOnlySelect(leftSel)) {
            // Hosting is only sound when the new join is PREFIXED — the
            // prefixed joined() branch re-emits the carry; the unprefixed
            // branch is SELECT * and would DROP the renames/narrowing
            // (audit blocker: rename->join lost its rename silently).
            leftCarry = leftSel.projections();
            left = leftSel.from();
            if (System.getenv("LEGEND_LITE_CARRY_TRACE") != null) {
                System.err.println("[carry] prefix=" + j.prefix().get()
                        + " carry=" + leftCarry.stream()
                                .map(SqlSelect.Projection::alias).toList());
            }
        } else {
            left = asLeftJoinSide(leftSel);
        }
        SqlSelect rightSel = relation(j.right());
        SqlSource right = asRightSide(rightSel, j.frameName());
        // a USER join lambda's ON keeps pure's null-safe equality (testJoinOnNullKey);
        // a RESOLVER-SYNTHESIZED join is the mapping's definition — plain '=' (slotDemandJoins)
        SqlExpr on;
        if (j.userCondition()) {
            on = sideCondition(j.condition(), left, right, leftCarry);
        } else {
            boolean prevVerbatim = verbatimEquality;
            verbatimEquality = true;
            try {
                on = sideCondition(j.condition(), left, right, leftCarry);
            } finally {
                verbatimEquality = prevVerbatim;
            }
        }
        SqlSource.Join.Kind kind = switch (j.kind().value()) {
            case "INNER" -> SqlSource.Join.Kind.INNER;
            case "LEFT" -> SqlSource.Join.Kind.LEFT;
            case "RIGHT" -> SqlSource.Join.Kind.RIGHT;
            case "FULL" -> SqlSource.Join.Kind.FULL;
            default -> throw new IllegalStateException("unknown join kind " + j.kind().value());
        };
        SqlSelect out = joined(new SqlSource.Join(left, right, kind, on),
                j.prefix(), j.right(), j.info(), leftCarry);
        return out;
    }

    /** asOfJoin: DuckDB ASOF LEFT JOIN; ON = optional keys AND the match inequality. */
    private SqlSelect asOfJoin(TypedAsOfJoin aj) {
        SqlSource left = asLeftJoinSide(relation(aj.left()));
        SqlSource right = asRightSide(relation(aj.right()));
        SqlExpr on = sideCondition(aj.match(), left, right);
        if (aj.condition().isPresent()) {
            on = SqlExpr.Call.of(SqlFn.AND, sideCondition(aj.condition().get(), left, right), on);
        }
        if (deterministicAsOf) {
            right = oneRowPerMatch(right, on);
        }
        Set<String> leftNames = new HashSet<>();
        Type.requireRelationSchema(aj.left().info().type()).columns().forEach(c -> leftNames.add(c.name()));
        return joined(new SqlSource.Join(left, right, SqlSource.Join.Kind.ASOF_LEFT, on),
                aj.prefix(), aj.right(), aj.info(), null, leftNames::contains);
    }

    /**
     * AS-OF, DETERMINISTIC, AN OPTION (PlanOption.DETERMINISTIC_AS_OF; the user, 2026-11-07: "Can we make as of
     * deterministic?" -- "I would have option to not take this cost penalty by default but then our tests should use the
     * option"; docs/SEMANTICS_REGISTER.md): an
     * as-of join matches each left row with ONE right row, as every as-of join does (DuckDB's, Snowflake's, kdb+'s aj,
     * pandas' merge_asof) -- but where right rows tie on the match (the same keys, the same as-of value), DuckDB and
     * Snowflake answer any one of them and the emulation of a database without one answered every one. Here the right
     * side keeps one row per match before the join -- by ROW_NUMBER over its own operands of the ON's equalities and
     * inequality, the greatest row by its columns in order, descending, an absent value last ("the last", as kdb+ and
     * pandas keep it) -- so every database answers the same row. The side keeps its alias, the ON reads it as before;
     * an ON with no inequality between the sides, or a side that is no single source, is left as it is.
     */
    private SqlSource oneRowPerMatch(SqlSource right, SqlExpr on) {
        if (right instanceof SqlSource.Join) {
            return right;
        }
        String ra = right.alias();
        List<SqlExpr> conjuncts = new ArrayList<>();
        conjunctsOf(on, conjuncts);
        List<SqlExpr> keys = new ArrayList<>();
        // a conjunct of the right side alone (q.venue != 'DARK') filters its rows before the rank, so the row kept is
        // one the ON takes; a conjunct of the left side alone chooses no right row; any other that reads both sides
        // and is no equality or inequality of one side's operand with the other's (an OR, a function of both) leaves
        // the side as it is -- the rank cannot keep the row it would take (the final review of PR #81, 2026-11-09: a
        // tied row the ON then refused had been kept, its left row matching an older one or none)
        List<SqlExpr> rightOnly = new ArrayList<>();
        boolean inequality = false;
        for (SqlExpr c : conjuncts) {
            if (!reads(c, ra)) {
                continue;
            }
            if (readsOnly(c, ra)) {
                rightOnly.add(c);
                continue;
            }
            if (!(c instanceof SqlExpr.Call call) || call.args().size() != 2) {
                return right;
            }
            boolean equality = call.fn() == SqlFn.EQUAL || call.fn() == SqlFn.NULL_SAFE_EQUAL;
            boolean ordering = call.fn() == SqlFn.GREATER || call.fn() == SqlFn.GREATER_EQUAL
                    || call.fn() == SqlFn.LESS || call.fn() == SqlFn.LESS_EQUAL;
            if (!equality && !ordering) {
                return right;
            }
            SqlExpr a = call.args().get(0);
            SqlExpr b = call.args().get(1);
            SqlExpr own = readsOnly(a, ra) && !reads(b, ra) ? a : readsOnly(b, ra) && !reads(a, ra) ? b : null;
            if (own == null) {
                return right;
            }
            keys.add(own);
            inequality |= ordering;
        }
        if (!inequality) {
            return right;
        }
        List<SqlSelect.Projection> columns = new ArrayList<>();
        List<SqlSelect.SortKey> greatest = new ArrayList<>();
        for (OutputCol oc : right.outputs()) {
            SqlExpr.Column col = SqlExpr.Column.of(ra, oc);
            columns.add(new SqlSelect.Projection(col, oc.name(), oc));
            // every column a database orders: a scalar's (not JSON's) and a decimal's -- two tied rows that differ in a
            // price alone had kept the one the database chose (the tenet audit of PR #81, 2026-11-13)
            if (oc.type() instanceof SqlType.Scalar sc && sc != SqlType.Scalar.JSON
                    || oc.type() instanceof SqlType.Decimal) {
                greatest.add(new SqlSelect.SortKey(col, false, SqlSelect.SortKey.NullOrder.NULLS_LAST, null));
            }
        }
        OutputCol rankOut = new OutputCol("__asof_rank", SqlType.Scalar.BIGINT, false);
        List<SqlSelect.Projection> ranked = new ArrayList<>(columns);
        ranked.add(new SqlSelect.Projection(new SqlExpr.WindowCall(
                new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), keys, greatest, null), rankOut.name(), rankOut));
        String inner = nextAlias();
        SqlSelect rankedSelect = SqlSelect.starOf(right).withProjections(ranked);
        if (!rightOnly.isEmpty()) {
            SqlExpr filter = rightOnly.get(0);
            for (SqlExpr c : rightOnly.subList(1, rightOnly.size())) {
                filter = SqlExpr.Call.of(SqlFn.AND, filter, c);
            }
            rankedSelect = rankedSelect.withWhere(filter);
        }
        SqlSource rankedSource = new SqlSource.Subselect(rankedSelect, inner, null);
        List<SqlSelect.Projection> kept = new ArrayList<>();
        for (OutputCol oc : right.outputs()) {
            kept.add(new SqlSelect.Projection(SqlExpr.Column.of(inner, oc), oc.name(), oc));
        }
        SqlSelect one = SqlSelect.starOf(rankedSource).withProjections(kept).withWhere(
                SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Column.of(inner, rankOut), new SqlExpr.IntLit(1)));
        return new SqlSource.Subselect(one, ra, null);
    }

    /** {@code e}'s conjuncts: an AND's, a parenthesized one's, else itself. */
    private static void conjunctsOf(SqlExpr e, List<SqlExpr> out) {
        if (e instanceof SqlExpr.Group g) {
            conjunctsOf(g.inner(), out);
        } else if (e instanceof SqlExpr.Call c && c.fn() == SqlFn.AND) {
            c.args().forEach(a -> conjunctsOf(a, out));
        } else {
            out.add(e);
        }
    }

    /** Whether {@code e} reads a column of {@code alias}. */
    private static boolean reads(SqlExpr e, String alias) {
        if (e instanceof SqlExpr.Column c && alias.equals(c.table())) {
            return true;
        }
        for (SqlExpr k : e.children()) {
            if (reads(k, alias)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code e} reads columns of {@code alias} and of no other source. */
    private static boolean readsOnly(SqlExpr e, String alias) {
        Set<String> tables = new HashSet<>();
        tablesRead(e, tables);
        return tables.equals(Set.of(alias));
    }

    /** The sources {@code e}'s columns are of ({@code "null"} for an unqualified one). */
    private static void tablesRead(SqlExpr e, Set<String> out) {
        if (e instanceof SqlExpr.Column c) {
            out.add(String.valueOf(c.table()));
        }
        for (SqlExpr k : e.children()) {
            tablesRead(k, out);
        }
    }

    /**
     * The joined select: bare star when column names are disjoint (Phase G
     * guarantees), or left star + explicitly re-aliased right columns when a
     * prefix renames EVERY right column.
     */
    private SqlSelect joined(SqlSource.Join source, Optional<String> prefix,
                             TypedSpec rightNode, ExprType info) {
        return joined(source, prefix, rightNode, info, null, name -> true);
    }

    private SqlSelect joined(SqlSource.Join source, Optional<String> prefix,
                             TypedSpec rightNode, ExprType info,
                             @com.legend.base.Nullable List<SqlSelect.Projection> leftCarry) {
        return joined(source, prefix, rightNode, info, leftCarry, name -> true);
    }

    private SqlSelect joined(SqlSource.Join source, Optional<String> prefix,
                             TypedSpec rightNode, ExprType info,
                             @com.legend.base.Nullable List<SqlSelect.Projection> leftCarry,
                             Predicate<String> renameWhen) {
        SqlSelect out = SqlSelect.starOf(source);
        if (prefix.isEmpty()) {
            // star frame (Join.outputs() carries the pad truth); sides that
            // SHARE names project the merged list (SqlProbes.mergedByName)
            return SqlProbes.mergedByName(source, outputsOf(info))
                    .map(out::withProjections).orElse(out);
        }
        // Outputs-from-projections: the star carries the left side's
        // whole list; explicit columns attach their contract slot —
        // outputs right at birth (stampJoinOrigins is deleted).
        List<OutputCol> contract = outputsOf(info);
        List<SqlSelect.Projection> ps = new ArrayList<>();
        if (leftCarry != null) {
            ps.addAll(leftCarry);   // the hosted chain's star + prior renames
        } else if (source.left() instanceof SqlSource.Join leftTree) {
            // A bare join tree has no single alias, and Star(null) would
            // expand the WHOLE FROM — leaking the new right side's
            // unprefixed columns (audit blocker). Enumerate the left
            // tree's columns explicitly (names are disjoint by the
            // Phase-G join invariant).
            for (OutputCol c : leftTree.outputs()) {
                ps.add(new SqlSelect.Projection(
                        Objects.requireNonNull(
                                Fold.sourceColumn(leftTree, c.name()),
                                c.name()), null, Fold.named(contract, c.name())));
            }
        } else {
            ps.add(new SqlSelect.Projection(
                    new SqlExpr.Star(source.left().alias()), null, null));
        }
        for (Type.Column c : Type.requireRelationSchema(rightNode.info().type()).columns()) {
            SqlExpr.Column rc = SqlExpr.Column.of(source.right().alias(),
                    source.right().outputs(), c.name());
            boolean renamed = renameWhen.test(c.name());
            String outName = renamed ? prefix.get() + c.name() : c.name();
            ps.add(new SqlSelect.Projection(
                    source.kind().padsRight() ? rc.asNullable() : rc,
                    renamed ? outName : null, Fold.named(contract, outName)));
        }
        return out.withProjections(ps);
    }

    /** A join side must be FROM-addressable: bare scans join directly,
     * claused selects wrap; a bare JOIN-select stays a bare tree ONLY on
     * the LEFT (SQL joins are left-associative). */
    /**
     * A join's LEFT side: a bare select unwraps to its source — including a
     * bare join TREE (SQL joins are left-associative, so chains stay flat).
     */
    private SqlSource asLeftJoinSide(SqlSelect side) {
        return isBareSelect(side) ? side.from() : new SqlSource.Subselect(side, nextAlias(), null);
    }

    /**
     * A join's RIGHT side (also pivot's source): a bare select unwraps ONLY
     * to a non-join source — a join tree on the right would re-associate.
     */
    SqlSource asRightSide(SqlSelect side) {
        return asRightSide(side, null);
    }

    /** {@code frameName}: the derived table's model identity (a view-
     * backed join target) — rides the Subselect for dialect grouping. */
    private SqlSource asRightSide(SqlSelect side, @com.legend.base.Nullable String frameName) {
        return isBareSelect(side) && !(side.from() instanceof SqlSource.Join)
                ? side.from()
                : new SqlSource.Subselect(side, nextAlias(), frameName);
    }

    /** No clause set — the select adds nothing over its source. */
    private static boolean isBareSelect(SqlSelect side) {
        return side.projections().isEmpty() && !side.distinct()
                && side.where() == null && side.groupBy().isEmpty() && side.having() == null
                && side.qualify() == null && side.orderBy().isEmpty()
                && side.limit() == null && side.offset() == null;
    }

    /**
     * The two-parameter condition: each lambda variable binds to its side.
     * A flat-chained left side is a join TREE — its refs resolve by walking
     * side schemas ({@link Fold#sourceColumn}), not by a single alias.
     */
    private SqlExpr sideCondition(TypedLambda lambda, SqlSource left, SqlSource right) {
        return sideCondition(lambda, left, right, null);
    }

    private SqlExpr sideCondition(TypedLambda lambda, SqlSource left, SqlSource right,
                                  @com.legend.base.Nullable List<SqlSelect.Projection> leftCarry) {
        String leftVar = lambda.parameters().get(0);
        String rightVar = lambda.parameters().size() > 1 ? lambda.parameters().get(1) : null;
        var outers = List.copyOf(enclosing);
        TypedSpec on = LambdaBinding.last(lambda);
        return asCondition(on, () -> scalar(on, (var, prop) -> {
            if (var != null && !var.equals(leftVar) && !var.equals(rightVar)) {
                // neither side's row: an ENCLOSING row (a correlated
                // subquery's join) — never a same-named column of a side
                for (var outer : outers) {
                    if (attempt(() -> correlated(() -> outer.resolve(var, prop)))
                            instanceof Resolution.Resolved found) {
                        return found.expr();
                    }
                }
                throw new IsolationWall("join condition reads '$" + var
                        + "', neither of its sides nor an enclosing row");
            }
            boolean isLeft = leftVar.equals(var);
            if (prop == null) {
                // a WHOLE-VARIABLE read in a join condition has no column;
                // the pre-gate code NPE'd here — loud instead
                throw new IllegalStateException("join condition reads a whole"
                        + " variable '$" + var + "' — only column reads can correlate sides");
            }
            if (isLeft && leftCarry != null) {
                // A hosted chain's renamed column substitutes to its
                // underlying plain column (PF_OID -> t1.OID).
                for (SqlSelect.Projection pj : leftCarry) {
                    if (prop.equals(pj.outputName())
                            && pj.expr() instanceof SqlExpr.Column c) {
                        return c;
                    }
                }
            }
            SqlSource side = isLeft ? left : right;
            SqlExpr.Column c = side instanceof SqlSource.Join
                    ? Fold.sourceColumn(side, prop)
                    : SqlExpr.Column.of(side.alias(), side.outputs(), prop);
            if (c == null) {
                throw new IllegalStateException("join condition references unknown column '"
                        + prop + "' on its " + (isLeft ? "left" : "right")
                        + " side [side=" + Fold.describeSource(side) + "]");
            }
            return c;
        }));
    }

    // ==================================================================
    // Window lowering — extend(over(...), ...) and whole-relation agg extend
    // ==================================================================

    /** extend(over(~p,[keys],frame), cols/aggs): window columns APPEND like extend. */
    private SqlSelect extendWindow(TypedExtendWindow w) {
        SqlSelect src = relation(w.source());
        SqlSelect base = Fold.windowFolds(src) ? src : isolate(src);
        SqlSelect out = foldOrIsolate(base, "extend window", b -> {
            Over over = lowerOver(b, w.window());
            List<OutputCol> contract = outputsOf(w.info());
            List<SqlSelect.Projection> ps = new ArrayList<>(starProjections(b));
            for (TypedFuncCol c : w.columns()) {
                SqlExpr e = windowScalar(LambdaBinding.last(c.fn()), b, over);
                ps.add(new SqlSelect.Projection(e, c.name(),
                        Fold.named(contract, c.name())));
            }
            for (TypedAggCol a : w.aggs()) {
                ps.add(new SqlSelect.Projection(
                        Windows.windowize(aggValue(b, a), over.partitionBy(), over.orderBy(),
                                over.frame()),
                        a.name(), Fold.named(contract, a.name())));
            }
            // the copies the window columns write (Fold.overCopied): past the budget, and where the base isolated reads as it
            // did, isolated and read by name
            if (Fold.overCopied(b, ps) instanceof String copied) {
                throw new UnfoldableRef(copied);
            }
            return b.withProjections(ps);
        });
        // a class-extent window closes its select (TypedExtendWindow
        // .extentBoundary): the query's filter lands in the OUTER WHERE
        return w.extentBoundary() ? isolate(out) : out;
    }

    /** extend(~total : x|$x.AGE : y|$y->sum()) — whole-relation window: SUM(x) OVER (). */
    private SqlSelect extendAgg(TypedExtendAgg ea) {
        SqlSelect src = relation(ea.source());
        SqlSelect base = Fold.windowFolds(src) ? src : isolate(src);
        SqlSelect out = foldOrIsolate(base, "extend aggregate", b -> {
            List<OutputCol> contract = outputsOf(ea.info());
            List<SqlSelect.Projection> ps = new ArrayList<>(starProjections(b));
            for (TypedAggCol a : ea.aggs()) {
                ps.add(new SqlSelect.Projection(
                        Windows.windowize(aggValue(b, a), List.of(), List.of(), null),
                        a.name(), Fold.named(contract, a.name())));
            }
            if (Fold.overCopied(b, ps) instanceof String copied) {
                throw new UnfoldableRef(copied);
            }
            return b.withProjections(ps);
        });
        return ea.extentBoundary() ? isolate(out) : out;
    }

    private List<SqlSelect.Projection> starProjections(SqlSelect base) {
        if (!base.projections().isEmpty()) {
            return base.projections();
        }
        SqlExpr star = base.from() instanceof SqlSource.Join
                ? new SqlExpr.Star(null) : new SqlExpr.Star(base.from().alias());
        return List.of(new SqlSelect.Projection(star, null, null));
    }

    private record Over(List<SqlExpr> partitionBy, List<SqlSelect.SortKey> orderBy,
                        SqlExpr.WindowCall.@com.legend.base.Nullable Frame frame) {
    }

    /** Partition/order/frame of an over(...) — DESC→NULLS FIRST, ASC→NULLS LAST (master's pin). */
    private Over lowerOver(SqlSelect base, TypedOver over) {
        List<SqlExpr> parts = new ArrayList<>(over.partitions().size());
        for (String p : over.partitions()) {
            parts.add(resolveOrThrow(base, p));
        }
        List<SqlSelect.SortKey> keys = new ArrayList<>(over.sortKeys().size());
        for (TypedSort.TypedSortKey k : over.sortKeys()) {
            // an EXPLICIT placement (emptyFirst/emptyLast) wins over the
            // window's canonical one (ASC nulls last, DESC nulls first)
            keys.add(new SqlSelect.SortKey(resolveOrThrow(base, k.column()), k.ascending(),
                    k.nullOrder() != null ? Sorts.nullsOf(k, false)
                            : k.ascending() ? SqlSelect.SortKey.NullOrder.NULLS_LAST
                                    : SqlSelect.SortKey.NullOrder.NULLS_FIRST, null));
        }
        // a bound the database computes (a parameter, arithmetic over one) lowered as any scalar: it reads no row
        ColumnResolver none = scopedResolver(base, null);
        return new Over(parts, keys, over.frame().map(f -> Windows.sqlFrame(f, v -> scalar(refusingFail(v), none)))
                .orElse(null));
    }

    /**
     * Whether a write destination reaches a PHYSICAL store table. A
     * TDS-accessor destination normalizes to the literal relation itself
     * (no table anywhere) — the write is vacuous and only the count is
     * observable.
     */
    private static boolean containsStoreTable(TypedSpec n) {
        if (n instanceof TypedTableReference
                || n instanceof TypedPackageableRef) {
            return true;
        }
        for (TypedSpec child : n.children()) {
            if (containsStoreTable(child)) {
                return true;
            }
        }
        return false;
    }

    /**
     * A window column's body, classified AT LOWERING (the deliberate Phase-G
     * deferral): ranking natives take no column; value natives (lag/lead/...)
     * get their column from the WRAPPING property access
     * ({@code $p->lag($r).SALARY}); anything else lowers as an ordinary scalar
     * whose window-native subterms recurse through this method.
     */
    private SqlExpr windowScalar(TypedSpec body, SqlSelect base, Over over) {
        switch (body) {
            case TypedPropertyAccess p when p.source() instanceof TypedNativeCall call
                    && Windows.lookup(call.callee()) != null -> {
                Windows.WindowFn fn = Objects.requireNonNull(
                        Windows.lookup(call.callee()));
                List<SqlExpr> args = new ArrayList<>();
                // Resolve through the select — a folded project's column is
                // an ALIAS whose defining expression must substitute (a raw
                // FROM-qualified ref binds to nothing).
                args.add(resolveOrThrow(base, p.property()));
                trailingIntArgs(call, args, base);
                return new SqlExpr.WindowCall(new SqlAgg.ValueFn(fn.sqlName(), args),
                        over.partitionBy(), over.orderBy(), fn.readsFrame() ? over.frame() : null);
            }
            // reduce(rel, w, row, map, agg): the WINDOWED map+reduce — the
            // agg-col machinery arriving as a native call (real reduce.pure).
            // The synthetic TypedAggCol reuses aggValue's whole reducer
            // dispatch (rowMapper decomposition, composed aggs, casts), and
            // windowize stamps the shared window spec on every reducer.
            case TypedNativeCall call
                    when com.legend.builtin.NativeFn.LowererForm.of(call.callee().id())
                            .orElse(null) == com.legend.builtin.NativeFn.LowererForm.REDUCE
                    && call.args().size() == 5
                    && call.args().get(3) instanceof TypedLambda mapFn
                    && call.args().get(4) instanceof TypedLambda aggFn -> {
                return Windows.windowize(aggValue(base, new TypedAggCol("_reduce", mapFn, aggFn, List.of())),
                        over.partitionBy(), over.orderBy(), over.frame());
            }
            // zScore(p,w,r,~col): COMPOSED window expression — real zScore.pure
            // is (col - average(...)) / max(stdDevPopulation(...), 1e-10).
            case TypedNativeCall call
                    when com.legend.builtin.NativeFn.LowererForm.of(call.callee().id())
                            .orElse(null) == com.legend.builtin.NativeFn.LowererForm.Z_SCORE
                    && call.args().size() == 4
                    && call.args().get(3)
                            instanceof TypedColSpec zcs -> {
                SqlExpr col = resolveOrThrow(base, zcs.name());
                SqlExpr avg = new SqlExpr.WindowCall(
                        new SqlAgg.Reducer(SqlAgg.Fn.AVG, List.of(col), false, java.util.List.of()),
                        over.partitionBy(), over.orderBy(), over.frame());
                SqlExpr std = new SqlExpr.WindowCall(
                        new SqlAgg.Reducer(SqlAgg.Fn.STDDEV_POP, List.of(col), false, java.util.List.of()),
                        over.partitionBy(), over.orderBy(), over.frame());
                return SqlExpr.Call.of(SqlFn.DIVIDE,
                        SqlExpr.Call.of(SqlFn.MINUS, col, avg),
                        SqlExpr.Call.of(SqlFn.GREATEST, std,
                                new SqlExpr.DecimalLit(
                                        new java.math.BigDecimal("0.0000000001"))));
            }
            // Real pure's 4-arg colToAgg window aggregates: average(p,w,r,~col).
            case TypedNativeCall call when Windows.aggregate(call.callee()) != null -> {
                TypedSpec colArg = call.args().get(call.args().size() - 1);
                if (!(colArg instanceof TypedColSpec cs)) {
                    throw new IllegalStateException(
                            "window aggregate colToAgg must be a ~column colspec");
                }
                return new SqlExpr.WindowCall(
                        new SqlAgg.Reducer(Objects.requireNonNull(
                                Windows.aggregate(call.callee())),
                                // resolve through the select — a folded
                                // project's alias substitutes its expression
                                List.of(resolveOrThrow(base, cs.name())),
                                false, java.util.List.of()),
                        over.partitionBy(), over.orderBy(), over.frame());
            }
            case TypedNativeCall call when Windows.lookup(call.callee()) != null -> {
                Windows.WindowFn fn = Objects.requireNonNull(
                        Windows.lookup(call.callee()));
                if (fn.kind() != Windows.Kind.RANKING) {
                    throw new IllegalStateException("window value function '"
                            + call.callee().qualifiedName()
                            + "' needs a property access naming its column");
                }
                List<SqlExpr> args = new ArrayList<>();
                trailingIntArgs(call, args, base);
                // a ranking reads the partition, never a frame (WindowFn.readsFrame)
                return new SqlExpr.WindowCall(new SqlAgg.RankingFn(fn.sqlName(), args),
                        over.partitionBy(), over.orderBy(), null);
            }
            case TypedNativeCall call -> {
                List<SqlExpr> args = call.args().stream()
                        .map(a -> windowScalar(a, base, over)).toList();
                return written(call, args);
            }
            // The EMPTY collection is no run: none, the scalar rule's NULL (2026-10-26: an if's |[] arm in a window
            // column, the DataCube library's returns, had been an empty array, which a CASE beside a number refuses)
            case TypedCollection c when c.elements().isEmpty() -> {
                return scalar(c, noScope());
            }
            // The n-ary arithmetic carrier ($r.AGE - $p->lag($r).AGE spells
            // minus([a, b]) — upstream's variadic natives, batch 5 leg 5):
            // its elements stay on the WINDOW channel; the arithmetic rule
            // folds the literal run to the operator chain.
            case TypedCollection c -> {
                return listLiteral(c, e -> windowScalar(e, base, over));
            }
            // Thunk lambdas (if branches) stay on the WINDOW channel — their
            // bodies may hold lag/lead property accesses that plain scalar
            // lowering cannot place.
            case TypedLambda l when l.parameters().isEmpty() -> {
                return new SqlExpr.Lambda(l.parameters(), windowScalar(LambdaBinding.last(l), base, over));
            }
            // Casts keep the channel too (window bodies end in ->cast(@Date)).
            case TypedCast c -> {
                return cast(c, windowScalar(c.source(), base, over));
            }
            // if(cond, |then, |else) in a window body: CASE WHEN whose arms
            // stay on the window channel (lead/lag accesses inside branches).
            case TypedIf i -> {
                return new SqlExpr.Case(
                        List.of(new SqlExpr.Case.When(
                                asCondition(i.condition(), () -> windowScalar(i.condition(), base, over)),
                                windowScalar(PureSql.thunkBody(i.thenBranch()), base, over))),
                        i.elseBranch().map(e -> windowScalar(PureSql.thunkBody(e), base, over))
                                .orElse(new SqlExpr.NullLit()), SqlExpr.Reason.USER);
            }
            default -> {
                return scalar(body, (v, name) -> resolveOrThrow(base, name));
            }
        }
    }

    /** A CASE whose ELSE is a CASE, as one CASE of both's WHENs: {@code CASE WHEN a THEN x ELSE CASE WHEN b THEN y
     *  ELSE z END END} is {@code CASE WHEN a THEN x WHEN b THEN y ELSE z END} in every SQL (2026-10-15). Not where the
     *  ELSE is an enum's decode the CASE around it is no part of (2026-10-16, the relational corpus's
     *  tdsWithEnumReturn: {@code if(c, |$p.e, |$p.e)} over an enum, flattened, read as no decode of one column, so its
     *  plan's column type went unspelled): the decode keeps its own CASE. */
    private static SqlExpr flatCase(SqlExpr e) {
        if (e instanceof SqlExpr.Case c && c.otherwise() instanceof SqlExpr.Case inner
                && (com.legend.sql.DecodeShapes.flattenDecode(inner).isEmpty()
                        || com.legend.sql.DecodeShapes.flattenDecode(e).isPresent())) {
            List<SqlExpr.Case.When> whens = new ArrayList<>(c.whens().size() + inner.whens().size());
            whens.addAll(c.whens());
            whens.addAll(inner.whens());
            return new SqlExpr.Case(whens, inner.otherwise(), c.reason());
        }
        return e;
    }

    /** {@code spec}, a value that reads no row (a frame's or a lag's offset), refused when planned where it fails
     *  unconditionally -- a {@code fail(message)} outside any {@code if}'s branches (in its condition, or none), which
     *  would raise on every row: its
     *  message the refusal's (a library's word that tables its parameters, a decomposition's cycle of a SAMPLE BY's
     *  period, docs/TS_LIBRARY_DEFINES_THE_LANGUAGE_2026_10_31.md S1d). */
    private static TypedSpec refusingFail(TypedSpec spec) {
        if (spec instanceof TypedNativeCall nc
                && com.legend.builtin.Pure.AT_ASSERTS_FAIL.contains(nc.callee().id())) {
            // fail() with no message is its condition's failure (item 3's S6)
            String message = nc.args().isEmpty() ? com.legend.error.ErrorKind.ASSERT_TRUE.sentence(List.of())
                    : nc.args().get(0) instanceof TypedCString m ? m.value() : "fail";
            throw new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.TYPE, message);
        }
        if (spec instanceof com.legend.compiler.spec.typed.TypedIf ti) {
            // its condition is evaluated whatever it answers; its branches are not
            refusingFail(ti.condition());
        } else {
            spec.children().forEach(Lowerer::refusingFail);
        }
        return spec;
    }

    /** Whether {@code spec} reads no row: literals, and functions of them (a lambda of no parameter among them, an
     *  {@code if}'s branch) -- a value the database computes once for every row. */
    private static boolean rowFree(TypedSpec spec) {
        return switch (spec) {
            case TypedVariable ignored -> false;
            case com.legend.compiler.spec.typed.TypedLambda l -> l.parameters().isEmpty()
                    && l.children().stream().allMatch(Lowerer::rowFree);
            case com.legend.compiler.spec.typed.TypedPropertyAccess ignored -> false;
            default -> spec.children().stream().allMatch(Lowerer::rowFree);
        };
    }

    /**
     * Literal Integer args (ntile n, lag/lead offset) ride along; variable
     * refs are the window params; a value that reads no row (a library word's
     * parameter, arithmetic over one: the frame offset's rule,
     * docs/TS_LIBRARY_DEFINES_THE_LANGUAGE_2026_10_31.md C1, S1d) lowered as
     * any scalar, the database's to compute; anything else is LOUD, never
     * dropped.
     */
    private void trailingIntArgs(TypedNativeCall call, List<SqlExpr> args, SqlSelect base) {
        for (TypedSpec a : call.args()) {
            if (a instanceof TypedCInteger c) {
                args.add(new SqlExpr.IntLit(c.value().longValue()));
            } else if (a instanceof TypedNativeCall && rowFree(a)) {
                args.add(scalar(refusingFail(a), scopedResolver(base, null)));
            } else if (!(a instanceof TypedVariable)) {
                throw new IllegalStateException("window function argument of kind "
                        + a.getClass().getSimpleName() + " is not supported (literals only)");
            }
        }
    }

    // ==================================================================
    // Scalar lowering (lambda bodies)
    // ==================================================================

    /** {@code columns} resolves (lambda variable, property) to a SQL expression in scope. */
    /** A constructed field's value in its slot's carrier (MixedEncoding.slotCarrier). */
    private SqlExpr slotValue(TypedSpec value, Type.Column c, ColumnResolver columns) {
        SqlExpr lowered = scalar(value, columns);   // its own SQL type is the carrier truth (a map-binder cell IS its struct)
        SqlType lt = lowered.type() instanceof com.legend.sql.TypeFact.Typed t ? t.type() : sqlTypeOf(value.info().type());
        SqlType valueType = Stamps.isMany(value) && lt instanceof SqlType.Array la ? la.element() : lt;   // the carrier rule reads the ELEMENT
        return MixedEncoding.slotCarrier(lowered, Stamps.isMany(value), valueType, sqlTypeOf(c.type()), () -> "_slot" + aliasCounter++);
    }

    /**
     * A CONDITION OVER NAMED VALUES, lowered as any expression is (the equality program's first slice, 2026-11-26):
     * each name of {@code bound} stands for the SQL expression that holds its value -- a column of the statement the
     * caller composes -- as a lambda's parameter stands for its row's column. An assert planned as the Pure condition
     * it means reads its sides this way: each side's value is computed once and bound to a column, and the condition
     * and the failure's record both read that column. A name outside {@code bound} is refused: the condition reads its
     * sides alone.
     */
    public SqlExpr over(TypedSpec condition, java.util.Map<String, SqlExpr> bound) {
        return scalar(condition, (var, property) -> {
            SqlExpr value = property == null && var != null ? bound.get(var) : null;
            if (value == null) {
                throw new IllegalStateException("a condition over bound values reads $" + var
                        + (property == null ? "" : "." + property) + ", which is none of "
                        + new java.util.TreeSet<>(bound.keySet()));
            }
            return value;
        });
    }

    /** Sides bound once ({@link #overSides}): a typed node met here is written as the value it is bound to, never
     *  lowered again; null outside such a condition. */
    private java.util.@com.legend.base.Nullable IdentityHashMap<TypedSpec, SqlExpr> boundSides;

    /**
     * A COMPARISON OVER SIDES BOUND ONCE (step 6B, slice 6): an assert as the comparison it means, lowered as any
     * expression is, with each SIDE -- the typed node itself, by identity -- standing for the SQL expression that
     * already holds its value (a column of the statement the caller composes) and for the rows a database that
     * compares rows reads ({@code rows}; {@link WholeComparisons#sideRows}). The sides keep their typed trees, so
     * every decision the equality reads off the query's text (the kind under an upcast, a written literal, a side
     * that may hold no value) is read exactly as it is for {@code ==} written in a query; bound to named values
     * ({@link #over}) those would be lost. Anything of the condition that is no bound side and reads a name is
     * refused: the condition reads its sides alone.
     *
     * @param tracked the sides (by identity) every instance of which has an identity the product tracks
     *                ({@link WholeComparisons#tracksIdentity})
     */
    public SqlExpr overSides(TypedSpec condition, java.util.IdentityHashMap<TypedSpec, SqlExpr> values,
            java.util.IdentityHashMap<TypedSpec, com.legend.sql.SqlQuery> rows, java.util.Set<TypedSpec> tracked) {
        if (boundSides != null) {
            throw new IllegalStateException("a condition over bound sides inside another");
        }
        // (the planner's statements are for sides it plans itself: here each side is bound already, so the only
        // thing asked of a planner is a bound side's rows)
        WholeComparisons planners = wholeComparisons;
        boundSides = values;
        wholeComparisons = new WholeComparisons() {
            @Override
            public com.legend.sql.@com.legend.base.Nullable SqlQuery asTheStatement(TypedNativeCall comparison,
                    boolean negated) {
                return null;
            }

            @Override
            public com.legend.sql.@com.legend.base.Nullable SqlQuery insideAnExpression(TypedNativeCall comparison) {
                return null;
            }

            @Override
            public com.legend.sql.@com.legend.base.Nullable SqlQuery everyValueRead(TypedSpec side) {
                return null;
            }

            @Override
            public com.legend.sql.@com.legend.base.Nullable SqlQuery sideRows(TypedSpec side) {
                return rows.get(side);
            }

            @Override
            public boolean tracksIdentity(TypedSpec side) {
                // (the caller's proof, from the plan the side was bound from: the bound rows read a named table)
                return tracked.contains(side);
            }
        };
        try {
            return scalar(condition, (var, property) -> {
                throw new IllegalStateException("a condition over bound sides reads $" + var
                        + (property == null ? "" : "." + property) + ", which is no side of it");
            });
        } finally {
            boundSides = null;
            wholeComparisons = planners;
        }
    }

    SqlExpr scalar(TypedSpec spec, ColumnResolver columns) {
        if (boundSides != null) {
            SqlExpr bound = boundSides.get(spec);
            if (bound != null) {
                return bound;
            }
        }
        SqlExpr r = scalarInner(spec, columns);
        // stamp-vs-shape INVARIANT (throws; LL_STAMP_COUNT=1 = census mode)
        StampCensus.check(spec, r);
        return r;
    }

    /** A comparison kept for the types its sides hold ({@code TypedRunTimeComparison}): one the rule answered "never
     *  equal" is false (an index: -1) with its sides still evaluated -- a single value where it stands, a computed
     *  list by the planner's statement that reads its every value ({@link #everyValueRead}); any other is its
     *  comparison. */
    private SqlExpr runTimeComparison(com.legend.compiler.spec.typed.TypedRunTimeComparison x,
            ColumnResolver columns) {
        if (x.neverEqual() && x.comparison() instanceof TypedNativeCall never && never.args().size() == 2) {
            // answered by its sides' types, each side evaluated (a side that may raise still raises)
            boolean equality = x.kind() == com.legend.compiler.spec.typed.TypedCrossTypeComparison.Kind.EQUALITY;
            // (two sides that may BOTH be empty are the same where both are: only a side that is never empty makes
            // an equality false outright)
            boolean bothMayBeEmpty = equality && never.args().stream().noneMatch(side ->
                    side.info().multiplicity() instanceof Multiplicity.Bounded b && b.lower() >= 1);
            if (bothMayBeEmpty) {
                return Equalities.sameOnlyWhereBothEmpty(none(never.args().get(0), columns),
                        none(never.args().get(1), columns));
            }
            List<SqlExpr> read = new ArrayList<>();
            for (TypedSpec side : never.args()) {
                if (!side.info().multiplicity().isMany()) {
                    read.add(scalarInner(side, columns));
                } else if (computes(side)) {
                    // (a list written or read where it stands computes nothing: nothing to evaluate)
                    @com.legend.base.Nullable SqlExpr folded = everyValueRead(side);
                    read.add(folded != null ? folded : readWhereItStands(side, scalarInner(side, columns)));
                }
            }
            return equality && read.size() == 2 ? Equalities.neverEqualButEvaluated(read.get(0), read.get(1))
                    : Equalities.neverAmongButEvaluated(read,
                            x.kind() == com.legend.compiler.spec.typed.TypedCrossTypeComparison.Kind.INDEX);
        }
        if (x.fixedByTheCall()) {
            throw new IllegalStateException("a comparison kept for its call (" + x.operator() + (x.function()
                    == null ? "" : " in " + x.function()) + ") reached the lowering unanswered: the pass"
                    + " that answers it at the call did not run over this body");
        }
        return scalarInner(x.comparison(), columns);
    }

    /** Whether {@code side} holds no value, as SQL: one value's NULL; a list's by the planner's statement that folds
     *  its every value to one (NULL where it holds none), or -- where no statement of its own reads it (it reads the
     *  row or the element the comparison stands in; a lowerer made with no planner) -- its emptiness where it
     *  stands, which computes it there. */
    private SqlExpr none(TypedSpec side, ColumnResolver columns) {
        if (!side.info().multiplicity().isMany()) {
            return Equalities.isNone(scalarInner(side, columns));
        }
        @com.legend.base.Nullable SqlExpr folded = everyValueRead(side);
        if (folded != null) {
            return Equalities.isNone(folded);
        }
        SqlExpr where = scalarInner(side, columns);
        // by what the SQL carries, never by the declaration alone: a row's column read under a forAll over the rows
        // is declared many and is ONE value a row (Equalities.oneValue). The final review of the closing batch, X1:
        // asked for a list's length, a number was "empty" on SQLite (its JSON length is 0) and a database error on
        // DuckDB and H2
        return Equalities.oneValue(where) ? Equalities.isNone(where) : Scalars.emptiness(side, withoutEmptySlots(side, where));
    }

    /** {@code where}, the list value {@code side} lowers to, with its empty slots dropped where it may hold one: a
     *  slot is no element, so a list of them alone holds nothing (step 6B, slice 5: counted as it stood, an empty
     *  optional value through a filter was "some", and two sides that both held nothing were not the same). */
    private static SqlExpr withoutEmptySlots(TypedSpec side, SqlExpr where) {
        // (a mixed list keeps its own size: its positions are its elements, and a wrapper would hide it from the rule
        // that counts them -- the audit of slice 5's last fixes, finding 2)
        // (only where the query's text shows the list is built with such slots: this is a count, no comparison of
        // two list values, and a filter written on suspicion grew two of core's statements -- the SQL size pin)
        return Equalities.aList(where) && !(where instanceof SqlExpr.TaggedList || where instanceof SqlExpr.CompactList)
                && CollectionLanes.buildsEmptySlots(side) ? new SqlExpr.CompactList(where) : where;
    }

    /** {@code side}, declared many and read by no statement of its own, evaluated where it stands: the one value
     *  the SQL carries it as, or "none, or some" of the list it is. */
    private static SqlExpr readWhereItStands(TypedSpec side, SqlExpr where) {
        return Equalities.oneValue(where) ? where
                : Equalities.noneOrSome(Scalars.emptiness(side, withoutEmptySlots(side, where)));
    }

    /** Every value of {@code side}, a computed list, READ by the planner's statement that folds them to one
     *  ({@link WholeComparisons#everyValueRead}), as one value; null where no statement of its own reads it. */
    private @com.legend.base.Nullable SqlExpr everyValueRead(TypedSpec side) {
        @com.legend.base.Nullable SqlQuery read = wholeComparisons == null ? null : wholeComparisons.everyValueRead(side);
        return read == null ? null : new SqlExpr.ScalarSubquery(read);
    }

    /** Whether {@code side} computes: anything but a written value, a variable, a property read, a list of those, or
     *  an upcast of one (to {@code Any}, {@code Number}, the abstract {@code Date}; a cast down can fail). */
    private static boolean computes(TypedSpec side) {
        return switch (side) {
            case TypedVariable v -> false;
            case TypedPropertyAccess p -> p.children().stream().anyMatch(Lowerer::computes);
            case TypedCollection list -> list.elements().stream().anyMatch(Lowerer::computes);
            case com.legend.compiler.spec.typed.TypedCast cast -> !(cast.wire() || PlatformTypes.isAny(cast.target())
                    || cast.target() == Type.Primitive.NUMBER || cast.target() == Type.Primitive.DATE)
                    || computes(cast.source());
            case com.legend.compiler.spec.typed.TypedCInteger i -> false;
            case com.legend.compiler.spec.typed.TypedCFloat f -> false;
            case com.legend.compiler.spec.typed.TypedCDecimal d -> false;
            case com.legend.compiler.spec.typed.TypedCString t -> false;
            case com.legend.compiler.spec.typed.TypedCBoolean b -> false;
            case com.legend.compiler.spec.typed.TypedCDate d -> false;
            case com.legend.compiler.spec.typed.TypedEnumValue e -> false;
            default -> true;
        };
    }

    private SqlExpr scalarInner(TypedSpec spec, ColumnResolver columns) {
        if (boundSides != null) {
            // (a rule that lowers a side itself, past scalar: a comparison answered by its types reads each side)
            SqlExpr bound = boundSides.get(spec);
            if (bound != null) {
                return bound;
            }
        }
        return switch (spec) {
            // a RAW GRID's column names or row-major cells (the planner-driver seam program's S3c, 2026-10-30): the
            // grid's report, written per column its result reports (the keyed plan reads them first, D76); nothing
            // is read at planning, no column is assumed -- first, so no arm reads either as a column
            // (a ROW's cells are a row's, not a grid's -- the grid's rows as their cells, rawGrid: the report reads a
            // relation's, the grid or its rows; until the S3c audit, 2026-10-31, "not a variable" stood for it)
            case TypedPropertyAccess pa
                    when ("columnNames".equals(pa.property()) || "values".equals(pa.property()))
                    && Type.relationValued(pa.source().info())
                    && Type.schemaView(pa.source().info().type()) instanceof Type.RelationType grt
                    && grt.isLateBound() -> gridReport(pa);
            // a comparison across types reaches the lowering only when no planner entry refused it first (one in a user
            // function the planner inlined, or in a mapping): refused here by the same words (B3 step 5)
            case com.legend.compiler.spec.typed.TypedCrossTypeComparison x
                    -> throw x.refusal();
            // a comparison kept for its function's call that met none (a body lowered where it stands): its sides'
            // types are known only when the query runs, and the database compares the values it holds. One whose
            // types its CALL fixes is answered at that call or not at all: reaching here unanswered it would be two
            // known types compared by the database, so it is refused (invariant 4; the outside audit of 2026-11-27)
            case com.legend.compiler.spec.typed.TypedRunTimeComparison x -> runTimeComparison(x, columns);
            case TypedNativeCall g when RowGetters.isRowGetter(g) -> RowGetters.read(g, columns);
            // A literal BEYOND long (the parser kept it a BigInteger)
            // renders as a plain numeric literal — DuckDB reads HUGEINT.
            case TypedCInteger c -> c.value() instanceof java.math.BigInteger big
                    ? new SqlExpr.DecimalLit(new java.math.BigDecimal(big))
                    : new SqlExpr.IntLit(c.value().longValue());
            case TypedCString c -> new SqlExpr.StringLit(c.value());
            // an expected present null cell (C5 step C): lite's null-cell marker, which the judges' canon reads as null
            case com.legend.compiler.spec.typed.TypedNullCell ignoredCell -> new SqlExpr.StringLit(CanonicalRenderSql.NULL_CELL_WIRE);
            case TypedCBoolean c -> new SqlExpr.BoolLit(c.value());
            // a value a planned statement answers (B2d.2, 2026-11-11): its statement, read where the value stands
            case com.legend.compiler.spec.typed.TypedPlannedValue v -> new SqlExpr.ScalarSubquery(v.statement());
            // B8: exact digits emit as DecimalLit under the Float label (see CFloat)
            case TypedCFloat c -> c.exact() != null
                    ? new SqlExpr.DecimalLit(c.exact())
                    : SqlExpr.FloatLit.of(c.value(), java.util.Objects.requireNonNull(floatLiteralKind.get(),
                            "a Float literal lowered with no target named: how its database computes it is the"
                            + " target's (SqlDialect.floatLiteralKind)"));
            case TypedCDecimal c ->
                    new SqlExpr.DecimalLit(c.value());
            // Date literals: full dates/timestamps render typed; PARTIAL
            // dates (year / year-month) compare as STRINGS in SQL (master's
            // pinned semantics) — represented as string literals here.
            case TypedCDate d -> MatchFold.dateLit(d.value(), dbTimeZone);
            case com.legend.compiler.spec.typed.TypedCTime t -> MatchFold.timeLit(t.value());
            // %latest VALUE = the engine's STRING sentinel (VERDICT
            // burn §FINAL); the PREDICATE keeps TemporalFrame's arm.
            case com.legend.compiler.spec.typed.TypedCLatestDate ignored ->
                    new SqlExpr.Cast(new SqlExpr.StringLit(
                            "9999-12-31T00:00:00.0000"),
                            com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT, SqlExpr.Reason.DECLARED);
            // The EMPTY collection [] (Nil[0]) in scalar position IS SQL
            // NULL — a [0] value has no cell representation other than null
            // (the mapping enum decode chain's tail: CASE ... ELSE NULL). An empty typed as the Variant
            // ([]->cast(@Variant), the cast folded into the literal's type before lowering) keeps its type on the
            // wire: Postgres's jsonb operators over an untyped NULL are ambiguous (2026-10-17, the Cypher island's
            // arm of a class lacking a property typed two ways, docs/CYPHER_STUDY_2026_10_15.md §12.62)
            case TypedCollection c when c.elements().isEmpty() ->
                    c.info().type() instanceof Type.ClassType ct && PlatformTypes.isVariant(ct)
                            ? new SqlExpr.Cast(new SqlExpr.NullLit(), SqlType.Scalar.JSON, SqlExpr.Reason.DECLARED) : new SqlExpr.NullLit();
            // A HETEROGENEOUS literal — element LUB Any ([1, 'a']) or a class
            // LUB with NO canonical layout (mixed instance kinds meeting at
            // an abstract ancestor): each element wraps as variant JSON, the
            // one SQL carrier that keeps per-element runtime kinds (a raw
            // mixed array cannot even type).
            case TypedCollection c when c.info().type() instanceof Type.ClassType ct
                    && !PlatformTypes.isVariant(ct)
                    && !PlatformTypes.isNil(ct)
                    && classLayout.apply(ct).isEmpty() -> {
                // a VALUE-LANE Any-LUB literal collection is a TAGGED LIST (track L, 2026-10-29; the LITERAL
                // spelling carrier, six kinds disjoint by grammar, until L2 that day): each element in its own
                // channel, so temporal/Decimal equality inside Any is decided by kind (json erased exactly those
                // kinds: to_json of a date and of its string print are the SAME bytes -- witness
                // AnyLiteralByteDecidabilityTest). Instance/computed elements decline per-element and the
                // collection keeps the variant lane; Number-LUB mixes keep variant BY CONTRACT (arithmetic must
                // type; the next arm), read as a tagged list at a root and under the list's operations.
                boolean cellSlots = c.rowCells();
                if (!cellSlots && CollectionLanes.valueLane(c)
                        && !c.elements().isEmpty()) {
                    // a value-lane Any-LUB literal collection whose every element is of a tagged kind is a TAGGED
                    // LIST (track L, 2026-10-29: docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a's step B): each
                    // element in its own channel, the kinds as types, nothing spelled; a one-element collection
                    // the tagged value itself
                    java.util.List<SqlExpr> lowered = new java.util.ArrayList<>(c.elements().size());
                    for (TypedSpec el : c.elements()) {
                        lowered.add(scalar(el, columns));
                    }
                    SqlExpr.TaggedList tl = MixedEncoding.taggedList(c, lowered);
                    if (tl != null) {
                        yield ValueCollections.c1Singleton(c) ? tl.element(new SqlExpr.IntLit(1)) : tl;
                    }
                }
                // instances meeting at a model class with no layout carry
                // their own class (the instance carrier, docs/PLAN_PATH_PROGRAM_2026_10_17.md §9; an Any collection's do not)
                boolean classed = !PlatformTypes.isAny(ct);
                java.util.function.Function<TypedSpec, SqlExpr> element = e -> classed
                        ? MixedEncoding.withClass(e, scalar(e, columns)) : scalar(e, columns);
                // C1 collapse (ValueCollections.c1Singleton — witness
                // in::H2Test); the VARIANT carrier stays, the box goes.
                if (ValueCollections.c1Singleton(c)) {
                    var e0 = c.elements().get(0);
                    yield MixedEncoding.variantElement(e0,
                            element.apply(e0), cellSlots);
                }
                SqlExpr varr = new SqlExpr.ArrayLit(c.elements().stream()
                        .map(e -> MixedEncoding.variantElement(
                                e, element.apply(e), cellSlots))
                        .toList());
                // the plain arm's literal FLATTENING (a conditional-membership residual)
                yield !cellSlots && MixedEncoding.compacts(c) ? new SqlExpr.CompactList(varr) : varr;
            }
            // A NUMBER-LUB LITERAL mix ([25.0, 1]): a raw SQL array would
            // coerce every element to one numeric type (1 -> 1.0) — the
            // variant carrier keeps each element's own kind (pure
            // Number[*] semantics: the Integer stays an Integer).
            // LITERALS ONLY: computed elements keep the plain array so
            // downstream aggregates still type (testDivideFunctionPrecision)
            case TypedCollection c when c.info().type() == Type.Primitive.NUMBER
                    && c.elements().stream()
                            .map(e -> e.info().type()).distinct().count() > 1
                    && c.elements().stream().allMatch(e ->
                            e instanceof com.legend.compiler.spec.typed.TypedCInteger
                            || e instanceof com.legend.compiler.spec.typed.TypedCFloat
                            || e instanceof com.legend.compiler.spec.typed.TypedCDecimal) ->
                    new SqlExpr.ArrayLit(c.elements().stream()
                            .map(e -> (SqlExpr) SqlExpr.Call.of(
                                    SqlFn.TO_VARIANT, scalar(e, columns)))
                            .toList());
            case TypedCollection c -> {
                // HETEROGENEOUS Pair elements (Pair<String,String> with
                // Pair<String,Integer>: LUB Pair<String,Any>): every element
                // CASTS to the LUB's struct shape or the array cannot type
                if (c.info().type() instanceof Type.GenericType lubG
                        && PlatformTypes
                                .isPairCarrier(lubG)) {
                    boolean uniform = c.elements().stream()
                            .allMatch(e -> e.info().type().equals(c.info().type()));
                    if (!uniform) {
                        // rebuild each struct with per-field COERCION to the
                        // LUB: Any-typed slots take the variant carrier
                        // (to_json), never a text CAST
                        yield new SqlExpr.ArrayLit(c.elements().stream()
                                .map(e -> (SqlExpr) VariantShapes.pairToLub(scalar(e, columns),
                                        e.info().type(), lubG))
                                .toList());
                    }
                }
                // C1 collapse ([x] = x); consumers read stamps honestly.
                if (ValueCollections.c1Singleton(c)) {
                    yield scalar(c.elements().get(0), columns);
                }
                SqlExpr arr = LiteralSpelling.dateTimesInOneCarrier(c, listLiteral(c, e -> scalar(e, columns)));
                // pure LITERAL FLATTENING at CONSTRUCTION (audit-of-R1:
                // consumer-site compaction was whack-a-mole — head/tail/
                // drop/take/makeString all read raw slots): an element
                // that CAN be empty ([0..1]/[0..*] stamped) contributes
                // nothing when empty, so the carrier compacts ONCE here
                // and every consumer sees the pure collection.
                // VALUE-LANE literals ONLY (corpus witness
                // testSelfJoinPropertyMapping): a ROW-cells list
                // ($r.values / hand-written property reads) keeps its
                // NULL cells — TDSNull is DATA on the grid convention.
                yield MixedEncoding.compacts(c) ? new SqlExpr.CompactList(arr) : arr;
            }
            // $r.alias.COL — a NAVIGATE slot's struct column flattens to
            // its prefixed physical column (alias_COL).
            case TypedPropertyAccess p when p.source() instanceof TypedPropertyAccess inner
                    && inner.source() instanceof TypedVariable v
                    && inner.info().type() instanceof Type.RelationType
                    -> {
                String flat = navFlatColumn(inner.property(), p.property());
                yield Objects.requireNonNull(columns.resolve(v.name(), flat),
                        () -> "unresolvable navigate column '" + flat + "'");
            }
            // A let-bound VALUE's field ($person.firstName after
            // |let person = ^Person(…)): extract from the lowered binding —
            // there is no row scope to resolve against.
            case TypedPropertyAccess p when p.source() instanceof TypedVariable v
                    && letBindings.containsKey(v.name()) -> {
                SqlExpr bound = Objects.requireNonNull(
                        letBindings.get(v.name()));
                yield new SqlExpr.StructGet(bound, p.property());
            }
            case TypedPropertyAccess p when p.source() instanceof TypedVariable v
                    -> Objects.requireNonNull(
                            columns.resolve(v.name(), p.property()),
                            () -> "unresolvable property '" + p.property()
                                    + "' on '$" + v.name() + "'");
            // Field access on a CLASS-typed VALUE (an instance literal, a
            // native call's struct result, a nested pair): the visible-literal
            // case inlines the field's own expression (no struct round-trip);
            // anything opaque extracts from the struct.
            // A property CHAIN over to(@Class) on a VARIANT (to(@Firm).boss.name):
            // every hop is a JSON field extraction; only the LEAF materializes
            // (real PCT testToClassAndAccessNestedProperty pins multi-hop).
            case TypedPropertyAccess p when VariantShapes.variantCastBase(p) != null -> {
                ArrayDeque<String> path = new ArrayDeque<>();
                TypedSpec cur = p;
                while (cur instanceof TypedPropertyAccess pa) {
                    path.addFirst(pa.property());
                    cur = pa.source();
                }
                var vc = (TypedCast) cur;
                SqlExpr e = scalar(vc.source(), columns);
                for (String seg : path) {
                    e = SqlExpr.Call.of(SqlFn.VARIANT_GET, e,
                            new SqlExpr.StringLit(seg));
                }
                Type leaf = p.info().type();
                if (leaf instanceof Type.ClassType lc
                        && !PlatformTypes.isVariant(lc)
                        && !PlatformTypes.isAny(lc)) {
                    // a class-typed LEAF is the unsupported-column case —
                    // real relation runtime's verbatim rejection
                    throw new ModelException(
                            LegendCompileException.Phase.LOWER,
                            com.legend.error.CompileKind.TYPE_NOT_SUPPORTED_YET, List.of(lc.fqn()));
                }
                yield p.info().multiplicity().isMany()
                        ? new SqlExpr.Cast(e,
                                new SqlType.Array(PureSql.type(leaf)), SqlExpr.Reason.DECLARED)
                        : new SqlExpr.Cast(e, PureSql.type(leaf), SqlExpr.Reason.DECLARED);
            }
            case TypedPropertyAccess p when p.source()
                        instanceof TypedNewInstance ni -> {
                TypedSpec v = ni.properties().get(p.property());
                // The MODEL declares the field; an unset optional is NULL.
                yield v == null ? new SqlExpr.NullLit() : scalar(v, columns);
            }
            default -> scalarStructural(spec, columns);
        };
    }

    /** Scalar lowering, arm group (sequential order preserved:
     * guarded patterns depend on it) — the 523-line dispatch split
     * at arm boundaries; each group defaults to the next. */
    private SqlExpr scalarStructural(TypedSpec spec, ColumnResolver columns) {
        return switch (spec) {
            // Field access over a TO-MANY class value (filter(...).legalName)
            // MAPS the extraction; a to-one source extracts directly.
            // List.values over the bare-list carrier is the IDENTITY.
            case TypedPropertyAccess p when "values".equals(p.property())
                    && PlatformTypes
                            .isListCarrier(p.source().info().type()) ->
                    scalar(p.source(), columns);
            // a TDS VALUE's csv property (a #TDS literal: the TDS class has a layout, so the field reads below would
            // take it): lite's own CSV, as toCSV(t) writes it, as over a relation below (the user's ruling of
            // 2026-11-25, ".csv in product, yes same as toCSV"; register S405; refused by name from S5c until then)
            case TypedPropertyAccess p when PlatformTypes.isTdsCsvRead(p.property(), p.source().info().type(), p.info())
                    && classLayout.apply(p.source().info().type()).isPresent() ->
                ProductRelationText.tdsCsv(p.source(), this::relation, nextAlias());
            case TypedPropertyAccess p when classLayout.apply(p.source().info().type()).isPresent()
                    && Stamps.isMany(p.source()) ->
                    manyPropertyMap(p, columns);
            case TypedPropertyAccess p when classLayout.apply(p.source().info().type()).isPresent()
                    -> {
                yield new SqlExpr.StructGet(scalar(p.source(), columns), p.property());
            }
            // ^Class(prop=value, …) as a VALUE: a struct with the MODEL's
            // canonical layout (declared stored properties, declaration
            // order) — never the instance's own field set; an omitted
            // property is a NULL field.
            // ^$existing(prop=value, …): the copy is the source's canonical
            // struct with the overridden fields replaced — pure layout
            // rebuild, no new SQL shapes.
            case TypedCopyInstance cp -> {
                // the List CARRIER is a bare array, not its layout struct —
                // a values override replaces it wholesale; other platform
                // carriers reject loudly rather than emit the wrong shape
                if (PlatformTypes
                        .isListCarrier(cp.info().type())
                        || cp.classFqn().equals(
                                PlatformTypes.LIST)) {
                    TypedSpec ov = cp.overrides().get("values");
                    yield ov == null ? scalar(cp.source(), columns)
                            : PureSql.asList(scalar(ov, columns), Stamps.isMany(ov));
                }
                if (PlatformTypes
                        .isMapCarrier(cp.info().type())) {
                    throw new NotImplementedException(
                            "^$var(…) copy of the Map carrier is not lowered");
                }
                var layout = classLayout.apply(cp.info().type()).orElseThrow(() ->
                        new IllegalStateException("^$var(…) copy of " + cp.classFqn()
                                + " has no canonical layout"));
                SqlExpr src = scalar(cp.source(), columns);
                yield ConstructionCanon.bind(instanceKeysOf, () -> aliasCounter++, cp.info().type(), cp.classFqn(), layout.stream().map(c -> {
                    // F13: a copy is a NEW instance — mint at the COPY site
                    var sf = MixedEncoding.syntheticField(c, objectId(cp, cp.evaluation()), cp.classFqn());
                    if (sf != null) {
                        return sf;
                    }
                    TypedSpec ov = cp.overrides().get(c.name());
                    SqlExpr v = ov != null ? slotValue(ov, c, columns)
                            : new SqlExpr.StructGet(src, c.name());
                    boolean manySlot = c.multiplicity() instanceof
                            Multiplicity.Bounded b && b.isMany();
                    if (ov != null && manySlot) {
                        v = PureSql.asList(v, Stamps.isMany(ov));
                    }
                    // the DECLARED slot type rides the field (§4bZ-U
                    // leg 2 — same door as the ^new builder)
                    SqlType slot = sqlTypeOf(c.type());
                    return new SqlExpr.StructLit.Field(c.name(), v,
                            manySlot ? new SqlType.Array(slot) : slot);
                }).toList());
            }
            case TypedNewInstance n -> {
                // ^TDSNull() — the TDS null-cell VALUE (typed [1], never an
                // empty): its scalar REPRESENTATION is the SQL NULL literal,
                // exactly what the old sqlNull() funnel produced — every
                // comparison keeps its NullSemantics null-literal arm. The
                // VALUE-ness lives in the stamp: variant-lane collections
                // give a [1]-stamped element the json-null spelling so the
                // slot survives (grid convention — TDSNull is DATA).
                if (n.classFqn().equals(PlatformTypes.TDS_NULL_FQN)) {
                    yield new SqlExpr.NullLit();
                }
                // ^List(values=[...]): the List CARRIER is the bare SQL list
                // (the same carrier list() produces — one carrier per type).
                if (n.classFqn().equals(
                        PlatformTypes.LIST)) {
                    TypedSpec values = n.properties().get("values");
                    yield values == null
                            ? new SqlExpr.ArrayLit(List.of())
                            : PureSql.asList(scalar(values, columns), Stamps.isMany(values));
                }
                // ^Pair(first=..., second=...): the Pair STRUCT carrier —
                // its layout IS first/second (the platform declaration)
                if (n.classFqn().equals(
                        PlatformTypes.PAIR)) {
                    TypedSpec first = Objects.requireNonNull(n.properties().get("first"), "Pair carries first");
                    TypedSpec second = Objects.requireNonNull(n.properties().get("second"), "Pair carries second");
                    yield MixedEncoding.pairStruct(n.info().type(), scalar(first, columns),
                            first.info().type(), scalar(second, columns), second.info().type());
                }
                // a property-less class's constructor: the synthetic fields alone
                var layout = classLayout.apply(n.info().type()).or(() -> n.properties().isEmpty()
                        ? Optional.of(objectIdentity ? com.legend.compiler.element.ClassLayouts.objectSyntheticOnlyLayout()
                                : com.legend.compiler.element.ClassLayouts.syntheticOnlyLayout(instanceIdOf != null))
                        : Optional.empty()).orElseThrow(() ->
                        new IllegalStateException("class value ^" + n.classFqn()
                                + "(…) has no canonical layout — the class declares no"
                                + " stored properties (or no model rides this lowering)"));
                yield ConstructionCanon.bind(instanceKeysOf, () -> aliasCounter++, n.info().type(), n.classFqn(), layout.stream().map(c -> {
                    // F13: one deterministic id per construction SITE (node)
                    var sf = MixedEncoding.syntheticField(c, objectId(n, n.evaluation()), n.classFqn());
                    if (sf != null) {
                        return sf;
                    }
                    TypedSpec value = n.properties().get(c.name());
                    SqlExpr v = value == null ? new SqlExpr.NullLit() : slotValue(value, c, columns);
                    // A TO-MANY property is LIST-shaped in the canonical
                    // layout even when this instance supplies one value —
                    // every instance of a class shares ONE struct shape. The
                    // wrap decision uses the VALUE's typed multiplicity: an
                    // already-many expression ($p.nicknames) is a list even
                    // when it doesn't lower to a literal array (audit:
                    // structural-only check double-wrapped it).
                    boolean manySlot = c.multiplicity() instanceof
                            Multiplicity.Bounded b && b.isMany();
                    if (manySlot) {
                        v = PureSql.asList(v, value != null && Stamps.isMany(value));
                    }
                    // the DECLARED slot type rides the field (§4bZ-U
                    // leg 2): an absent optional property's NULL still
                    // contributes its slot to the struct layout
                    SqlType slot = sqlTypeOf(c.type());
                    return new SqlExpr.StructLit.Field(c.name(), v,
                            manySlot ? new SqlType.Array(slot) : slot);
                }).toList());
            }
            // A bare variable: a query-level let binding substitutes; else a
            // lambda variable (a list element inside exists/forAll etc.).
            case TypedVariable v -> {
                SqlExpr bound = zoned(letBindings.get(v.name()));
                yield bound != null ? bound
                        : Objects.requireNonNull(columns.resolve(v.name(), null),
                                () -> "unresolvable variable '$" + v.name() + "'");
            }
            // An inner lambda: ALL its parameters shadow; everything else
            // resolves outward through the enclosing resolver.
            case TypedLambda l -> new SqlExpr.Lambda(l.parameters(),
                    scalar(LambdaBinding.last(l), LambdaBinding.lambdaResolver(l.parameters(), columns)));
            // RELATION-level predicates — the true-SQL-EXISTS family
            // (collection natives over a Relation arg, correlated via the
            // enclosing scope stack): exists -> EXISTS(SELECT * WHERE p);
            // forAll -> NOT EXISTS(... WHERE NOT p) [vacuously true];
            // isEmpty/isNotEmpty -> [NOT] EXISTS; size -> COUNT(*).
            // A bare VARIABLE with a relation stamp is never a subquery:
            // a lambda binder holds a per-element CELL (stamp rides the
            // element) — it takes the scalar bridge.
            // emptiness of a variant's class conversion (VariantShapes)
            case TypedNativeCall n when VariantShapes.emptinessOverClassCast(n)
                    -> VariantShapes.emptiness(n, s -> scalar(s, columns));
            case TypedNativeCall n when RelationPredicates.applies(n) -> {
                var predicate = Objects.requireNonNull(RelationPredicates.of(n));
                enclosing.push(columns);
                try {
                    yield predicate.lower(this, n);
                } finally {
                    enclosing.pop();
                }
            }
            case TypedFold f -> LambdaBinding.lowerFold(this, f, columns);

            // map over a COLLECTION value -> listTransform (relation map is H).
            // pure map FLATTENS collection-valued mappers (audit 22a H3:
            // [1,2,3]->map(x|[$x,10*$x]) is the FLAT 6-element collection,
            // not 3 nested lists) — same TypedCollection-body policy as the
            // relation->map value-collection arm below.
            case com.legend.compiler.spec.typed.TypedSortBy sb
                    when !Type.relationValued(sb.source().info()) ->
                    ListEncodings.lowerSortBy(this, sb, columns);
            case TypedMap m
                    when !CollectionRelations.rowSource(m.source()) ->
                    // the wire-shape policy AND the [0..0]-empty arm live
                    // with their owner (ListEncodings.lowerMap — the
                    // shape-limit seam split)
                    ListEncodings.lowerMap(this, m, columns);

            // Variant navigation: get(v, key) -> JSON access. The MAP
            // overload of the same bare name lowers through its own rule.
            case TypedNativeCall n when isFamily(n, Pure.AT_VARIANT_NAVIGATION_GET, Pure.AT_COLLECTION_GET)
                    && !PlatformTypes
                            .isMapCarrier(n.args().get(0).info().type()) ->
                    SqlExpr.Call.of(SqlFn.VARIANT_GET,
                            scalar(n.args().get(0), columns), scalar(n.args().get(1), columns));

            case TypedCast c -> cast(c, columns);

            case TypedSpec js when JsonEmission.owns(js) -> JsonEmission.lower(this, js, columns);
            // if(cond, {|then}, {|else}) — scalar position: CASE WHEN.
            // If-chains (the mapping enum decode emission, a SQL island's CASE
            // of many WHENs) render as ONE CASE (flatCase): nested in the
            // otherwise slot they were correct, but DuckDB refuses a CASE
            // nested past its max_expression_depth (1,000), which one CASE of
            // 1,000 WHENs is not (2026-10-15, the IQ island's census scale
            // suite: Tableau falls back to "large IN or CASE expressions").
            case TypedIf i -> {
                TypedSpec thenB = PureSql.thunkBody(i.thenBranch());
                TypedSpec elseB = i.elseBranch()
                        .map(PureSql::thunkBody).orElse(null);
                // Any-LUB branch alignment (variant carrier) lives in
                // MixedEncoding.lubCase — the mixed-kind discipline.
                yield flatCase(MixedEncoding.lubCase(i.info().type(), thenB, elseB,
                        asCondition(i.condition(), () -> scalar(i.condition(), columns)),
                        scalar(thenB, columns),
                        elseB == null ? new SqlExpr.NullLit()
                                : scalar(elseB, columns)));
            }

            // An enum VALUE in scalar position renders as its name string
            // (plangen :2591 parity; the mapping decode CASE compares against
            // these names, and result cells carry the name). Cross-type
            // equality (enum vs string / different enums) is guarded in the
            // equality arm below — silently-true 'NYC'=='NYC' across types
            // was an audit finding.
            case TypedEnumValue e -> new SqlExpr.StringLit(e.value());
            // an enum value's `.name` IS the value (the name string above)
            case TypedPropertyAccess pa when pa.property().equals("name")
                    && pa.source().info().type() instanceof Type.EnumType ->
                    scalarStructural(pa.source(), columns);

            // a TYPE written as a value ([String, Integer] vs columns.type;
            // Car): type VALUES travel as their PATHS (docs/PLAN_PATH_PROGRAM_2026_10_17.md §9,
            // 2026-10-20; a base primitive's is its name), as do a TDS's
            // column types and an instance's rawType, so equality compares
            // paths and a reader resolves a namesake; a
            // printer takes the name (Scalars.pureToString)
            case com.legend.compiler.spec.typed.TypedTypeRef tr ->
                    new SqlExpr.StringLit(com.legend.compiler.element.type.PlatformTypes
                            .typeValuePath(tr.target()));
            case com.legend.compiler.spec.typed.TypedPackageableRef pr
                    when pr.info().type() instanceof
                            com.legend.compiler.element.type.Type.GenericType g
                    && g.rawFqn().equals(
                            com.legend.compiler.element.type.PlatformTypes.CLASS_METACLASS)
                    && g.arguments().size() == 1 ->
                    new SqlExpr.StringLit(com.legend.compiler.element.type.PlatformTypes
                            .typeValuePath(g.arguments().get(0)));

            default -> scalarRelationalArms(spec, columns);
        };
    }

    /** Scalar lowering, arm group (sequential order preserved:
     * guarded patterns depend on it) — the 523-line dispatch split
     * at arm boundaries; each group defaults to the next. */
    private SqlExpr scalarRelationalArms(TypedSpec spec, ColumnResolver columns) {
        return switch (spec) {
            // Real pure equality is TYPE-aware: an enum equals nothing of
            // a different enum or non-string kind — static FALSE (never
            // cross-enum name coincidence or a DB conversion error);
            // enum-vs-STRING keeps the corpus's name-comparison
            // convention. Class-instance eq is REFERENCE identity in real
            // pure — unrecoverable here (serialization erases identity;
            // PCT inlines captured instances by value): instances keep
            // struct comparison, identity tests ledgered.
            case TypedNativeCall n when (isFamily(n, com.legend.builtin.Comparisons.EQUAL)
                    || isFamily(n, com.legend.builtin.Comparisons.EQ))
                    && InstanceEquality.staticallyDisjoint(n.args()) -> InstanceEquality.disjointAnswer(n.args(),
                            a -> scalar(a, columns));

            // COLLECTION-VALUED relation nodes in scalar position (the
            // list encodings; relation-typed sources take relation()).
            // C1: a scalar-stamped source conforms by EMISSION (asList).
            case TypedFilter f when !Type.relationValued(f.source().info()) -> {
                SqlExpr src = scalar(f.source(), columns);
                SqlExpr.TaggedList mixed = Scalars.asTaggedList(f.source(), src);
                if (mixed != null && f.predicate().parameters().size() == 1) {
                    // a mixed list (track L; the L2 audit, 2026-10-29): the predicate over the element at each
                    // position, its parameter the element there (LambdaBinding.mapElemResolver)
                    String param = f.predicate().parameters().get(0);
                    TypedSpec test = LambdaBinding.last(f.predicate());
                    SqlExpr body = asCondition(test, () -> scalar(test,
                            LambdaBinding.mapElemResolver(param, mixed, false,
                                    LambdaBinding.lambdaResolver(f.predicate().parameters(), columns))));
                    yield TaggedLists.filter(mixed, new SqlExpr.Lambda(List.of(param), body));
                }
                yield SqlExpr.Call.of(SqlFn.LIST_FILTER,
                        PureSql.asList(src, Stamps.isMany(f.source())),
                        asCondition(LambdaBinding.last(f.predicate()), () -> scalar(f.predicate(), columns)));
            }
            // slice(start, stop) — ListEncodings.slice owns the bounds
            // clamps and real pure's inverted-bounds error
            // slice/drop/take consume the LIST carrier — a to-one-stamped
            // source ([7], the c1 collapse) BOXES by stamp (DEEP_AUDIT §3:
            // six collection ops were hard Binder errors on singletons)
            case TypedSlice s when !Type.relationValued(s.source().info()) ->
                    ListEncodings.slice(
                            PureSql.asList(scalar(s.source(), columns),
                                    !CollectionLanes.c1Literal(s.source())),
                            scalar(s.start(), columns),
                            scalar(s.stop(), columns), styled().edition());
            // drop(n): the suffix from n+1; negative n drops nothing (PCT).
            case TypedDrop d when !Type.relationValued(d.source().info()) -> {
                SqlExpr src = PureSql.asList(scalar(d.source(), columns),
                        !CollectionLanes.c1Literal(d.source()));
                yield SqlExpr.Call.of(SqlFn.LIST_SLICE, src,
                        ListEncodings.onePlus(ListEncodings.clamp0(scalar(d.count(), columns))),
                        SqlExpr.Call.of(SqlFn.LIST_LENGTH, src));
            }
            // take(n): the prefix; negative n takes nothing (PCT) — the clamp
            // matters because DuckDB reads a negative bound FROM THE END.
            case TypedLimit t when !Type.relationValued(t.source().info()) ->
                    SqlExpr.Call.of(SqlFn.LIST_SLICE,
                            PureSql.asList(scalar(t.source(), columns),
                                    !CollectionLanes.c1Literal(t.source())),
                            new SqlExpr.IntLit(1),
                            ListEncodings.clamp0(scalar(t.count(), columns)));
            // A let in EXPRESSION position (a callee shape the statement
            // folder didn't reach): bind and yield — the let IS its value.
            case TypedLet l -> {
                SqlExpr v = scalar(l.value(), columns);
                letBindings.put(l.name(), v);
                yield v;
            }
            default -> scalarValueTailArms(spec, columns);
        };
    }

    /** Scalar lowering, tail arm group (same chain — see
     * {@link #scalarRelationalArms}; sequential order preserved). */
    /** {@code relation->map(row|scalar)} consumed as a VALUE COLLECTION (makeString/joinStrings tails): the projected
     *  column aggregated to a LIST value by a scalar subquery ({@link #scalarValueTailArms}' arm, its own method since
     *  2026-10-22: the arm grew the method past the shape limit). */
    private SqlExpr mapAsValueCollection(TypedMap m2, TypedLambda ml2, ColumnResolver columns) {
        Multiplicity colMult2 = ml2.functionType().result().multiplicity();
        // the source correlates with the row in hand, as the
        // relation-valued arm below and the EXISTS family do
        enclosing.push(enclosingOf(columns));
        SqlSelect proj;
        try {
            proj = relation(ValueCollections.valueColumnProject(
                    m2.source(), ml2, m2.info().type(), colMult2));
        } finally {
            enclosing.pop();
        }
        // pure map FLATTENS collection-valued mappers ($r.values):
        // the list-of-cell-arrays flattens one level
        boolean collMapper = ValueCollections.isCollectionMapper(ml2);
        // C2-i (STAMP_DISCIPLINE_PROGRAM): a PROVABLY single-row
        // source (a LIMIT<=1 chain or Dual) with a scalar mapper
        // reads its cell as a PLAIN scalar subquery — the LIST
        // collect was the census's shape lie; zero rows stay SQL
        // NULL in both forms, and the scalar form carries the
        // DB-native single-row semantics.
        // ALSO requires the node's OWN stamp scalar: many-stamps
        // keep the LIST-box carrier (loose [*] over one value).
        if (!collMapper && Fold.provablySingleRow(proj)
                && m2.info().multiplicity()
                        instanceof Multiplicity.Bounded mb2
                && mb2.upper() != null && mb2.upper() <= 1) {
            return new SqlExpr.ScalarSubquery(proj);
        }
        // COLLECTION-MAPPER cells with scalar per-cell STAMPS lower
        // as true scalars (C1); the flatten contract needs list-of-
        // lists, so the collect re-boxes each cell BY STAMP.
        boolean scalarCells = collMapper
                && ml2.body().get(ml2.body().size() - 1).info()
                        .multiplicity()
                        instanceof Multiplicity.Bounded cellB
                && cellB.upper() != null && cellB.upper() <= 1;
        SqlExpr collected = ValueCollections.collectAsList(proj,
                collMapper, scalarCells, nextAlias());
        // NULL-DROP (audit §5): LIST() keeps NULL cells, so an
        // optional-cell collect COMPACTS (order untouched).
        return m2.info().multiplicity().isMany() && !collMapper
                && Fold.optionalScalarCell(colMult2)
                ? new SqlExpr.CompactList(collected)
                : collected;
    }

    private SqlExpr scalarValueTailArms(TypedSpec spec, ColumnResolver columns) {
        return switch (spec) {
            // makeString/joinStrings over the $r.values TDSRow-cells
            // synthesis (construction-declared — tc.rowCells()): stringify each
            // cell, an empty one skipped (CELL_TEXT, D1.3 2026-11-15:
            // legend-engine's TDSNull is the edge's); hand-written
            // cell lists never match the roster test.
            case TypedNativeCall n
                    when (isFamily(n, Pure.AT_STRING_MAKE_STRING) || isFamily(n, Pure.AT_STRING_JOIN_STRINGS, Pure.AT_RELATION_JOIN_STRINGS))
                    && !n.args().isEmpty()
                    && n.args().get(0)
                            instanceof TypedCollection tc
                    && tc.rowCells() -> {
                // Statically-enumerated cells: a static CONCAT interleave
                // (ValueCollections.rowCellsJoin) — no list machinery
                // (burn-to-zero: the old ArrayLit-and-delegate form had
                // TWO owners for one encoding).
                List<SqlExpr> cells = new ArrayList<>(tc.elements().size());
                for (TypedSpec e : tc.elements()) {
                    cells.add(SqlExpr.Call.of(SqlFn.CELL_TEXT,
                            Fold.cellText(e.info().type(), scalar(e, columns))));
                }
                List<SqlExpr> rest = new ArrayList<>();
                for (int i = 1; i < n.args().size(); i++) {
                    rest.add(scalar(n.args().get(i), columns));
                }
                yield ValueCollections.rowCellsJoin(cells, rest);
            }
            // statically-decided instanceOf folds (Scalars owns the rule)
            case TypedNativeCall n
                    when isFamily(n, Pure.AT_META_INSTANCE_OF) && n.args().size() == 2 ->
                    Scalars.instanceOfFold(n);
            // removeDuplicates/sort over a single-column RELATION read
            // rewrite to RELATION space (ValueCollectionOps — list-space
            // rules would re-embed the list subquery in a SQL lambda)
            case TypedNativeCall n
                    when ValueCollectionOps.relationSpaceRewrite(n) != null ->
                    scalar(Objects.requireNonNull(
                            ValueCollectionOps.relationSpaceRewrite(n)), columns);
            // the relational helper's toCSV: lite's own CSV, computed by the database (stage B's B2b S5b, 2026-11-25: the
            // user's ruling of 2026-11-19 ~20:05) -- every plan style alike, its cells the product's nodes (ProductRelationText;
            // under the edge's style its value passes re-spell a Float and a DateTime cell until S6);
            // legend-pure's text of a last step is the doors' Java printer's (edge.PrintedRelations)
            case TypedNativeCall tc when PlatformTypes.TO_CSV
                    .equals(tc.callee().qualifiedName()) ->
                ProductRelationText.csv(tc, this::relation, nextAlias());
            // the TDS class's csv property (tds.pure:19 `csv: String[1]`) over a relation: lite's own CSV, as toCSV(t)
            // writes it, computed by the database on every plan style (the user's ruling of 2026-11-25, ".csv in
            // product, yes same as toCSV"; register S405; refused by name from B2b S5c until the ruling, the edge's SQL
            // composition deleted); a last step's csv at legend-pure's and legend-engine's doors is legend-engine's
            // text, the doors' Java printer's (PrintedRelations)
            case TypedPropertyAccess csvRead
                    when PlatformTypes.isTdsCsvRead(csvRead.property(), csvRead.source().info().type(), csvRead.info())
                    && Render.csvOverRelation(csvRead) ->
                ProductRelationText.tdsCsv(csvRead.source(), this::relation, nextAlias());
            // a relation's toString: lite's own text, computed by the database (stage B's B2b S5a, 2026-11-24: the user's
            // rulings of 2026-11-19 ~18:05 and ~18:36) -- every plan style alike, its cells the product's nodes
            // (ProductRelationText; under the edge's style its value passes re-spell a Float and a DateTime cell until
            // S6); legend-pure's text of a last step is the doors' Java printer's (edge.PrintedRelations)
            case TypedNativeCall tc when
                    "meta::pure::functions::relation::toString"
                            .equals(tc.callee().qualifiedName()) ->
                ProductRelationText.of(tc, this::relation, nextAlias());
            // hasSameElements (the edition program's step 6, 2026-11-27): two whole sides compared in any order, the
            // planner's statement for them read as one value (planner.RootComparison.inside); over sides that read
            // the row it stands in it is refused by name, before a side is lowered as a value (a table has none)
            case TypedNativeCall n when Pure.AT_LEGEND_LITE_HAS_SAME_ELEMENTS.contains(n.callee().id()) -> {
                // two list values of one compared kind: the "same values" instruction in any order over the two
                // values, as == of two such lists is the instruction in order (step 6B, slice 5) -- wherever it
                // stands, a list's function too, where no statement of its own can be read
                SqlExpr values = sameElementsOfTwoValues(n, columns);
                if (values != null) {
                    yield values;
                }
                SqlExpr instances = sameInstances(n, true, columns);
                if (instances != null) {
                    yield instances;
                }
                // two lists of containers (maps, Lists that hold maps or objects): each reduced to what it is
                // compared by, the instruction in any order over the two (step 6B part 2; == of them is in order)
                if (instanceKeysOf != null && n.args().size() == 2
                        && ComparedBy.container(n.args().get(0).info().type())
                        && ComparedBy.container(n.args().get(1).info().type()) && productsOwn(n)) {
                    SqlExpr held = ComparedBy.sameMany(n, List.of(scalar(n.args().get(0), columns),
                            scalar(n.args().get(1), columns)), true, this::sqlTypeOf, instanceKeysOf,
                            () -> "_cb" + aliasCounter++);
                    if (held != null) {
                        yield held;
                    }
                }
                SqlExpr planned = wholeSides(n);
                if (planned == null) {
                    throw Scalars.hasSameElementsInsideAnExpression();
                }
                yield planned;
            }
            // == over two whole sides (computed lists, maps, tables) that read nothing of the row they stand in: the
            // statement that answers the comparison as a query's last, read as one value -- one equality wherever
            // the comparison stands (planner.RootComparison.inside)
            // (asked once: the guard binds the planner's answer its arm yields)
            // == over two maps: each as its entries sorted by key, the two compared as values (step 6B part 2)
            case TypedNativeCall n when isFamily(n, Pure.AT_BOOLEAN_EQUAL)
                    && sameMaps(n, columns) instanceof SqlExpr same -> same;
            // == over two Lists that hold maps or objects, one value each: the two reduced (ComparedBy)
            case TypedNativeCall n when isFamily(n, Pure.AT_BOOLEAN_EQUAL)
                    && containers(n, columns, false) instanceof SqlExpr same -> same;
            // == over two sides of instances of one class, at least one a list: the one "same values" instruction
            // over the two lists, each instance reduced to what it is compared by (step 6B part 2, objects)
            case TypedNativeCall n when isFamily(n, Pure.AT_BOOLEAN_EQUAL)
                    && sameInstances(n, false, columns) instanceof SqlExpr same -> same;
            case TypedNativeCall n when isFamily(n, Pure.AT_BOOLEAN_EQUAL) && wholeSides(n) instanceof SqlExpr planned ->
                planned;
            // == over two lists of maps, or of Lists that hold objects, where no statement of their own answers
            case TypedNativeCall n when isFamily(n, Pure.AT_BOOLEAN_EQUAL)
                    && containers(n, columns, true) instanceof SqlExpr same -> same;
            // contains, in, indexOf over maps or over Lists that hold maps or objects: by the same reduction
            case TypedNativeCall n when amongContainers(n, columns) instanceof SqlExpr among -> among;
            // removeDuplicates, distinct, isDistinct over them: each element by the same reduction
            case TypedNativeCall n when distinctContainers(n, columns) instanceof SqlExpr kept -> kept;
            // F13c — every operation built on equal() over objects (docs/OBJECT_IDENTITY_2026_10_20.md §3.3): ONE
            // owner of the relation — the same canon the verdict layer byte-judges with. eq = identity (__id
            // compare); equal = key-tree canon (keyed) or identity (keyless). A claimed shape it cannot lower is
            // refused by name, never compared as a struct (AGENTS.md invariant 4); the claim is type-only.
            // removeDuplicates, distinct, isDistinct over date-times carried as their texts: by their instants
            case TypedNativeCall n when n.args().size() == 1 && n.args().get(0).info().type() == Type.Primitive.DATE_TIME
                    && productsOwn(n) && Equalities.dateTimesByInstant(n, scalar(n.args().get(0), columns),
                            () -> "_dt" + aliasCounter++) instanceof SqlExpr byInstant -> byInstant;
            // a List sought in a written list of ONE List (which is that List): the two compared
            case TypedNativeCall n when oneListAmongItself(n, columns) instanceof SqlExpr same -> same;
            // an instance among instances of its class (contains, in): the value and each instance reduced to what
            // an instance is compared by (step 6B part 2, objects)
            case TypedNativeCall n when memberInstances(n, columns) instanceof SqlExpr member -> member;
            case TypedNativeCall n when instanceKeysOf != null
                    && InstanceEquality.claims(n) -> {
                SqlExpr ie = InstanceEquality.lower(n, instanceKeysOf,
                        this::sqlTypeOf, s -> scalar(s, columns),
                        () -> "_iq" + aliasCounter++);
                if (ie == null) {
                    throw new com.legend.error.NotImplementedException(n.callee().qualifiedName() + " over objects of "
                            + n.args().stream().map(a -> a.info().type().typeName()).toList()
                            + " that carry no identity here: they are compared by their keys or their identity,"
                            + " never as structs (docs/OBJECT_IDENTITY_2026_10_20.md §3.3)");
                }
                yield ie;
            }
            case TypedNativeCall n when formatOverSlots(n) -> formatted(n, columns);
            // isEmpty/isNotEmpty over read(row, ~[a, b]) (2026-11-02): the rule takes the read's cells, each column
            // read as the row's column is, and tests them -- no list is made (Scalars.overCells)
            case TypedNativeCall n when Scalars.overCells(n) -> written(n, n.args().get(0).children().stream()
                    .map(c -> scalar(c, columns)).toList());
            // arg lowering rides the unary-lambda binding convention
            // (LambdaBinding — M4's replacement for the parked branch's
            // LambdaWire ThreadLocal): a unary lambda param carries the
            // preceding list's element wire, so dispatch inside bodies
            // sees the carrier at construction
            case TypedNativeCall n -> written(n, nativeArgs(n, columns));
            // write(rel, accessor) returns the COUNT of rows written (the
            // PCT contract) — Render.writeCount; a REAL store destination
            // stays loud until the insert path exists.
            case TypedWrite w -> {
                if (!(w.destination().isEmpty()
                        || !containsStoreTable(w.destination().get()))) {
                    throw new NotImplementedException(
                            "TypedWrite to a store destination is not yet implemented as a query's plan (a write"
                            + " into a store table runs at execution: lowerStoreWrite)");
                }
                yield Render.writeCount(relation(w.source()), nextAlias());
            }
            // lite's store writes run at execution (lowerStoreWrite), never as a value of a query's plan
            case com.legend.compiler.spec.typed.TypedStoreWrite sw -> throw storeWriteInAPlan(sw);
            // A CLASS REFERENCE in scalar position carries its SIMPLE name
            // (PCT: STR_Person->toString() == 'STR_Person').
            case TypedPackageableRef ref -> {
                String fqn = ref.fullPath();
                int idx = fqn.lastIndexOf("::");
                yield new SqlExpr.StringLit(idx < 0 ? fqn : fqn.substring(idx + 2));
            }
            // from() in scalar position: execution-context metadata only —
            // the value is its source's
            case TypedFrom fr2 ->
                    scalar(fr2.source(), columns);
            // relation->map(row|scalar) consumed as a VALUE COLLECTION
            // (makeString/joinStrings tails): aggregate the projected
            // column to a LIST value via a scalar subquery
            case TypedMap m2
                    when CollectionRelations.rowSource(m2.source())
                    && m2.mapper() instanceof TypedLambda ml2
                    && !Type.isRelation(ml2.functionType().result().type()) -> mapAsValueCollection(m2, ml2, columns);
            // A COLUMN READ over a relation chain in scalar position
            // ($tds.rows.id — the TDS getter desugar): narrow to the one
            // column and take the single-column relation route below.
            // relation-rooted OR a single ROW pick (at(0) over rows —
            // bare struct, to-one stamp): both narrow to the one column
            // and take the single-column relation route below.
            case TypedPropertyAccess pa
                    when Type.schemaView(pa.source().info().type())
                            instanceof Type.RelationType prt -> {
                Type.RelationType.Column c = Fold.scalarReadColumn(prt, pa.property());
                yield scalar(new TypedSelect(pa.source(),
                        List.of(pa.property()),
                        new ExprType(
                                Type.relation(new Type.RelationType(List.of(c))),
                                pa.info().multiplicity())), columns);
            }
            // A single-column RELATION consumed in SCALAR position. A
            // TO-ONE read is the correlated scalar subquery (value-position
            // filtered navigation): DuckDB raises on more than one row
            // (pure toOne semantics); an empty result is NULL ([0..1]). A
            // TO-MANY read is a VALUE COLLECTION (contains/in/makeString
            // consumers): aggregate the column to a LIST — the bare scalar
            // subquery would raise on the second row. The OUTER row
            // resolver rides the enclosing channel either way.
            // MULTI-column = ROW-MAJOR cell flatten (the whole-TDS assert
            // idiom); no toOne carve-out — a [1] stamp on a relation VALUE
            // is the value's mult, not the row count.
            // any relation-ish value in scalar position: a table, the
            // .rows collection, or ONE ROW (an at()-pick — its wire
            // form is the single-row relation flatten). Row lambda
            // VARIABLES never reach here (the column-resolver arms
            // above own them).
            case TypedSpec rel when Type.schemaView(rel.info().type())
                            instanceof Type.RelationType rt
                    && !rt.columns().isEmpty() -> {
                enclosing.push(enclosingOf(columns));
                try {
                    if (rt.columns().size() > 1) {
                        // a tagged list over the relation's cells (track L, 2026-10-29): each cell in its column's
                        // kind; a column of a kind no channel holds keeps the variant lane
                        SqlSelect flat = relation(rel);
                        SqlExpr.TaggedList cells = ValueCollections.rowMajorTaggedList(flat, rt, this::nextAlias);
                        yield cells != null ? cells
                                : new SqlExpr.ScalarSubquery(ValueCollections.rowMajorCellList(flat, rt, nextAlias()));
                    }
                    // a RELATION-OP head (TDS distinct/restrict splice) is
                    // a VALUE COLLECTION whatever its stamp — [1] is the
                    // relation VALUE's mult, not the row count; the
                    // correlated-scalar route serves [0..1] nav encodings
                    // a [0..1]-STAMPED single-column DISTINCT is the
                    // graph-leaf scalar subquery (D6: the engine's
                    // dedup-then-hard-fail discipline replaced LIMIT 1;
                    // the backend's own >1-row error is the raise) —
                    // the TDS distinct/restrict SPLICE stays a value
                    // collection ([1]-stamped, the relation VALUE)
                    boolean zeroOneDistinct = rel instanceof TypedDistinct
                            && rel.info().multiplicity()
                                    instanceof com.legend.compiler.element
                                            .type.Multiplicity.Bounded zb
                            && zb.lower() == 0 && zb.upper() != null
                            && zb.upper() == 1;
                    boolean toMany = !zeroOneDistinct
                            && (rel instanceof TypedDistinct
                            || rel instanceof com.legend.compiler.spec.typed
                                    .TypedSort
                            || !(rel.info().multiplicity()
                            instanceof com.legend.compiler.element.type
                                    .Multiplicity.Bounded mb1
                            && mb1.isToOne()));
                    if (!toMany) {
                        yield new SqlExpr.ScalarSubquery(relation(rel));
                    }
                    SqlExpr listed = new SqlExpr.ScalarSubquery(
                            ValueCollections.columnList(relation(rel),
                                    rt.columns().get(0).name(), nextAlias()));
                    // NULL-DROP (audit §5): LIST() keeps NULL cells, so
                    // an optional-cell collect COMPACTS (order untouched).
                    yield Fold.optionalScalarCell(
                                    rt.columns().get(0).multiplicity())
                            ? new SqlExpr.CompactList(listed)
                            : listed;
                } finally {
                    enclosing.pop();
                }
            }
            // scalar-position graph value (H4 snapshot): the style's form (the lens audit's L6, 2026-11-18: until then
            // legend-engine's one-object-bare fold applied unconditionally) -- the product's lite's array, the edge's
            // the JsonBuilder rule (LoweringForms#executeValues)
            case TypedSerializeGraph g -> {
                yield new SqlExpr.ScalarSubquery(conformJsonEgress(styled().forms().executeValues(
                        serializeGraph(g.asArrayWrapped(), false))));
            }
            // static-dispatch match fold (MatchFold doc)
            case com.legend.compiler.spec.typed.TypedMatchRuntime mr ->
                    scalar(MatchFold.fold(mr), columns);
            // SANCTIONED frontier default — see relation() above.
            default -> throw new NotImplementedException("scalar lowering not yet implemented for "
                    + spec.getClass().getSimpleName());
        };
    }

    /** {@code format} over a literal argument list: printf's slots, each of its OWN static kind, never a collection
     *  value. */
    private static boolean formatOverSlots(TypedNativeCall n) {
        return Pure.AT_STRING_FORMAT.contains(n.callee().id()) && n.args().get(1) instanceof TypedCollection slots
                && !slots.elements().isEmpty();
    }

    /** {@code format}'s slots lowered each by its own type, the rule spreading them. The hetero literal claim spelled
     *  each slot into the LITERAL carrier and the rule decoded it back -- decode(spell(x)) is x written out, and a
     *  Float slot read through its spelling, its print and %f's repr was 658 KB of SQL on DuckDB, past Trino's 1 MB
     *  statement limit and MongoDB's 16 MB document (testFormatFloat, 2026-10-20). */
    private SqlExpr formatted(TypedNativeCall n, ColumnResolver columns) {
        TypedCollection slots = (TypedCollection) n.args().get(1);
        return written(n, List.of(scalar(n.args().get(0), columns), listLiteral(slots, e -> scalar(e, columns))));
    }

    /** A resolver for positions where no row scope exists (literal evaluation). */
    ColumnResolver noScope() {
        return (var, name) -> {
            throw new IllegalStateException(
                    "an instance literal has no row scope for $" + var
                            + (name == null ? "" : "." + name));
        };
    }

    /**
     * pivot(~col, ~agg:...): DuckDB native PIVOT source. Single pivot column
     * (multi-column key synthesis is a later slice); aggregates via the same
     * reduce-overload dispatch as groupBy.
     */

    /**
     * flatten(~col): the column explodes via UNNEST in the select list —
     * schema-driven explicit projections (every other column plain, the
     * flattened one replaced). Downstream refs to the flattened column are
     * COMPUTED projections, so the fold policy isolates them naturally.
     * A Variant column casts to JSON[] first; a typed list unnests directly.
     */
    private SqlSelect flatten(TypedFlatten fl) {
        SqlSelect src = relation(fl.source());
        SqlSelect base = Fold.extendFolds(src) ? src : Sorts.isolateOrdered(this, src);
        return foldOrIsolate(base, "flatten", b -> buildFlatten(b, fl));
    }

    private SqlSelect buildFlatten(SqlSelect base,
            TypedFlatten fl) {
        Type.RelationType schema = Type.requireRelationSchema(fl.source().info().type());
        List<OutputCol> contract = outputsOf(fl.info());
        List<SqlSelect.Projection> ps = new ArrayList<>();
        for (Type.Column c : schema.columns()) {
            SqlExpr col = resolveOrThrow(base, c.name());
            if (c.name().equals(fl.column())) {
                SqlExpr list = c.type() instanceof Type.ClassType
                        ? new SqlExpr.Call(SqlFn.VARIANT_ELEMENTS, List.of(col))
                        : col;
                ps.add(new SqlSelect.Projection(
                        new SqlExpr.Call(SqlFn.UNNEST, List.of(list)),
                        c.name(), Fold.named(contract, c.name())));
            } else {
                ps.add(new SqlSelect.Projection(col, null,
                        Fold.named(contract, c.name())));
            }
        }
        return base.withProjections(ps);
    }

    /**
     * to(@T) / toMany(@T) / cast(@T) in scalar position (all arrive as
     * {@code TypedCast}; multiplicity separates them):
     * <ul>
     *   <li>Variant source, scalar target: master's rule — a {@code ->} access
     *       becomes {@code ->>} (text extraction strips JSON quoting) before
     *       {@code CAST(... AS T)}.</li>
     *   <li>Variant source, many target ({@code toMany}): {@code CAST} to an
     *       array of the target; {@code @Variant} keeps JSON elements.</li>
     *   <li>Non-variant source: multiplicity/type erasure — identity.</li>
     * </ul>
     */
    private SqlExpr cast(TypedCast c,
                         ColumnResolver columns) {
        return cast(c, scalar(c.source(), columns));
    }

    /** The cast policy over an ALREADY-LOWERED source (CastPolicy owns every arm). */
    private SqlExpr cast(TypedCast c, SqlExpr value) {
        return CastPolicy.lower(c, value, Stamps.isMany(c), styled().edition());
    }

    /**
     * A cast naming a dynamic pivot's generated columns -- the pivot idiom,
     * {@code ->cast(@Relation<(city:String, '2000__|__sum':Integer, ...)>)} -- PROJECTS them (the plan path program's
     * step 7, 2026-10-18; until then the cast was type-only, and every consumer of the plan -- the TDS text, the CSV
     * and JSON wires, the judges' typed rows -- met a pivot with no outputs and took the dynamic road, which wants
     * the typer's templates a cast no longer carries). Each target column is read from the pivot's output by its
     * PHYSICAL name (a generated name bare, as the database spells it; a static column as it is) and labelled as the
     * cast spells it (a generated name presented quoted, {@link Type.RelationType#presentPivotName}); its slot is
     * the pivot's USING's for a generated column (nullable: a group may have no row for a key) and the source's for
     * a static one. A name that is neither is refused.
     *
     * <p>The keys the cast names are the pivot's NAMED values ({@link SqlSource.Pivot#named}, the plan path program's
     * step 9, 2026-10-19), each the ON key's typed literal: a dialect without a native dynamic PIVOT (H2, Postgres,
     * SQLite, MariaDB, Trino, ClickHouse, Snowflake, Databricks, BigQuery, MongoDB) pivots on them as on a static
     * IN, with no row pinned; DuckDB runs the dynamic form. A key whose slot has no literal spelling here is refused
     * by name.
     */
    private SqlSelect castOverDynamicPivot(SqlSelect base, Map<String, Type.Column> src, Type.RelationType tgtRow) {
        List<SqlSource.Pivot> dynamic = KeyedPivot.pivots(base).stream().filter(p -> p.in().isEmpty()).toList();
        if (dynamic.size() != 1) {
            throw new NotImplementedException("cast(@Relation<...>) over " + dynamic.size()
                    + " dynamic pivots: the generated columns' pivot is ambiguous");
        }
        SqlSource.Pivot pivot = dynamic.get(0);
        String sep = Type.RelationType.PIVOT_SEPARATOR;
        List<SqlExpr> named = new ArrayList<>();
        for (Type.Column tc : tgtRow.columns()) {
            if (src.containsKey(tc.name())) {
                continue;
            }
            String physical = physicalPivotName(tc.name());
            int at = physical.lastIndexOf(sep);
            if (at >= 0) {
                SqlExpr key = pivotKeyLiteral(pivot, physical.substring(0, at), tc.name());
                if (named.stream().noneMatch(key::equals)) {
                    named.add(key);
                }
            }
        }
        SqlSource.Pivot withNamed = new SqlSource.Pivot(pivot.source(), pivot.on(), pivot.in(), List.copyOf(named),
                pivot.usings(), pivot.alias(), pivot.outputs());
        SqlSelect renamed = (SqlSelect) new com.legend.sql.SqlRewriter() {
            @Override
            protected SqlSource source(SqlSource s) {
                return s == pivot ? withNamed : s;
            }
        }.rewrite(base);
        SqlSelect isolated = isolate(renamed);
        String alias = ((SqlSource.Subselect) isolated.from()).alias();
        List<SqlSelect.Projection> projs = new ArrayList<>();
        for (Type.Column tc : tgtRow.columns()) {
            Type.Column known = src.get(tc.name());
            SqlExpr.Column read;
            OutputCol out;
            if (known != null) {
                SqlExpr.Column sc = Fold.sourceColumn(pivot.source(), known.name());
                if (sc == null || !(sc.type() instanceof com.legend.sql.TypeFact.Typed typed)) {
                    throw new IllegalStateException("cast(@Relation<...>): the pivot's static column '"
                            + known.name() + "' has no typed slot in the pivot's source");
                }
                OutputCol.Origin origin = sc.origin();
                if (origin == null) {
                    throw new IllegalStateException("cast(@Relation<...>): the pivot's static column '"
                            + known.name() + "' carries no origin in the pivot's source");
                }
                read = SqlExpr.Column.of(alias, known.name(), typed.type(), typed.nullable(), origin);
                out = new OutputCol(tc.name(), typed.type(), typed.nullable());
            } else {
                String physical = physicalPivotName(tc.name());
                int at = physical.lastIndexOf(sep);
                String tail = at < 0 ? "" : physical.substring(at + sep.length());
                SqlSource.Pivot.Using using = pivot.usings().stream().filter(u -> u.alias().equals(tail)).findFirst()
                        .orElseThrow(() -> new NotImplementedException("cast(@Relation<...>) names '" + tc.name()
                                + "', which is no column of the pivot's source and no generated column of its"
                                + " aggregates " + pivot.usings().stream().map(SqlSource.Pivot.Using::alias).toList()));
                if (using.type() == null) {
                    throw new IllegalStateException("the pivot's USING '" + using.alias() + "' carries no typed slot");
                }
                read = SqlExpr.Column.of(alias, physical, using.type(), true, OutputCol.Origin.DERIVED);
                out = new OutputCol(tc.name(), using.type(), true);
            }
            projs.add(new SqlSelect.Projection(read, tc.name(), out));
        }
        return isolated.withProjections(projs);
    }

    /** A generated column's PHYSICAL name from the one a cast spells (the engine's label carries the quotes). */
    private static String physicalPivotName(String name) {
        return name.length() >= 2 && name.startsWith("'") && name.endsWith("'")
                ? name.substring(1, name.length() - 1) : name;
    }

    /**
     * The key a cast's generated column names, as the pivot's ON key spells it: an integer slot's text as an
     * integer literal, a text slot's as a string (a composite key, the lowering's own concatenation, is text).
     * Another slot (a boolean key is unwitnessed), or a text the slot cannot read, is refused by name (invariant 4).
     */
    private static SqlExpr pivotKeyLiteral(SqlSource.Pivot pivot, String text, String column) {
        if (pivot.on().size() != 1) {
            throw new NotImplementedException("cast(@Relation<...>) over a pivot on " + pivot.on().size()
                    + " keys: the named value '" + column + "' belongs to no one key");
        }
        if (!(pivot.on().get(0).type() instanceof com.legend.sql.TypeFact.Typed typed)) {
            throw new IllegalStateException("cast(@Relation<...>): the pivot's key carries no typed slot, so the named"
                    + " value '" + column + "' has no literal");
        }
        if (!(typed.type() instanceof SqlType.Scalar scalar)) {
            throw new NotImplementedException("cast(@Relation<...>) names '" + column + "' over a pivot key of type "
                    + typed.type() + ": no literal spelling");
        }
        return switch (scalar) {
            case INTEGER, BIGINT, HUGEINT -> {
                try {
                    yield new SqlExpr.IntLit(Long.parseLong(text));
                } catch (NumberFormatException e) {
                    throw new NotImplementedException("cast(@Relation<...>) names '" + column + "' over an integer"
                            + " pivot key, but '" + text + "' is no integer");
                }
            }
            case VARCHAR -> new SqlExpr.StringLit(text);
            default -> throw new NotImplementedException("cast(@Relation<...>) names '" + column + "' over a pivot"
                    + " key of type " + scalar + ": no literal spelling");
        };
    }

    /**
     * A relation cast whose target columns ALL exist in the source projects
     * them (SQL-CAST where the type changed); any absent name means the
     * pivot idiom's dynamic columns, which {@link #castOverDynamicPivot} projects.
     */
    private SqlSelect relationCast(TypedCast c,
                                   Type.RelationType srcRow, Type.RelationType tgtRow) {
        Map<String, Type.Column> src = new LinkedHashMap<>();
        for (Type.Column col : srcRow.columns()) {
            src.put(col.name(), col);
            // a static pivot's column is named bare (its physical spelling); a cast names it as the engine
            // presents it (quoted): the presented name finds the same column
            String presented = Type.RelationType.presentPivotName(col.name());
            if (!presented.equals(col.name())) {
                src.put(presented, col);
            }
        }
        boolean allKnown = tgtRow.columns().stream()
                .allMatch(tc -> src.containsKey(tc.name()));
        SqlSelect base = relation(c.source());
        if (!allKnown) {
            // audit 23 C-b: the type-only pass-through is the PIVOT
            // dynamic-column idiom — a cast naming unknown columns over a
            // STATIC source is a typo and silently no-oping it mislabels
            // cells far from the cause
            if (srcRow.dynamicColumns() == null
                    || srcRow.dynamicColumns().isEmpty()) {
                throw new com.legend.error.NotImplementedException(
                        "cast(@Relation<...>) names column(s) absent from the"
                        + " STATIC source row " + tgtRow.columns().stream()
                                .map(Type.Column::name)
                                .filter(nm -> !src.containsKey(nm)).toList()
                        + " — only a dynamic-column (pivot) source admits"
                        + " unknown cast columns");
            }
            return castOverDynamicPivot(base, src, tgtRow);
        }
        // Identity is POSITIONAL: a cast that merely REORDERS columns must
        // project (the executor matches result columns to the schema by
        // position — returning the source order would silently mislabel
        // cells; audit).
        boolean identity = tgtRow.columns().size() == srcRow.columns().size();
        for (int i = 0; identity && i < tgtRow.columns().size(); i++) {
            Type.Column tc = tgtRow.columns().get(i);
            Type.Column sc = srcRow.columns().get(i);
            identity = tc.name().equals(sc.name()) && tc.type().equals(sc.type());
        }
        if (identity) {
            return base;
        }
        SqlSelect first = Fold.projectionFolds(base) ? base : isolate(base);
        SqlSelect out = tryRelationCast(first, src, tgtRow, c);
        if (out == null) {
            out = tryRelationCast(isolate(first), src, tgtRow, c);
        }
        if (out == null) {
            throw new IsolationWall("relation cast columns unresolvable"
                    + " even after isolation: " + tgtRow.typeName());
        }
        return out;
    }

    /** One pass; null when any target column would not fold against {@code base}. */
    private @com.legend.base.Nullable SqlSelect tryRelationCast(SqlSelect base, Map<String, Type.Column> src,
                                      Type.RelationType tgtRow,
                                      TypedCast c) {
        List<SqlSelect.Projection> ps = new ArrayList<>(tgtRow.columns().size());
        for (Type.Column tc : tgtRow.columns()) {
            switch (attempt(() -> resolveOrThrow(base, tc.name()))) {
                case Resolution.Resolved r -> {
                    Type.Column srcCol = src.get(tc.name());
                    if (srcCol == null) {
                        // gate-found NPE: a cast target column ABSENT from
                        // the source row silently NPE'd here — loud, naming
                        // the column (never a stack trace as the message)
                        throw new IllegalStateException("relation cast: target"
                                + " column '" + tc.name() + "' does not exist"
                                + " on the source row");
                    }
                    Type from = srcCol.type();
                    SqlExpr v = from.equals(tc.type())
                            || !CastPolicy.isSqlPrimitive(tc.type()) || !CastPolicy.isSqlPrimitive(from)
                            ? r.expr()
                            : new SqlExpr.Cast(r.expr(), PureSql.type(tc.type()), SqlExpr.Reason.USER);
                    ps.add(new SqlSelect.Projection(v, tc.name(),
                            Fold.slot(tc, sqlTypeOf(tc.type()))));
                }
                case Resolution.Unfoldable u -> {
                    return null;
                }
            }
        }
        return base.withProjections(ps);
    }

    /** Field access over a TO-MANY class value: MAP the extraction
     * (bound param — the attachment-site door), and FLATTEN when the
     * property itself is to-many — pure collections never nest
     * ([$p1,$p2].locations is the FLAT union); the FLATTEN's
     * NULL/empty-inner drop IS pure's empty-drop. The MODEL's declared
     * property multiplicity decides. */
    private SqlExpr manyPropertyMap(TypedPropertyAccess p,
            ColumnResolver columns) {
        String elem = "_pa" + aliasCounter++;
        SqlExpr paColl = scalar(p.source(), columns);
        SqlExpr mapped = SqlExpr.Call.of(SqlFn.LIST_TRANSFORM,
                paColl,
                SqlExpr.Lambda.bind(new SqlExpr.Lambda(List.of(elem),
                        new SqlExpr.StructGet(
                                SqlExpr.Column.derived(null, elem),
                                p.property())), paColl));
        boolean manyProp = classLayout
                .apply(p.source().info().type()).orElseThrow()
                .stream()
                .anyMatch(c -> c.name().equals(p.property())
                        && c.multiplicity().isMany());
        return manyProp
                ? SqlExpr.Call.of(SqlFn.LIST_FLATTEN, mapped)
                : mapped;
    }


    // fold lowering moved to LambdaBinding.lowerFold (the binding-door
    // owner) at the 3,500-line shape guard.

    // ==================================================================
    // Relation-level predicate family (EXISTS forms)
    // ==================================================================

    interface RelationPredicate {
        SqlExpr lower(Lowerer lowerer, TypedNativeCall call);
    }

    /** Whether {@code n}'s callee is one of the declarations in {@code groups}
     *  — identity membership over the catalog's generated overload groups. */
    @SafeVarargs
    static boolean isFamily(TypedNativeCall n, java.util.List<com.legend.model.FunctionId>... groups) {
        com.legend.model.FunctionId id = n.callee().id();
        for (java.util.List<com.legend.model.FunctionId> g : groups) {
            if (g.contains(id)) {
                return true;
            }
        }
        return false;
    }

    /**
     * An EXISTS subquery projects the constant {@code 1} — its columns are
     * never read, and {@code SELECT 1} is the reference engines' lean shape
     * ({@code buildExistsPredicate}).
     */
    static SqlSelect select1(SqlSelect s) {
        return s.withProjections(List.of(new SqlSelect.Projection(
                new SqlExpr.IntLit(1), null, null)));
    }

    /** Lower {@code rel} and fold {@code pred} (negated for forAll) into its WHERE. */
    SqlSelect whereLambda(TypedSpec rel, TypedSpec predArg, boolean negate) {
        if (!(predArg instanceof TypedLambda lambda)) {
            throw new IllegalStateException("relation exists/forAll expects a predicate lambda");
        }
        SqlSelect sub = relation(rel);
        // a sliced or window-filtered relation is filtered from OUTSIDE:
        // in its WHERE the predicate would run before the LIMIT/OFFSET or
        // QUALIFY that fixes its rows (exists over limit(3) saw them all)
        if (sub.limit() != null || sub.offset() != null || sub.qualify() != null) {
            sub = isolate(sub);
        }
        SqlExpr pred;
        if (tryPredicate(sub, lambda, !negate) instanceof Resolution.Resolved r) {
            pred = r.expr();
        } else {
            sub = isolate(sub);
            pred = predicateOrThrow(sub, lambda, "exists/forAll", !negate);
        }
        if (negate) {
            // (an equality answered false for its empty side negates to ONE null-safe operator, "is distinct from":
            // NullSemantics.negate; any other predicate is negated as it was)
            SqlExpr twoValued = Equalities.guardedSides(pred) == null ? null : NullSemantics.negate(pred, false);
            pred = twoValued != null ? twoValued : SqlExpr.Call.of(SqlFn.NOT, pred);
        }
        // the exists PREDICATE is user-zone: it seeds the subselect's
        // conjuncts (engine buildExistsPredicate), correlation and
        // milestoning stamps order after it via the zone merge
        return sub.withWhere(mergeWhere(sub.where(), pred,
                com.legend.compiler.spec.typed.TypedFilter.Stamp.NONE));
    }

    // ==================================================================
    // Plumbing
    // ==================================================================

    /** A scalar context's columns as an enclosing scope: a subquery's
     *  correlated read resolves here, or is unfoldable. */
    private static ColumnResolver enclosingOf(ColumnResolver columns) {
        return (v, name) -> {
            SqlExpr r = columns.resolve(v, name);
            if (r == null) {
                throw new UnfoldableRef(name == null ? "<whole variable>" : name);
            }
            return r;
        };
    }

    SqlSelect isolate(SqlSelect s) {
        return SqlSelect.starOf(new SqlSource.Subselect(s, nextAlias(), null));
    }

    /** A scalar of the predicate's OWN row (the resolver a relation predicate
     *  was entered with — RelationPredicates' value argument). */
    SqlExpr enclosingScalar(TypedSpec s) {
        return scalar(s, Objects.requireNonNull(enclosing.peek(), "no enclosing resolver"));
    }

    /** DERIVED-origin convenience — the three PHYSICAL doors pass
     * the origin explicitly (names owned by an external reality). */
    List<OutputCol> outputsOf(ExprType info) {
        return outputsOf(info, OutputCol.Origin.DERIVED);
    }

    List<OutputCol> outputsOf(ExprType info, OutputCol.Origin origin) {
        Type.RelationType rt = Type.schemaView(info.type());
        if (rt == null) {
            return List.of();
        }
        // THE Pure→SQL type boundary: plans carry SQL types only. A
        // ROW-STRUCT column (a user navigate's slot) is typed nesting over a
        // FLAT physical reality — its outputs are the prefixed columns the
        // join actually emitted (alias_COL, all nullable: LEFT semantics).
        List<OutputCol> out = new ArrayList<>(rt.columns().size());
        for (Type.Column c : rt.columns()) {
            // a slot column types the target's bare row-struct
            Type.RelationType sub =
                    c.type() instanceof Type.RelationType r0 ? r0 : null;
            if (sub != null) {
                for (Type.Column sc : sub.columns()) {
                    // join-prefixed slot columns are INVENTED spellings
                    // even over a physical scan
                    out.add(new OutputCol(c.name() + "_" + sc.name(),
                            PureSql.type(sc.type()), true, OutputCol.Origin.DERIVED));
                }
                continue;
            }
            out.add(new OutputCol(c.name(), sqlTypeOf(c.type()),
                    PureSql.nullable(c.multiplicity()), origin));
        }
        return out;
    }
}
