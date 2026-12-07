package com.legend.compiler.spec;

import com.legend.error.TypeInferenceException;

import com.legend.platform.WalledBodies;
import com.legend.platform.CoreFn;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.TypedFunction;
import com.legend.compiler.element.TypedParameter;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;
import com.legend.protocol.spec.ValueSpecification;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Phase G &mdash; the whole-function compile <strong>driver</strong>
 * (PHASE_G_SPEC_COMPILER.md §2/§6): demand-driven, memoized compilation of
 * function bodies into {@link CompiledFunction}s. Expression-level type-checking
 * lives in the {@link Typer} (bidirectional synth/check + {@link CoreFn}
 * dispatch); the pure type machinery lives in the {@link InferenceKernel}.
 *
 * <p>The driver's one typing rule: a call is typed from the callee's
 * <em>signature</em>, never by recursing into its body &mdash; so compilation of a
 * function graph needs no cycle guard, only the worklist in
 * {@link #compileReachable}.
 */
public final class SpecCompiler {

    private final Typer typer;

    /**
     * Demand memo (G.4): one {@link CompiledFunction} per function body, keyed by
     * the F-cached {@link TypedFunction} <strong>identity</strong> (refined G-γ).
     * It is a field of this compiler, so it is bound to the immutable
     * {@link ModelContext} snapshot &mdash; a new model means a new compiler and an
     * empty memo, never a stale hit. It also doubles as the visited-set for
     * {@link #compileReachable}, which is why no cycle guard is needed.
     */
    private final Map<TypedFunction, CompiledFunction> memo = new IdentityHashMap<>();

    private final ModelContext ctx;

    /** A compiler of lite's own edition. */
    public SpecCompiler(ModelContext ctx) {
        this(ctx, com.legend.compiler.spec.edition.Edition.LITE);
    }

    /** A compiler of {@code edition}'s code: the one value a door hands the type-checker for meaning
     *  ({@code TypedQuery.inEdition}; the one-edition program's E-2, 2026-12-01). */
    public SpecCompiler(ModelContext ctx, com.legend.compiler.spec.edition.Edition edition) {
        this(ctx, com.legend.compiler.spec.edition.Editions.all(edition));
    }

    /** A compiler of code in more than one edition (P4, 2026-12-02): the query in the admitted edition, each function's
     *  body in its package's ({@link com.legend.compiler.spec.edition.Editions}). */
    public SpecCompiler(ModelContext ctx, com.legend.compiler.spec.edition.Editions editions) {
        this(ctx, editions, com.legend.compiler.spec.edition.EditionRules.crossTypes(editions.admitted()));
    }

    /** A compiler whose comparisons across types are {@code crossTypes}'s, in lite's edition otherwise: the type-checker's
     *  own tests drive its setting through here ({@code CrossTypeRuleTest}). A door hands an edition, never a setting. */
    SpecCompiler(ModelContext ctx, CrossTypeRule crossTypes) {
        this(ctx, com.legend.compiler.spec.edition.Editions.all(com.legend.compiler.spec.edition.Edition.LITE),
                crossTypes);
    }

    private SpecCompiler(ModelContext ctx, com.legend.compiler.spec.edition.Editions editions, CrossTypeRule crossTypes) {
        this.ctx = ctx;
        this.typer = new Typer(ctx, new InferenceKernel(ctx), editions, java.util.Objects.requireNonNull(crossTypes));
        // the equality function this code compares by, the type-checker's choice in the admitted edition, fixed where the
        // compiler is made (B1b's audit, N5, 2026-12-06: until then read off the edition when asked, after typing)
        com.legend.model.FunctionId lites =
                com.legend.model.FunctionId.of(com.legend.builtin.Pure.EQUAL__ANY_MANY__ANY_MANY);
        com.legend.model.FunctionId editions2 =
                com.legend.compiler.spec.edition.EditionRules.comparisonFunction(editions.admitted(), lites);
        this.equalityFunction = editions2 == null ? lites : editions2;
    }

    /** The equality function this code compares by ({@link #equalityFunction()}). */
    private final com.legend.model.FunctionId equalityFunction;

    // (unchecked(ModelContext), a compiler for a reading that is no compile check -- lite's functions with
    // CrossTypeRule.AS_WRITTEN, an edition of no one's: deleted by B1a of the one-edition program, 2026-12-06; its last
    // users, a nested query's lineage and the test planner's effect scan, read the code in its own edition)

    private TypedSpec viewBody(TypedFunction fn) {
        List<TypedSpec> body = compile(fn).body();
        return body.get(body.size() - 1);
    }

    /** The lifted view {@code fn} AS A RELATION — its compiled body named by
     *  the view, the node the inliner produces for a call to it (the
     *  driver's view fetch plans this; nothing outside the compiler spells a
     *  view accessor). */
    public TypedSpec viewRelation(TypedFunction fn) {
        com.legend.base.RunScope.planning("type a spec");
        return com.legend.compiler.spec.typed.TypedViewRelation.of(fn, viewBody(fn));
    }

    /** The model this compiler compiles against (the literal unroll's
     * class-hierarchy arbiter). */
    public ModelContext ctx() {
        return ctx;
    }

    /**
     * The public entry: type-check {@code fn}'s body, demand-driven and memoized
     * &mdash; compiled once per (F-cached) {@link TypedFunction} and cached for the
     * snapshot's lifetime (G-γ). This is the single-function compile a consumer
     * (or lowering) asks for; {@link #compileReachable} is the eager whole-graph
     * variant built on top of it.
     */
    public CompiledFunction compile(TypedFunction fn) {
        com.legend.base.RunScope.planning("type a spec");
        CompiledFunction cached = memo.get(fn);
        if (cached != null) {
            return cached;
        }
        // a WALLED body (WalledBodies): never typed — the wall, named
        String wall = WalledBodies.reason(fn.qualifiedName());
        if (wall != null) {
            throw new com.legend.error.WalledBodyException("walled body '"
                    + fn.qualifiedName() + "': " + wall);
        }
        CompiledFunction cf;
        try {
            cf = check(fn);   // flat: check() never re-enters compile()
            // the answers outside any store query written on its calls (B1b, 2026-12-06)
            cf = new CompiledFunction(cf.signature(), answered(cf.body()));
        } catch (TypeInferenceException e) {
            // Positions stopgap: name the ENCLOSING FUNCTION (synth FQNs
            // encode owner+property, e.g. test::Person$prop$age) — the
            // expression-level [line:col] is the deferred big lift.
            // -Dlegend.spec.trace=<name fragment> prints WHO demanded the body
            String trace = System.getProperty("legend.spec.trace");
            if (trace != null && fn.qualifiedName().contains(trace)) {
                System.err.println("[spec] compile of " + fn.qualifiedName() + " failed: " + e.getMessage());
                e.printStackTrace(System.err);
            }
            // the body's error inside the function's frame (stage B's BE, 2026-11-21, the one error model)
            throw new TypeInferenceException(frameOf(fn), e);
        }
        // a comparison across types the door's setting left as its marker in this body (lite's: the one equality
        // inside a function's and a mapping's code, the edition program's step 4, 2026-11-26): the function's compile
        // error, raised here, once its body is typed whole -- never where the comparison is typed
        CrossTypeComparisons.refuse(cf.body());
        memo.put(fn, cf);
        return cf;
    }

    /** Where a body's error is: its function -- or, for a property's default and a function's condition, what was
     *  written (2026-10-21, the independent audit: their synthesized names leaked into the message). A derived
     *  property's and a mapping's synthesized functions keep their names, which the corpora's expectations quote. */
    /** The frame a body's error passes through: a property's default value, a pre- or post-condition, or else the
     *  function (stage B's BE, 2026-11-21: until then its text, "in " and the synthesized function's description). */
    private static com.legend.error.ErrorRecord.Frame frameOf(TypedFunction fn) {
        if (fn.definition() instanceof com.legend.model.FunctionDefinition fd && fd.synthesizedFrom() != null) {
            com.legend.model.FunctionDefinition.Synthesized s = fd.synthesizedFrom();
            switch (s.hat()) {
                case DEFAULT -> {
                    return new com.legend.error.ErrorRecord.Frame(com.legend.error.FrameKind.IN_DEFAULT_VALUE,
                            List.of(s.memberName(), s.ownerFqn()));
                }
                case PRE -> {
                    return new com.legend.error.ErrorRecord.Frame(com.legend.error.FrameKind.IN_PRE_CONDITION,
                            List.of(s.memberName(), s.ownerFqn()));
                }
                case POST -> {
                    return new com.legend.error.ErrorRecord.Frame(com.legend.error.FrameKind.IN_POST_CONDITION,
                            List.of(s.memberName(), s.ownerFqn()));
                }
                default -> {
                }
            }
        }
        return new com.legend.error.ErrorRecord.Frame(com.legend.error.FrameKind.IN_FUNCTION,
                List.of(fn.qualifiedName()));
    }

    /**
     * Eagerly compile {@code root} and every function its (transitive) typed body
     * references &mdash; each <strong>exactly once</strong>. This is whole-graph
     * validation done demand-driven: only functions reachable from {@code root}
     * are compiled.
     *
     * <p><strong>No cycle guard.</strong> The traversal lives in this worklist,
     * not in {@code check} (which types calls against signatures and never
     * recurses into a callee's body). The {@link #memo} doubles as the
     * visited-set, so a cycle {@code A→B→A} simply finds {@code A} already
     * compiled and stops.
     */
    public List<CompiledFunction> compileReachable(TypedFunction root) {
        com.legend.base.RunScope.planning("type a spec");
        List<CompiledFunction> compiled = new ArrayList<>();
        Deque<TypedFunction> work = new ArrayDeque<>();
        work.add(root);
        while (!work.isEmpty()) {
            TypedFunction fn = work.poll();
            if (memo.containsKey(fn)) {
                continue;                       // already compiled — dedup + cycle break
            }
            CompiledFunction cf = compile(fn);  // compiles fn's body (flat, signature-based)
            compiled.add(cf);
            for (TypedSpec stmt : cf.body()) {
                callees(stmt).forEach(work::add);   // enqueue the user functions it references
            }
        }
        return compiled;
    }

    /**
     * Every user-function callee a typed node (transitively) references &mdash; a
     * pure query over the HIR's one traversal spine ({@link TypedSpec#children()});
     * each node declares its own children, so this driver knows nothing about
     * node structure.
     */
    private static Stream<TypedFunction> callees(TypedSpec node) {
        Stream<TypedFunction> own = node instanceof TypedUserCall uc ? Stream.of(uc.callee()) : Stream.empty();
        return Stream.concat(own, node.children().stream().flatMap(SpecCompiler::callees));
    }

    /**
     * Type-check a whole function body against its declared signature (engine
     * {@code check(PureFunction)}) &mdash; the un-memoized worker behind
     * {@link #compile}. The parameters seed the environment, body statements are
     * checked in sequence, and the <strong>last</strong> statement is checked
     * (bidirectional {@code Check} mode, §2) against the declared return type.
     * Throws if the body is absent (native / dependency) or does not conform.
     *
     * <p>Single-statement bodies (the usual derived-property / constraint case)
     * are the common path; earlier statements in a multi-statement body are
     * inferred.
     */
    private CompiledFunction check(TypedFunction fn) {
        return typer.inFunctionScope(fn, () -> checkBody(fn));
    }

    private CompiledFunction checkBody(TypedFunction fn) {
        List<ValueSpecification> body = fn.body().orElseThrow(() -> new TypeInferenceException(
                "cannot type-check '" + fn.qualifiedName() + "': it has no body (native or dependency)"));
        if (body.isEmpty()) {
            throw new TypeInferenceException("function '" + fn.qualifiedName() + "' has an empty body");
        }

        Env scope = Env.empty();
        // generated-source escape (pure NewValidator parity): a
        // mapping-synth ctor body ($class$ marker — the engine's own
        // generated-FQN convention; '$' cannot appear in user pure
        // identifiers) constructs partial instances by design
        if (fn.qualifiedName().contains("$class$")) {
            scope = scope.withLenientNew();
        }
        // a property's default value: legend-pure checks a default's type and multiplicity alone (PropertyValidator),
        // never its new instances' required properties (NewValidator), and the engine checks none -- the engine's own
        // State.debug = ^DebugContext() compiles in both (2026-10-21, the independent audit)
        if (fn.definition() instanceof com.legend.model.FunctionDefinition fd && fd.synthesizedFrom() != null
                && fd.synthesizedFrom().hat() == com.legend.model.SynthHat.DEFAULT) {
            scope = scope.withLenientNew();
        }
        for (TypedParameter p : fn.parameters()) {
            scope = scope.with(p.name(), new ExprType(p.type(), p.multiplicity()));
        }
        // TYPE VARIABLES (m3 Class.typeVariables; `Class X(x:Integer[1])`): a lifted
        // derived / constraint body of X may read $x — bound by its declaration
        // (the instance's VALUES are not carried: reading one at lowering is a wall)
        int lift = fn.qualifiedName().indexOf('$');
        if (lift > 0) {
            var owner = ctx.findClassDefinition(fn.qualifiedName().substring(0, lift));
            if (owner.isPresent()) {
                for (com.legend.protocol.ParameterDefinition tv : owner.get().typeVariables()) {
                    scope = scope.with(tv.name(), new ExprType(typer.namedType(tv.type()),
                            com.legend.compiler.element.type.Multiplicity.from(tv.multiplicity())));
                }
            }
        }
        ExprType declaredReturn = new ExprType(fn.returnType(), fn.returnMultiplicity());

        List<TypedSpec> typed = new ArrayList<>(body.size());
        int last = body.size() - 1;
        for (int i = 0; i < body.size(); i++) {
            // bind-once (family A): deferred-kind let rhs parks (same
            // rule as the query fold below — never the last statement)
            com.legend.protocol.spec.CString dn;
            if (i < last
                    && (dn = SourceSubst.letName(body.get(i))) != null
                    && Typer.deferredLetRhs(
                            ((com.legend.protocol.spec.AppliedFunction) body.get(i))
                                    .parameters().get(1))) {
                scope = scope.withDeferred(dn.value(),
                        ((com.legend.protocol.spec.AppliedFunction) body.get(i))
                                .parameters().get(1));
                continue;
            }
            TypedSpec stmt = typeBody(body.get(i), scope, Expected.infer());
            if (i == last) {
                // The return-position conformance names the CONTRACT: the
                // generic "expected X, got Y" reads like an inner expression
                // error, and callers (the corpus included) grep for the
                // declared-return wording.
                try {
                    typer.requireConforms(stmt.info(), declaredReturn);
                } catch (TypeInferenceException e) {
                    throw new TypeInferenceException("declares return type "
                            + simpleName(declaredReturn.type().typeName())
                            + " but body returns " + simpleName(stmt.info().type().typeName())
                            + " (" + e.getMessage() + ")");
                }
            }
            typed.add(stmt);
            if (stmt instanceof TypedLet let) {
                // bind for the following statements — WITH the let's syntax
                // (the Env.exprAlias channel: match branches through a
                // let-bound variable). The TypedLet fact PROVES the protocol
                // shape (LetChecker rejects anything but letFunction(name,
                // value)) — no name string compare (dispatch freeze).
                scope = body.get(i) instanceof com.legend.protocol.spec.AppliedFunction paf
                        && paf.parameters().size() == 2
                        ? scope.withLet(let.name(), let.value().info(),
                                paf.parameters().get(1))
                        : scope.with(let.name(), let.value().info());
            }
        }
        return new CompiledFunction(fn, typed);
    }

    /**
     * Type-check a standalone query expression against the model snapshot &mdash;
     * the public expression entry the {@link com.legend.Compiler} façade drives
     * (an empty environment, inference mode).
     */
    public TypedSpec typeExpression(ValueSpecification query) {
        com.legend.base.RunScope.planning("type a spec");
        List<TypedSpec> body = typeQueryBody(query);
        return body.get(body.size() - 1);
    }

    /** Type a bare expression under explicit variable bindings — a mapping
     * specification lambda body ({@code $this.isCancelled} with {@code
     * this} bound to the class; {@code $mapped->sum()} with the map's
     * result bound), typed once by the router. */
    public TypedSpec typeExpression(ValueSpecification expr,
            java.util.Map<String, com.legend.compiler.element.type.ExprType> bindings) {
        com.legend.base.RunScope.planning("type a spec");
        Env env = Env.empty();
        for (var e : bindings.entrySet()) {
            env = env.with(e.getKey(), e.getValue());
        }
        return answered(List.of(typer.typeBody(expr, env, Expected.infer()))).get(0);
    }

    /** {@code call}, a call a planner builds for this query after it was typed (an assert's condition written as the
     *  comparison it means, {@code AssertConditions.assertAsPredicate}; an assert's message written as the
     *  {@code format} it means, {@code AssertMessages}), as a call of the function this query's code means by it: the
     *  type-checker's choice in the code's edition, asked of it. Itself where the edition writes no other function for
     *  it, and for no call at all. (Named {@code asThisQueryCompares} until census C11 of the one-edition program,
     *  2026-12-03, when the assert's message became its second use.) */
    public @com.legend.base.Nullable TypedSpec asTheEditionMeans(@com.legend.base.Nullable TypedSpec call) {
        return call == null ? null : answered(List.of(typer.doorsOwn(call))).get(0);
    }

    /** {@code call}, a comparison a planner built over typed sides (an assert as the condition it means, over its
     *  sides as named values; the equality program's first slice, 2026-11-26), answered by the door's comparison
     *  setting as a comparison written in a query is ({@link CrossTypeRule#inQuery}): itself where its sides are of
     *  one type, else the setting's answer -- lite's the marker its planner refuses. The one way a call built after
     *  the typer meets the setting; {@link #typeQueryBodyMarked} is the body's. */
    public TypedSpec comparedAsInAQuery(com.legend.compiler.spec.typed.TypedNativeCall call) {
        com.legend.base.RunScope.planning("type a spec");
        return answered(List.of(typer.comparing(Typer.Compared.QUERY,
                () -> typer.compared(call, call.callee(), call.args(), call.pos())))).get(0);
    }

    /** The equality function this code compares by (P7 of the one-edition program, reworked in its L3, 2026-12-02):
     *  the function the type-checker chooses for an {@code ==} written in it -- lite's {@code equal}, or the one its
     *  edition compares by. A test body's plan names it, and the host judge implements it; never an audience. */
    public com.legend.model.FunctionId equalityFunction() {
        return equalityFunction;
    }

    /** The edition of the code this compiler types. */
    public com.legend.compiler.spec.edition.Edition edition() {
        return typer.edition();
    }

    /** {@code comparison}, one written in a function between values whose types the caller gives, answered by the
     *  door's comparison setting now that the function stands in the query ({@link CrossTypeRule#atTheCall}). */
    TypedSpec atTheCall(com.legend.compiler.spec.typed.TypedRunTimeComparison comparison) {
        return typer.atTheCall(comparison);
    }

    /** Whether {@code comparison}, one kept for its call, keeps its two sides until the door's setting answers it
     *  there ({@link CrossTypeRule#answersAKeptComparisonByItsTypes}). */
    boolean keptForItsTypes(TypedSpec comparison) {
        return typer.keptForItsTypes(comparison);
    }

    /** A lambda parameter's declared type and multiplicity, as {@link #typeQueryBody} puts it in scope. */
    public com.legend.compiler.element.type.ExprType declaredParameterType(com.legend.protocol.spec.Variable parameter) {
        com.legend.base.RunScope.planning("type a spec");
        return typer.declaredType(parameter);
    }

    /** {@link #typeQueryBody} for the body a door receives ({@code TypedQuery.body}): each comparison across types in it
     *  is the comparison setting's answer for the query ({@link CrossTypeRule#inQuery}; B3 step 5, the one equality) --
     *  lite's the marker its planner refuses. */
    public List<TypedSpec> typeQueryBodyMarked(ValueSpecification query) {
        List<TypedSpec> body = typer.comparing(Typer.Compared.QUERY, () -> typeQueryBody(query));
        // the program's flags (the withFeatureFlags its own statements write, refused by name where nothing consumes
        // one), for every body it reaches: a body compiled before they were known is compiled again. Set once: a spec
        // compiler is one program's (TypedQuery makes one per query; B1b's audit, N4, 2026-12-06)
        java.util.Set<com.legend.platform.Feature> flags = ownFlags(body);
        if (!flags.isEmpty() && !flags.equals(programFlags)) {
            if (!programFlags.isEmpty()) {
                throw new IllegalStateException("a spec compiler types one program: its flags " + programFlags
                        + " were set, and another body writes " + flags);
            }
            programFlags.addAll(flags);
            memo.clear();
        }
        return body;
    }

    /**
     * Type a standalone query as a STATEMENT SEQUENCE (the corpus/engine
     * convention: queries arrive as lambdas -- "|let a = ...; $a;" -- with lets
     * binding forward, and any declared parameters in scope). The full typed sequence is returned so
     * the lowering can thread let bindings; the query's value is the last
     * statement.
     */
    public List<TypedSpec> typeQueryBody(ValueSpecification query) {
        com.legend.base.RunScope.planning("type a spec");
        // the statements an island program wrote (SQL's, Cypher's): typed by their own language's comparison rule (B3
        // step 5, 2026-11-25: 100 against a Float column is a valid SQL comparison), so never marked
        java.util.Set<ValueSpecification> islandStatements = java.util.Collections.newSetFromMap(
                new java.util.IdentityHashMap<>());
        query = withIslandPrograms(query, islandStatements);
        // A query's PARAMETERS ({minQty: Integer[1]|...}) are in scope at their declared types:
        // the query's value is its BODY's, as legend-engine types it (lambdaReturnType,
        // lambdaRelationType) -- not the lambda's own function type. Undeclared parameters stay loud.
        if (query instanceof com.legend.protocol.spec.LambdaFunction lf
                && lf.parameters().stream().allMatch(p -> p.type() != null)) {
            Env scope = Env.empty();
            for (com.legend.protocol.spec.Variable p : lf.parameters()) {
                scope = scope.with(p.name(), typer.declaredType(p));
            }
            List<TypedSpec> body = new ArrayList<>();
            List<ValueSpecification> stmts = new ArrayList<>(lf.body());
            // the names the query's statements bind, so a let a #TS island's lifting adds takes none of them
            java.util.Set<String> taken = new java.util.HashSet<>(scope.names());
            stmts.forEach(st -> {
                com.legend.protocol.spec.CString n = SourceSubst.letName(st);
                if (n != null) {
                    taken.add(n.value());
                }
            });
            for (int si = 0; si < stmts.size(); si++) {
                ValueSpecification stmt = stmts.get(si);
                if (TsIslands.holdsIsland(stmt)) {
                    // a relation a #TS island's query reads again bound once, ahead of the statement (TsIslands.lifted)
                    Env at = scope;
                    TsIslands.Lifted lifted = TsIslands.lifted(stmt, typer, ctx, at, taken);
                    stmts.set(si, lifted.statement());
                    stmts.addAll(si, lifted.lets());
                    stmt = stmts.get(si);
                }
                int lastStmt = stmts.size() - 1;
                // bind-once (family A): a let whose rhs is a DEFERRED
                // kind parks the raw syntax instead of dying typing it;
                // consuming checkers resolve through the alias channel.
                // Never the last statement — the query's value stays loud.
                com.legend.protocol.spec.CString dn;
                if (si < lastStmt
                        && (dn = SourceSubst.letName(stmt)) != null
                        && Typer.deferredLetRhs(
                                ((com.legend.protocol.spec.AppliedFunction) stmt)
                                        .parameters().get(1))) {
                    scope = scope.withDeferred(dn.value(),
                            ((com.legend.protocol.spec.AppliedFunction) stmt)
                                    .parameters().get(1));
                    continue;
                }
                ValueSpecification typing = stmt;
                Env typingScope = scope;
                TypedSpec typed = islandStatements.contains(stmt)
                        ? typer.comparing(Typer.Compared.UNREAD, () -> typer.typeBody(typing, typingScope, Expected.infer()))
                        : typer.typeBody(stmt, scope, Expected.infer());
                body.add(typed);
                if (typed instanceof TypedLet let) {
                    // same syntax-carrying bind as the function-body fold
                    // (TypedLet proves the letFunction(name, value) shape)
                    scope = stmt instanceof com.legend.protocol.spec.AppliedFunction paf
                            && paf.parameters().size() == 2
                            ? scope.withLet(let.name(), let.value().info(),
                                    selfAliasResolved(scope, let.name(),
                                            paf.parameters().get(1)))
                            : scope.with(let.name(), let.value().info());
                }
            }
            if (body.isEmpty()) {
                throw new TypeInferenceException("empty query lambda");
            }
            return answered(body, withOwnFlags(body));
        }
        List<TypedSpec> one = List.of(typer.typeBody(query, Env.empty(), Expected.infer()));
        return answered(one, withOwnFlags(one));
    }

    /** {@code typed}, each statement with the answers outside any store query written on its calls, under the
     *  program's flags: the type-checker's last pass over what it typed, at each of its exits (B1b of the one-edition
     *  program, 2026-12-06), so that the planner reads where code means otherwise off the typed tree, never the
     *  edition's rows. A function's body, an expression and a call built after the typer are under the program's
     *  flags alone: a body's own withFeatureFlags is not read (B1b's audit, S1, 2026-12-06: as before B1b, when only a
     *  program's statements were read for them). */
    private List<TypedSpec> answered(List<TypedSpec> typed) {
        return answered(typed, programFlagsNow());
    }

    private List<TypedSpec> answered(List<TypedSpec> typed, java.util.Set<com.legend.platform.Feature> flags) {
        return com.legend.compiler.spec.edition.OutsideAStoreQuery.written(typed, ctx, flags);
    }

    /** The flags the program's code wrote (legend-engine's execution flags, {@code withFeatureFlags} in its own
     *  statements), known once the program's body is typed ({@link #typeQueryBodyMarked}) and set once: settled by the
     *  type-checker into the calls they change (B1b of the one-edition program, 2026-12-06; until then carried to the
     *  planner, which read them there). One program's: a spec compiler is made per query ({@code TypedQuery}), shared
     *  only by that query's own rewrites ({@code withBody}, {@code withOptions}). */
    private final java.util.EnumSet<com.legend.platform.Feature> programFlags =
            java.util.EnumSet.noneOf(com.legend.platform.Feature.class);

    /** The program's flags now, a snapshot. */
    private java.util.Set<com.legend.platform.Feature> programFlagsNow() {
        return java.util.Collections.unmodifiableSet(java.util.EnumSet.copyOf(programFlags));
    }

    /** The program's flags and those a program's own statements write ({@code typed}), each refused by name where
     *  nothing consumes it. */
    private java.util.Set<com.legend.platform.Feature> withOwnFlags(List<TypedSpec> typed) {
        java.util.EnumSet<com.legend.platform.Feature> all = java.util.EnumSet.copyOf(programFlags);
        all.addAll(ownFlags(typed));
        return java.util.Collections.unmodifiableSet(all);
    }

    /** The flags a program's own statements write ({@code withFeatureFlags}), each refused by name where nothing
     *  consumes it: the one read of them. */
    private static java.util.Set<com.legend.platform.Feature> ownFlags(List<TypedSpec> typed) {
        return com.legend.compiler.spec.edition.OfTheDatabase.flagsOf(typed);
    }

    /** {@code query} with each of its statements that is a Cypher statement updating the graph replaced by that
     *  statement's program (docs/WRITES_DESIGN_2026_10_18.md §5: the staged rows' lets, the writes, the rows last;
     *  {@link CypherIslands#statements}), and likewise each {@code #SQL{...}#} statement that writes a table in more
     *  than one statement ({@link SqlIslands#isProgram}, {@link SqlIslands#statements}), as a lambda of the query's
     *  parameters; a query of none as it is. */
    private ValueSpecification withIslandPrograms(ValueSpecification query, java.util.Set<ValueSpecification> island) {
        List<ValueSpecification> body = query instanceof com.legend.protocol.spec.LambdaFunction lf ? lf.body()
                : List.of(query);
        if (body.stream().noneMatch(s -> s instanceof com.legend.protocol.spec.SqlIsland si
                && (CypherIslands.updates(si) || SqlIslands.isProgram(si)))) {
            return query;
        }
        List<ValueSpecification> out = new ArrayList<>();
        for (ValueSpecification stmt : body) {
            if (stmt instanceof com.legend.protocol.spec.SqlIsland si && CypherIslands.updates(si)) {
                List<ValueSpecification> written = CypherIslands.statements(si, ctx);
                island.addAll(written);
                out.addAll(written);
            } else if (stmt instanceof com.legend.protocol.spec.SqlIsland si && SqlIslands.isProgram(si)) {
                // a #SQL{...}# statement written in several statements (RETURNING, the writes design's leg 4; an ON
                // CONFLICT DO UPDATE's check of its keys, PR #67's second review)
                List<ValueSpecification> written = SqlIslands.statements(si,
                        source -> typer.comparing(Typer.Compared.UNREAD, () -> typer.synth(source, Env.empty())), ctx);
                island.addAll(written);
                out.addAll(written);
            } else {
                out.add(stmt);
            }
        }
        return query instanceof com.legend.protocol.spec.LambdaFunction lf ? lf.withBody(out)
                : com.legend.protocol.spec.LambdaFunction.of(out);
    }

    /**
     * A STATEMENT-level self-alias — {@code let query = $query} spelled
     * over a name already let-bound in the same statement scope (an
     * inlined helper's parameter re-bound under its caller's let name;
     * real pure would refuse the duplicate let outright) — re-binds the
     * OUTER alias, never the bare variable: a self-referential alias made
     * every later structural consumer (generateTestData's checker) see a
     * Variable and wall (batch 72a, 2026-09-05). Lambda-LOCAL lets are
     * untouched — the plan printer's injected {@code let v = $v}
     * Allocation lets shadow on purpose (Typer's lambda fold).
     */
    private static com.legend.protocol.spec.ValueSpecification selfAliasResolved(
            Env scope, String name, com.legend.protocol.spec.ValueSpecification rhs) {
        return rhs instanceof com.legend.protocol.spec.Variable v
                && v.name().equals(name)
                && scope.exprAlias(name).isPresent()
                ? scope.resolveAlias(rhs) : rhs;
    }

    private static String simpleName(String typeName) {
        int idx = typeName.lastIndexOf("::");
        return idx < 0 ? typeName : typeName.substring(idx + 2);
    }

    /**
     * Type-check a single expression &mdash; delegates to the {@link Typer}.
     * Package-private: the workhorse of {@link #check}, exercised directly by
     * in-package tests; not part of the public surface.
     */
    TypedSpec typeBody(ValueSpecification vs, Env env, Expected expected) {
        return typer.typeBody(vs, env, expected);
    }
}
