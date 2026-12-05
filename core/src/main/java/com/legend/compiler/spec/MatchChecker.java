package com.legend.compiler.spec;

import com.legend.error.TypeInferenceException;

import com.legend.platform.CoreFn;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedMatch;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.protocol.spec.AppliedFunction;
import com.legend.protocol.spec.LambdaFunction;
import com.legend.protocol.spec.PureCollection;
import com.legend.protocol.spec.ValueSpecification;
import com.legend.protocol.spec.Variable;

import java.util.List;
import java.util.Optional;

/**
 * {@code match(value, [t:Type[m]|…, …])} (engine {@code MatchChecker}) &mdash;
 * <strong>static dispatch</strong>: the first branch whose declared parameter
 * type accepts the input (subtype-aware: {@code Integer} matches a
 * {@code Number} branch, {@code Employee} a {@code Person} branch) is selected
 * at compile time, its body checked with the parameter bound to the
 * <em>branch's declared</em> (narrowed) type, and the result is the body's type
 * &mdash; not the registered signature's {@code Any[*]} collapse.
 *
 * <p>Like {@code if}, {@code match} cannot run full {@code resolveOverload}: its
 * branches are function values the plain path can't unify, and its result is the
 * selected branch's, which the signature can't express. The registered signature
 * still governs the shape (value + at-least-one branch).
 */
final class MatchChecker {

    private MatchChecker() {
    }

    static TypedSpec check(Typer t, AppliedFunction af, Env env) {
        List<ValueSpecification> params = af.parameters();
        // Arity is governed by the REGISTERED overloads (the class doc's
        // claim, previously hardcoded — audit finding): match(Any[*],
        // Function[*]) and match(Any[*], Function[*], Any[*]).
        boolean arityRegistered = t.functionCandidates(af).stream()
                .anyMatch(f -> f.parameters().size() == params.size());
        if (!arityRegistered) {
            throw new TypeInferenceException("no registered 'match' overload accepts "
                    + params.size() + " argument(s)");
        }
        TypedSpec input = t.synth(params.get(0), env);
        Optional<TypedSpec> extra = params.size() == 3
                ? Optional.of(t.synth(params.get(2), env)) : Optional.empty();

        // M4 (audit 22a): a [0..1] input statically matching BOTH a [1]
        // branch and a zero-accepting branch of the SAME type dispatches
        // on RUNTIME COUNT in real pure (Match.java walks values.size()).
        // Static first-accepting binding null-propagates through the [1]
        // branch where pure takes the empty branch — silent wrong value.
        // Emission: if(isNotEmpty(input), <[1] branch>, <empty branch>).
        TypedSpec runtimeDispatch = optionalRuntimeDispatch(
                t, input, extra, branches(params.get(1), env), env);
        if (runtimeDispatch != null) {
            return runtimeDispatch;
        }

        // RUNTIME dispatch guard: if any branch's declared type is a
        // STRICT SUBTYPE of the input's static type, the first-accepting
        // static rule would silently take a wider arm where real pure
        // (Match.java walks the runtime value) takes the narrow one —
        // keep ALL branches in a TypedMatchRuntime for the host channel
        // (SQL lowering has no runtime type dispatch and walls loudly).
        // WORLD_MAP §4: an arm collection with a non-literal PREFIX
        // (extension-contributed arms) is ALWAYS the runtime form — the
        // unroll folds the prefix to [] before the spelled arms dispatch
        Optional<TypedSpec> dynamicArms = dynamicArmsPrefix(params.get(1), env)
                .map(p -> t.synth(p, env));
        TypedSpec runtimeTyped = runtimeMatch(
                t, input, extra, branches(params.get(1), env), env, dynamicArms);
        if (runtimeTyped != null) {
            return runtimeTyped;
        }
        // EVERY branch types (real pure compiles all branches; match<T|m>
        // binds T across every func's return — the DECLARED LUB the
        // deactivate reflection lane reads); the FIRST accepting branch
        // is still the emission (first-match-wins, unchanged).
        TypedMatch selected = null;
        Type lub = null;
        Multiplicity lubMult = null;
        for (LambdaFunction branch : branches(params.get(1), env)) {
            if (branch.parameters().isEmpty() || branch.parameters().size() > 2) {
                throw new TypeInferenceException(
                        "a match branch must be a one- or two-parameter lambda");
            }
            if (branch.parameters().size() == 2 && extra.isEmpty()) {
                throw new TypeInferenceException("a two-parameter match branch needs an extra argument");
            }
            Variable param = branch.parameters().get(0);
            if (param.type() == null) {
                throw new TypeInferenceException(
                        "match branch parameter '" + param.name() + "' needs a declared type (t:Type[m]|…)");
            }
            Type branchType = t.namedType(param.type());
            // The body sees the parameter at the branch's DECLARED (narrowed) type — that
            // is the point of match — at the branch's declared multiplicity (or the input's).
            Multiplicity bound = param.multiplicity() != null
                    ? Multiplicity.from(param.multiplicity()) : input.info().multiplicity();
            Env scope = env.with(param.name(), new ExprType(branchType, bound));
            Optional<String> extraParam = Optional.empty();
            if (branch.parameters().size() == 2) {
                Variable second = branch.parameters().get(1);
                ExprType extraBound = second.type() != null
                        ? new ExprType(t.namedType(second.type()),
                                second.multiplicity() != null
                                        ? Multiplicity.from(second.multiplicity())
                                        : extra.orElseThrow().info().multiplicity())
                        : extra.orElseThrow().info();
                scope = scope.with(second.name(), extraBound);
                extraParam = Optional.of(second.name());
            }
            TypedSpec body = t.synthBody(branch, scope);
            lub = lub == null ? body.info().type()
                    : t.kernel().commonSupertype(lub, body.info().type());
            lubMult = lubMult == null ? body.info().multiplicity()
                    : Multiplicity.union(lubMult, body.info().multiplicity());
            if (selected == null
                    && t.kernel().accepts(branchType, Type.withoutDatePrecision(input.info().type()))
                    && multAccepts(param, input.info().multiplicity())) {
                selected = new TypedMatch(input, param.name(), body, extraParam,
                        extraParam.isPresent() ? extra : Optional.empty(),
                        body.info(), null);
            }
        }
        if (selected == null) {
            // real pure compiles it and fails when the value arrives
            // ("Match failure", Match.java): the RAISE typed at the branches'
            // LUB — the spec's testMatch*Fail bodies; lowering emits fail()
            // a kind (W7, 2026-11-16): the value's type its operand, legend-pure's sentence the edge's
            var raise = t.model().findFunction(com.legend.builtin.Pure.Lite.TYPE_RAISE).stream().findFirst()
                    .orElseThrow(() -> new TypeInferenceException("typeRaise is not registered"));
            ExprType str = new ExprType(Type.Primitive.STRING, Multiplicity.Bounded.ONE);
            return new com.legend.compiler.spec.typed.TypedNativeCall(raise, List.of(
                    new com.legend.compiler.spec.typed.TypedCString(com.legend.sql.RaiseKind.MATCH_FAILURE.name(), str),
                    new com.legend.compiler.spec.typed.TypedCString(unmatched(input), str),
                    new com.legend.compiler.spec.typed.TypedCString("", str)),
                    new ExprType(java.util.Objects.requireNonNull(lub),
                            java.util.Objects.requireNonNull(lubMult)));
        }
        return new TypedMatch(selected.input(), selected.param(), selected.body(),
                selected.extraParam(), selected.extra(), selected.info(),
                new ExprType(java.util.Objects.requireNonNull(lub),
                        java.util.Objects.requireNonNull(lubMult)));
    }

    /** The value no branch takes, as legend-pure's {@code CompiledSupport.matchFailure} prints it: each literal its
     *  text and {@code " instanceOf "} its type's name, a collection's elements in {@code [..., ...]}; a value the
     *  program does not spell (computed) {@code <computed>}, as a value only the database held prints (S389; the BE
     *  audit 3's M4, 2026-11-21). */
    private static String unmatched(TypedSpec input) {
        // one value is printed bare, never in brackets: interpreted Match prints values.getFirst() where valueCount is
        // 1, and compiled Pure holds a one-value [42] as 42 (the BE audit 5's L3, 2026-11-21). A date literal still
        // prints <computed>: PureDate's text by its precision is not yet read (deferred, the BE record's section 7)
        if (input instanceof com.legend.compiler.spec.typed.TypedCollection c && c.elements().size() == 1) {
            return unmatched(c.elements().get(0));
        }
        if (input instanceof com.legend.compiler.spec.typed.TypedCollection c) {
            List<String> each = c.elements().stream().map(MatchChecker::spelled).toList();
            return each.contains(null) ? com.legend.error.ErrorKind.COMPUTED : "[" + String.join(", ", each) + "]";
        }
        String one = spelled(input);
        return one == null ? com.legend.error.ErrorKind.COMPUTED : one;
    }

    private static @com.legend.base.Nullable String spelled(TypedSpec v) {
        return switch (v) {
            case com.legend.compiler.spec.typed.TypedCInteger i -> i.value() + " instanceOf Integer";
            case com.legend.compiler.spec.typed.TypedCFloat f -> f.value() + " instanceOf Float";
            case com.legend.compiler.spec.typed.TypedCDecimal d -> d.value() + " instanceOf Decimal";
            case com.legend.compiler.spec.typed.TypedCString s -> s.value() + " instanceOf String";
            case com.legend.compiler.spec.typed.TypedCBoolean b -> b.value() + " instanceOf Boolean";
            case com.legend.compiler.spec.typed.TypedEnumValue e -> e.value() + " instanceOf "
                    + com.legend.protocol.Protocol.splitFqn(e.enumFqn())[1];
            default -> null;
        };
    }

    /** Build the runtime-dispatch node when static selection is unsound
     * (see caller comment); null when the static rule applies. */
    private static @com.legend.base.Nullable TypedSpec runtimeMatch(Typer t, TypedSpec input,
            Optional<TypedSpec> extra, List<LambdaFunction> branches, Env env,
            Optional<TypedSpec> dynamicArms) {
        Type inputType = Type.withoutDatePrecision(input.info().type());
        boolean narrows = false;
        boolean someAccepts = false;
        for (LambdaFunction branch : branches) {
            if (branch.parameters().isEmpty()
                    || branch.parameters().get(0).type() == null) {
                return null;   // malformed / untyped param: static path reports
            }
            Type bt = t.namedType(branch.parameters().get(0).type());
            if (t.kernel().accepts(inputType, bt)
                    && !t.kernel().accepts(bt, inputType)) {
                narrows = true;
            }
            someAccepts |= t.kernel().accepts(bt, inputType);
        }
        // a match NO branch accepts statically is real pure's runtime failure
        // (the spec's testMatch*Fail bodies) — NOT routed to the runtime form
        // here: UserCallInliner.liveArms rewrites every arm of a match with no
        // live arm, and nested matches make that exponential (batch 149 hang,
        // 9 minutes at 100% CPU in the DuckDB lane). Design row: a no-live-arm
        // match is a RAISE node in the inliner; then this arm can return the
        // runtime form. Until then the static path reports.
        if (!narrows && dynamicArms.isEmpty()) {
            return null;
        }
        List<com.legend.compiler.spec.typed.TypedMatchRuntime.Arm> arms =
                new java.util.ArrayList<>(branches.size());
        Type lub = null;
        Multiplicity lubMult = null;
        Optional<String> extraParam = Optional.empty();
        for (LambdaFunction branch : branches) {
            Variable param = branch.parameters().get(0);
            Type branchType = t.namedType(java.util.Objects.requireNonNull(
                    param.type(), "match branch parameter requires a type"));
            Multiplicity bound = param.multiplicity() != null
                    ? Multiplicity.from(param.multiplicity())
                    : input.info().multiplicity();
            Env scope = env.with(param.name(),
                    new ExprType(branchType, bound));
            if (branch.parameters().size() == 2) {
                if (extra.isEmpty()) {
                    throw new TypeInferenceException(
                            "a two-parameter match branch needs an extra argument");
                }
                Variable second = branch.parameters().get(1);
                scope = scope.with(second.name(), extra.get().info());
                extraParam = Optional.of(second.name());
            }
            TypedSpec body = t.synthBody(branch, scope);
            arms.add(new com.legend.compiler.spec.typed.TypedMatchRuntime.Arm(
                    typeFqnOf(branchType), param.name(), body));
            lub = lub == null ? body.info().type()
                    : t.kernel().commonSupertype(lub, body.info().type());
            lubMult = lubMult == null ? body.info().multiplicity()
                    : Multiplicity.union(lubMult, body.info().multiplicity());
        }
        return new com.legend.compiler.spec.typed.TypedMatchRuntime(
                input, arms, extraParam,
                extraParam.isPresent() ? extra : Optional.empty(),
                dynamicArms,
                new ExprType(
                        java.util.Objects.requireNonNull(lub,
                                "match() with no arms"),
                        java.util.Objects.requireNonNull(lubMult,
                                "match() with no arms")));
    }

    private static String typeFqnOf(Type t) {
        return switch (t) {
            case Type.ClassType c -> c.fqn();
            case Type.Primitive p -> p.qualifiedName();
            case Type.EnumType e -> e.fqn();
            case Type.GenericType g -> g.rawFqn();
            default -> throw new TypeInferenceException(
                    "match branch type has no runtime tag: " + t.typeName());
        };
    }


    /** The runtime-count dispatch emission for a {@code [0..1]} input over
     * multiplicity-discriminating branches; null when the static rule
     * applies (single accepting branch / not optional / mixed shapes). */
    private static @com.legend.base.Nullable TypedSpec optionalRuntimeDispatch(Typer t, TypedSpec input,
            Optional<TypedSpec> extra, List<LambdaFunction> branchList, Env env) {
        if (extra.isPresent()) {
            return null;
        }
        if (!(input.info().multiplicity() instanceof Multiplicity.Bounded ib)
                || ib.lower() != 0 || !Integer.valueOf(1).equals(ib.upper())) {
            return null;
        }
        LambdaFunction oneBranch = null;
        LambdaFunction emptyBranch = null;
        for (LambdaFunction branch : branchList) {
            if (branch.parameters().size() != 1) {
                return null;
            }
            Variable param = branch.parameters().get(0);
            if (param.type() == null) {
                return null;
            }
            Type branchType = t.namedType(param.type());
            if (!t.kernel().accepts(branchType, Type.withoutDatePrecision(input.info().type()))) {
                continue;
            }
            Multiplicity bm = param.multiplicity() == null ? null
                    : Multiplicity.from(param.multiplicity());
            boolean demandsOne = bm instanceof Multiplicity.Bounded bb
                    && bb.lower() == 1 && Integer.valueOf(1).equals(bb.upper());
            boolean acceptsEmpty = bm == null
                    || (bm instanceof Multiplicity.Bounded be && be.lower() == 0);
            if (oneBranch == null && demandsOne) {
                oneBranch = branch;
            } else if (oneBranch != null && emptyBranch == null && acceptsEmpty) {
                emptyBranch = branch;
                break;
            } else if (oneBranch == null) {
                // first accepting branch already tolerates empty — the
                // static rule is runtime-correct
                return null;
            }
        }
        if (oneBranch == null || emptyBranch == null) {
            return null;
        }
        TypedSpec thenArm = branchMatch(t, input, oneBranch, env,
                Multiplicity.Bounded.ONE);
        TypedSpec elseArm = branchMatch(t, input, emptyBranch, env, null);
        if (!thenArm.info().type().equals(elseArm.info().type())) {
            return null;   // mixed result types: keep the static rule
        }
        var one = t.model().findFunction(
                        "meta::pure::functions::collection::isNotEmpty").stream()
                .filter(f -> f.parameters().size() == 1)
                .findFirst().orElse(null);
        if (one == null) {
            return null;
        }
        var boolOne = new ExprType(Type.Primitive.BOOLEAN, Multiplicity.Bounded.ONE);
        TypedSpec cond = new com.legend.compiler.spec.typed.TypedNativeCall(
                one, List.of(input), boolOne);
        // AUDIT (docs/MULTIPLICITY_AUDIT_2026_08_20.md §1c) fix:
        // differing arm multiplicities UNION — the old hardcoded [0..1]
        // both lost the upper bound and falsely asserted emptiness
        // (arms [2] and [1] are [1..2], not [0..1]).
        Multiplicity outM = Multiplicity.union(
                thenArm.info().multiplicity(),
                elseArm.info().multiplicity());
        return new com.legend.compiler.spec.typed.TypedIf(cond, thenArm,
                Optional.of(elseArm),
                new ExprType(thenArm.info().type(), outM));
    }

    /** One branch typed as its own TypedMatch over the input ({@code
     * boundOverride} pins the param's multiplicity for the presence arm). */
    private static TypedSpec branchMatch(Typer t, TypedSpec input,
            LambdaFunction branch, Env env,
            @com.legend.base.Nullable Multiplicity boundOverride) {
        Variable param = branch.parameters().get(0);
        Type branchType = t.namedType(java.util.Objects.requireNonNull(
                param.type(), "match branch parameter requires a type"));
        Multiplicity bound = boundOverride != null ? boundOverride
                : param.multiplicity() != null
                        ? Multiplicity.from(param.multiplicity())
                        : input.info().multiplicity();
        Env scope = env.with(param.name(), new ExprType(branchType, bound));
        TypedSpec body = t.synthBody(branch, scope);
        return new TypedMatch(input, param.name(), body, Optional.empty(),
                Optional.empty(), body.info());
    }

    /** A many-valued input needs a branch whose declared multiplicity can hold it (engine rule). */
    private static boolean multAccepts(Variable param, Multiplicity inputMult) {
        if (!(inputMult instanceof Multiplicity.Bounded in) || in.upper() != null && in.upper() <= 1) {
            return true;   // to-one input: any branch multiplicity accepts
        }
        if (param.multiplicity() == null) {
            return true;
        }
        return Multiplicity.from(param.multiplicity()).isMany();
    }

    /** Branches: a collection of lambdas, one bare lambda, or a VARIABLE
     * let-bound to either (testMatchWithFunctionsAsParam: {@code let
     * lambdas = [...]; $x->match($lambdas)}) — the let is immutable and
     * referentially transparent, so the checker substitutes its SYNTAX
     * through the {@link Env#exprAlias} channel and types the branches
     * exactly as if written inline. */
    private static List<LambdaFunction> branches(ValueSpecification vs, Env env) {
        if (vs instanceof LambdaFunction lf) {
            return List.of(lf);
        }
        ValueSpecification spelled = spelledArmsOf(vs);
        if (spelled != null) {
            return branches(spelled, env);
        }
        if (vs instanceof PureCollection c && !c.values().isEmpty()
                && c.values().stream().allMatch(v -> v instanceof LambdaFunction)) {
            return c.values().stream().map(v -> (LambdaFunction) v).toList();
        }
        if (vs instanceof com.legend.protocol.spec.Variable v) {
            com.legend.protocol.spec.ValueSpecification bound =
                    env.exprAlias(v.name()).orElse(null);
            if (bound != null) {
                return branches(bound, env);
            }
        }
        throw new TypeInferenceException("match expects a collection of branch lambdas");
    }

    /** The call names a DECLARED native of that bare name (the spelling is
     * resolved through the bare-name rule or its own FQN, never compared to
     * a name the catalog does not declare). */
    private static boolean nativeNamed(AppliedFunction af, String bare) {
        String n = af.function();
        String simple = n.substring(n.lastIndexOf(':') + 1);
        return simple.equals(bare) && !com.legend.compiler.ResolvedNames.declaredNatives(af).isEmpty();
    }

    /** The spelled lambda collection inside the engine's
     * {@code <prefix>->concatenate([arms])->toOneMany()} idiom, or null. */
    private static @com.legend.base.Nullable ValueSpecification spelledArmsOf(ValueSpecification vs) {
        if (vs instanceof AppliedFunction af && af.parameters().size() == 1
                && nativeNamed(af, "toOneMany")) {
            return spelledArmsOf(af.parameters().get(0));
        }
        if (vs instanceof AppliedFunction af && af.parameters().size() == 2
                && com.legend.compiler.ResolvedNames.form(af).filter(f -> f == CoreFn.CONCATENATE).isPresent()
                && af.parameters().get(1) instanceof PureCollection c
                && !c.values().isEmpty()
                && c.values().stream().allMatch(v -> v instanceof LambdaFunction)) {
            return c;
        }
        return null;
    }

    /** The non-literal PREFIX of that idiom (the extension-contributed
     * arms), or empty for a wholly spelled arm collection. */
    private static Optional<ValueSpecification> dynamicArmsPrefix(ValueSpecification vs, Env env) {
        if (vs instanceof AppliedFunction af && af.parameters().size() == 1
                && nativeNamed(af, "toOneMany")) {
            return dynamicArmsPrefix(af.parameters().get(0), env);
        }
        if (vs instanceof AppliedFunction af && af.parameters().size() == 2
                && com.legend.compiler.ResolvedNames.form(af).filter(f -> f == CoreFn.CONCATENATE).isPresent()
                && spelledArmsOf(vs) != null) {
            return Optional.of(af.parameters().get(0));
        }
        if (vs instanceof com.legend.protocol.spec.Variable v) {
            return env.exprAlias(v.name()).flatMap(b -> dynamicArmsPrefix(b, env));
        }
        return Optional.empty();
    }
}
