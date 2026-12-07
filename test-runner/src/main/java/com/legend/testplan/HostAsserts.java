// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.testexecutionplan.Failure;

import com.legend.testexecutionplan.HostJudgment;
import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.Lets;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.TestPlan;
import com.legend.planner.LetPlanner;
import com.legend.planner.PlanAllocations;
import com.legend.planner.QueryDoor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * THE HOST JUDGE'S ASSERTS, PLANNED BEFORE THE PROGRAM IS (the test-is-the-product plan's M6, brief B3): each
 * statement-root assert of an assert program ({@code BodyClass.ASSERT_PROGRAM}) planned as the walk plans it --
 * classified ({@link AssertVerdicts#planHost}), its sides planned on the body's environment with the lets before it
 * ({@link HostSides#plan}) -- as one verdict step the test door places at the assert's turn, its judgment beside it
 * here, never in the plan. Planning sends nothing and counts no verdict's outcome (its census of the families and routes
 * it planned is planning's own measurement, which the run never reads); a body holding an assert of a shape the host
 * checks do not plan yet has none ({@link #plan} answers null) and stays on the walk.
 *
 * <p>Where the walk would raise at a statement's turn, the assert is planned as that raise at its turn, after the
 * asserts before it ran and reported (R14's planned raise, the walk's behaviour): a classification or a side's
 * planning that raises inside the arm, counted as the walk counts it ({@link AssertVerdicts.HostAssert#raising}); a
 * let's handle registration or the assert's frame environment that raises BEFORE the arm, counted by nothing
 * ({@link AssertVerdicts.HostAssert#raisingBeforeTheArm}; M6's audit, S1). A let whose registration raised and no
 * assert after it to raise at: the body fails at planning, as a moved body the test door refuses does (the plan's §9,
 * the M5 audit's S6).
 */
final class HostAsserts implements TestDoor.Asserts {

    /** One assert planned: its classification and judgment, its sides' plans (what shaping each needs), and its
     *  verdict step. */
    record Planned(AssertVerdicts.HostAssert assertion, HostSides.Planned sides, TestPlan.@Nullable Verdicts step,
            TestPlan.Verdicts.@Nullable Savepoint savepoint, int id, @Nullable TypedSpec oneRow) {

        Planned(AssertVerdicts.HostAssert assertion, HostSides.Planned sides, TestPlan.@Nullable Verdicts step,
                TestPlan.Verdicts.@Nullable Savepoint savepoint, int id) {
            this(assertion, sides, step, savepoint, id, null);
        }

        /** This written assert's sides read as one row (the split design): {@code row} the one statement. */
        Planned withOneRow(TypedSpec row) {
            return new Planned(assertion, sides, step, savepoint, id, row);
        }

        Planned(AssertVerdicts.HostAssert assertion, HostSides.Planned sides, TestPlan.Verdicts step) {
            this(assertion, sides, step, null, -1);
        }

        TestPlan.Verdict verdict() {
            return java.util.Objects.requireNonNull(step, "a written verdict's step").verdicts().get(0);
        }

        /** Whether its sides are statements of the body's program (piece 2's spike): its step made once they are
         *  planned ({@link HostAsserts#completed}). */
        boolean written() {
            return step == null;
        }
    }

    /** A branch planned (the asserts-as-plan-nodes program, step 4): its plan node, its condition as the host's
     *  planner planned it, each side's asserts as this planner planned them over the side's body, the branch's parts
     *  and the lets before it (the prefix both sides were planned over). */
    record Branched(TestPlan.@Nullable Branch node, TestPlan.@Nullable Side condition, HostAsserts then,
            HostAsserts otherwise,
            AssertBranch.Parts parts, List<TypedSpec> lets) {
        Branched {
            lets = List.copyOf(lets);
        }
    }

    /** The planned asserts by the statement's place in the body. */
    private final Map<Integer, Planned> byStatement;
    /** The branches planned, by the statement's place. */
    private final Map<Integer, Branched> branches;
    /** The stamp parameter minted for each frame let, by the let's place (M9c): the comment the let's eager run
     *  binds and the sides reading the frame's activities carry. */
    private final Map<Integer, String> frameStamps;

    /** The judge these asserts were planned for: the host's, or the database's (the assert-as-product spike,
     *  2026-12-07: each assert's judgment the product's answer to its condition, {@link ProductAnswers}). */
    private final TestPlan.Judge judge;

    private HostAsserts(Map<Integer, Planned> byStatement, Map<Integer, String> frameStamps,
            Map<Integer, Branched> branches, TestPlan.Judge judge) {
        this.judge = judge;
        this.byStatement = Collections.unmodifiableMap(new LinkedHashMap<>(byStatement));
        this.frameStamps = Collections.unmodifiableMap(new LinkedHashMap<>(frameStamps));
        this.branches = Collections.unmodifiableMap(new LinkedHashMap<>(branches));
        // (the plan-as-data design's step 5, 2026-11-08: no map by verdict -- the run reads a verdict's host facts
        // off the verdict, step 4b)
    }

    /**
     * {@code typed}'s asserts planned on {@code env} (the body's environment, as the walk makes it), each with the
     * lets before it as the walk holds them -- every let of an assert program the program rides ({@code VALUE}): its
     * handles registered, then the let on the prefix. Null where an assert is of a shape the host checks do not plan
     * yet: the walk runs the body. A frame let ({@code let r = execute(...)}, M9) is built as the walk builds it
     * ({@code BodyDriver.buildFrame}) without its eager run -- the program's check step runs it at the let -- and the
     * asserts after it splice their reads of it as the walk does.
     */
    static @Nullable HostAsserts plan(TypedQuery typed, String runtime, BodyDriver.ExecEnv env) {
        return plan(typed, runtime, env, false);
    }

    /** {@link #plan(TypedQuery, String, BodyDriver.ExecEnv)}; {@code systemRouted} where the body is SYSTEM-ROUTED
     *  (M10a): {@code env}'s session is then the graph's system database, the program's one target. (Its engine-text
     *  asserts' appeals, planned on the body's own environment: deleted with the old arm; an assert judged at the edge
     *  in such a body is refused by name, TestPlanner -- the one-seam program's build 1 and its audit, 2026-12-04.) */
    static @Nullable HostAsserts plan(TypedQuery typed, String runtime, BodyDriver.ExecEnv env, boolean systemRouted) {
        return plan(typed, runtime, env, systemRouted, TestPlan.Judge.HOST);
    }

    /** {@link #plan(TypedQuery, String, BodyDriver.ExecEnv, boolean)} for {@code judge}: the host's, or the
     *  database's -- each assert the product's own statement ({@link ProductAnswers}; the assert-as-product spike,
     *  2026-12-07: {@code DatabaseAsserts} and its verdict rows until then), an assert with no product form refused by
     *  name. */
    static @Nullable HostAsserts plan(TypedQuery typed, String runtime, BodyDriver.ExecEnv env, boolean systemRouted,
            TestPlan.Judge judge) {
        return plan(typed, runtime, env, systemRouted, List.of(), Map.of(), true, judge);
    }

    @Override
    public TestPlan.Judge judge() {
        return judge;
    }

    /** {@link #plan(TypedQuery, String, BodyDriver.ExecEnv, BodyDriver.ExecEnv)} over a body whose statements follow
     *  {@code lets} and {@code knownFrames} (a branch's side: the lets and frames before the branch, the outer body's,
     *  already planned there). */
    private static @Nullable HostAsserts plan(TypedQuery typed, String runtime, BodyDriver.ExecEnv env,
            boolean systemRouted, List<TypedSpec> lets,
            Map<String, BodyDriver.ExecFrame> knownFrames, boolean written, TestPlan.Judge judge) {
        SpecCompiler specs = typed.specs();
        QueryDoor.Scan scan = new QueryDoor.Scan(typed, runtime);
        List<TypedSpec> body = typed.body();
        List<TypedSpec> letPrefix = new ArrayList<>(lets);
        // the body's frames as the walk builds them (M9): a frame let's chain, not run here -- its eager run is the
        // program's check step at the let -- so an assert's side reading the frame is the walk's statement
        Map<String, BodyDriver.ExecFrame> frames = new LinkedHashMap<>(knownFrames);
        Map<Integer, Branched> branches = new LinkedHashMap<>();
        Map<com.legend.model.FunctionId, Boolean> effectMemo = new java.util.HashMap<>();
        Map<Integer, Planned> planned = new LinkedHashMap<>();
        Map<Integer, String> frameStamps = new LinkedHashMap<>();
        // a let whose handle registration raised: the walk raises it at the let's turn, after the asserts before it
        // ran and reported; the next assert raises it at its turn instead, the asserts after it never run (S1) --
        // where a frame or an effect stands between them the body stays on the walk (above)
        RuntimeException pendingLet = null;
        boolean raisedByAnAssert = false;
        for (int i = 0; i < body.size(); i++) {
            TypedSpec statement = body.get(i);
            boolean last = i == body.size() - 1;
            EnumSet<QueryDoor.TestOnly> kinds = scan.kinds(statement);
            if (pendingLet != null && (kinds.contains(QueryDoor.TestOnly.EFFECT)
                    || kinds.contains(QueryDoor.TestOnly.LET_EXECUTE))) {
                // the raise is the next assert's, and nothing between may send: a frame's eager run or an effect
                // here would be a step the program runs before that assert, where the walk raised at the let and
                // sent nothing (the M9c audit's F3) -- the walk runs the body
                return null;
            }
            if (statement instanceof TypedLet let && !last) {
                if (pendingLet == null) {
                    try {
                        java.util.function.Predicate<String> relationFrame =
                                n -> frames.containsKey(n) && frames.get(n).relationRooted();
                        LetPlanner.Kind kind = LetPlanner.kind(let, body, i, specs, effectMemo, relationFrame);
                        if (kind == LetPlanner.Kind.FRAME) {
                            // the frame's activity comment is the stamp of its eager run, the program's check step at
                            // the let: a parameter named here, adopted by the test door for that step (M9c)
                            String stamp = stampOfFrameLet(i);
                            frameStamps.put(i, stamp);
                            frames.put(let.name(), BodyDriver.plannedFrame(
                                    (com.legend.compiler.spec.typed.TypedNativeCall) LetPlanner.rhs(let), letPrefix,
                                    specs, env, stamp));
                        } else if (kind == LetPlanner.Kind.ALIAS) {
                            // an alias of a relation frame: the same frame under the let's name (the walk's rule)
                            frames.put(let.name(), java.util.Objects.requireNonNull(frames.get(
                                    java.util.Objects.requireNonNull(LetPlanner.aliasOf(let.value(), relationFrame)))));
                        } else if (kind == LetPlanner.Kind.STAGED_GRID) {
                            // a raw grid staged across a later effect: read from the table the test door stages it
                            // into at its turn (PlanMaker.stagedGridLet; the walk deletion, 2026-11-06)
                            letPrefix.add(com.legend.resolver.StagedRows.gridBoundTo(let.name(),
                                    com.legend.planner.PlanMaker.gridRead(
                                            com.legend.resolver.StagedRows.gridTable(let.name(), i), env.dialect()),
                                    (com.legend.compiler.spec.typed.TypedRawSqlRelation) LetPlanner.rhs(let),
                                    let.info()));
                        } else {
                            PlanAllocations.registerHandlesIn(let.name(), LetPlanner.rhs(let), letPrefix, specs,
                                    env.plan());
                            letPrefix.add(let);
                        }
                    } catch (RuntimeException e) {
                        // held for the next assert's turn only where upstream raises it there; any other error
                        // refuses the body here, as itself (the BE audit's finding 5, 2026-11-21: held, it was lost
                        // where an effect, a frame or a branch followed, the body refused in the generic words)
                        if (!com.legend.testexecutionplan.Failures.atItsTurn(e)) {
                            throw e;
                        }
                        pendingLet = e;
                    }
                }
                continue;
            }
            AssertBranch.Parts parts = AssertBranch.of(statement, last, scan, specs);
            if (parts != null) {
                // an assert under an if (step 4): a branch, each side's asserts planned as this body's are, over the
                // lets before it; a pending let's raise is the next assert's, which no side may be
                if (pendingLet != null || !frames.isEmpty()) {
                    // a side reading a frame: the database judge composes no frame into a side's statement yet, so
                    // neither judge plans the shape (refused by name, as the database judge refuses it)
                    return null;
                }
                Branched b = planBranch(typed, runtime, env, systemRouted, parts, letPrefix, frames, written, judge);
                if (b == null) {
                    return null;
                }
                branches.put(i, b);
                continue;
            }
            if (AssertErrorRoots.assertErrorRoot(statement, specs)) {
                // assertError (the walker-deletion program, 2026-11-03): its function's body the step's side, the
                // error it raises the answer
                TypedSpec bare = Lets.bare(statement);
                if (judge == TestPlan.Judge.DATABASE) {
                    // what an assertError's function raised is no value a product statement answers: its match is the
                    // host's alone (the assert-as-product spike, 2026-12-07)
                    throw ProductAnswers.refused("AssertError", AssertVerdicts.listenerName(bare));
                }
                Planned p = pendingLet != null
                        ? planned(AssertVerdicts.HostAssert.raisingBeforeTheArm(AssertVerdicts.listenerName(bare),
                                com.legend.testexecutionplan.Failures.planned(pendingLet, "HostAsserts.plan: a let's handle registration")),
                                HostSides.Planned.NONE, env)
                        : planAssertError(statement, bare, letPrefix, frames, specs, env, written);
                if (p == null) {
                    return null;
                }
                raisedByAnAssert |= pendingLet != null;
                planned.put(i, p);
                continue;
            }
            if (!kinds.equals(EnumSet.of(QueryDoor.TestOnly.ASSERT)) || statement instanceof TypedLet) {
                continue;
            }
            TypedSpec bare = Lets.bare(statement);
            Planned p;
            if (pendingLet != null) {
                p = planned(AssertVerdicts.HostAssert.raisingBeforeTheArm(AssertVerdicts.listenerName(bare),
                        com.legend.testexecutionplan.Failures.planned(pendingLet, "HostAsserts.plan: a let's handle registration")),
                        HostSides.Planned.NONE, env);
                raisedByAnAssert = true;
            } else {
                p = planAssert(statement, bare, letPrefix, frames, specs, env, env, written, judge);
                if (p == null) {
                    com.legend.diagnostics.Diagnostics.judgeDecline("host", AssertVerdicts.listenerName(bare),
                            "the host's arm planned none" + (systemRouted ? " (system-routed)" : ""));
                    return null;
                }
            }
            planned.put(i, p);
        }
        if (pendingLet != null && !raisedByAnAssert) {
            throw pendingLet;
        }
        return new HostAsserts(planned, frameStamps, branches, judge);
    }

    /** A branch statement planned: its condition a side (the lets before it), each side's statements a body of their
     *  own planned by this planner over the same lets and frames; null where a side holds an assert it does not plan.
     */
    private static @Nullable Branched planBranch(TypedQuery typed, String runtime, BodyDriver.ExecEnv env,
            boolean systemRouted, AssertBranch.Parts parts, List<TypedSpec> letPrefix,
            Map<String, BodyDriver.ExecFrame> frames, boolean written, TestPlan.Judge judge) {
        if (written && parts.then().stream().noneMatch(st -> st instanceof TypedLet)
                && parts.otherwise().stream().noneMatch(st -> st instanceof TypedLet)) {
            // THE BRANCH WRITTEN (the one-road spike, part 1, 2026-12-07): its condition and each side's asserts'
            // sides statements the product planner answers at the branch's turn, over the lets before it
            // (PlanMaker.answer, as a statement-root assert's written side); its node made then (branchNode)
            HostAsserts then = plan(AssertBranch.body(typed, parts.then()), runtime, env, systemRouted, letPrefix,
                    frames, true, judge);
            HostAsserts otherwise = then == null ? null
                    : plan(AssertBranch.body(typed, parts.otherwise()), runtime, env, systemRouted, letPrefix,
                            frames, true, judge);
            if (then == null || otherwise == null) {
                return null;
            }
            return new Branched(null, null, then, otherwise, parts, letPrefix);
        }
        if (judge == TestPlan.Judge.DATABASE) {
            // a side's asserts on the judge's road have no product statement (the assert-as-product spike, 2026-12-07)
            throw ProductAnswers.refused("branch side holding a let (an if whose side is not written)", "if");
        }
        if (written) {
            com.legend.diagnostics.Diagnostics.judgeDecline("host", "if", "a branch side holding a let: not written");
        }
        TestPlan.Side condition = JudgePlans.plannedSide(parts.condition(), letPrefix, typed.specs(), env, false,
                HostSides.Fold.NONE, null).side();
        HostAsserts then = plan(AssertBranch.body(typed, parts.then()), runtime, env, systemRouted, letPrefix, frames,
                false, judge);
        HostAsserts otherwise = then == null ? null
                : plan(AssertBranch.body(typed, parts.otherwise()), runtime, env, systemRouted, letPrefix, frames,
                        false, judge);
        if (then == null || otherwise == null) {
            return null;
        }
        TestPlan.Branch node = new TestPlan.Branch(condition, then.steps(parts.then().size()),
                otherwise.steps(parts.otherwise().size()));
        return new Branched(node, condition, then, otherwise, parts, letPrefix);
    }

    /** Whether the branch at {@code statement} is WRITTEN: its node made at its turn ({@link #branchNode}). */
    boolean writtenBranch(int statement) {
        Branched b = branches.get(statement);
        return b != null && b.node() == null;
    }

    /** The WRITTEN branch at {@code statement}'s node, each statement it reads answered by {@code reader} (the product
     *  planner's {@code PlanMaker.answer} at the branch's turn); null where the reader answered none (the program's
     *  probe). */
    TestPlan.@Nullable Branch branchNode(int statement,
            java.util.function.Function<TypedSpec, ExecutionPlan.@Nullable Node> reader) {
        Branched b = java.util.Objects.requireNonNull(branches.get(statement), "a branch at " + statement);
        boolean[] probing = {false};
        java.util.function.Function<TypedSpec, ExecutionPlan.@Nullable Node> r = side -> {
            ExecutionPlan.Node n = reader.apply(side);
            probing[0] |= n == null;
            return n;
        };
        ExecutionPlan.Node c = r.apply(b.parts().condition());
        List<TestPlan.TestStep> then = b.then().writtenSteps(b.parts().then().size(), r);
        List<TestPlan.TestStep> otherwise = b.otherwise().writtenSteps(b.parts().otherwise().size(), r);
        if (probing[0] || c == null) {
            return null;
        }
        return new TestPlan.Branch(JudgePlans.read(b.parts().condition(), c).side(), then, otherwise);
    }

    /** The steps of this (a written branch side's) body's {@code statements} statements, in order: a written assert's
     *  sides read by {@code r} and its step completed, a written branch made, any other step as planned. */
    private List<TestPlan.TestStep> writtenSteps(int statements,
            java.util.function.Function<TypedSpec, ExecutionPlan.@Nullable Node> r) {
        List<TestPlan.TestStep> out = new ArrayList<>();
        for (int i = 0; i < statements; i++) {
            if (writtenBranch(i)) {
                TestPlan.Branch n = branchNode(i, r);
                if (n != null) {
                    out.add(n);
                }
                continue;
            }
            Planned p = byStatement.get(i);
            if (p != null && p.written()) {
                TestPlan.TestStep step;
                try {
                    List<ExecutionPlan.Node> reads = new ArrayList<>();
                    boolean probe = false;
                    for (TypedSpec side : java.util.Objects.requireNonNull(written(i))) {
                        ExecutionPlan.Node n = r.apply(side);
                        probe |= n == null;
                        reads.add(n);
                    }
                    if (probe) {
                        continue;
                    }
                    step = completed(i, reads);
                } catch (com.legend.error.AssertFailed | com.legend.error.DataError
                        | com.legend.error.LegendCompileException e) {
                    // as TestKinds' written arm (F2): an error upstream raises when the side runs is its assert's
                    step = raisedAtItsTurn(i, e);
                }
                out.add(step);
                continue;
            }
            List<? extends TestPlan.TestStep> at = at(i);
            if (at == null) {
                throw new IllegalStateException("a written branch side's statement " + i + " planned no step");
            }
            out.addAll(at);
        }
        return out;
    }

    /** The steps of this body's {@code statements} statements, in order. */
    List<TestPlan.TestStep> steps(int statements) {
        List<TestPlan.TestStep> out = new ArrayList<>();
        for (int i = 0; i < statements; i++) {
            List<? extends TestPlan.TestStep> at = at(i);
            if (at == null) {
                throw new IllegalStateException("a branch side's statement " + i + " planned no step");
            }
            out.addAll(at);
        }
        return out;
    }

    /** The stamp parameter of the frame let at {@code statement}: the stamp prefix (the program's, so the test door
     *  adopts it and the runner binds it), then the let's place -- a name no program-minted stamp spells. */
    private static String stampOfFrameLet(int statement) {
        return com.legend.planner.ProgramFrames.STAMP + ".let" + statement;
    }

    /** {@code statement}, a statement-root assert ({@code bare} its call), planned over the lets before it: its arm on
     *  {@code env} (the environment its judgment's appeal closes over), its sides on {@code program} (the program's
     *  environment: a planned side names its target, the program's one); null where the host checks do not plan its
     *  shape, or a side reads a store on another session than the program's. The two are one environment but for an
     *  engine-text assert of a system-routed body (M10c item 10). */
    private static @Nullable Planned planAssert(TypedSpec statement, TypedSpec bare, List<TypedSpec> letPrefix,
            Map<String, BodyDriver.ExecFrame> frames, SpecCompiler specs, BodyDriver.ExecEnv env,
            BodyDriver.ExecEnv program, boolean written, TestPlan.Judge judge) {
        com.legend.executionplan.ExecutionPlan.Target target = program.target();
        // the lets before the assert, as they stood at its turn (its judgment reads them after the program ran)
        List<TypedSpec> before = new ArrayList<>(letPrefix);
        BodyDriver.ExecEnv at;
        AssertVerdicts.SpliceHook hook;
        try {
            at = BodyDriver.frameReplaceEnv(statement, frames, env, before, specs);
            // the hook on the body's environment, as the walk's (BodyCompiler hands it seg.env()): an inline frame it
            // builds takes no renames from the statement's frames (the M9c audit's F6)
            hook = BodyDriver.spliceHook(frames, before, specs, env)::apply;
        } catch (RuntimeException e) {
            // the frame environment raised: the walk raises it before the arm is entered (S1)
            return planned(AssertVerdicts.HostAssert.raisingBeforeTheArm(AssertVerdicts.listenerName(bare),
                    com.legend.testexecutionplan.Failures.planned(e, "HostAsserts.planAssert: the frame environment")), HostSides.Planned.NONE, env);
        }
        AssertVerdicts.HostAssert assertion;
        try {
            assertion = AssertVerdicts.planHost(bare, before, specs, at, hook);
        } catch (RuntimeException e) {
            // the classification raised before any family was named: raised at the assert's turn, counted as the
            // walk counts it (entered, raised)
            assertion = AssertVerdicts.HostAssert.raising(AssertVerdicts.listenerName(bare), null,
                    com.legend.testexecutionplan.Failures.planned(e, "HostAsserts.planAssert: the arm's classification"));
        }
        com.legend.builtin.NativeFn.Verdict declined = assertion != null ? null : com.legend.builtin.NativeFn.Verdict
                .of(com.legend.compiler.spec.typed.Calls.calleeIdOf(bare)).orElse(null);
        if (assertion == null && (declined == com.legend.builtin.NativeFn.Verdict.ASSERT_IS
                || declined == com.legend.builtin.NativeFn.Verdict.ASSERT_INSTANCE_OF)) {
            // assertIs / assertInstanceOf whose arm declines (no element identity, a computed type): refused by name
            // (census F7, 2026-12-06; AGENTS.md invariant 4). Until then the generic path lowered the assert as a
            // statement expected to raise (2026-11-04, the core program), and a lowering that did not raise left the
            // body to whatever came next
            return planned(AssertVerdicts.HostAssert.raising(AssertVerdicts.listenerName(bare), null,
                    com.legend.testexecutionplan.Failures.planned(new com.legend.error.NotImplementedException(
                            "the host judge plans no " + declined + " whose arm declines (no element identity, or a"
                                    + " type the body computes): refused by name"),
                            "HostAsserts.planAssert: an assert no arm plans")),
                    HostSides.Planned.NONE, env);
        }
        if (assertion == null) {
            return null;
        }
        if (judge == TestPlan.Judge.DATABASE) {
            // the database judge: the assert's judgment the product's answer to the condition it means, refused by name
            // where it has no product form (the assert-as-product spike, 2026-12-07)
            assertion = ProductAnswers.answered(assertion, specs);
        }
        HostSides.Planned sides;
        try {
            BodyDriver.ExecEnv sidesAt = program == env ? at
                    : BodyDriver.frameReplaceEnv(statement, frames, program, before, specs);
            HostSides.PlannedCheck pc = HostSides.planChecked(assertion.name(), assertion.check(), before, specs,
                    sidesAt, written);
            sides = pc.planned();
            if (judge == TestPlan.Judge.DATABASE
                    && HostJudgment.core(pc.check().judgment()) instanceof HostJudgment.Answered
                    && !conditionWritten(pc.check(), sides)) {
                // the condition is no statement of the body's program: it would be a side the judge's own road plans
                throw ProductAnswers.refused("condition the product does not answer as a statement of the body",
                        assertion.listenerName());
            }
            if (pc.check() != assertion.check()) {
                // a caller's message the planner cannot plan: raised where the assert fails (HostSides.planChecked)
                assertion = new AssertVerdicts.HostAssert(assertion.listenerName(), assertion.family(),
                        assertion.wantEqual(), pc.check(), assertion.beforeTheArm());
            }
        } catch (RuntimeException e) {
            // a side's planning raised: raised at the assert's turn, once its family is counted (the walk plans the
            // sides there, after the asserts before it ran)
            assertion = AssertVerdicts.HostAssert.raising(assertion.listenerName(), assertion.family(),
                    com.legend.testexecutionplan.Failures.planned(e, "HostAsserts.planAssert: a side's planning"));
            sides = HostSides.Planned.NONE;
        }
        if (sides.on() != null && !sides.on().equals(target)
                && !(sides.on().database() instanceof com.legend.executionplan.ExecutionPlan.Database.System)) {
            // a side the walk's planner routed to another session than the body's (the system database's: a lineage
            // scan's rows join the metamodel tables, an element's row) -- the walk runs the group there; a moved
            // body's program has ONE target (the body's session, or the system database's when the body is
            // system-routed, M10a), so a body mixing the two stays on the walk, decided by the planned route before
            // any run (M9d)
            return null;
        }
        Planned p = planned(assertion, sides, env);
        return judge == TestPlan.Judge.HOST ? oneRow(p, specs) : p;
    }

    /** SPIKE (the split design, 2026-12-07): the host judge's WRITTEN sides of {@code p}, two or more and none a
     *  relation, read as ONE ROW of the product's answer ({@code AssertConditions.sidesAsOneRow}); any other as it is. */
    private static Planned oneRow(Planned p, SpecCompiler specs) {
        if (!p.written()) {
            return p;
        }
        List<TypedSpec> roots = new ArrayList<>();
        for (JudgePlans.PlannedSide side : p.sides().sides()) {
            if (side.kind() == JudgePlans.Kind.WRITTEN) {
                TypedSpec root = java.util.Objects.requireNonNull(side.root(), "a written side's statement");
                if (root instanceof com.legend.compiler.spec.typed.TypedPrinted
                        || com.legend.compiler.element.type.Type.isRelation(root.info().type())) {
                    return p;
                }
                roots.add(root);
            }
        }
        if (roots.size() < 2) {
            return p;
        }
        try {
            return p.withOneRow(com.legend.compiler.spec.AssertConditions.sidesAsOneRow(roots,
                    com.legend.parser.SpecParser.parse(com.legend.compiler.spec.AssertConditions.oneRowText(
                            roots.size()), com.legend.parser.GrammarLevel.LEGEND_LITE), specs));
        } catch (RuntimeException e) {
            // the one row the type-checker does not type: the sides keep their own reads
            com.legend.diagnostics.Diagnostics.judgeDecline("host", p.assertion().listenerName(),
                    "one row not typed: " + e.getMessage());
            return p;
        }
    }

    /**
     * {@code statement}, an {@code assertError(f, expected[, line, column])} root ({@code bare} its call), planned: f's
     * lets after the body's lets before it, f's last statement its one side (never folded: the database evaluates it,
     * so its raise carries its position, as the walk's arm runs it), the judgment the arm's
     * ({@link HostJudgment.AssertError}). An error f raises while it is planned -- a deferred guard's, the arm's catch --
     * is the judgment's own; a shape the arm refuses, and an error no arm takes (a wall), raise at the assert's turn, as
     * the walk's arm raises them. The side is the one statement whose failure the program survives: its step carries
     * the dialect's savepoint, which the runner sends only inside a transaction (F11), so the expected error leaves the
     * transaction live for the steps after it. A database that aborts the transaction and has no savepoint (DuckDB,
     * as F11's rung) fails the steps after it loudly -- a named limit: a program that writes a store and then expects
     * an error. Null where f holds a statement before its last that is no let, or its side is on a session the body
     * cannot reach: the walk.
     */
    static @Nullable Planned planAssertError(TypedSpec statement, TypedSpec bare, List<TypedSpec> letPrefix,
            Map<String, BodyDriver.ExecFrame> frames, SpecCompiler specs, BodyDriver.ExecEnv env) {
        return planAssertError(statement, bare, letPrefix, frames, specs, env, false);
    }

    /** {@link #planAssertError}; {@code written}: an inner assert's sides are WRITTEN into the body's program, as a
     *  statement-root assert's are (the one-road spike, part 1, 2026-12-07: until then never written). */
    static @Nullable Planned planAssertError(TypedSpec statement, TypedSpec bare, List<TypedSpec> letPrefix,
            Map<String, BodyDriver.ExecFrame> frames, SpecCompiler specs, BodyDriver.ExecEnv env, boolean written) {
        String name = AssertVerdicts.listenerName(bare);
        if (!(bare instanceof com.legend.compiler.spec.typed.TypedNativeCall ae)) {
            return null;
        }
        TestPlan.Verdicts.@Nullable Savepoint savepoint = savepointOf(env);
        AssertErrorNative.Args args;
        try {
            args = AssertErrorNative.args(ae, letPrefix);
        } catch (com.legend.error.NotImplementedException e) {
            // a shape the arm refuses: no error upstream raises at run, so Failures.planned refuses the body at
            // planning (D, 2026-11-21; the BE audit 2's nit 2: until then this said it was raised at the assert's turn)
            return planned(AssertVerdicts.HostAssert.raising(name, null,
                    com.legend.testexecutionplan.Failures.planned(e, "HostAsserts.planAssertError: a shape the arm refuses")), HostSides.Planned.NONE, env);
        }
        com.legend.compiler.spec.typed.TypedSpec inner = AssertErrorRoots.innerAssert(ae, specs);
        if (inner != null) {
            // f IS one assert (the asserts-as-plan-nodes program, 2026-11-04): planned as any assert, its sides the
            // step's; its failure is the error assertError matches (com.legend.testexec.AssertErrorRuns.judge)
            Planned p = planAssert(inner, inner, letPrefix, frames, specs, env, env, written,
                    TestPlan.Judge.HOST);   // (the database judge refuses an assertError before it is planned)
            if (p == null) {
                return null;
            }
            AssertVerdicts.HostAssert assertion = new AssertVerdicts.HostAssert(name, null, true,
                    new HostSides.Check(p.assertion().check().asks(), new HostJudgment.AssertError(args.expected(),
                            args.line(), args.column(), null, AssertVerdicts.part(p.assertion()))));
            return planned(assertion, p.sides(), savepoint, env);
        }
        List<TypedSpec> body = args.f().body();
        if (body.isEmpty()) {
            return null;
        }
        // f's WHOLE body is the sub-plan (ruling N3): Pure runs each of f's lets at its turn, so a let that does work
        // is read as a side in f's order, before the last statement -- the first error any of them raises is the
        // answer; a let that does no work cannot raise (LetPlanner.doesNoWork). A read let is spliced where it is read
        // as well (S129).
        List<TypedSpec> before = new ArrayList<>(letPrefix);
        List<TypedSpec> working = new ArrayList<>();
        for (TypedSpec st : body.subList(0, body.size() - 1)) {
            if (!(st instanceof TypedLet let)) {
                return null;
            }
            TypedSpec rhs = LetPlanner.rhs(let);
            if (rhs instanceof com.legend.compiler.spec.typed.TypedNativeCall nc
                    && (com.legend.builtin.NativeFn.Handle.runsAFrame(nc.callee().id())
                            || com.legend.builtin.Pure.Lite.STAGE.equals(nc.callee().qualifiedName()))) {
                // a frame or a staged let inside f: not a side; the walk's (the door names it)
                return null;
            }
            if (!LetPlanner.doesNoWork(let.value(), before, env.ctx())) {
                working.add(let.value());
            }
            before.add(st);
        }
        working.add(Lets.bare(body.get(body.size() - 1)));
        BodyDriver.ExecEnv at;
        AssertVerdicts.SpliceHook hook;
        try {
            at = BodyDriver.frameReplaceEnv(statement, frames, env, before, specs);
            hook = BodyDriver.spliceHook(frames, before, specs, env)::apply;
        } catch (RuntimeException e) {
            return planned(AssertVerdicts.HostAssert.raisingBeforeTheArm(name,
                    com.legend.testexecutionplan.Failures.planned(e, "HostAsserts.planAssertError: the frame environment")), HostSides.Planned.NONE, env);
        }
        List<HostSides.Ask> asks = new ArrayList<>(working.size());
        for (TypedSpec side : working) {
            asks.add(new HostSides.Ask(side, false, HostSides.Fold.NONE, hook));
        }
        HostSides.Planned sides;
        com.legend.testexecutionplan.@Nullable Failure caught = null;
        try {
            sides = HostSides.plan(name, asks, before, specs, at);
        } catch (RuntimeException e) {
            caught = AssertErrorNative.caught(e, "HostAsserts.planAssertError: f's sides");
            if (caught == null) {
                // no error the arm takes (a wall): planned at the assert's turn only if upstream raises it at run, else
                // the body is refused at planning (D, 2026-11-21, as above)
                return planned(AssertVerdicts.HostAssert.raising(name, null,
                        com.legend.testexecutionplan.Failures.planned(e, "HostAsserts.planAssertError: a wall f's sides raised")), HostSides.Planned.NONE,
                        env);
            }
            sides = HostSides.Planned.NONE;
        }
        if (sides.on() != null && !sides.on().equals(env.target())
                && !(sides.on().database() instanceof com.legend.executionplan.ExecutionPlan.Database.System)) {
            return null;
        }
        AssertVerdicts.HostAssert assertion = new AssertVerdicts.HostAssert(name, null, true,
                new HostSides.Check(caught == null ? asks : List.of(),
                        new HostJudgment.AssertError(args.expected(), args.line(), args.column(), caught)));
        return planned(assertion, sides, savepoint, env);
    }

    /** Whether the database judge's condition -- its check's last side before a caller's message -- is a WRITTEN
     *  statement of the body's program (the assert-as-product spike, 2026-12-07). */
    private static boolean conditionWritten(HostSides.Check check, HostSides.Planned sides) {
        int at = (check.judgment() instanceof HostJudgment.Messaged m ? m.innerSides() : check.asks().size()) - 1;
        return at >= 0 && at < sides.sides().size() && sides.sides().get(at).kind() == JudgePlans.Kind.WRITTEN;
    }

    /** The dialect's savepoint texts for a statement whose failure the program survives, or null where it has none. */
    private static TestPlan.Verdicts.@Nullable Savepoint savepointOf(BodyDriver.ExecEnv env) {
        com.legend.sql.dialect.SqlDialect.Savepoint s = env.dialect().failureSavepoint();
        return s == null ? null : new TestPlan.Verdicts.Savepoint(s.set(), s.rollbackTo(), s.release());
    }

    /** {@code assertion}'s verdict step over {@code sides}' base: one verdict, its wrapper none (the host judges). */
    private static Planned planned(AssertVerdicts.HostAssert assertion, HostSides.Planned sides, BodyDriver.ExecEnv env) {
        return planned(assertion, sides, null, env);
    }

    /** {@code env}: the body's environment -- the rules its verdicts are judged by, and its verdict ids. */
    private static Planned planned(AssertVerdicts.HostAssert assertion, HostSides.Planned sides,
            TestPlan.Verdicts.@Nullable Savepoint savepoint, BodyDriver.ExecEnv env) {
        if (sides.sides().stream().anyMatch(p -> p.kind() == JudgePlans.Kind.WRITTEN)) {
            // its sides are statements of the body's program (piece 2's spike): its step is made once the product
            // planner has planned them, its id taken in the body's order now
            return new Planned(assertion, sides, null, savepoint, env.verdictIds().next());
        }
        List<com.legend.testexecutionplan.SideShape> shapes = new java.util.ArrayList<>(sides.sides().size());
        for (JudgePlans.PlannedSide p : sides.sides()) {
            shapes.add(JudgePlans.shapeOf(p));
        }
        return new Planned(assertion, sides, verdicts(assertion, sides.base(), shapes, savepoint,
                env.verdictIds().next()));
    }

    /** The WRITTEN sides of the assert planned at {@code statement}, in order: the statements the body's program
     *  holds in its place (piece 2's spike); null where it holds its own step. */
    @Nullable List<TypedSpec> written(int statement) {
        Planned p = byStatement.get(statement);
        if (p == null || !p.written()) {
            return null;
        }
        if (p.oneRow() != null) {
            return List.of(p.oneRow());
        }
        List<TypedSpec> out = new ArrayList<>();
        for (JudgePlans.PlannedSide side : p.sides().sides()) {
            if (side.kind() == JudgePlans.Kind.WRITTEN) {
                TypedSpec root = java.util.Objects.requireNonNull(side.root(), "a written side's statement");
                // a door's print: its operand is the statement, the print the side's record (the print rule)
                out.add(root instanceof com.legend.compiler.spec.typed.TypedPrinted printed ? printed.operand() : root);
            }
        }
        return out;
    }

    /** {@code typed}, the body these asserts were planned over, as the test planner WRITES it for the product planner
     *  (piece 2's spike): each assert whose sides are written replaced by those sides, each a statement whose answer
     *  its verdict step reads. */
    TestDoor.Written write(TypedQuery typed) {
        List<TypedSpec> body = typed.body();
        List<TypedSpec> out = new ArrayList<>();
        List<Integer> originalOf = new ArrayList<>();
        List<Integer> assertOf = new ArrayList<>();
        for (int i = 0; i < body.size(); i++) {
            List<TypedSpec> sides = written(i);
            if (sides == null) {
                out.add(body.get(i));
                originalOf.add(i);
                assertOf.add(-1);
            } else {
                for (TypedSpec side : sides) {
                    out.add(side);
                    originalOf.add(-1);
                    assertOf.add(i);
                }
            }
        }
        int last = body.size() - 1;
        Planned lastPlanned = byStatement.get(last);
        boolean answersLastVerdict = lastPlanned != null && lastPlanned.written() || at(last) != null
                || writtenBranch(last);
        return new TestDoor.Written(typed.withBody(out), originalOf, assertOf, answersLastVerdict, this);
    }

    /** The verdict step of the assert at {@code statement}, its written sides read from {@code reads} (the program's
     *  typed reads of them, in order). */
    TestPlan.TestStep completed(int statement, List<ExecutionPlan.Node> reads) {
        Planned p = java.util.Objects.requireNonNull(byStatement.get(statement), "an assert written at " + statement);
        List<TestPlan.Side> base = new ArrayList<>();
        List<com.legend.testexecutionplan.SideShape> shapes = new ArrayList<>();
        int r = 0;
        int cell = 0;
        ExecutionPlan.@Nullable TdsResult row = p.oneRow() == null ? null : (ExecutionPlan.TdsResult) reads.get(0);
        for (JudgePlans.PlannedSide side : p.sides().sides()) {
            if (side.kind() == JudgePlans.Kind.WRITTEN && row != null) {
                // one column of the one row (column 0 is the row's own): read as the side's own read is shaped
                int column = 1 + cell++;
                ExecutionPlan.Column c = row.columns().get(column);
                ExecutionPlan.Column shaped = new ExecutionPlan.Column("value", c.type(), c.multiplicity(), c.slot(),
                        c.store(), c.precision(), c.decimal());
                JudgePlans.Read read = JudgePlans.read(java.util.Objects.requireNonNull(side.root()),
                        new ExecutionPlan.TdsResult(ExecutionPlan.TdsResult.Shape.VALUE, List.of(shaped), row.sql()));
                base.add(new TestPlan.Side.Cell(row, column, shaped));
                shapes.add(read.shape());
                if (cell == 1) {
                    r = 1;
                }
            } else if (side.kind() == JudgePlans.Kind.WRITTEN) {
                JudgePlans.Read read = JudgePlans.read(java.util.Objects.requireNonNull(side.root()), reads.get(r++));
                base.add(read.side());
                shapes.add(read.shape());
            } else {
                base.add(side.side());
                shapes.add(JudgePlans.shapeOf(side));
            }
        }
        if (r != reads.size()) {
            throw new IllegalStateException("an assert written as " + r + " statements read " + reads.size());
        }
        TestPlan.Verdicts step = verdicts(p.assertion(), base, shapes, p.savepoint(), p.id());
        return judge == TestPlan.Judge.DATABASE ? conditionFirst(step) : step;
    }

    /**
     * THE DATABASE JUDGE'S CONDITION READ FIRST (the split design, the assert-as-product spike, 2026-12-07): an assert
     * the product answers ({@link HostJudgment.Answered}) as a planned branch -- exec's exception (b) -- on its condition
     * statement: the side the condition takes where the assert holds judges it held at planning's word, reading nothing
     * more; the other side is the verdict over its values and its condition, so the values are read only where the
     * assert fails. A condition the program wrote as a constant, or a step of any other judgment, as it is.
     */
    private static TestPlan.TestStep conditionFirst(TestPlan.Verdicts step) {
        TestPlan.Verdict v = step.verdicts().get(0);
        if (v.host() == null || !(HostJudgment.core(v.host().judgment()) instanceof HostJudgment.Answered a)) {
            return step;
        }
        int at = (v.host().judgment() instanceof HostJudgment.Messaged m ? m.innerSides() : v.base().size()) - 1;
        TestPlan.Side condition = v.base().get(at);
        if (condition instanceof TestPlan.Side.Constant) {
            return step;
        }
        TestPlan.Verdict held = new TestPlan.Verdict(v.id(), v.name(), v.arm(), List.of(), null).withHost(
                new TestPlan.Host(v.host().assertion(), new HostJudgment.Decided(true, null), List.of()));
        TestPlan.Verdicts heldStep = new TestPlan.Verdicts(List.of(held), step.savepoint());
        boolean want = a.report().want();
        return new TestPlan.Branch(condition, want ? List.of(heldStep) : List.of(step),
                want ? List.of(step) : List.of(heldStep));
    }

    /** The verdict step of the WRITTEN assert at {@code statement} whose side's planning raised {@code e}, an error
     *  upstream raises when the side runs ({@code Failures.atItsTurn}): the assert raises it at its turn, as the judge's
     *  road plans a side that fails to plan (HostSides.planChecked's catch, F2 of the design). Any other error is the
     *  body's refusal at planning, thrown here. */
    TestPlan.Verdicts raisedAtItsTurn(int statement, RuntimeException e) {
        Planned p = java.util.Objects.requireNonNull(byStatement.get(statement), "an assert written at " + statement);
        com.legend.testexecutionplan.Failure failure = com.legend.testexecutionplan.Failures.planned(e,
                "HostAsserts.raisedAtItsTurn: a written side's planning");
        if (p.assertion().check().judgment() instanceof HostJudgment.AssertError ae && ae.inner() != null) {
            // an assertError's inner assert whose written side raised at planning: f raised it, the assertError's
            // match judges it, as the judge's road plans an inner side that fails to plan (planAssert's catch)
            AssertVerdicts.HostAssert innerRaising = AssertVerdicts.HostAssert.raising(
                    ae.inner().assertion().listenerName(), ae.inner().assertion().family(), failure);
            AssertVerdicts.HostAssert wrapped = new AssertVerdicts.HostAssert(p.assertion().listenerName(), null, true,
                    new HostSides.Check(List.of(), new HostJudgment.AssertError(ae.expected(), ae.line(),
                            ae.column(), null, AssertVerdicts.part(innerRaising))));
            return verdicts(wrapped, List.of(), List.of(), p.savepoint(), p.id());
        }
        AssertVerdicts.HostAssert raising = AssertVerdicts.HostAssert.raising(p.assertion().listenerName(),
                p.assertion().family(), failure);
        return verdicts(raising, List.of(), List.of(), p.savepoint(), p.id());
    }

    /** {@code assertion}'s verdict step over {@code base}, each side shaped by {@code shapes}. */
    private static TestPlan.Verdicts verdicts(AssertVerdicts.HostAssert assertion, List<TestPlan.Side> base,
            List<com.legend.testexecutionplan.SideShape> shapes, TestPlan.Verdicts.@Nullable Savepoint savepoint,
            int id) {
        // a caller's message, the check's last side (HostJudge.messaged), is the verdict's MESSAGE: the runner never
        // reads it on its own, the judge asks for it only where the assert fails (upstream evaluates it only there)
        TestPlan.Side message = null;
        if (assertion.check().judgment() instanceof HostJudgment.Messaged m && m.unplanned() == null
                && base.size() == m.innerSides() + 1) {
            message = base.get(m.innerSides());
            base = base.subList(0, m.innerSides());
        }
        HostJudgment judgment = assertion.check().judgment();
        if (judgment instanceof HostJudgment.Unrolled u) {
            // each unrolled element's caller's message that reads leaves the base for its own part: read only where
            // THAT element fails, as upstream evaluates it (item 3's S4 step 3, the user's decision 4, 2026-11-22)
            List<TestPlan.Side> b = new java.util.ArrayList<>();
            List<com.legend.testexecutionplan.SideShape> sh = new java.util.ArrayList<>();
            List<HostJudgment.Part> parts = new java.util.ArrayList<>(u.parts().size());
            int at = 0;
            for (HostJudgment.Part part : u.parts()) {
                int n = part.asks();
                boolean lazy = part.judgment() instanceof HostJudgment.Messaged m && m.unplanned() == null
                        && n == m.innerSides() + 1;
                int kept = lazy ? n - 1 : n;
                b.addAll(base.subList(at, at + kept));
                sh.addAll(shapes.subList(at, at + kept));
                parts.add(lazy ? new HostJudgment.Part(part.assertion(), part.judgment(), kept, base.get(at + kept),
                        shapes.get(at + kept)) : part);
                at += n;
            }
            base = b;
            shapes = sh;
            judgment = new HostJudgment.Unrolled(parts);
        }
        TestPlan.Verdict verdict = new TestPlan.Verdict(id, assertion.listenerName(),
                assertion.name(), base, message).withHost(new TestPlan.Host(AssertVerdicts.assertionOf(assertion),
                judgment, shapes));
        return new TestPlan.Verdicts(List.of(verdict), savepoint);
    }

    @Override
    public @Nullable List<? extends TestPlan.TestStep> at(int statement) {
        Branched b = branches.get(statement);
        if (b != null) {
            // a written branch's node is made at its turn (TestKinds asks branchNode first)
            return b.node() == null ? null : List.of(b.node());
        }
        Planned p = byStatement.get(statement);
        return p == null || p.written() ? null : List.of(p.step());
    }

    /** The branch planned at {@code statement}, or null. */
    @Nullable Branched branch(int statement) {
        return branches.get(statement);
    }

    /** The assert planned at {@code statement}, or null (no statement-root assert there). */
    @Nullable Planned planned(int statement) {
        return byStatement.get(statement);
    }

    @Override
    public @Nullable String frameStamp(int statement) {
        return frameStamps.get(statement);
    }

}
