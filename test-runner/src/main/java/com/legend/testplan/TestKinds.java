// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.TypedQuery;
import com.legend.builtin.NativeFn;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.StatementEffects;
import com.legend.compiler.spec.UserCallInliner;
import com.legend.compiler.spec.typed.Literals;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedMap;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.NotImplementedException;
import com.legend.executionplan.ExecutionPlan;
import com.legend.planner.BodyPlanner;
import com.legend.planner.FramePlanner;
import com.legend.planner.LetPlanner;
import com.legend.planner.PlanAllocations;
import com.legend.planner.PlanEnv;
import com.legend.planner.Prepared;
import com.legend.planner.ProductStatements;
import com.legend.planner.ProgramFrames;
import com.legend.planner.ProgramKinds;
import com.legend.planner.ProgramState;
import com.legend.testexecutionplan.TestPlan;
import com.legend.planner.QueryDoor;
import com.legend.setup.CsvSeed;
import com.legend.sql.RawSql;
import com.legend.sql.dialect.SqlDialect;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A TEST'S KINDS ON THE PROGRAM ROAD (the test-is-the-product plan's M3, brief B12): the statements of a test's program
 * that hold a kind the query door refuses ({@link QueryDoor.TestOnly}, found by the door's own scan), planned by this
 * library. Each kind is planned from the sub-step its brief names; until then it is refused by name, the step that
 * plans it said: the eager run at M3f, asserts from M6 (a statement-root assert as the verdict step its judge planned,
 * {@link TestDoor.Asserts}), assertError at M9 (T10). Seeds (M3e) are
 * planned before every statement whose sources name test data ({@link #seed}).
 *
 * <p><b>Effects (M3d; R11, D34, R7 decision 14).</b> A database effect's statements are written by
 * {@link EffectPlanner} from its String arguments, each a literal folded ({@code Literals.fold}, the walk's own fold; a
 * computed one is refused by name: lite has no text holes, the user's ruling of 2026-11-04). Consecutive effect statements are ONE script, as the walk's
 * segment rule makes them (any other statement closes it): an {@link ExecutionPlan.Effect} whose script holds the
 * statements, their dialect's bracket and abort, and whose text is the statements joined bare (the walk's
 * {@code sendScript}). An effect let binds what only connection reads may read (the walk's guard). An effect as the
 * program's last statement answers as the walk's arm does (R17 C11): {@code true} for the DDL that drops and creates,
 * no value otherwise. {@code loadCsvToDbTable} stays the walk's until its body's class moves (R17 C10). A SEED FORM
 * mapped over one such effect ({@code $sqls->map(sql | executeInDb($sql, $connection))}, the corpus's setup helpers
 * unfolded into the body; M10c item 7c) is the texts the form spells, each bound into the lambda's statement, in one
 * script ({@code Seeds.seedForm}, the one reader both roads share).
 */
final class TestKinds implements ProgramKinds {

    // ONE PROGRAM'S (ProgramKinds: one instance per program, made by TestDoor.plan): the open effect run's script and
    // the seeds placed since the program's last write are this program's planning state, owned by it alone; the
    // generated seeds are a cache of a pure function

    private final QueryDoor.Scan scan;
    /** The open script: the effect statements since the last statement of another kind. */
    private final List<EffectPlanner.Statement> script = new ArrayList<>();
    /** This body's raw setup as its plan carries it, by program (its target and dialect, and the date-time columns its
     *  read statements declared: ruling 7, ForeignSql.Body). */
    private final Map<ProgramState, ForeignSql.Body> foreign = new IdentityHashMap<>();
    /** Each effect step this program planned, its segment and ledger texts beside it (M5): beside the plan, never in
     *  it. */
    private final Map<ExecutionPlan.Node, TestDoor.Effect> effects = new IdentityHashMap<>();
    /** Each seed step this program planned, the referee's copy of its load beside it (M5; a load since B2b). */
    // each load's referee texts, made only when an edge asks for them (the M1 tenets audit's finding 8, 2026-11-09: a
    // file's rows were rendered as the referee's insert for every plan, with no edge too)
    private final Map<ExecutionPlan.Node, java.util.function.Supplier<com.legend.setup.LoadSteps>> seeds =
            new IdentityHashMap<>();
    /** The seed sources placed since the program's last write. */
    private final Set<Seeds.Sources> established = new HashSet<>();
    /** The seeds' steps, generated once per sources value. */
    private final Map<Seeds.Sources, Seeded> generated =
            new HashMap<>();

    /** A statement's seeds as the plan loads them, and the referee's copy of them (step 9's S7, 2026-11-30: the core's
     *  {@code CsvSeed.Planned} until then). */
    private record Seeded(com.legend.setup.LoadSteps steps,
            java.util.function.Supplier<com.legend.setup.LoadSteps> referee) {
    }

    /** The body's asserts, as its judge planned them (M6). */
    private final TestDoor.Asserts asserts;

    /** The body this program plans: a statement's stores decide its target (per-statement routing). */
    private final TypedQuery body;

    /** Where a CSV load's file is read at planning, for its reference's digest and size (data:
     *  docs/DATA_IN_THE_PLAN_2026_11_09.md L1, 2026-11-09; a resolver function to a local path until then). */
    private final com.legend.executionplan.DataStores stores;

    /** CONNECTION DATA (piece 2A, the orchestrator's choice of 2026-12-05, form (ii)): whether the session's database
     *  already holds the system catalog -- the body's model's rows committed by its runner's preload (the corpus's,
     *  2026-12-01, the user's rule "do it ONCE upfront with nothing in the plans") -- so the program names that catalog
     *  and places no registration of the model's rows ({@link #catalogPreloaded}). The test door's input, set by the run
     *  that made the preload ({@code ExecuteOptions.withCatalogPreloaded}); no product door sets it. */
    private final boolean catalogPreloaded;

    /** The body as the test planner wrote it: which statements are written assert sides, read by their verdict
     *  steps (piece 2A's spike). */
    private final TestDoor.Written written;

    /** Each written assert's sides read so far, by the assert's place in the given body (piece 2A's spike). */
    private final java.util.Map<Integer, List<ExecutionPlan.Node>> sideReads = new java.util.LinkedHashMap<>();

    /** The written asserts whose verdict step this program placed. */
    private final java.util.Set<Integer> judged = new java.util.HashSet<>();

    TestKinds(TypedQuery body, String runtime, TestDoor.Asserts asserts, com.legend.executionplan.DataStores stores,
            boolean catalogPreloaded, TestDoor.Written written) {
        this.catalogPreloaded = catalogPreloaded;
        this.written = written;
        this.scan = new QueryDoor.Scan(body, runtime);
        this.asserts = asserts;
        this.body = body;
        this.stores = stores;
    }

    // (afterInlining, the run's step after inlining, census C07b of the one-edition program, 2026-12-03: deleted with the
    // step, build 3 of the one-edition program's commit Z, 2026-12-04)

    /** The connection data of {@link #catalogPreloaded}: the session's database already holds the system catalog, the
     *  model's rows committed by the run's preload ({@code PlanningOptions.withCatalogPreloaded}). */
    @Override
    public boolean catalogPreloaded() {
        return catalogPreloaded;
    }

    /** A test body's program owns its target (R17 C6): no setup on it, its seeds its own steps, its session repeatable
     *  (G10). The planner asked the program's door until step 9's S9 (2026-11-30). */
    @Override
    public boolean ownsItsTarget() {
        return true;
    }

    // (answersAsATest, the planner's question whether this program's last statement answered as a test body's:
    // deleted by piece 2(b), 2026-12-06 -- what is left of a test's own answer is the two kinds below, openAnswer)

    /** A statement reading the system metamodel store alone, in a program whose target is the user's: the graph's
     *  system database beside it (per-statement routing, the walker-deletion program, 2026-11-03). */
    @Override
    public ExecutionPlan.@com.legend.base.Nullable Target targetOf(ProgramState program, int index,
            TypedSpec statement) {
        if (program.target().database() instanceof ExecutionPlan.Database.System
                || BodyClass.storesOf(statement, body, index) != BodyClass.Stores.SYSTEM) {
            return null;
        }
        return com.legend.planner.PlanMaker.systemBeside(program.target(), body.context(), catalogPreloaded);
    }

    /** The statements of the asserts' steps, as their judge planned them before the program (the statements' in
     *  order). */
    @Override
    public List<ExecutionPlan.Node> plannedAhead() {
        List<ExecutionPlan.Node> out = new java.util.ArrayList<>();
        for (int i = 0; i < body.body().size(); i++) {
            List<? extends TestPlan.TestStep> steps = asserts.at(i);
            if (steps != null) {
                steps.forEach(step -> out.addAll(TestPlan.statements(step)));
            }
        }
        return out;
    }

    /** The verdict steps this program placed, by their handle in the planner's program (the plan-as-data design's step
     *  3, 2026-11-08: the planner holds a test's step by its handle and the statements it reads alone). */
    private final List<TestPlan.TestStep> extensions = new ArrayList<>();

    /** A handle in {@code let}'s binding (a lineage scan) registers its rows for the statements after that read it.
     *  The judges' let loop registered them for an assert's side on its own environment; a written side is a statement
     *  of this program, so they are registered on the program's (round 2 of piece 2A's spike, the audit's point 6: the
     *  test door's step -- the first spike did it in the planner, for every program's value lets). */
    private static void lineageRows(ProgramState program, TypedLet let) {
        TypedQuery query = program.query();
        PlanEnv rows = ProductStatements.env(query.context(), program.runtime(), program.features(),
                program.frames().planRows(), program.style());
        if (query.resolved() instanceof com.legend.protocol.spec.LambdaFunction rlf && rlf.parameters().isEmpty()) {
            rows = rows.withProtocolBody(rlf.body());
        }
        PlanAllocations.registerHandlesIn(let.name(), LetPlanner.rhs(let), program.lets(), query.specs(), rows);
    }

    /** Refuses, by name, a written assert whose verdict step was not placed (piece 2A's spike, the audit's 1a). */
    void everyWrittenAssertJudged() {
        for (int a = 0; a < written.assertOf().size(); a++) {
            int of = written.assertOf().get(a);
            if (of >= 0 && !judged.contains(of)) {
                throw new NotImplementedException("an assert whose sides were written as statements of the body's"
                        + " program (its statement " + of + ") had " + sideReads.getOrDefault(of, List.of()).size()
                        + " of its " + written.sidesOf(of) + " side(s) read: its verdict step was not placed");
            }
        }
    }

    /** The verdict step placed under {@code handle}. */
    TestPlan.TestStep extension(int handle) {
        return extensions.get(handle);
    }

    /** {@code program}'s raw setup, as its plan carries it (ForeignSql.Body), one per program. */
    private ForeignSql.Body foreign(ProgramState program) {
        return foreign.computeIfAbsent(program, p -> new ForeignSql.Body(p.target().database().type(), p.dialect()));
    }

    @Override
    public boolean plan(ProgramState program, int index, TypedSpec statement, boolean last) {
        // a raw read written for neither the plan's database nor H2 is refused by name (invariant 4; the audit of the
        // setup-SQL build: RawSql.writtenFor read by nobody until then)
        com.legend.compiler.spec.StatementEffects.reaches(statement, n -> {
            if (n instanceof com.legend.compiler.spec.typed.TypedRawSqlRelation raw) {
                ForeignSql.admitRead(raw.writtenFor(), program.target().database().type());
            }
            return false;
        }, program.query().specs(), new java.util.HashMap<>());
        EnumSet<QueryDoor.TestOnly> kinds = scan.kinds(statement);
        kinds.remove(QueryDoor.TestOnly.INLINE_SEEDS);
        kinds.remove(QueryDoor.TestOnly.RUNTIME_SEEDS);
        if (!kinds.contains(QueryDoor.TestOnly.EFFECT)) {
            // any other statement closes the open script (the walk's segment rule: the run's script is sent when its
            // segment ends -- the walk establishes the next statement's contexts first, the door closes first: a
            // statement naming test data after an open script is refused by the class rules, the M5 audit's B1)
            close(program);
        }
        // the statement's seeds, as the walk establishes its contexts before every statement (M3e)
        seed(program, statement);
        int sideOf = written.sideOf(index);
        if (sideOf >= 0) {
            // A WRITTEN ASSERT SIDE (piece 2A's spike): planned as what it answers, exactly as a program's last
            // statement is (PlanMaker.answer), on the catalog where it reads the system store alone; its verdict step
            // placed where its assert's last side stands. Asked before every other arm, so none takes it (the audit's
            // 1a): a side holding a kind the product does not answer is refused by the product's own words.
            if (judged.contains(sideOf)) {
                // an earlier side of its assert raised at planning: the assert raises at its turn, its later sides
                // are not planned (as the judge's road plans none after the side that failed)
                return true;
            }
            ExecutionPlan.Node read;
            try {
                read = answerRead(program, index, statement, targetOf(program, index, statement));
            } catch (com.legend.error.AssertFailed | com.legend.error.DataError
                    | com.legend.error.LegendCompileException e) {
                // F2 (piece 2A's spike): a side that fails to plan with an error upstream raises when it runs is its
                // assert's raise at its turn (Failures.atItsTurn: a failed assert, a database's error, a compile kind
                // raised at run -- the three classes caught); any other of them refuses the body at planning (thrown
                // by raisedAtItsTurn), and any other class is not caught
                extensions.add(java.util.Objects.requireNonNull(written.host(), "a written assert's judge")
                        .raisedAtItsTurn(sideOf, e));
                program.addExtension(extensions.size() - 1, List.of());
                judged.add(sideOf);
                return true;
            }
            if (read == null) {
                // the probe: nothing planned
                return true;
            }
            List<ExecutionPlan.Node> reads = sideReads.computeIfAbsent(sideOf, k -> new ArrayList<>());
            reads.add(read);
            if (reads.size() == written.sidesOf(sideOf)) {
                TestPlan.Verdicts step = java.util.Objects.requireNonNull(written.host(), "a written assert's judge")
                        .completed(sideOf, reads);
                extensions.add(step);
                // every statement the step sends, its sides kept on the judge's road included (round 2, the audit's
                // 1a-iv: the written reads alone were declared, so the catalog's placement never saw a kept side)
                List<ExecutionPlan.Node> declared = TestPlan.statements(step);
                program.addExtension(extensions.size() - 1, declared);
                judged.add(sideOf);
            }
            return true;
        }
        if (statement instanceof TypedLet eagerLet && !last) {
            // an execute(...) a value let reads eagerly (size(execute(...)), through the helpers it calls) runs at the
            // let's turn, as Pure evaluates the let (2026-11-06)
            eagerReads(program, index, eagerLet.value());
        }
        if (!last && statement instanceof TypedNativeCall ec && NativeFn.Handle.runsAFrame(ec.callee().id())) {
            // a FRAME RUN AS A STATEMENT of its own (an unread frame let's execute(...), the user's ruling of
            // 2026-11-02; a program with no assert holds one since 2026-11-06, "do all including last row"): its query
            // run where it stands as a check, its rows dropped, as Pure evaluates it and the walk runs it
            TypedQuery query = program.query();
            PlanEnv env = ProductStatements.env(query.context(), program.runtime(), program.features(),
                    program.frames().planRows(), program.style());
            FramePlanner.FrameChain fc = FramePlanner.chain(ec, program.lets(), query.specs(), env);
            program.add(eagerRun(program, index, fc, program.frames().newStamp()));
            return true;
        }
        if (kinds.isEmpty()) {
            if (statement instanceof TypedLet let && !last) {
                lineageRows(program, let);
            }
            return last && openAnswer(program, index, statement);
        }
        if (statement instanceof TypedLet && kinds.equals(EnumSet.of(QueryDoor.TestOnly.ASSERT))) {
            // a value let whose asserts are a helper's own guards below its root (BodyClass.assertProgram): planned as
            // any value let, spliced into its readers (2026-11-06)
            // (the first spike's widening to any statement whose asserts are below its root went in round 2 of piece
            // 2A's spike, the audit's 1a-iii: a non-let one typed Runtime or Connection is a handle the planner plans
            // as nothing, its guard dropped; such a statement is refused by name below, as on main -- a written side
            // that holds a helper's guards is planned by the written arm above, before this one)
            if (!last) {
                lineageRows(program, (TypedLet) statement);
            }
            return false;
        }
        if (kinds.equals(EnumSet.of(QueryDoor.TestOnly.LET_EXECUTE)) && !last) {
            frame(program, index, (TypedLet) statement);
            return true;
        }
        if (kinds.equals(EnumSet.of(QueryDoor.TestOnly.ASSERT)) && !(statement instanceof TypedLet)
                || AssertErrorRoots.assertErrorRoot(statement, program.query().specs())) {
            // a statement-root assert its judge planned (M6), or an assertError (its function's body the step's side,
            // 2026-11-03): its verdict step(s) at its turn -- none where the judge absorbed it into a later statement's
            // groups (the database judge's segment, M7); an execute(...) its sides read eagerly (size(execute(...))) run
            // where it stands first, as a check (2026-11-06)
            // (read through the user functions it calls: the statement as the program plans it, inlined)
            eagerReads(program, index, statement);
            List<? extends TestPlan.TestStep> steps = asserts.at(index);
            if (steps != null) {
                for (TestPlan.TestStep step : steps) {
                    extensions.add(step);
                    program.addExtension(extensions.size() - 1, TestPlan.statements(step));
                }
                return true;
            }
        }
        if (kinds.equals(EnumSet.of(QueryDoor.TestOnly.EFFECT))) {
            effect(program, index, statement, last);
            // the effect writes: the next statement's seeds are established again (the walk's markWriting)
            established.clear();
            return true;
        }
        kinds.remove(QueryDoor.TestOnly.EFFECT);
        QueryDoor.TestOnly kind = kinds.iterator().next();
        String step = switch (kind) {
            case EFFECT, INLINE_SEEDS, RUNTIME_SEEDS -> throw new IllegalStateException("planned above");
            // a let-bound execute(...) as the program's last statement, or with another kind in its binding
            case LET_EXECUTE -> "M9 (an execute(...) whose result is the value asked for)";
            case ASSERT -> "M6-M8: an assert its judge planned no verdict step for";
            case ASSERT_ERROR -> "M9, T10";
            // asked at the product's door alone (QueryDoor.Scan.refusedByTheProduct): never in kinds
            case RAW_SQL -> throw new IllegalStateException("a statement's own SQL is no test-only kind the test"
                    + " door's scan reads");
        };
        throw new NotImplementedException(kind.what() + " on the test door's program road: not"
                + " planned yet (the test-is-the-product plan's " + step + ")");
    }

    /** What {@code statement} answers, read (the planner's one entry for a statement whose answer is read,
     *  {@code PlanMaker.answer}, called here alone): a written assert side's, or a test's last statement's
     *  ({@link #openAnswer}). */
    private static ExecutionPlan.@com.legend.base.Nullable Node answerRead(ProgramState program, int index,
            TypedSpec statement, ExecutionPlan.@com.legend.base.Nullable Target routed) {
        return com.legend.planner.PlanMaker.answer(program, index, statement, routed);
    }

    /**
     * A TEST'S LAST STATEMENT WHOSE ANSWER THE USER HAS NOT RULED (piece 2(b), 2026-12-06: the user's decisions 2 and 4
     * of that day, OPEN), answered as on main until ruled -- a kind this library plans, so the planner asks no question
     * of the program; the product answers each as on main (refused). Each is one arm here, deleted when its decision
     * lands as the planner's one rule:
     * <ul>
     *   <li>decision 4: an orchestration handle (a connection, a runtime: a setup returning its runtime, the corpus's
     *       fixtures) answers no value, no row ({@code BodyPlanner.handleType}, the type's rule);</li>
     *   <li>decision 2: an {@code execute(...)} of a relation-rooted query answers its frame's rows (the walk's forced
     *       frame at a value position, ExecuteFrameTest's executeInResultPosition, 2026-11-04), planned as any read
     *       answer ({@code PlanMaker.answer}).</li>
     * </ul>
     * False: the planner plans the statement by its one rule.
     */
    private boolean openAnswer(ProgramState program, int index, TypedSpec statement) {
        TypedQuery query = program.query();
        com.legend.compiler.element.type.Type handle = com.legend.planner.BodyPlanner.handleType(statement,
                query.context());
        if (handle != null) {
            // decision 4 (OPEN): no value
            program.add(ProductStatements.scalar(handle.typeName(), null));
            return true;
        }
        if (statement instanceof TypedNativeCall ec
                && NativeFn.Handle.of(ec.callee().id()).orElse(null) == NativeFn.Handle.EXECUTE) {
            PlanEnv env = ProductStatements.env(query.context(), program.runtime(), program.features(),
                    program.frames().planRows(), program.style());
            FramePlanner.FrameChain fc = FramePlanner.chain(ec, program.lets(), query.specs(), env);
            if (fc.relationRooted()) {
                // decision 2 (OPEN): the frame's rows, planned as any statement whose answer is read
                ExecutionPlan.Node read = answerRead(program, index, fc.chain(), targetOf(program, index, statement));
                if (read != null) {
                    program.add(read);
                }
                return true;
            }
        }
        return false;
    }

    /**
     * A FRAME bound by a let (D15, B10, decision 1; the test-is-the-product plan's M3f): {@code let r =
     * execute(...)}. Pure runs it AT the let, so it is run there as a {@link ExecutionPlan.Check} step -- on every
     * pass alike (MV7) -- and its activity's comment is that step's execution-trace stamp, a parameter the runner
     * binds when the plan runs (R17 C4); its readers after paste its chain ({@code ProgramFrames}).
     */
    private void frame(ProgramState program, int index, TypedLet let) {
        TypedNativeCall ec = (TypedNativeCall) LetPlanner.rhs(let);
        ProgramFrames frames = program.frames();
        boolean lazy = !asserts.runsFrames();
        if (lazy && !readByCheck(index, let.name())) {
            // the database judge (M7): the frame is never run at its let; its readers reference its CTE inside the
            // fused statement the asserts' planner composed, and its activity comment is that statement's stamp,
            // which the planner names and the fused step binds -- adopted here so every statement's lowering binds it
            String minted = asserts.frameStamp(index);
            if (minted != null) {
                frames.adoptStamp(minted);
            }
            return;
        }
        TypedQuery query = program.query();
        PlanEnv env = ProductStatements.env(query.context(), program.runtime(), program.features(), frames.planRows(),
                program.style());
        FramePlanner.FrameChain fc = FramePlanner.chain(ec, program.lets(), query.specs(), env);
        frames.consumed(fc.env().queryLets());
        // the run's stamp: the asserts' planner's name where its sides read the frame's activity comment (M9c), the
        // program's own otherwise
        String minted = asserts.frameStamp(index);
        String stamp = minted != null ? frames.adoptStamp(minted) : frames.newStamp();
        PlanAllocations.registerActivityRows(fc.source(), fc.chain(), program.lets(), query.specs(), null, stamp, env);
        if (!lazy) {
            // planned before it is placed: the data: tables its statement reads are placed ahead of it (B2a); marked as
            // a frame run where it is placed (the second audit's S7: a place shifted by what is placed ahead of it)
            ExecutionPlan.Check run = eagerRun(program, index, fc, stamp);
            program.addFrameRun(run);
        }
        // a frame the database judge does not run at its let but a CHECK reads (a println: a statement that is no
        // assert, 2026-11-06): registered for its readers as the host road's frames are, LAZY -- the check's own
        // statement runs it and binds its stamp as its own (no run at the let: the walk sent none either); the asserts
        // still read it inside their fused statement
        FramePlanner.Cte cte = fc.legendQuery() ? FramePlanner.Cte.NONE : cte(program, index, fc);
        frames.let(let.name(), new ProgramFrames.Frame(fc.chain(),
                !fc.legendQuery() && fc.relationRooted(), fc.source(), fc.env().tableReplace(), cte,
                lazy ? stamp : null));
    }

    /** The reference of the test-input resource {@code path} names (a Pure resource path: its leading {@code /} the
     *  resources' root), its bytes read once at planning for the digest; refused by name where the run was
     *  given no store for resources or the file is missing (before anything is sent). */
    private Resource resource(String path) {
        String name = path.startsWith("/") ? path.substring(1) : path;
        byte[] bytes;
        try {
            bytes = stores.read(com.legend.executionplan.DataRef.Namespace.RESOURCE, name);
        } catch (IllegalStateException | java.io.UncheckedIOException e) {
            throw new com.legend.error.DataError("test resource '" + path + "': " + e.getMessage(), e);
        }
        try {
            // upstream's size limit, refused where the file is read for its digest (D-b, 2026-11-09)
            com.legend.base.DataSize.requireSize(path, bytes, EffectPlanner.SIZE_LIMIT_MEGABYTES);
        } catch (com.legend.base.DataSize.TooLarge e) {
            // the refusal's record (J25, 2026-11-17; the one error model, 2026-11-21): legend-pure's sentence of it is
            // the edge's
            throw com.legend.error.DataError.fileTooLarge(e.path(), e.bytes(), e.characters(), e.limitMegabytes(), e);
        }
        return new Resource(new com.legend.executionplan.DataRef(com.legend.executionplan.DataRef.Namespace.RESOURCE,
                name, com.legend.executionplan.DataStores.sha256(bytes), bytes.length,
                com.legend.executionplan.DataRef.Csv.DEFAULT));
    }

    /** A resource's reference: the bytes it digests are read by the run, verified there (B2b: the referee's copy is
     *  the same file, so the planner keeps none of them). */
    private record Resource(com.legend.executionplan.DataRef ref) {
    }

    /** Each {@code size(execute(...))} in {@code statement} (BodyClass.eagerInlineExecute): the execute's query run
     *  where it stands as a check, its rows dropped -- Pure evaluates it, and the splice folds its size to the Result
     *  envelope's 1 (2026-11-06; the walk ran it at the side's planning). */
    private void eagerReads(ProgramState program, int index, TypedSpec statement) {
        // read through the user functions it calls -- the statement inlined, as the program plans it -- only where one
        // reaches a size(execute(...)): inlining a statement reaching none plans nothing here and may raise where its
        // judge's planner does not (2026-11-06: the corpus's testConvertSubqueryPredicates, an inlined helper's union
        // typed against a query specification)
        if (!StatementEffects.reaches(statement, BodyClass::eagerInlineExecute, program.query().specs(),
                new java.util.HashMap<>())) {
            return;
        }
        eagerReadsIn(program, index, new UserCallInliner(program.query().specs()).inlineBody(List.of(statement))
                .get(0));
    }

    private void eagerReadsIn(ProgramState program, int index, TypedSpec statement) {
        if (BodyClass.eagerInlineExecute(statement)) {
            TypedSpec arg = ((TypedNativeCall) statement).args().get(0);
            while (arg instanceof com.legend.compiler.spec.typed.TypedFrom f) {
                arg = f.source();
            }
            TypedQuery query = program.query();
            PlanEnv env = ProductStatements.env(query.context(), program.runtime(), program.features(),
                    program.frames().planRows(), program.style());
            FramePlanner.FrameChain fc = FramePlanner.chain((TypedNativeCall) arg, program.lets(), query.specs(), env);
            program.add(eagerRun(program, index, fc, program.frames().newStamp()));
            return;
        }
        for (TypedSpec c : statement.children()) {
            eagerReadsIn(program, index, c);
        }
    }

    /** Whether a CHECK after the frame let at {@code index} reads the frame {@code name} -- a statement that is no let
     *  and has no test-only kind (a {@code println}), reading the frame or a let after it whose value reads it. */
    private boolean readByCheck(int index, String name) {
        List<TypedSpec> statements = body.body();
        Set<String> names = new HashSet<>(Set.of(name));
        for (int i = index + 1; i < statements.size(); i++) {
            TypedSpec s = statements.get(i);
            if (s instanceof TypedLet l) {
                if (!Collections.disjoint(com.legend.compiler.spec.typed.FreeVars.of(l.value()), names)) {
                    names.add(l.name());
                }
                continue;
            }
            EnumSet<QueryDoor.TestOnly> kinds = scan.kinds(s);
            kinds.remove(QueryDoor.TestOnly.INLINE_SEEDS);
            kinds.remove(QueryDoor.TestOnly.RUNTIME_SEEDS);
            if (kinds.isEmpty() && !Collections.disjoint(com.legend.compiler.spec.typed.FreeVars.of(s), names)) {
                return true;
            }
        }
        return false;
    }

    /** The frame's EAGER RUN: its query, run at the let as a {@code Check} (its rows dropped) under the renames of the
     *  runtime the frame runs on (the walk runs it in the frame's environment; MR's audit S3), stamped with the let's
     *  stamp. */
    private static ExecutionPlan.Check eagerRun(ProgramState program, int index, FramePlanner.FrameChain fc,
            String stamp) {
        ProductStatements.Statement run = ProductStatements.prepare(program.query(), List.of(fc.runChain()),
                program.runtime(), index, program.features(), program.frames(), fc.env().tableReplace(),
                program.style());
        return new ExecutionPlan.Check(program.statement(program.lowered(run, false)).stamped(stamp));
    }

    /** The frame's CTE, lowered once at the let with the product's configuration under its runtime's renames (M3g,
     *  B12 item 9): a statement that reads the frame more than once references it; one that reads it once pastes its
     *  chain. */
    private static FramePlanner.Cte cte(ProgramState program, int index, FramePlanner.FrameChain fc) {
        return FrameCtePlanner.cte(fc, program.query().specs(), chain -> {
            ProductStatements.Statement planned = ProductStatements.prepare(program.query(), List.of(chain),
                    program.runtime(), index, program.features(), program.frames(), fc.env().tableReplace(),
                program.style());
            return planned.prepared() instanceof Prepared.Planned p
                    ? new BodyPlanner.Bare(program.lowered(planned, false), p.root())
                    : null;
        });
    }

    /**
     * {@code statement}'s seeds (D35, M3e): its sources -- each {@code from()}'s inline test data and named runtime,
     * the program's runtime -- planned as a {@link ExecutionPlan.Load} step before it, unless the program placed
     * the same sources since its last write (the walk's established state, within the program; across programs the
     * runner skips a key the session holds clean). The steps are generated once per sources value, never per
     * statement (their key is their content). A statement that is not an effect has closed the open script first
     * (the effects, then its seeds, then it); an effect that continues an open run and names test data is refused by
     * name (below).
     */
    private void seed(ProgramState program, TypedSpec statement) {
        ModelContext ctx = program.query().context();
        Seeds.Sources sources = Seeds.sources(statement, program.runtime());
        if (sources.namesNothing() || !established.add(sources)) {
            return;
        }
        Seeded planned = generated.computeIfAbsent(sources, s -> {
            // a connection's setup SQL written for another database than the plan's: read into the tree (ForeignSql)
            List<CsvSeed.Step> authored = com.legend.planner.LoadPlanner.statementSeeds(statement, program.runtime(), ctx,
                    program.dialect());
            com.legend.setup.LoadSteps load = CsvSeed.planned(foreign(program).steps(authored), program.dialect());
            // the referee's copy, made from the author's steps when an edge asks for it (step 9's S7, 2026-11-30; the
            // audit of the setup-SQL build, S2: the referee runs the author's H2 text, never lite's reading of it)
            return new Seeded(load, RefereeCopy.of(authored, load));
        });
        if (planned.steps().isEmpty()) {
            return;
        }
        if (!script.isEmpty()) {
            // the walk sends a statement's seeds ahead of the open effect run's script, the program after it: the two
            // orders differ, and no corpus body names test data inside an effect run (M3a) -- refused by name (the M3
            // audit's B8)
            throw new NotImplementedException("seeds named inside an effect run (an effect statement"
                    + " follows another, and its sources name test data): their order against the run's script is"
                    + " not designed");
        }
        ExecutionPlan.Load setup = com.legend.planner.LoadPlanner.load(ExecutionPlan.Load.Cadence.BEFORE_STEP,
                planned.steps(), program.target());
        program.add(setup);
        // the referee's own copy, written in its dialect (A2), the edge's data -- when an edge asks for it (the A
        // checkpoint's tenets audit, 8)
        seeds.put(setup, planned.referee());
    }

    /** The effect {@code statement}'s statements added to the open script; the script closed and the effect's answer
     *  placed where it is the program's last statement. */
    private void effect(ProgramState program, int index, TypedSpec statement, boolean last) {
        List<TypedSpec> body = program.query().body();
        if (statement instanceof TypedLet let && !last
                && !ConnectionLets.onlyConnectionReads(body, index + 1, let.name())) {
            // the walk's guard: the corpus binds an effect's opaque result as a smoke check and never reads it
            throw new IllegalStateException("reading an executeInDb result binding ('" + let.name()
                    + "') is not supported");
        }
        List<TypedSpec> statements = new ArrayList<>(program.lets());
        statements.add(statement);
        ProductStatements.Statement st = ProductStatements.prepare(program.query(), statements, program.runtime(),
                index, program.features(), program.style());
        List<Prepared.Effect> effects = new ArrayList<>();
        // a SEED FORM mapped over an effect, read as the class rule read it: on the statement as spelled, its source
        // through the let that binds it (Seeds.seedForm), its lambda one effect the door writes (oneEffectMapper)
        TypedMap raw = statement instanceof TypedMap tm && Seeds.oneEffectMapper(tm, program.lets()) ? tm : null;
        Seeds.SeedForm form = raw == null ? null : Seeds.seedForm(raw, program.lets());
        // or a DDL text collection mapped over it (the aggregation-aware setUp; the corpus burn-down, 2026-11-06)
        List<TypedSpec> ddl = raw == null || form != null ? null : Seeds.ddlTextSource(raw, program.lets());
        List<String> texts = form != null ? form.texts(program.query().context(), program.dialect())
                : ddl != null ? Seeds.ddlTexts(ddl, program.lets()) : null;
        if (st.prepared() instanceof Prepared.Effect e) {
            effects.add(e);
        } else if (st.prepared() instanceof Prepared.EffectfulMap && raw != null && texts != null) {
            // ($sqls->map(sql | executeInDb($sql, $connection)); the test-is-the-product plan's M10c item 7c, M9's T9
            // kind): the texts the form spells, each bound into the RAW lambda's statement (one inline and resolution,
            // in prepare) and prepared as the effect it is -- the walk's effectfulMap, statement by statement, in one
            // segment
            String param = raw.mapper().parameters().get(0);
            for (String text : texts) {
                TypedSpec bound = UserCallInliner.bindStringParam(raw.mapper().body().get(0), param, text);
                List<TypedSpec> one = new ArrayList<>(program.lets());
                one.add(bound);
                ProductStatements.Statement bst = ProductStatements.prepare(program.query(), one, program.runtime(),
                        index, program.features(), program.style());
                if (!(bst.prepared() instanceof Prepared.Effect be)) {
                    throw new NotImplementedException("a text form's statement bound into its map's lambda prepared as "
                            + bst.prepared().getClass().getSimpleName() + " on the test door's program road");
                }
                effects.add(be);
            }
        } else {
            throw new NotImplementedException("an effect under an expression of another kind ("
                    + st.prepared().getClass().getSimpleName() + ") on the test door's program road: an effect is"
                    + " planned as a statement of its own, or a seed form whose data folds mapped over the one effect the"
                    + " door writes (item 7c); any other effectful map is the T9 kind the test-is-the-product plan's M9"
                    + " plans");
        }
        NativeFn.Effect effect = null;
        for (Prepared.Effect e : effects) {
            TypedNativeCall call = e.call();
            effect = NativeFn.Effect.of(call.callee().id()).orElseThrow();
            List<String> values = new ArrayList<>();
            for (TypedSpec arg : EffectPlanner.stringArgs(e.call())) {
                if (!(Literals.joined(arg, e.body().subList(0, e.body().size() - 1))
                        instanceof String folded)) {
                    throw new NotImplementedException("a computed String argument of "
                            + e.call().callee().qualifiedName() + ": a SQL text built at run time is a text hole, which"
                            + " lite does not have -- write a computed value with a store write (the user's ruling,"
                            + " 2026-11-04)");
                }
                values.add(folded);
            }
            if (effect == NativeFn.Effect.LOAD_CSV_TO_DB_TABLE) {
                // a CSV load is a LOAD at its place (docs/DATA_IN_THE_PLAN_2026_11_09.md L1, 2026-11-09): the file by
                // its reference, never its path or its rows; the effects before it are their own step
                load(program, e, resource(values.get(0)));
                continue;
            }
            // a seed form's statements are the effect script's, the author's statements beside executeInDb, never a
            // load (B1, 2026-11-11, census M7-seed STAYING: as a load they lost the script's transaction bracket and
            // abort, its ledger on failure and the B8 refusal -- the M1 correctness audit's C3, 2026-11-09)
            script.addAll(EffectPlanner.statements(e.call(), values, e.body(),
                    e.env().withDialect(program.dialect()), foreign(program)));
        }
        if (last) {
            close(program);
            // the walk's arms' value: the DDL that drops and creates answers true, the others no value (a mapped seed
            // form answers its last statement's: none)
            boolean dropsAndCreates = effect == NativeFn.Effect.DROP_AND_CREATE_TABLE_IN_DB
                    || effect == NativeFn.Effect.DROP_AND_CREATE_SCHEMA_IN_DB;
            TypedSpec value = statement instanceof TypedLet l ? l.value() : statement;
            program.add(dropsAndCreates ? ProductStatements.scalar("Boolean", "true")
                    : ProductStatements.scalar(value.info().type().typeName(), null));
        }
    }

    /** The effect steps this program planned, each with its segment and ledger texts. */
    Map<ExecutionPlan.Node, TestDoor.Effect> effects() {
        return Collections.unmodifiableMap(effects);
    }

    /** The seed steps this program planned, each with the referee's copy of its load (B2b). */
    Map<ExecutionPlan.Node, java.util.function.Supplier<com.legend.setup.LoadSteps>> seeds() {
        return Collections.unmodifiableMap(seeds);
    }

    /** A CSV file's load {@code e}, placed after the open script as a load of its own, run every time it is reached
     *  ({@code AT_STEP}), the referee's copy of its rows beside it as a seed's (a file of no row: the database reads
     *  none). Its identity: the file's digest and the statements it is delivered by. */
    private void load(ProgramState program, Prepared.Effect e, Resource resource) {
        EffectPlanner.PlannedLoad planned = EffectPlanner.loadCsv(e.call(), resource.ref(),
                e.body(), e.env().withDialect(program.dialect()));
        close(program);
        ExecutionPlan.Load load = com.legend.planner.LoadPlanner.load(ExecutionPlan.Load.Cadence.AT_STEP,
                List.of(planned.step()), program.target());
        program.add(load);
        seeds.put(load, () -> com.legend.setup.LoadSteps.of(List.of(planned.referee().get())));
    }

    /** The open script, if any, placed as one effect step, its segment (the walk's: the body's statements it holds)
     *  and ledger texts beside it. */
    private void close(ProgramState program) {
        if (script.isEmpty()) {
            return;
        }
        SqlDialect dialect = program.dialect();
        List<String> executed = script.stream().map(EffectPlanner.Statement::executed).toList();
        // each statement ended by one ';': the dialect's own where it wrote one (a test's setup text read and written by
        // the dialect, the setup-SQL build), never a second (2026-12-06: it was ';;')
        ExecutionPlan.Effect effect = new ExecutionPlan.Effect(new ExecutionPlan.Sql(executed.stream()
                .map(s -> s.endsWith(";") ? s : s + ";").collect(java.util.stream.Collectors.joining("\n")),
                List.of(), program.target(), null, List.of()), new ExecutionPlan.Effect.Script(executed,
                dialect.script(executed), dialect.scriptAbort()));
        program.add(effect);
        effects.put(effect, new TestDoor.Effect(script.stream()
                .map(s -> new TestDoor.Recorded(s.recorded(), RawSql.isSingleQuery(s.executed()))).toList()));
        script.clear();
    }
}
