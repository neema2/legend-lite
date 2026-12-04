// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import static com.legend.testexecutionplan.Verdicts.constantValue;

import com.legend.Compiler;
import com.legend.planner.PlanMaker;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.testexecutionplan.Column;
import com.legend.testexecutionplan.TypedSide;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.TestPlan;
import com.legend.lowering.TypedRows;
import com.legend.plan.PlanColumns;
import com.legend.sql.OutputCol;
import com.legend.sql.SqlQuery;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * THE JUDGES' PLANS (the plan path program's step 6, docs/PLAN_PATH_PROGRAM_2026_10_17.md §6, 2026-10-18): every
 * statement a judge sends is an {@link ExecutionPlan} the model-free runner executes on the body's own session.
 * The DATABASE judge's verdict statement (the lowering's {@link VerdictSql}, composed over both sides' plans) is a
 * typed-rows plan whose one row is the verdict; the HOST judge receives each side as a plan's result -- the side's
 * lowered query as a typed-rows plan, or a graph fetch's JSON text -- its cells read from the driver by the plan's
 * declared types ({@code exec.JdbcDecode}, the typed seam of step 7: the Z2 ruling's carrier-decode bridge at the
 * plan boundary), then compares. The body driver PLANS a side ({@link BodyDriver#planHostSide}: the let prefix, the
 * inliner's splice, the natives' staging, the store resolution, the wire reconciliation) -- the one road both judges'
 * sides and the body's streamed answer (door 1, 2026-10-29) take.
 */
public final class JudgePlans {

    private JudgePlans() {
    }

    /** The target a judge's plan names: the body's runtime's database the compiler {@code decided} (its first
     *  declared connection: every connection of a runtime is of one database type), in the body's {@code dialect}, whose session statements are the target's: the runner runs
     *  them on the body's connection once (D66, 2026-10-30; the program entry ran them as setup steps per program,
     *  the doors, 2026-10-29). */
    static ExecutionPlan.Target target(com.legend.database.Target decided, com.legend.sql.dialect.SqlDialect dialect) {
        ExecutionPlan.Database database = switch (decided) {
            case com.legend.database.Target.Platform p -> new ExecutionPlan.Database.Platform(
                    com.legend.planner.ConnectionPlans.type(p.type()), null);
            case com.legend.database.Target.Declared d ->
                    new ExecutionPlan.Database.Declared(com.legend.planner.ConnectionPlans.of(d.connections().get(0)), null);
        };
        // a test plan's target (Targets.repeatable: the dialect's repeatable session statements, G10, 2026-11-19)
        return com.legend.planner.Targets.repeatable(database, dialect);
    }

    /** {@code statement}'s typed-rows plan: the statement itself, its columns {@code schema}'s with their three
     *  type facts, each row's cells read by the session's typed method (the plan path program's step 7,
     *  docs/PLAN_AND_RESULT_MODEL_2026_10_18.md §3, 2026-10-18; until then the JSON rows wire wrapped the statement
     *  and the runner parsed each row back). A typed-rows statement answers the plan's columns in their order, and
     *  that is checked here where the statement's outputs are known: a column out of its output's place is a
     *  planner defect, refused by name. A sort key that is no output is carried as a hidden column
     *  ({@link TypedRows#statement}: H2's FULL OUTER JOIN emulation addresses its sort key among the outputs). */
    static ExecutionPlan.Node rowsPlan(SqlQuery statement, Type.RelationType schema,
            BodyDriver.ExecEnv env) {
        return rowsPlan(statement, schema, env, ExecutionPlan.TdsResult.Shape.RELATION);
    }

    /** A side of {@code plan}: its typed rows, or its keyed result's. */
    static TestPlan.Side sideOf(ExecutionPlan.Node plan) {
        return switch (plan) {
            case ExecutionPlan.TdsResult t -> new TestPlan.Side.Rows(t);
            case ExecutionPlan.Keyed k -> new TestPlan.Side.KeyedRows(k);
            default -> throw new IllegalStateException("a side is a typed result or a keyed one, not " + plan);
        };
    }

    /** {@link #rowsPlan(SqlQuery, Type.RelationType, BodyDriver.ExecEnv)} in a result of {@code shape} (a value root's
     *  streamed answer is a VALUE, as the product's plan says it; the doors, 2026-10-29). */
    static ExecutionPlan.Node rowsPlan(SqlQuery statement, Type.RelationType schema,
            BodyDriver.ExecEnv env, ExecutionPlan.TdsResult.Shape shape) {
        List<ExecutionPlan.Column> columns = PlanColumns.of(schema, statement, shape);
        List<OutputCol> outs = statement.outputs();
        boolean anyByName = columns.stream().anyMatch(c -> outs.stream().anyMatch(o -> o.name().equals(c.name())));
        if (anyByName && columns.size() == outs.size()) {
            for (int i = 0; i < columns.size(); i++) {
                if (!columns.get(i).name().equals(outs.get(i).name())) {
                    throw new IllegalStateException("the plan's columns " + columns.stream()
                            .map(ExecutionPlan.Column::name).toList() + " are not the statement's outputs "
                            + outs.stream().map(OutputCol::name).toList() + " in order");
                }
            }
        }
        // each data: source read from the body's table of its content (B2a, 2026-11-11), made by the program ahead
        return PlanMaker.rowsOrGridKeyed(shape, columns, TypedRows.statement(env.read(statement)), env.dialect(),
                env.target(), env.plan().style());
    }

    /** {@code plan} with the definitions of the frames it references at its head -- the verdict batch's, in
     *  database mode, where a let's relation is one CTE every statement of the body reads (leg 3.4 step 2); the
     *  legacy executor attached them at its render ({@code BodyDriver.renderFor}), and a side's plan needs
     *  them the same way (the plan path program's step 6, 2026-10-18: `//spec:corpus_h2`'s database pass found
     *  660 row legs reading a frame that was not there). In host mode a frame is pasted, and the plan is its own. */
    static SqlQuery withFrames(SqlQuery plan, BodyDriver.ExecEnv env) {
        var batch = env.verdictBatch();
        return batch == null ? plan : com.legend.sql.FrameCtes.attach(plan, batch.frames());
    }

    /** The database judge's statements as plans ({@link com.legend.testplan.VerdictBatch.Runner}): a verdict statement,
     *  or a fused batch's, as a typed-rows plan of the verdict schema the batch runs as a verdict group (the seam
     *  program's S2e, 2026-10-30; until then the batch asked this for the rows). */
    static com.legend.testplan.VerdictBatch.Runner runner(BodyDriver.ExecEnv env) {
        return new com.legend.testplan.VerdictBatch.Runner() {
            @Override
            public ExecutionPlan.Node plan(SqlQuery statement, Type.RelationType schema, ExecutionPlan.Target on) {
                return rowsPlan(statement, schema, env.withTarget(on));
            }

            @Override
            public boolean keyed(SqlQuery statement) {
                return PlanMaker.readsGridReport(statement);
            }

            @Override
            public TestPlan.Verdicts.@com.legend.base.Nullable Savepoint savepoint() {
                com.legend.sql.dialect.SqlDialect.Savepoint s = env.dialect().failureSavepoint();
                return s == null ? null : new TestPlan.Verdicts.Savepoint(s.set(), s.rollbackTo(), s.release());
            }

            @Override
            public int chars(SqlQuery statement) {
                return env.dialect().renderStatement(env.read(statement)).sql().length();
            }

            @Override
            public int fusedBudget() {
                return env.dialect().statementCharacterBudget();
            }

            @Override
            public int fusedMembers() {
                return env.dialect().unionMemberBudget();
            }
        };
    }

    /**
     * A side's value as a plan's result (the host judge's sides, §6): the side planned as the legacy executor plans a
     * verdict side, with no canon rider ({@link BodyDriver#planHostSide}); a side the pipeline answers without
     * a plan (a literal-only side the compiler folds, a host constant) is that answer, nothing sent. {@code identity}:
     * the identity lane (an assert-condition side whose in-SQL equality needs instance identity).
     * A side whose plan answers a DYNAMIC PIVOT's columns unnamed runs as a keyed plan (its keys read first,
     * {@link #tabular}); a cast over the pivot names them, and such a side is an ordinary relation (step 7).
     */
    static TypedSide evalSide(TypedSpec value, List<TypedSpec> letPrefix, SpecCompiler specs,
            BodyDriver.ExecEnv env, boolean identity, HostSides.Fold fold,
            java.util.function.@com.legend.base.Nullable BiFunction<TypedSpec, java.util.Set<String>,
                    TypedSpec> hook) {
        // the side is a constant the compiler answers; one that needs a plan would run a statement at planning --
        // refused by name (I2, 2026-11-07: the walk's run of the side in place deleted, measured unreached on every
        // lane; the old SQL-text arm's collector, which deferred a text side to the verdict step: deleted with the arm,
        // the one-seam program's build 1, 2026-12-04)
        BodyDriver.PlannedValue pv = BodyDriver.planHostSide(value, letPrefix, specs, env, identity,
                fold, hook);
        if (pv.side() != null) {
            throw new IllegalStateException("a side read while its assert is planned is a constant or a side the"
                    + " verdict step reads; this one needs a plan of its own: " + value.getClass().getSimpleName());
        }
        return java.util.Objects.requireNonNull(pv.answered(), "a side neither planned nor answered");
    }

    // ---- a side as a plan value, and its shaping once read (the seam program's S2f, 2026-10-30) ------------------

    /** The five forms a planned side's rows are shaped as. */
    public enum Kind { CONSTANT, GRAPH, TABULAR, KEYED, VALUES, WRITTEN }

    /** A side WRITTEN into the body's program as a statement whose answer the test planner reads (piece 2's spike,
     *  2026-12-04): the product planner plans it with the program; nothing is planned here. */
    static PlannedSide written(TypedSpec arg, List<TypedSpec> lets) {
        return new PlannedSide(UNPLANNED, Kind.WRITTEN, null, null, arg, null, lets);
    }

    /** A written side's place-holder: no plan value (it is the program's read), never placed in a verdict. */
    private static final TestPlan.Side UNPLANNED = new TestPlan.Side.Constant(List.of(new ExecutionPlan.Column(
            "unplanned", "String", new ExecutionPlan.Multiplicity(0, 1), null, null, null)), List.of(), false);

    /** A written side, read: the plan's side over the program's typed read {@code node} of {@code arg}, and its shape,
     *  decided from the read the product planned and the side's declared type. */
    record Read(TestPlan.Side side, com.legend.testexecutionplan.SideShape shape) {
    }

    static Read read(TypedSpec arg, ExecutionPlan.Node node) {
        if (arg instanceof com.legend.compiler.spec.typed.TypedPrinted printed) {
            if (!(printed.print() instanceof com.legend.testexecutionplan.Extension print)) {
                throw new IllegalStateException("a door's print record is no test plan extension: "
                        + printed.print().getClass().getName());
            }
            Read operand = read(printed.operand(), node);
            if (operand.side() instanceof TestPlan.Side.Constant) {
                throw new com.legend.error.NotImplementedException("a printed side whose operand the program"
                        + " answered as a constant: nothing was fetched to print");
            }
            ExprType answers = printed.info();
            TestPlan.Side.Printed.Answers kind = answers.multiplicity().isMany() ? TestPlan.Side.Printed.Answers.LINES
                    : answers.type() == Type.Primitive.STRING ? TestPlan.Side.Printed.Answers.TEXT
                    : answers.type() == Type.Primitive.INTEGER ? TestPlan.Side.Printed.Answers.INTEGER
                    : answers.type() == Type.Primitive.BOOLEAN ? TestPlan.Side.Printed.Answers.BOOLEAN
                    : null;
            if (kind == null || answers.multiplicity().isMany() && answers.type() != Type.Primitive.STRING) {
                throw new IllegalStateException("a door's print answers a String, its lines, an Integer or a Boolean,"
                        + " not " + answers);
            }
            boolean oneValue = operand.shape().kind() == com.legend.testexecutionplan.SideShape.Kind.VALUES
                    && !printed.operand().info().multiplicity().isMany();
            PlannedSide p = new PlannedSide(new TestPlan.Side.Printed(operand.side(), kind, oneValue, print),
                    Kind.VALUES, null, null, null, null);
            return new Read(p.side(), shapeOf(p));
        }
        ExprType info = com.legend.plan.ResultShape.valueInfo(arg.info());
        Type type = info.type();
        return switch (node) {
            // the constant's own column type (a value declared Any is the literal the program wrote)
            case ExecutionPlan.Constant c -> new Read(new TestPlan.Side.Constant(c.columns(), c.cells(), false),
                    sideShape(com.legend.testexecutionplan.SideShape.Kind.CONSTANT, c.columns().get(0).type(), List.of(),
                            List.of(), false, !info.multiplicity().isMany(), 0, "", false, false, false));
            case ExecutionPlan.Keyed k -> {
                Type.RelationType schema = TypedRows.schema(arg.info());
                List<com.legend.testexecutionplan.SideShape.Column> templates = new ArrayList<>();
                for (Type.Column c : schema.dynamicColumns()) {
                    templates.add(shapeColumn(c));
                }
                List<com.legend.testexecutionplan.SideShape.Column> columns = new ArrayList<>();
                for (Type.Column c : schema.columns()) {
                    columns.add(shapeColumn(c));
                }
                yield new Read(new TestPlan.Side.KeyedRows(k), sideShape(
                        com.legend.testexecutionplan.SideShape.Kind.KEYED, arg.info().type().typeName(), columns,
                        templates, oneCarrier(arg.info().type()), false, 0, "", false, false, false));
            }
            case ExecutionPlan.TdsResult t -> switch (t.shape()) {
                case OBJECTS -> new Read(new TestPlan.Side.Rows(t), sideShape(
                        com.legend.testexecutionplan.SideShape.Kind.GRAPH, type.typeName(), List.of(), List.of(), false,
                        false, 0, "", false, false, false));
                case RELATION -> {
                    List<com.legend.testexecutionplan.SideShape.Column> columns = new ArrayList<>();
                    if (!t.columns().isEmpty()) {
                        for (Type.Column c : TypedRows.schema(arg.info()).columns()) {
                            columns.add(shapeColumn(c));
                        }
                    }
                    yield new Read(new TestPlan.Side.Rows(t), sideShape(
                            com.legend.testexecutionplan.SideShape.Kind.TABULAR, arg.info().type().typeName(), columns,
                            List.of(), oneCarrier(arg.info().type()), false, 0, "", false, false, false));
                }
                case VALUE -> {
                    boolean tdsNullRoot = type.equals(new Type.ClassType(PlatformTypes.TDS_NULL_FQN));
                    boolean nullable = PlatformTypes.isAny(type) || tdsNullRoot
                            || type instanceof Type.ClassType ct && PlatformTypes.isVariant(ct);
                    long lower = info.multiplicity().requireBounded("result shape").lower();
                    yield new Read(new TestPlan.Side.Rows(t), sideShape(
                            com.legend.testexecutionplan.SideShape.Kind.VALUES, type.typeName(), List.of(), List.of(),
                            false, com.legend.plan.ResultShape.of(arg) == com.legend.plan.ResultShape.SCALAR, lower,
                            info.multiplicity().text(), tdsNullRoot, nullable, PlatformTypes.isListCarrier(type)));
                }
            };
            default -> throw new IllegalStateException("a written side read as a "
                    + node.getClass().getSimpleName() + ": a side's read is a typed or keyed result or a constant");
        };
    }

    /**
     * A side PLANNED before any run: the plan value a verdict step's base holds ({@link TestPlan.Side}: typed
     * rows, a keyed result, or the program's constant) with what its shaping needs once the runner has read it --
     * the wrapped side (its shape and declared type), the relation schema a grid is typed by, the planned root (the
     * to-one reader's check), and for a constant the compiler's value. The host judge's arms plan their sides so,
     * hand them to the runner as one verdict's base and take each back by position ({@link HostSides});
     * {@link #evalSide} plans, runs and shapes one side in place for the two shapes one pass cannot plan (the
     * quantified unroll, the two-branch if; the user's ruling of 2026-10-30, S4's) and the engine-text asserts (S2i).
     */
    public record PlannedSide(TestPlan.Side side, Kind kind, BodyDriver.@com.legend.base.Nullable WrappedSide wrapped,
            @com.legend.base.Nullable TypedSide answered, @com.legend.base.Nullable TypedSpec root,
            Type.@com.legend.base.Nullable RelationType schema, List<TypedSpec> lets) {

        public PlannedSide {
            lets = List.copyOf(lets);
        }

        /** A side planned after the step's lets alone. */
        public PlannedSide(TestPlan.Side side, Kind kind, BodyDriver.@com.legend.base.Nullable WrappedSide wrapped,
                @com.legend.base.Nullable TypedSide answered, @com.legend.base.Nullable TypedSpec root,
                Type.@com.legend.base.Nullable RelationType schema) {
            this(side, kind, wrapped, answered, root, schema, List.of());
        }

        BodyDriver.WrappedSide wrappedSide() {
            return java.util.Objects.requireNonNull(wrapped, "a planned side with no plan: a constant");
        }
    }

    /** The record a compatibility door wrote on an assert it handed its edge ({@code TypedJudgedAtEdge}; the one-seam
     *  program's build 1), as the plan's extension: the one place that sees both the compiler's and the plan's types,
     *  as for a door's print below; {@code SystemArchitectureTest.aDoorsJudgedAssertIsAPlanExtension} holds it where it
     *  is compiled. Nothing of the record is called: it is carried. */
    static com.legend.testexecutionplan.Extension edgeRecord(com.legend.compiler.spec.typed.TypedJudgedAtEdge judged) {
        if (!(judged.judgment() instanceof com.legend.testexecutionplan.Extension record)) {
            throw new IllegalStateException("a door's judged assert's record is no test plan extension: "
                    + judged.name());
        }
        return record;
    }

    /** A side planned as {@link #evalSide} plans it, as a plan value: the constant the compiler answered (the
     *  program's tokens, or their join: {@code joined}), else the wrapped side's plan. */
    static PlannedSide plannedSide(TypedSpec value, List<TypedSpec> letPrefix, SpecCompiler specs,
            BodyDriver.ExecEnv env, boolean identity, HostSides.Fold fold,
            java.util.function.@com.legend.base.Nullable BiFunction<TypedSpec, java.util.Set<String>,
                    TypedSpec> hook) {
        // a side a door took a print off (AGENTS.md, "the print rule", 2026-11-28) is its operand, planned as any side
        // is, under the door's typed record of the print, which the plan holds as the edge's extension and the run hands
        // to its edge with the operand's rows (TestPlan.Side.Printed). Nothing here knows which door, or which print
        if (value instanceof com.legend.compiler.spec.typed.TypedPrinted printed) {
            // the one place that sees both the compiler's and the plan's types (THE WALL keeps each from the other):
            // the door's record is both, which SystemArchitectureTest.aDoorsPrintIsAPlanExtension holds where it is compiled
            if (!(printed.print() instanceof com.legend.testexecutionplan.Extension print)) {
                throw new IllegalStateException("a door's print record is no test plan extension: "
                        + printed.print().getClass().getName());
            }
            PlannedSide p = plannedSide(printed.operand(), letPrefix, specs, env, false, HostSides.Fold.NONE, hook);
            if (p.kind() == Kind.CONSTANT) {
                throw new com.legend.error.NotImplementedException("a printed side whose operand the compiler"
                        + " answered: nothing was fetched to print");
            }
            ExprType answers = printed.info();
            TestPlan.Side.Printed.Answers kind = answers.multiplicity().isMany() ? TestPlan.Side.Printed.Answers.LINES
                    : answers.type() == Type.Primitive.STRING ? TestPlan.Side.Printed.Answers.TEXT
                    : answers.type() == Type.Primitive.INTEGER ? TestPlan.Side.Printed.Answers.INTEGER
                    : answers.type() == Type.Primitive.BOOLEAN ? TestPlan.Side.Printed.Answers.BOOLEAN
                    : null;
            if (kind == null || answers.multiplicity().isMany() && answers.type() != Type.Primitive.STRING) {
                throw new IllegalStateException("a door's print answers a String, its lines, an Integer or a Boolean,"
                        + " not " + answers);
            }
            // a print of one value: an operand that holds none leaves the side empty where one value is declared
            boolean oneValue = p.kind() == Kind.VALUES && !printed.operand().info().multiplicity().isMany();
            return new PlannedSide(new TestPlan.Side.Printed(p.side(), kind, oneValue, print), p.kind(), p.wrapped(),
                    p.answered(), p.root(), p.schema());
        }
        BodyDriver.PlannedValue pv = BodyDriver.planHostSide(value, letPrefix, specs, env, identity, fold, hook);
        BodyDriver.WrappedSide side = pv.side();
        if (side == null) {
            TypedSide answered = java.util.Objects.requireNonNull(pv.answered(), "a side neither planned nor answered");
            return new PlannedSide(constantSide(answered, pv.joined()), Kind.CONSTANT, null, answered, null, null);
        }
        return plannedOf(side, env, true, pv.root());
    }

    /** {@code w}'s plan value: a graph fetch's one-cell statement; a grid's typed rows (a late-bound grid framed by
     *  the database's reported columns; a dynamic pivot nothing names as a keyed result; a grid under assertion
     *  stabilized); a value root's one-column rows. */
    static PlannedSide plannedOf(BodyDriver.WrappedSide w, BodyDriver.ExecEnv env0, boolean assertBoundary,
            @com.legend.base.Nullable TypedSpec root) {
        // planned on the side's own target: a side routed to the graph's system database names it, so a program
        // running it beside the body's own sends it there (per-statement routing, 2026-11-03)
        BodyDriver.ExecEnv env = env0.withTarget(w.target());
        ExprType info = w.shapeInfo();
        return switch (w.shape()) {
            case GRAPH -> new PlannedSide(new TestPlan.Side.Rows(objectsPlan(w, env)), Kind.GRAPH, w, null,
                    root, null);
            case TABULAR -> tabularPlanned(w, env, assertBoundary, root);
            // a side that is a UNION ALL read in its branches' order, the order the database judge numbers it by
            // (2026-11-06, the final audit: the two judges read one order)
            case SCALAR, COLLECTION -> new PlannedSide(sideOf(rowsPlan(withFrames(
                    VerdictSql.inBranchOrder(w.plan()), env), TypedRows.schema(info), env)),
                    Kind.VALUES, w, null, root, null);
        };
    }

    /** A constant side's rows: its text cells, as the runner hands a constant side's (I2, 2026-11-07: the one-side
     *  route that ran a planned side in place deleted with the walk -- a side's rows are a verdict step's). */
    static List<List<Object>> constantRows(PlannedSide p) {
        if (!(p.side() instanceof TestPlan.Side.Constant c)) {
            throw new IllegalStateException("a planned side's rows are read by its verdict step, never in place");
        }
        List<List<Object>> rows = new ArrayList<>(c.cells().size());
        for (List<String> row : c.cells()) {
            rows.add(new ArrayList<Object>(row));
        }
        return rows;
    }

    /** {@code p}'s shape as the plan carries it (the plan-as-data design's step 4, 2026-11-08): every fact its
     *  shaping reads, decided here from the side's declared type, so the run shapes the rows from the plan alone. A
     *  constant side's text is read back here, at planning, and checked against the compiler's value (a difference is
     *  the plan's text being wrong, raised by name). (Its plan-style parameter, never read: deleted 2026-12-02, the
     *  one-edition program's L2, census C43.) */
    static com.legend.testexecutionplan.SideShape shapeOf(PlannedSide p) {
        if (p.side() instanceof TestPlan.Side.Printed printed) {
            // the side the judge is handed is the value the print answers: one String, Integer or Boolean, or the
            // text's lines (the run hands it the edge's print of the operand's rows, TestRunner.printed)
            boolean lines = printed.answers() == TestPlan.Side.Printed.Answers.LINES;
            String type = switch (printed.answers()) {
                case TEXT, LINES -> "String";
                case INTEGER -> "Integer";
                case BOOLEAN -> "Boolean";
            };
            return new com.legend.testexecutionplan.SideShape(com.legend.testexecutionplan.SideShape.Kind.VALUES, type,
                    List.of(), List.of(), false, !lines, lines ? 0 : 1, lines ? "[*]" : "[1]", false, false, false);
        }
        return switch (p.kind()) {
            case WRITTEN -> throw new IllegalStateException("a written side's shape is its read's (JudgePlans.read)");
            case CONSTANT -> {
                TypedSide answered = java.util.Objects.requireNonNull(p.answered(), "a constant side's value");
                decodeConstant((TestPlan.Side.Constant) p.side(), answered, constantRows(p));
                yield sideShape(com.legend.testexecutionplan.SideShape.Kind.CONSTANT, answered.returnType(), List.of(),
                        List.of(), false, answered instanceof TypedSide.Scalar, 0, "", false, false, false);
            }
            case GRAPH -> sideShape(com.legend.testexecutionplan.SideShape.Kind.GRAPH,
                    p.wrappedSide().shapeInfo().type().typeName(), List.of(), List.of(), false, false, 0, "", false,
                    false, false);
            case TABULAR, KEYED -> {
                Type.RelationType schema = java.util.Objects.requireNonNull(p.schema(), "a grid's schema");
                Type t = p.wrappedSide().shapeInfo().type();
                List<com.legend.testexecutionplan.SideShape.Column> templates = new ArrayList<>();
                if (p.kind() == Kind.KEYED) {
                    for (Type.Column c : schema.dynamicColumns()) {
                        templates.add(shapeColumn(c));
                    }
                }
                List<com.legend.testexecutionplan.SideShape.Column> columns = new ArrayList<>();
                for (Type.Column c : schema.columns()) {
                    columns.add(shapeColumn(c));
                }
                yield sideShape(p.kind() == Kind.KEYED ? com.legend.testexecutionplan.SideShape.Kind.KEYED
                        : com.legend.testexecutionplan.SideShape.Kind.TABULAR, t.typeName(), columns, templates,
                        oneCarrier(t), false, 0, "", false, false, false);
            }
            case VALUES -> {
                BodyDriver.WrappedSide w = p.wrappedSide();
                ExprType info = w.shapeInfo();
                Type type = info.type();
                boolean tdsNullRoot = type.equals(new Type.ClassType(PlatformTypes.TDS_NULL_FQN));
                boolean nullable = PlatformTypes.isAny(type) || tdsNullRoot
                        || type instanceof Type.ClassType ct && PlatformTypes.isVariant(ct);
                long lower = info.multiplicity().requireBounded("result shape").lower();
                String multiplicity = info.multiplicity().text();
                yield sideShape(com.legend.testexecutionplan.SideShape.Kind.VALUES, type.typeName(), List.of(),
                        List.of(), false, w.shape() == com.legend.plan.ResultShape.SCALAR, lower, multiplicity,
                        tdsNullRoot, nullable, PlatformTypes.isListCarrier(type));
            }
        };
    }

    private static com.legend.testexecutionplan.SideShape sideShape(com.legend.testexecutionplan.SideShape.Kind kind,
            String typeName, List<com.legend.testexecutionplan.SideShape.Column> columns,
            List<com.legend.testexecutionplan.SideShape.Column> templates, boolean oneCarrier, boolean scalar,
            long lower, String multiplicity, boolean tdsNullRoot, boolean nullableRoot, boolean listCarrier) {
        return new com.legend.testexecutionplan.SideShape(kind, typeName, columns, templates, oneCarrier, scalar, lower,
                multiplicity, tdsNullRoot, nullableRoot, listCarrier);
    }

    // (sizeWords, a required side's refusal of no rows worded at planning in the style's words: deleted with
    // stage B's B1, 2026-11-20, errors as records -- the run raises the refusal as its record)

    private static com.legend.testexecutionplan.SideShape.Column shapeColumn(Type.Column c) {
        return new com.legend.testexecutionplan.SideShape.Column(c.name(), c.type().typeName(),
                planMultiplicity(c.multiplicity()));
    }

    /** A graph fetch side's statement: its one cell, the objects' JSON array as the database built it (the side's
     *  graph root), read as a typed value of one text column -- the plan asks the database for no output text
     *  (docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md, the end state of 2026-10-27). */
    private static ExecutionPlan.TdsResult objectsPlan(BodyDriver.WrappedSide w, BodyDriver.ExecEnv env) {
        SqlQuery plan = env.read(withFrames(w.plan(), env));
        List<OutputCol> outs = plan.outputs();
        if (outs.size() != 1) {
            throw new IllegalStateException("a graph fetch side's statement answers " + outs.size() + " columns "
                    + outs.stream().map(OutputCol::name).toList() + ": its objects' array is one cell");
        }
        return new ExecutionPlan.TdsResult(ExecutionPlan.TdsResult.Shape.VALUE,
                List.of(new ExecutionPlan.Column(outs.get(0).name(), "String", new ExecutionPlan.Multiplicity(0, 1),
                        com.legend.executionplan.ColumnFacts.slot(outs.get(0).type()), null, null)),
                PlanMaker.sql(plan, env.dialect(), env.target()));
    }

    private static PlannedSide tabularPlanned(BodyDriver.WrappedSide w, BodyDriver.ExecEnv env,
            boolean assertBoundary, @com.legend.base.Nullable TypedSpec root) {
        ExprType info = w.shapeInfo();
        SqlQuery plan = w.plan();
        Type.RelationType schema = Type.schemaView(info.type());
        boolean lateBound = plan.outputs().isEmpty() && (schema == null || schema.isLateBound());
        if (lateBound) {
            // a raw grid (executeInDbToTDS, an unstamped executeInDb) has no typed outputs: a relation of no declared
            // column, the columns its result reports read from the real run (the seam program's S3c, 2026-10-30;
            // until then WireProbe.staticized framed it by a describe at planning)
            ExecutionPlan.TdsResult reported = new ExecutionPlan.TdsResult(ExecutionPlan.TdsResult.Shape.RELATION,
                    List.of(), PlanMaker.sql(env.read(withFrames(plan, env)), env.dialect(), env.target()));
            return new PlannedSide(new TestPlan.Side.Rows(reported), Kind.TABULAR, w, null, root,
                    new Type.RelationType(List.of()));
        }
        if (schema == null) {
            throw new IllegalStateException("TABULAR result without a relation root type: " + info.type().typeName());
        }
        // a row-struct column is typed nesting over a flat physical reality: the prefixed columns the join emitted
        // (flattened before any route, the keyed one included; its dynamic columns kept)
        schema = TypedRows.flat(schema);
        if (TypedRows.dynamicPivotUnnamed(plan, schema)) {
            // a side over a DYNAMIC PIVOT nothing names: its keyed plan (PlanMaker.keyed, the probe plan the server
            // runs), its keys read first and its body written for them
            SqlQuery framed = env.read(withFrames(plan, env));
            com.legend.sql.SqlSource.Pivot pivot = java.util.Objects.requireNonNull(
                    com.legend.lowering.KeyedPivot.dynamic(framed), "a dynamic pivot side whose plan holds no such pivot");
            ExecutionPlan.Keyed keyed = PlanMaker.keyed(framed, pivot, schema, env.dialect(), env.target(),
                    env.plan().style());
            return new PlannedSide(new TestPlan.Side.KeyedRows(keyed), Kind.KEYED, w, null, root, schema);
        }
        // a grid that is a UNION ALL read in its branches' order, the order the database judge numbers it by
        // (2026-11-06, the final audit: the two judges read one order)
        plan = VerdictSql.inBranchOrder(plan);
        if (assertBoundary) {
            // ASSERT-BOUNDARY determinism (user design, 2026-08-29; the rule of the legacy TDS canon wrap this side
            // no longer rides, kept on the plan path): a grid under assertion is deterministically ordered even when
            // the test forgot to sort -- a FEATURE of the assert surface, always on; ScanOrder is the one key owner
            // (the corpus lane's test-only scan-order pass that once found this order in place was deleted
            // 2026-11-30, step 8's part B's B9, carried by step 9).
            plan = ScanOrder.stabilize(plan);
        }
        plan = withFrames(plan, env);
        // a grid's cells typed from the driver: a temporal cell by the database's own kind (a DATE a day)
        return new PlannedSide(sideOf(rowsPlan(plan, schema, env)), Kind.TABULAR, w, null,
                root, schema);
    }

    /** Whether a side of type {@code t} is ONE carrier in the engine's {@code Result.values} (a relation's or a TDS's
     *  type): read where the side is shaped, carried on the judged side as a fact ({@link TypedSide#envelopeCarriers}). */
    private static boolean oneCarrier(Type t) {
        return Type.schemaView(t) != null || PlatformTypes.isTdsType(t);
    }

    /** A compiler multiplicity in the plan's form, or null where none is known. */
    private static ExecutionPlan.@com.legend.base.Nullable Multiplicity planMultiplicity(
            com.legend.compiler.element.type.@com.legend.base.Nullable Multiplicity m) {
        return m == null ? null : com.legend.plan.PlanColumns.multiplicity(m);
    }

    // ---- a constant side: the program's text in the plan, read back by its column's type (S2f) ------------------

    /** The constant a fold answered, as the plan's constant side: one column {@code value} of the value's declared
     *  type, one row per value, each cell the value's text -- a String itself, an Integer its digits, a Boolean its
     *  word (the three kinds the folds admit; another kind refused by name); {@code joined} marks the compiler's join
     *  of the program's constant tokens (the user's ruling, 2026-10-30). */
    static TestPlan.Side.Constant constantSide(TypedSide answered, boolean joined) {
        String type = answered.returnType();
        List<Object> values = switch (answered) {
            case TypedSide.Scalar s -> java.util.Collections.singletonList(s.value());
            case TypedSide.Collection c -> c.values();
            default -> throw new com.legend.error.NotImplementedException("a constant side of a "
                    + answered.getClass().getSimpleName() + ": the folds answer a scalar or a collection");
        };
        ExecutionPlan.Multiplicity multiplicity = answered instanceof TypedSide.Scalar s
                ? new ExecutionPlan.Multiplicity(s.value() == null ? 0 : 1, 1)
                : new ExecutionPlan.Multiplicity(0, null);
        List<List<String>> cells = new ArrayList<>(values.size());
        for (Object v : values) {
            cells.add(java.util.Collections.singletonList(constantText(v, type)));
        }
        return new TestPlan.Side.Constant(
                List.of(new ExecutionPlan.Column("value", type, multiplicity, null, null, null)), cells, joined);
    }

    private static @com.legend.base.Nullable String constantText(@com.legend.base.Nullable Object v, String type) {
        return switch (v) {
            case null -> null;
            case String s -> s;
            case Boolean b -> b.toString();
            case Number n when !(n instanceof Double) && !(n instanceof Float)
                    && !(n instanceof java.math.BigDecimal) -> n.toString();
            default -> throw new com.legend.error.NotImplementedException("a constant side's " + type
                    + " cell carried as " + v.getClass().getSimpleName()
                    + ": the folds admit String, Integer and Boolean");
        };
    }

    /** A constant side's cells read back by its column's declared type -- the plan's text, not the compiler's value
     *  -- and checked against that value: a difference is the plan's text being wrong, raised by name, never a
     *  fallback to the value. */
    static TypedSide decodeConstant(TestPlan.Side.Constant c, TypedSide answered, List<List<Object>> rows) {
        String type = c.columns().get(0).type();
        List<Object> values = new ArrayList<>(rows.size());
        for (List<Object> row : rows) {
            Object cell = row.get(0);
            values.add(switch (cell) {
                case null -> null;
                case String s -> constantValue(s, type);
                default -> throw new IllegalStateException("a constant side's cell is its text, not a "
                        + cell.getClass().getSimpleName());
            });
        }
        TypedSide decoded = answered instanceof TypedSide.Scalar
                ? new TypedSide.Scalar(values.isEmpty() ? null : values.get(0), answered.returnType())
                : new TypedSide.Collection(values, answered.returnType());
        List<Object> expected = switch (answered) {
            case TypedSide.Scalar s -> java.util.Collections.singletonList(s.value());
            case TypedSide.Collection col -> col.values();
            default -> throw new IllegalStateException("a constant side's value is a scalar or a collection");
        };
        if (!sameConstants(expected, values)) {
            throw new IllegalStateException("a constant side read back from the plan's text differs from the"
                    + " compiler's value: " + values + " against " + expected);
        }
        return decoded;
    }

    private static boolean sameConstants(List<Object> expected, List<Object> read) {
        if (expected.size() != read.size()) {
            return false;
        }
        for (int i = 0; i < expected.size(); i++) {
            Object e = expected.get(i);
            Object r = read.get(i);
            boolean same = e instanceof Number en && r instanceof Number rn
                    ? en.toString().equals(rn.toString())
                    : java.util.Objects.equals(e, r);
            if (!same) {
                return false;
            }
        }
        return true;
    }
}
