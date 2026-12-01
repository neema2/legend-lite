// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.executionplan.ExecutionPlan;
import com.legend.json.Json;
import com.legend.result.Batch;
import com.legend.result.ResultSink;

import java.io.IOException;
import java.io.Writer;
import java.util.List;

/**
 * legend-engine's {@code pure/v1} execute answer, written at the edge (docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md, the
 * LEGACY writer of D6; 2026-10-27): a relation as the engine's TDS result, byte for byte in its streaming serializer's
 * layout -- {@code builder} and {@code activities} as the caller made them, then the columns' names and each row's
 * {@code values} in the engine's tokens ({@link Presenter#engine}); a graph fetch's objects as the engine's JSON
 * result, the array or the one object bare. The rows stream as they arrive; nothing is buffered but a graph fetch's
 * first object (whether it is alone decides the layout).
 */
public final class PureV1Writer implements ResultSink {

    /** A relation's envelope: the TDS builder's JSON (each column's name, Pure type and relational spelling), the SQL
     *  the relational activity carries, and the columns' names in the engine's order, the order each row's values are
     *  written in. The activity itself names its execution (its comment, {@link #activities}): written when the run
     *  has said which ({@link ResultSink#execution}; 2026-11-12, C1's second half: until then a random id the run never
     *  saw). */
    public record Envelope(String builder, String sql, List<String> names) {
        public Envelope {
            java.util.Objects.requireNonNull(sql, "sql");
            names = List.copyOf(names);
        }

        /** The activities' JSON for {@code execution}: the relational activity carrying the SQL, its comment the
         *  execution's trace id, as the JSON answer writes them. */
        public String activities(java.util.UUID execution) {
            return Json.toCompact(List.of(activity(sql, true, execution)));
        }
    }

    /** A column's type as the engine's TDS builder spells it ({@code type}, {@code relationalType}), or why the engine
     *  has no spelling of it ({@code refusal}, raised where the column is answered). */
    public record ColumnType(@com.legend.base.Nullable String type, @com.legend.base.Nullable String relationalType,
            @com.legend.base.Nullable String refusal, boolean enumeration,
            @com.legend.base.Nullable String enumerationPath) {
        public ColumnType {
            if ((refusal == null) == (type == null || relationalType == null)) {
                throw new IllegalArgumentException("a column type is its two spellings or a refusal, not both");
            }
        }

        public static ColumnType spelled(String type, String relationalType) {
            return new ColumnType(type, relationalType, null, false, null);
        }

        /** An enumeration's spelling: a stored column's builder entry, and a mapped property's read
         *  ({@code enumerationPath} null), is its two spellings ({@link #builderRelational} leaves it as it is); any
         *  other computed one's is its path alone, {@code enumerationPath} ({@link #builderType}). */
        public static ColumnType spelledEnumeration(String type, String relationalType,
                @com.legend.base.Nullable String enumerationPath) {
            return new ColumnType(type, relationalType, null, true, enumerationPath);
        }

        public static ColumnType refused(String why) {
            return new ColumnType(null, null, why, false, null);
        }
    }

    /**
     * WHAT THE ENVELOPE KNOWS OF THE QUERY, as data read before the run (2026-11-09, the user's question "why do we have
     * any callbacks?": the writer was a factory the run called with the plan, reading the compiled query): each column
     * the compiler typed, by name, its builder spelling; each primitive by the plan's short name, for a column only the
     * data names (a dynamic pivot's generated one, named with {@code pivotSeparator}); and a value's answer, its type as
     * the engine's {@code dataTypeBuilder} spells it or why lite writes no engine answer of it ({@link ValueAnswer}).
     */
    public record Facts(java.util.Map<String, ColumnType> declared, java.util.Map<String, ColumnType> primitives,
            String pivotSeparator, ValueAnswer value) {
        public Facts {
            declared = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(declared));
            primitives = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(primitives));
            java.util.Objects.requireNonNull(pivotSeparator, "pivotSeparator");
            java.util.Objects.requireNonNull(value, "value");
        }
    }

    /**
     * A VALUE'S ANSWER, as data read before the run (step 8's part B, items 8 and 9, 2026-11-30): the query's result
     * {@code shape} ({@code SCALAR} or {@code COLLECTION}: {@code plan.ResultShape}'s name) and its element's type as
     * legend-engine's {@code dataTypeBuilder} spells it ({@code type}: the plan root's {@code DataTypeResultType}, a
     * primitive's short name -- ASKED of legend-engine 4.145.0, slice R's oracle: {@code Integer}, {@code String},
     * {@code Boolean}, {@code Float}, {@code DateTime}), or why lite writes no engine answer of it ({@code refusal}: a
     * class instance, an enumeration, a structure -- what legend-engine answers for those is unasked); and, where the
     * value is a mapped property's plain read, the physical column's name as the store declares it ({@code plainColumn},
     * {@link #valueLabel}).
     */
    public record ValueAnswer(String shape, @com.legend.base.Nullable String type,
            @com.legend.base.Nullable String refusal, @com.legend.base.Nullable String plainColumn,
            boolean plainQuoted) {
        public ValueAnswer {
            java.util.Objects.requireNonNull(shape, "shape");
            if ((type == null) == (refusal == null)) {
                throw new IllegalArgumentException("a value's answer is its type or a refusal, not both");
            }
            if (plainColumn == null && plainQuoted) {
                throw new IllegalArgumentException("a value that reads no plain column has no quoted column");
            }
        }

        /** A value's answer that is no mapped property's plain read. */
        public ValueAnswer(String shape, @com.legend.base.Nullable String type, @com.legend.base.Nullable String refusal) {
            this(shape, type, refusal, null, false);
        }
    }

    /** A value's envelope (step 8's part B, item 8, 2026-11-30): legend-engine's relational result whose builder is a
     *  {@code dataTypeBuilder} (4.145.0, READ: {@code RelationalResult.java}:354-365, {@code DataTypeBuilder.java}:
     *  {@code _type} then {@code type}, the plan root's result type), in the same frame as a relation's
     *  ({@code RelationalResultToJsonDefaultSerializer}): the activity carrying {@code sql}, and one column, labelled as
     *  the statement that answered labels it -- legend-engine's label is its own SQL's (the JDBC column label,
     *  {@code RelationalResult.java}:174: {@code COUNT(*)} on H2, {@code count_star()} on DuckDB), lite's the
     *  {@code value} its own statement names (register S447: SQL text is never promised, CP-4). */
    public static Envelope valueEnvelope(ValueAnswer value, String sql) {
        return valueEnvelope(value, sql, VALUE_COLUMN);
    }

    /** {@link #valueEnvelope(ValueAnswer, String)} with its one column labelled {@code label} ({@link #valueLabel}). */
    public static Envelope valueEnvelope(ValueAnswer value, String sql, String label) {
        if (value.refusal() != null) {
            throw new com.legend.error.NotImplementedException(value.refusal());
        }
        java.util.Map<String, Object> builder = new java.util.LinkedHashMap<>();
        builder.put("_type", "dataTypeBuilder");
        builder.put("type", value.type());
        return new Envelope(Json.toCompact(builder), sql, List.of(label));
    }

    /**
     * The label of a value's one column (the user's ruling of 2026-11-30 on S447: "how complex/expensive is it to match
     * the column name": matched where the value is a mapped property's plain read, recorded where it is computed).
     * legend-engine's label is its own SQL's JDBC label ({@code RelationalResult.java}:174); for a plain read its SQL
     * selects the physical column unaliased ({@code select "root".region from ...}), so the label is the column's name
     * as the database reports an unquoted identifier: ASKED, H2 folds it to upper case ({@code REGION}, {@code YEAR}),
     * DuckDB keeps it ({@code region}, {@code year}). Lite labels such a value so -- the plain read the door sees
     * ({@link ValueAnswer#plainColumn}) that the plan states a store for ({@code column.store()}: lite's statement reads
     * that column, not a computation or a cast of it) -- a quoted column's name as written, a bare one as the database
     * labels a name its SQL selects bare ({@code bareNameLabel}: the plan's database's dialect's,
     * {@code PureText.bareNameLabel}: H2 folds it to upper case, DuckDB keeps it; any other database's labelling not
     * asked of legend-engine, so no label stated); any other value is labelled {@code value}, the name lite's own
     * statement gives it (S447).
     */
    public static String valueLabel(ValueAnswer value, ExecutionPlan.Column column,
            java.util.function.Function<String, java.util.Optional<String>> bareNameLabel) {
        String plain = value.plainColumn();
        if (plain == null || column.store() == null) {
            return VALUE_COLUMN;
        }
        // a quoted column's name is reported as written; a bare one as the database labels it, where its dialect states
        // that (H2 and DuckDB, asked), else `value`
        return value.plainQuoted() ? plain : bareNameLabel.apply(plain).orElse(VALUE_COLUMN);
    }

    /** The one column a value's answer carries, named as the plan names it ({@code ExecutionPlan.TdsResult}: a value's
     *  elements are the rows of the column {@code value}). */
    public static final String VALUE_COLUMN = "value";

    /**
     * A PRINTED VALUE'S ANSWER (step 8's part B, item 8, 2026-11-30): a print at the end of a query, lifted at the door
     * ({@code PrintedRelations.lift}), its relation run and its text written in Java at the edge -- answered in the frame
     * legend-engine answers that query in (a relational result of a {@code dataTypeBuilder} of the print's type: ASKED,
     * legend-engine 4.145.0 on H2, the {@code print.*} requests), its activity the relation's statement, which is what
     * ran; its one value the print's, legend-pure's text of the relation (register S448: legend-engine's own value is
     * the cast of the relation's first column, one per row).
     */
    public static void printed(Writer out, String type, String sql, java.util.UUID execution, Object value)
            throws IOException {
        Envelope e = valueEnvelope(new ValueAnswer("SCALAR", type, null), sql);
        ExecutionPlan.Column column = new ExecutionPlan.Column(VALUE_COLUMN, type,
                new ExecutionPlan.Multiplicity(1, 1), null, null, null);
        StringBuilder b = new StringBuilder();
        b.append(head(e, execution)).append("{\"values\": ");
        Json.Writer values = Json.compactWriter(b);
        values.beginArray();
        Presenter.writeEngine(values, value, column);
        values.endArray();
        b.append('}').append(TAIL);
        out.write(b.toString());
        out.flush();
    }

    /** A relational answer's frame up to its first row (legend-engine's {@code RelationalResultToJsonDefaultSerializer}
     *  byte for byte): the builder, the activities naming {@code execution}, the columns' names. */
    private static String head(Envelope e, java.util.UUID execution) {
        return "{\"builder\": " + e.builder() + ", \"activities\": " + e.activities(execution)
                + ", \"result\" : {\"columns\" : " + Json.toCompact(e.names()) + ", \"rows\" : [";
    }

    /** A relational answer's frame after its last row. */
    private static final String TAIL = "]}}";

    /**
     * A VALUE THE PROGRAM WROTE, answered with nothing sent (step 8's part B, item 8, 2026-11-30): a plan's constant
     * answer ({@code ExecutionPlan.Constant}: a String or Boolean literal lite folds, register S199) written bare, as
     * legend-engine's server writes the {@code ConstantResult} its executor answers for a constant plan (4.145.0, READ:
     * {@code ManageConstantResult.java}:28-43, the standard object mapper's text of the value; ASKED: {@code |'abc'}
     * answers {@code "abc"}, {@code |[1,2,3]} answers {@code [1,2,3]}): one value bare where the value is at most one,
     * else a JSON array. legend-engine itself sends a written value under {@code ->from} to the database and answers
     * the relational envelope (register S449). A storeless query's value, which the database computes, is written by it
     * too ({@code EngineAnswers.bare}): legend-engine answers that query a {@code ConstantResult} its own Java computes.
     */
    public static ResultSink bare(Writer out) {
        return new Bare(out);
    }

    private static final class Bare implements ResultSink {
        private final Writer out;
        private @com.legend.base.Nullable ExecutionPlan.Column bareColumn;
        private final List<Json.Node> values = new java.util.ArrayList<>();

        Bare(Writer out) {
            this.out = out;
        }

        @Override
        public void columns(List<ExecutionPlan.Column> columns) {
            if (columns.size() != 1) {
                throw new IllegalStateException("a constant answer is one column; given " + columns.size());
            }
            bareColumn = columns.get(0);
        }

        @Override
        public void batch(Batch batch) {
            ExecutionPlan.Column c = java.util.Objects.requireNonNull(bareColumn, "the columns come before a batch");
            for (int r = 0; r < batch.size(); r++) {
                values.add(Presenter.engine(batch.get(r, 0), c));
            }
        }

        @Override
        public void end() throws IOException {
            ExecutionPlan.Column c = java.util.Objects.requireNonNull(bareColumn, "the columns come before the end");
            Integer upper = c.multiplicity().upper();
            boolean one = upper != null && upper <= 1;
            if (one && values.size() > 1) {
                throw new IllegalStateException("a constant of at most one value answered " + values.size());
            }
            out.write(Json.toCompact(one ? (values.isEmpty() ? Json.nil() : values.get(0)) : new Json.Arr(values)));
            out.flush();
        }
    }

    /**
     * The relational type legend-engine's TDS builder gives a column (the user's ruling of 2026-11-30 on S454, "how
     * complex/expensive is it to match the column name and varchar(8192)?": matched). READ, 4.145.0:
     * {@code TDSSelectQueryToTDSResultType} ({@code core_relational/relational/relationalMappingExecution.pure}:72-117)
     * types a column by its relational type, else its property mapping's column, else by {@code inferSourceDataType}
     * (:888-902), which is {@code meta::relational::mapping::pureTypeToDataType} (:878-886): a String
     * {@code VARCHAR(8192)}, an Integer {@code BIGINT}, any other type the general map ({@code fromPure::pureTypeToDataType},
     * lite's {@link UpstreamRelationType#relationalSpelling}). A column the plan states no store for ({@code computed}:
     * its {@code store} fact null) is such a column; a stored one keeps the general map's spelling of its type (ASKED: a store
     * column's {@code VARCHAR(1024)} and {@code INTEGER}, the {@code tds} request; a computed one's {@code VARCHAR(8192)}
     * and {@code BIGINT}, the {@code cell.*} and {@code raise.toOneOfEmpty} requests).
     */
    static @com.legend.base.Nullable String builderRelational(ColumnType t, boolean computed) {
        String general = java.util.Objects.requireNonNull(t.relationalType(), "a spelled column's relational type");
        if (t.enumeration()) {
            // an enumeration: a stored column's builder entry is lite's String with the general map's type, an
            // enumeration-mapped property's as legend-engine writes it; a COMPUTED one's has no relational type, as
            // legend-engine writes it (READ, 4.145.0: inferSourceDataType answers nothing for an enumeration,
            // relationalMappingExecution.pure:888-902, and its result mapper leaves the null out; ASKED,
            // `extend(~k: r|trades::h2::Side.BUY)` answers {"name":"k","type":"trades::h2::Side"}; a register row
            // until the user's ruling of 2026-12-01 to match it, step 8's burn-down R6). A mapped property's read is
            // computed in lite's statement (the enumeration mapping's decode) and keeps its spelling: legend-engine
            // types it by its property mapping's column
            return computed && t.enumerationPath() != null ? null : general;
        }
        if (!computed) {
            return general;
        }
        return switch (java.util.Objects.requireNonNull(t.type(), "a spelled column's type")) {
            case "String" -> "VARCHAR(8192)";
            case "Integer" -> "BIGINT";
            default -> general;
        };
    }

    /** The type legend-engine's TDS builder gives a column: its spelled type, a computed enumeration's its path
     *  ({@link #builderRelational}'s rule, step 8's burn-down R6). */
    static String builderType(ColumnType t, boolean computed) {
        return computed && t.enumerationPath() != null ? t.enumerationPath()
                : java.util.Objects.requireNonNull(t.type(), "a spelled column's type");
    }

    /** A builder column's two spellings into {@code col}: its type, and its relational type where it has one. */
    static void putBuilderTypes(java.util.Map<String, Object> col, ColumnType t, boolean computed) {
        col.put("type", builderType(t, computed));
        String relational = builderRelational(t, computed);
        if (relational != null) {
            col.put("relationalType", relational);
        }
    }

    /** A relation's envelope for the columns the run announced: each column's builder entry by the type the compiler
     *  gave it (a column only the data names -- a dynamic pivot's -- by its plan type, a primitive), the relational
     *  activity carrying {@code sql}, and the columns' names as the engine labels them. Moved from the server's
     *  pure/v1 API with the facts it reads (2026-11-09). */
    public static Envelope envelope(Facts facts, String sql, List<ExecutionPlan.Column> columns) {
        List<java.util.Map<String, Object>> builderColumns = new java.util.ArrayList<>();
        List<String> names = new java.util.ArrayList<>();
        for (var c : columns) {
            // a column's type is the compiler's, under its name as the plan spells it or as a cast presents it (a
            // pivot's generated name quoted); a column only the data names -- a dynamic pivot's generated one -- has
            // none, and is typed by its plan type, a primitive; any other column the compiler did not type is refused
            String name = Presenter.presentedName(c.name());
            ColumnType t = facts.declared().containsKey(c.name()) ? facts.declared().get(c.name())
                    : facts.declared().containsKey(name) ? facts.declared().get(name)
                    : c.name().contains(facts.pivotSeparator())
                            // (the plan names a primitive by its short name, the table by its path: every dynamic
                            // pivot's engine answer was refused until 2026-10-27, found by the PCT read as the engine's
                            // adapter reads it, the result boundary program's stage 1, step 3)
                            ? primitive(facts, c)
                            : null;
            if (t == null) {
                throw new IllegalStateException("column '" + c.name() + "' is none the compiler typed: "
                        + facts.declared().keySet());
            }
            if (t.refusal() != null) {
                throw new com.legend.error.NotImplementedException(t.refusal());
            }
            java.util.Map<String, Object> col = new java.util.LinkedHashMap<>();
            col.put("name", name);
            putBuilderTypes(col, t, c.store() == null);
            builderColumns.add(col);
            names.add(name);
        }
        java.util.Map<String, Object> builder = new java.util.LinkedHashMap<>();
        builder.put("_type", "tdsBuilder");
        builder.put("columns", builderColumns);
        return new Envelope(Json.toCompact(builder), sql, names);
    }

    /** The Arrow answer's schema metadata for the columns the run announced (measured against legend-engine 4.145.0,
     *  2026-10-08): {@code legend.builder}, the TDS builder as the JSON answer's; {@code legend.activities}, the
     *  activities WITHOUT their {@code _type}; {@code legend.columns}, the column names. */
    public static java.util.Map<String, String> arrowMetadata(Facts facts, String sql,
            List<ExecutionPlan.Column> columns, java.util.UUID execution) {
        Envelope e = envelope(facts, sql, columns);
        java.util.Map<String, String> m = new java.util.LinkedHashMap<>();
        m.put("legend.builder", e.builder());
        m.put("legend.activities", Json.toCompact(List.of(activity(sql, false, execution))));
        m.put("legend.columns", Json.toCompact(e.names()));
        return m;
    }

    /**
     * The relational activity, carrying the SQL: with its {@code _type} first, as the JSON answer writes it, or
     * without, as the Arrow answer's metadata does (measured, 4.145.0). Its comment names {@code execution}, the
     * execution that ran the SQL, as upstream's {@code RelationalExecutionActivity(sqlQuery, sqlComment)} carries the
     * comment processed with its {@code execID} ({@code RelationalExecutor.java:332,351}).
     */
    /** An execution's trace comment, as legend-engine's executor writes one per execution (moved here from
     *  ExecutionPlan, 2026-11-15, phase D's D1.4: the plan's activity rows carry the id, the edge's comment around it;
     *  this writer goes to the edge at D1.8). */
    static String traceComment(java.util.UUID id) {
        return "-- \"executionTraceID\" : \"" + id + "\"";
    }

    public static java.util.Map<String, Object> activity(String sql, boolean typed, java.util.UUID execution) {
        java.util.Map<String, Object> activity = new java.util.LinkedHashMap<>();
        if (typed) {
            activity.put("_type", "relational");
        }
        activity.put("comment", traceComment(execution));
        activity.put("sql", sql);
        return activity;
    }

    private static ColumnType primitive(Facts facts, ExecutionPlan.Column c) {
        ColumnType t = facts.primitives().get(c.type());
        if (t == null) {
            throw new IllegalStateException("the generated column '" + c.name() + "' of type " + c.type()
                    + " is no primitive");
        }
        return t;
    }

    private final Writer out;
    private final ExecutionPlan.TdsResult.Shape shape;
    private final java.util.function.Function<List<ExecutionPlan.Column>, Envelope> envelope;
    private List<ExecutionPlan.Column> columns = List.of();
    /** The execution that ran the SQL, which the activity reports: given where the writer is made (the door's id), so a
     *  writer made after the run is given it too; null for a graph fetch's, which reports none. */
    private final java.util.@com.legend.base.Nullable UUID execution;
    private int[] order = new int[0];
    private long rows;
    private @com.legend.base.Nullable String firstObject;

    private PureV1Writer(Writer out, ExecutionPlan.TdsResult.Shape shape,
            java.util.function.Function<List<ExecutionPlan.Column>, Envelope> envelope,
            java.util.@com.legend.base.Nullable UUID execution) {
        this.out = out;
        this.shape = shape;
        this.envelope = envelope;
        this.execution = execution;
    }

    /** A relation's answer, its envelope made from the columns the stream announces (a dynamic pivot's columns are
     *  known only once its keys are read), its activity naming {@code execution}: the id the run's DOOR minted, given
     *  where the writer is made -- before the run, or after it from the rows a run collected -- and refused by name
     *  where there is none (2026-11-12, the exec-id item: until then the run told it, and a writer made after the run
     *  was told nothing). */
    public static PureV1Writer relation(Writer out,
            java.util.function.Function<List<ExecutionPlan.Column>, Envelope> envelope,
            java.util.@com.legend.base.Nullable UUID execution) {
        return new PureV1Writer(out, ExecutionPlan.TdsResult.Shape.RELATION, envelope, ran(execution));
    }

    /** A value's answer (step 8's part B, item 8, 2026-11-30): the elements a statement answered, one a row, under
     *  {@code envelope} ({@link #valueEnvelope}), in a relation's frame, as legend-engine's default serializer writes a
     *  relational result of a {@code dataTypeBuilder}. */
    public static PureV1Writer value(Writer out, Envelope envelope, java.util.@com.legend.base.Nullable UUID execution) {
        return new PureV1Writer(out, ExecutionPlan.TdsResult.Shape.VALUE, columns -> envelope, ran(execution));
    }

    /** {@code execution}, refused by name where there is none: an answer's activity reports the execution that ran its
     *  SQL. */
    public static java.util.UUID ran(java.util.@com.legend.base.Nullable UUID execution) {
        if (execution == null) {
            throw new IllegalStateException("the run named no execution before its columns: the activity reports the"
                    + " execution that ran its SQL (ResultSink.execution)");
        }
        return execution;
    }

    /** A graph fetch's answer: the objects, no builder of columns. */
    public static PureV1Writer objects(Writer out) {
        return new PureV1Writer(out, ExecutionPlan.TdsResult.Shape.OBJECTS, columns -> {
            throw new IllegalStateException("not reached: a graph fetch's answer has no envelope of columns");
        }, null);
    }

    /** {@inheritDoc} The run names the execution this writer was made for, or another, refused by name: one answer is
     *  one execution's. A graph fetch's reports none. */
    @Override
    public void execution(java.util.UUID id) {
        if (execution != null && !execution.equals(id)) {
            throw new IllegalStateException("the run named execution " + id + ", and this answer's writer was made for "
                    + execution + ": one answer is one execution's");
        }
    }

    @Override
    public void columns(List<ExecutionPlan.Column> columns) throws IOException {
        this.columns = List.copyOf(columns);
        if (shape == ExecutionPlan.TdsResult.Shape.OBJECTS) {
            return;
        }
        Envelope e = envelope.apply(this.columns);
        // each row's values in the engine's column order, read from the plan's columns by the name the engine labels
        // each with (Presenter.presentedName: a pivot's generated column quoted)
        List<String> names = e.names();
        if (shape == ExecutionPlan.TdsResult.Shape.VALUE) {
            // a value's one column, whatever its label (valueLabel): the plan's one column
            if (columns.size() != 1 || names.size() != 1) {
                throw new IllegalStateException("a value's answer is one column; the plan announced "
                        + columns.stream().map(ExecutionPlan.Column::name).toList());
            }
            order = new int[] {0};
            out.write(head(e, ran(execution)));
            return;
        }
        order = new int[names.size()];
        for (int i = 0; i < names.size(); i++) {
            order[i] = -1;
            for (int j = 0; j < columns.size(); j++) {
                if (Presenter.presentedName(columns.get(j).name()).equals(names.get(i))) {
                    order[i] = j;
                }
            }
            if (order[i] < 0) {
                throw new IllegalStateException("the engine's column '" + names.get(i) + "' is none of the plan's "
                        + columns.stream().map(ExecutionPlan.Column::name).toList());
            }
        }
        out.write(head(e, ran(execution)));
    }

    @Override
    public void batch(Batch batch) throws IOException {
        if (shape == ExecutionPlan.TdsResult.Shape.OBJECTS) {
            for (int r = 0; r < batch.size(); r++) {
                if (!(batch.get(r, 0) instanceof String object)) {
                    throw new IllegalStateException("a graph fetch's row holds no object's JSON text: " + batch.get(r, 0));
                }
                if (rows == 0) {
                    firstObject = object;
                } else {
                    if (rows == 1) {
                        out.write("{\"builder\":{\"_type\":\"json\"},\"values\":[" + firstObject);
                    }
                    out.write("," + object);
                }
                rows++;
            }
            out.flush();
            return;
        }
        StringBuilder b = new StringBuilder();
        // each row's values written into the batch's text as they are made (the bytes of Json.toCompact over the
        // row's list: a compact writer at the root writes its arrays back to back), not a list and a text per row
        // (the payoff measurement, 2026-11-01)
        Json.Writer values = Json.compactWriter(b);
        for (int r = 0; r < batch.size(); r++) {
            b.append(rows == 0 ? "" : ",").append("{\"values\": ");
            values.beginArray();
            for (int i : order) {
                Presenter.writeEngine(values, batch.get(r, i), columns.get(i));
            }
            values.endArray();
            b.append('}');
            rows++;
        }
        out.write(b.toString());
        out.flush();
    }

    @Override
    public void end() throws IOException {
        if (shape == ExecutionPlan.TdsResult.Shape.OBJECTS) {
            if (rows == 0) {
                out.write("{\"builder\":{\"_type\":\"json\"},\"values\":[]}");
            } else if (rows == 1) {
                // one object, bare (as Pure's serialize writes a one-element collection)
                out.write("{\"builder\":{\"_type\":\"json\"},\"values\":"
                        + Json.toCompact(Json.parse(java.util.Objects.requireNonNull(firstObject))) + "}");
            } else {
                out.write("]}");
            }
            out.flush();
            return;
        }
        out.write(TAIL);
        out.flush();
    }
}
