// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedJsonAccess;
import com.legend.compiler.spec.typed.TypedJsonResult;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.lowering.Resolvers.ColumnResolver;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The JSON emissions of the string entry and the {@code meta::json}
 * tree reads — {@link TypedJsonAccess} navigation on the variant lane
 * and the {@link TypedJsonResult} result envelope (the seam split from
 * {@link Lowerer}: the owner of these two node kinds).
 */
final class JsonEmission {

    private JsonEmission() {
    }

    /** The two node kinds this owner lowers. */
    static boolean owns(TypedSpec n) {
        return n instanceof TypedJsonAccess || n instanceof TypedJsonResult;
    }

    static SqlExpr lower(Lowerer lw, TypedSpec n, ColumnResolver columns) {
        return n instanceof TypedJsonAccess ja ? access(lw, ja, columns)
                : result(lw, (TypedJsonResult) n, columns);
    }

    /** meta::json navigation on the variant lane (JsonChecker's
     * emissions): a member is (json -> 'key'), all members (json -> '$.*')
     * as a list, an array's elements as a list, a scalar element's text /
     * number / boolean through the '$' extraction (DuckDB renders the
     * text form ->>). */
    static SqlExpr access(Lowerer lw, TypedJsonAccess ja, ColumnResolver columns) {
        SqlExpr src = lw.scalar(ja.source(), columns);
        return switch (ja.op()) {
            case MEMBER -> SqlExpr.Call.of(SqlFn.VARIANT_GET, src,
                    lw.scalar(Objects.requireNonNull(ja.key(), "member key"), columns));
            case MEMBERS -> SqlExpr.Call.of(SqlFn.VARIANT_ELEMENTS,
                    SqlExpr.Call.of(SqlFn.VARIANT_GET, src,
                            new SqlExpr.StringLit("$.*")));
            case ELEMENTS -> SqlExpr.Call.of(SqlFn.VARIANT_ELEMENTS, src);
            case TEXT -> new SqlExpr.Cast(
                    SqlExpr.Call.of(SqlFn.VARIANT_GET, src, new SqlExpr.StringLit("$")),
                    PureSql.type(Type.Primitive.STRING), SqlExpr.Reason.CARRIER);
            case NUMBER -> new SqlExpr.Cast(
                    SqlExpr.Call.of(SqlFn.VARIANT_GET, src, new SqlExpr.StringLit("$")),
                    PureSql.type(Type.Primitive.NUMBER), SqlExpr.Reason.CARRIER);
            case BOOLEAN -> new SqlExpr.Cast(
                    SqlExpr.Call.of(SqlFn.VARIANT_GET, src, new SqlExpr.StringLit("$")),
                    PureSql.type(Type.Primitive.BOOLEAN), SqlExpr.Reason.CARRIER);
            case IDENTITY -> src;
        };
    }

    /**
     * The RESULT JSON of a relation ({@link com.legend.compiler.spec.typed.TypedJsonResult}): ONE scalar subquery over
     * the chain's rows -- legend-pure's toJSON documents, TDS_JSON and TDS_JSON_KV, the product's. legend-engine's
     * result envelopes are not lowered: a compatibility door prints them at the edge where a test reads them
     * (edge.UpstreamPrints, edge.JsonWalk; part B's B8a and B8b, 2026-11-30: the text a plan style wrote around a
     * serialized root, STRING_ENTRY, gone), and the planner refuses any other reading by name.
     */
    static SqlExpr result(Lowerer lw, TypedJsonResult jr, ColumnResolver columns) {
        String alias = "_lq";   // the wrapper select's own scope — no collision possible
        SqlSelect rel = lw.relation(jr.chain());
        SqlQuery inner = rel;
        SqlExpr envelope;
        boolean bareTdsJson = jr.kind() == TypedJsonResult.Kind.TDS_JSON;
        Columns c = columns(rel, jr.chain(), alias, bareTdsJson,
                bareTdsJson ? "toJSON" : "tdsToJSONKeyValueObjectString");
        SqlExpr rows = new SqlExpr.JsonArrayAgg(new SqlExpr.JsonObject(List.of(
                new SqlExpr.StringLit("values"), new SqlExpr.JsonArray(c.cells()))));
        if (!bareTdsJson) {
            // tdsRowToJSONKeyValueObject: one object per row keyed by
            // column name — numbers/booleans bare, strings/dates quoted,
            // a NULL cell null (the JSON carrier's own rendering); an
            // empty relation is '[]'
            envelope = new SqlExpr.Call(SqlFn.COALESCE, List.of(
                    new SqlExpr.JsonArrayAgg(new SqlExpr.JsonObject(c.rowObject())),
                    new SqlExpr.Cast(new SqlExpr.StringLit("[]"), SqlType.Scalar.JSON, SqlExpr.Reason.CARRIER)));
        } else {
            // the bare toJSON(tds) document: column metadata + rows
            envelope = new SqlExpr.JsonObject(List.of(
                    new SqlExpr.StringLit("columns"), new SqlExpr.JsonArray(c.colMeta()),
                    new SqlExpr.StringLit("rows"), rows));
        }
        SqlSelect agg = new SqlSelect(
                List.of(new SqlSelect.Projection(
                        new SqlExpr.Cast(envelope, PureSql.type(Type.Primitive.STRING), SqlExpr.Reason.CARRIER),
                        "value", null)),
                false, new SqlSource.Subselect(inner, alias, null), null, List.of(),
                null, null, List.of(), null, null, List.of());
        return new SqlExpr.ScalarSubquery(agg);
    }


    /**
     * PURE'S WHOLE RESULT of an execute(...) ({@link com.legend.compiler.spec.typed.TypedResultValue}; piece 2(b), the
     * user's decision 2, 2026-12-06): ONE statement over the query's rows answering one JSON object, built by the
     * database -- {@code {"values": [{"col": value, ...}, ...], "activities": [{"sql": ..., "comment": ...}]}}. The
     * values are the rows as key-value objects (the product's toJSON vocabulary, {@link #columns}: numbers and booleans
     * bare, strings and dates quoted, a NULL cell null; {@code []} when the query answers none); the one activity the SQL
     * lite runs for the query and its comment, the answering statement's trace stamp (a plan parameter, bound when the
     * plan runs). No timing (register row S486).
     */
    static SqlQuery resultValue(Lowerer lw, com.legend.compiler.spec.typed.TypedResultValue rv) {
        String alias = "_lq";   // the wrapper select's own scope — no collision possible
        SqlSelect rel = lw.relation(rv.values());
        Columns c = columns(rel, rv.values(), alias, false, "the whole Result");
        SqlExpr rows = new SqlExpr.Call(SqlFn.COALESCE, List.of(
                new SqlExpr.JsonArrayAgg(new SqlExpr.JsonObject(c.rowObject())),
                new SqlExpr.Cast(new SqlExpr.StringLit("[]"), SqlType.Scalar.JSON, SqlExpr.Reason.CARRIER)));
        SqlExpr activity = new SqlExpr.JsonObject(List.of(
                new SqlExpr.StringLit("sql"), new SqlExpr.StringLit(rv.activitySql()),
                new SqlExpr.StringLit("comment"), lw.boundPlanParam(rv.stamp())));
        SqlExpr envelope = new SqlExpr.JsonObject(List.of(
                new SqlExpr.StringLit("values"), rows,
                new SqlExpr.StringLit("activities"), new SqlExpr.JsonArray(List.of(activity))));
        return new SqlSelect(
                List.of(new SqlSelect.Projection(
                        new SqlExpr.Cast(envelope, PureSql.type(Type.Primitive.STRING), SqlExpr.Reason.CARRIER),
                        "value", new com.legend.sql.OutputCol("value", PureSql.type(Type.Primitive.STRING), false))),
                false, new SqlSource.Subselect(rel, alias, null), null, List.of(),
                null, null, List.of(), null, null, List.of());
    }

    /** A relation's columns as the product's toJSON vocabulary writes them: the column metadata (with
     *  {@code metaType} for the bare toJSON document), each row's cells and its key-value object. */
    private record Columns(List<SqlExpr> colMeta, List<SqlExpr> cells, List<SqlExpr> rowObject) {
    }

    /** A relation's columns for a JSON document. Each document's keys are the plan's outputs, so a relation whose columns are not known when the query
     *  is planned -- a pivot whose columns nothing names, a grid whose columns only the database names -- is refused by
     *  name here, for every document at once (the narrow audits of db52f073 and 5109ebda, 2026-12-07: such a document
     *  answered no key for a generated column, the whole Result {@code "values":[{}]}, toJSON
     *  {@code {"columns":[],"rows":[{"values":[]}...]}}, tdsToJSONKeyValueObjectString {@code [{},{}]}), as
     *  {@code ProductRelationText.columns} refuses its texts. The one helper all three call is the one place. */
    private static Columns columns(SqlSelect rel, TypedSpec chain, String alias, boolean withMetaType, String what) {
        Type.RelationType schema = Type.relationSchema(chain.info().type());
        if (schema != null && !schema.dynamicColumns().isEmpty()) {
            throw new com.legend.error.NotImplementedException(what + " of a relation whose columns are not known when"
                    + " the query is planned (a pivot whose columns nothing names, or a grid whose columns only the"
                    + " database names): its keys exist only once the database is asked");
        }
        List<String> names = rel.outputs().stream().map(o -> o.name()).toList();
        List<SqlExpr> colMeta = new ArrayList<>();
        List<SqlExpr> cells = new ArrayList<>();
        List<SqlExpr> rowObject = new ArrayList<>();
        for (String name : names) {
            String typeName = "";
            String metaType = "";
            Type.Column col = schema == null ? null
                    : schema.columns().stream().filter(c -> c.name().equals(name)).findFirst().orElse(null);
            if (col != null) {
                String tn = col.type().typeName();
                int cut = tn.lastIndexOf("::");
                typeName = cut < 0 ? tn : tn.substring(cut + 2);
                // toJSON.pure: PrimitiveType / Enumeration / InvalidType
                metaType = col.type() instanceof Type.Primitive ? "PrimitiveType"
                        : col.type() instanceof Type.EnumType ? "Enumeration" : "InvalidType";
            }
            List<SqlExpr> meta = new ArrayList<>(List.of(
                    new SqlExpr.StringLit("name"), new SqlExpr.StringLit(name),
                    new SqlExpr.StringLit("type"), new SqlExpr.StringLit(typeName)));
            if (withMetaType) {
                meta.add(new SqlExpr.StringLit("metaType"));
                meta.add(new SqlExpr.StringLit(metaType));
            }
            colMeta.add(new SqlExpr.JsonObject(meta));
            cells.add(SqlExpr.Column.derived(alias, name));
            rowObject.add(new SqlExpr.StringLit(name));
            rowObject.add(SqlExpr.Column.derived(alias, name));
        }
        return new Columns(colMeta, cells, rowObject);
    }
}
