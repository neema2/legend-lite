// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;

import java.util.List;

/**
 * The string entry's ({@code meta::legend::executeLegendQuery}) value, and legend-pure's toJSON documents of a
 * relation, BY EMISSION over the query chain, lowered as ONE scalar subquery over the chain's rows. (A STYLED value,
 * legend-engine's result envelope of a relation or of a class's objects that a plan style wrote over the root, and the
 * text it {@code recorded}: gone 2026-11-30, part B's B8a -- a compatibility door prints it at the edge where a test
 * reads it, and the planner refuses any other reading by name.)
 */
public record TypedJsonResult(TypedSpec chain, Kind kind, ExprType info) implements TypedSpec {

    /** TDS_JSON: the bare {@code toJSON(tds)} document — {@code {"columns":[{name,type, metaType}],"rows":[{"values":
     *  [..]}]}} (toJSON.pure's TabularDataSet arm: type = the column type's path, metaType = PrimitiveType /
     *  Enumeration / InvalidType, empty when the type is unknown). TDS_JSON_KV: the bare
     *  {@code tdsToJSONKeyValueObjectString(tds)} document — {@code [{"col":value,...},...]} (toJSON.pure:231
     *  tdsRowToJSONKeyValueObject: one object per row keyed by column name; {@code []} when empty). STRING_ENTRY: the
     *  text a plan style wrote around a serialized root, {@code chain} the whole text (train 17 item 2, 2026-11-18). */
    public enum Kind { TDS_JSON, TDS_JSON_KV, STRING_ENTRY }

    @Override
    public List<TypedSpec> children() {
        return List.of(chain);
    }

    @Override
    public TypedSpec withChildren(List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, 1, "TypedJsonResult");
        return new TypedJsonResult(kids.get(0), kind, info);
    }
    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedJsonResult(chain, kind, info);
    }
}
