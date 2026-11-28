// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.builtin;

import com.legend.model.FunctionId;

import java.util.List;

/**
 * THE COMPARISON FAMILIES (slice 7, T1). A comparison is one of ten families: an equality ({@code equal},
 * {@code eq}), a membership ({@code contains}, {@code in}), a position ({@code indexOf}), a de-duplication
 * ({@code removeDuplicates}) and four orderings. A pass that asks "is this call an equality, a membership, an
 * ordering" asks a family here, never one function's id list or name, so that a family can hold more than one
 * function (T2 adds, beside each of lite's, the function a compatibility door compares by). A step that is lite's
 * alone names lite's functions ({@code Pure.AT_...}).
 *
 * <p>In this slice every family is lite's own overloads and {@link #name} answers what it is given: nothing
 * changes.
 */
public final class Comparisons {

    private Comparisons() {
    }

    public static final List<FunctionId> EQUAL = Pure.AT_BOOLEAN_EQUAL;
    public static final List<FunctionId> EQ = Pure.AT_BOOLEAN_EQ;
    public static final List<FunctionId> LESS_THAN = Pure.AT_BOOLEAN_LESS_THAN;
    public static final List<FunctionId> LESS_THAN_EQUAL = Pure.AT_BOOLEAN_LESS_THAN_EQUAL;
    public static final List<FunctionId> GREATER_THAN = Pure.AT_BOOLEAN_GREATER_THAN;
    public static final List<FunctionId> GREATER_THAN_EQUAL = Pure.AT_BOOLEAN_GREATER_THAN_EQUAL;
    public static final List<FunctionId> CONTAINS = Pure.AT_COLLECTION_CONTAINS;
    public static final List<FunctionId> IN = Pure.AT_COLLECTION_IN;
    public static final List<FunctionId> INDEX_OF = Pure.AT_COLLECTION_INDEX_OF;
    public static final List<FunctionId> REMOVE_DUPLICATES = Pure.AT_COLLECTION_REMOVE_DUPLICATES;

    /** The qualified name a pass that recognises a comparison by its name compares against: the family's, which is
     *  lite's function's. (Itself, until a family holds a second function.) */
    public static String name(String qualifiedName) {
        return qualifiedName;
    }
}
