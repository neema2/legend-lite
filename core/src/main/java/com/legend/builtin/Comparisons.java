// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.builtin;

import com.legend.model.FunctionId;

import java.util.List;

/**
 * THE COMPARISON FAMILIES (step 6B, slice 7, T1; the plan is
 * {@code docs/records/edition-homework/step-6b/slice-7-PLAN-2026-11-28.md}, section 10). A comparison is one of ten
 * families: an equality, an identity, four orderings, two memberships, a position, a de-duplication. A pass that
 * reads a comparison's STRUCTURE (a join's condition, a rewrite to EXISTS, a membership's list, a fold of two written
 * values) asks a family here, never one function's id list or name, so that every function of a family is treated
 * alike. Today each family holds lite's own overloads and nothing else, so asking a family is asking what was asked
 * before; slice T2 puts the compatibility doors' functions beside them.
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

    /** Lite's overload the function {@code id} stands beside in its family: {@code id} itself, for one of lite's
     *  own. What the type-checker's table of comparisons is read by. */
    public static FunctionId lites(FunctionId id) {
        return id;
    }

    /** The qualified name a pass that recognises a comparison by its NAME compares against: the name of lite's
     *  function of the family {@code qualifiedName} is in; {@code qualifiedName} itself, for one of lite's own and
     *  for a function of no family. */
    public static String name(String qualifiedName) {
        return qualifiedName;
    }
}
