// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

/**
 * WHAT A VALUE'S KIND IS COMPARED AS where the kinds are known only when the query runs (a mixed list, a side typed
 * {@code Number} or {@code Any}): two values can be equal only where their kinds are of one family. A comparison's
 * rule passes the relation it compares by to the code that writes the comparison ({@link TaggedLists}, {@link
 * MixedEncoding#channelsOf}); nothing asks which relation it was handed. The database compares the two values either
 * way; the relation only says whether it may.
 *
 * <p>Until step 6B's slice 7 (T3, 2026-11-28) this was a flag, {@code NumberFamilies}, which the shared equality
 * also read as "is this the product's rule" in nine places; each comparison is a whole rule of its own now, lite's in
 * its own files and a compatibility door's in {@link AsWritten}, which alone names {@link #EACH_TYPE}.
 */
@FunctionalInterface
interface KindFamilies {

    /** The product's own (the user's ruling of 2026-11-27, "Yes I like the rule": exact with exact by value, a Float
     *  only with a Float): an Integer and a Decimal are one family, equal by their value whichever type holds it,
     *  and an exact number never equals a Float. */
    static final KindFamilies EXACT_TOGETHER =
            kind -> MixedEncoding.exactNumber(kind) ? "exact number" : MixedEncoding.family(kind);

    /** An Integer, a Float and a Decimal three types never equal to one another: interpreted legend-pure's answer on
     *  every pair, which the compatibility doors' comparisons keep ({@link AsWritten}; the ruling:
     *  "legend-pure's and legend-engine's modes keep their own behaviour"). */
    static final KindFamilies EACH_TYPE = MixedEncoding::family;

    /** The family {@code kind} is compared as. */
    String of(String kind);

    /** Whether a value of kind {@code a} can equal one of kind {@code b}. */
    default boolean canEqual(String a, String b) {
        return of(a).equals(of(b));
    }
}
