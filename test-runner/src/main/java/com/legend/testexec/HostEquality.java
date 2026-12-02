// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

/**
 * THE EQUALITY FUNCTIONS THE HOST JUDGE IMPLEMENTS (P7 of the one-edition program, reworked in its L3, 2026-12-02;
 * the plan of record's item 12: "P7's {@code litesEquality} flag in the plan becomes the host judge implementing the
 * comparison function the type-checker chose"). A test body's code compares by one equality function, the one the
 * type-checker chooses for its edition; the body's plan names it ({@code BodyFacts.equality}, the function's id), and
 * the host judge judges the body's verdicts by its own implementation of THAT function. Each function the type-checker
 * can choose has one constant here, implemented independently of the product's lowering of it (tenet 5 of the six: the
 * host judge implements the rules on its own, so a disagreement catches a bug); a plan naming any other function is
 * refused by name. Nothing here is asked who is running the body: the plan says which function, and a function means
 * the same wherever it is judged.
 *
 * <p>The three differ, for the host judge, in one place: whether an Integer and a Decimal of one value are equal
 * ({@link #exactNumbersByValue}). The ids are the functions' mangled ids ({@code model.FunctionId}); the test run
 * depends on no planning library, so they are spelled here and pinned against the type-checker's choice by
 * {@code HostEqualityTest} (compatibility's tests, which see every edition's rows).
 */
public enum HostEquality {

    /** Lite's {@code meta::pure::functions::boolean::equal}: exact numbers equal by their value ({@code 1 == 1D}
     *  true; the user's ruling of 2026-11-27, "exact with exact"), a Float only with a Float. */
    LITES("meta::pure::functions::boolean::equal_Any_MANY__Any_MANY__Boolean_1_", true),

    /** legend-pure's, {@code meta::legend::lite::equalAsWritten}: a number by its written type ({@code 1 == 1D}
     *  false; register S127). */
    AS_WRITTEN("meta::legend::lite::equalAsWritten_Any_MANY__Any_MANY__Boolean_1_", false),

    /** legend-engine's, {@code meta::legend::lite::equalAsWrittenInPlace}: as written, its empty side by where the
     *  comparison runs -- a verdict the host judges never runs inside a store query, so as written. */
    AS_WRITTEN_IN_PLACE("meta::legend::lite::equalAsWrittenInPlace_Any_MANY__Any_MANY__Boolean_1_", false);

    private final String function;
    private final boolean exactNumbersByValue;

    HostEquality(String function, boolean exactNumbersByValue) {
        this.function = function;
        this.exactNumbersByValue = exactNumbersByValue;
    }

    /** The id of the function this implements, as a plan names it. */
    public String function() {
        return function;
    }

    /** Whether an Integer and a Decimal of one value are equal under this function (and a sort's tie between them is
     *  placed by family, an exact number before a Float). */
    public boolean exactNumbersByValue() {
        return exactNumbersByValue;
    }

    /** The host judge's implementation of the equality function {@code function} names; refused by name for a
     *  function it does not implement (invariant 4: never a default). */
    public static HostEquality of(String function) {
        for (HostEquality each : values()) {
            if (each.function.equals(function)) {
                return each;
            }
        }
        throw new IllegalArgumentException("the host judge implements no equality function " + function
                + " (testexec.HostEquality): a body's code compares by a function the type-checker chose, and each"
                + " one it can choose is implemented there");
    }
}
