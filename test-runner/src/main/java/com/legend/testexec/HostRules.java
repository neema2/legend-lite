// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

/**
 * WHAT THE HOST JUDGE JUDGES A VERDICT BY (census C1's step 2c, 2026-11-17), carried through the host judge's
 * comparisons: the equality function the body's code compares by ({@link HostEquality}, named by the body's plan; P7 of the one-edition program, reworked in
 * its L3, 2026-12-02: until then a flag, whether the body's equality was lite's). The plan's judging rules went
 * 2026-11-18 (train 17, the orchestrator's ruling): a Float's tolerance and a Decimal's scale were the forms' then; both
 * went 2026-11-24 (B3 steps 1a and 1b: a Decimal by value and a Float exactly, on every route). The run hook's
 * forms it carried beside the equality went 2026-12-03 (the one-edition program's L7, C29b: they held a caught error's
 * words alone, which the host judge never read; the hearing words a caught error, {@link EdgeHearing#caught}).
 */
public record HostRules(HostEquality equality) {

    /** Lite's equality. */
    public static final HostRules LITE = new HostRules(HostEquality.LITES);

    public HostRules {
        java.util.Objects.requireNonNull(equality, "a body's verdicts are judged by the equality its code compares by");
    }

    /** Whether an Integer and a Decimal of one value are equal: the body's equality function's answer. */
    public boolean exactNumbersByValue() {
        return equality.exactNumbersByValue();
    }
}
