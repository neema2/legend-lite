// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

/**
 * WHAT THE HOST JUDGE JUDGES A VERDICT BY (census C1's step 2c, 2026-11-17): the run hook's behaviours
 * ({@link HostForms}, the hearing's), carried through the host judge's comparisons, and the equality function the
 * body's code compares by ({@link HostEquality}, named by the body's plan; P7 of the one-edition program, reworked in
 * its L3, 2026-12-02: until then a flag, whether the body's equality was lite's). The plan's judging rules went
 * 2026-11-18 (train 17, the orchestrator's ruling): a Float's tolerance and a Decimal's scale were the forms' then; both
 * went 2026-11-24 (B3 steps 1a and 1b: a Decimal by value and a Float exactly, on every route).
 */
public record HostRules(HostForms forms, HostEquality equality) {

    /** Lite's behaviours, and lite's equality. */
    public static final HostRules LITE = new HostRules(LiteHostForms.STRICT, HostEquality.LITES);

    public HostRules {
        java.util.Objects.requireNonNull(forms, "an equality names the run's forms");
        java.util.Objects.requireNonNull(equality, "a body's verdicts are judged by the equality its code compares by");
    }

    /** Whether an Integer and a Decimal of one value are equal: the body's equality function's answer. */
    public boolean exactNumbersByValue() {
        return equality.exactNumbersByValue();
    }
}
