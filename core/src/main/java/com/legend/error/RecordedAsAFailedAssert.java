// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.error;

/**
 * An error a TEST PLAN records as a failed assert, said by the error itself (step 9's S1, 2026-11-30): the test-data
 * generator's refusal of a table it cannot fill ({@code testdatagen.TestDataPlanner}) fails the test that asked for the
 * data as an assert fails, where any other planning error refuses the body. Until then the generator implemented the
 * test plan's own {@code Failure.Kinded}, so the product's generator named a test-plan type; the test plan now reads
 * this marker instead ({@code testexecutionplan.Failures.of}).
 */
public interface RecordedAsAFailedAssert {
}
