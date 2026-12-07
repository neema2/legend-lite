// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

/**
 * A class PLANTED in the store resolver's package that makes a call and a slice through the constructors that default
 * their placement: the bite of {@code NoDefaultPlacementTest.theGuardBitesAPlantedDefault}. A test class: the guard's
 * real check reads the product's classes, never this (the placement-pass build, 2026-12-07).
 */
public final class PlantedDefaultPlacement {

    private PlantedDefaultPlacement() {
    }

    /** The defect the guard refuses: a rebuild that drops where the call was placed. */
    public static Object rebuilt(com.legend.compiler.spec.typed.TypedNativeCall c,
            com.legend.compiler.spec.typed.TypedSlice s) {
        return java.util.List.of(new com.legend.compiler.spec.typed.TypedNativeCall(c.callee(), c.args(), c.info()),
                new com.legend.compiler.spec.typed.TypedSlice(s.source(), s.start(), s.stop(), s.info(), s.function()));
    }

    /** A slice through the constructor that states its placement, handed a guess: the canonical constructor is no
     *  rebuild ({@code TypedSlice.rebuilt} carries the slice's own mark), so the guard refuses it after the type-checker
     *  too (the audit of the placement-pass build, 2026-12-07). */
    public static Object guessed(com.legend.compiler.spec.typed.TypedSlice s) {
        return new com.legend.compiler.spec.typed.TypedSlice(s.source(), s.start(), s.stop(), s.info(), s.function(),
                null);
    }

    /** A call made from another, minted inside a store query at a site the guard does not list: the audit's BLOCKER 1
     *  (an equality a membership stands for, minted inside where the membership was placed outside). */
    public static Object mintedFromACall(com.legend.compiler.spec.typed.TypedNativeCall membership) {
        return com.legend.compiler.spec.typed.TypedNativeCall.mintedInside(membership.callee(), membership.args(),
                membership.info());
    }
}
