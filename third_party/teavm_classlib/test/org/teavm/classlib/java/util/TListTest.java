// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.teavm.classlib.java.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

/**
 * The corrected TList.copyOf, run on the JVM (it is plain Java): an immutable list is answered as it is, as the JDK's
 * List.copyOf answers its own, and every other collection is copied; a null is refused either way. TeaVM copied every
 * time, and lite's records copy every list they are handed, most of them already copies (the planner's profile,
 * docs/records/compile-all-benchmark-2026-12-11).
 */
class TListTest {

    @Test
    void anImmutableListIsAnsweredAsItIs() {
        TList<String> none = TList.of();
        TList<String> one = TList.of("a");
        TList<String> two = TList.of("a", "b");
        TList<String> three = TList.of("a", "b", "c");
        TList<String> many = TList.of("a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k");
        TList<String> copied = TList.copyOf(three);
        for (TList<String> l : java.util.List.of(none, one, two, three, many, copied, TCollections.singletonList("a"),
                TCollections.<String>emptyList())) {
            assertSame(l, TList.copyOf(l));
        }
    }

    @Test
    void aMutableCollectionIsCopied() {
        TArrayList<String> mutable = new TArrayList<>();
        mutable.add("a");
        mutable.add("b");
        TList<String> copy = TList.copyOf(mutable);
        assertNotSame(mutable, copy);
        mutable.add("c");
        assertEquals(2, copy.size());
        assertEquals("b", copy.get(1));
        // a view over a mutable list is a copy too
        TList<String> view = TCollections.unmodifiableList(mutable);
        assertNotSame(view, TList.copyOf(view));
    }

    @Test
    void aNullIsRefusedEitherWay() {
        TArrayList<String> mutable = new TArrayList<>();
        mutable.add(null);
        assertThrows(NullPointerException.class, () -> TList.copyOf(mutable));
        // an immutable list may hold a null (Stream.toList's does), and a copy of it refuses it
        TList<String> withNull = new TTemplateCollections.ImmutableArrayList<>("a", null);
        assertThrows(NullPointerException.class, () -> TList.copyOf(withNull));
        assertThrows(NullPointerException.class, () -> TList.copyOf(TCollections.singletonList(null)));
    }
}
