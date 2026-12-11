// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.teavm.classlib.java.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.teavm.classlib.java.lang.TUnsupportedOperationException;

/**
 * The corrected TAbstractMap, run on the JVM (it is plain Java): its key set answers contains, remove and clear
 * through the map, opening no entry set. TeaVM 0.15.0's key set overrode iterator and size only, so
 * {@code keySet().contains} scanned every entry; an unmodifiable map's key set, which the compiler asks of the boot
 * layer's functions once per function of a model, scanned the whole platform each time (TeaVM's own change, released
 * in 0.16.0). The map here answers its lookups directly and counts the entry sets it hands out, so a key set that
 * scans is seen.
 */
class TAbstractMapTest {

    /** A map answering its lookups directly, counting the entry sets it hands out. */
    private static final class CountingMap extends TAbstractMap<String, Integer> {
        final LinkedHashMap<String, Integer> entries = new LinkedHashMap<>();
        int entrySets;

        @Override
        public TSet<TMap.Entry<String, Integer>> entrySet() {
            entrySets++;
            return new TAbstractSet<>() {
                @Override
                public int size() {
                    return entries.size();
                }

                @Override
                public TIterator<TMap.Entry<String, Integer>> iterator() {
                    Iterator<Map.Entry<String, Integer>> it = entries.entrySet().iterator();
                    return new TIterator<>() {
                        @Override
                        public boolean hasNext() {
                            return it.hasNext();
                        }

                        @Override
                        public TMap.Entry<String, Integer> next() {
                            Map.Entry<String, Integer> e = it.next();
                            return new TAbstractMap.SimpleImmutableEntry<>(e.getKey(), e.getValue());
                        }

                        @Override
                        public void remove() {
                            it.remove();
                        }
                    };
                }
            };
        }

        @Override
        public boolean containsKey(Object key) {
            return entries.containsKey(key);
        }

        @Override
        public Integer remove(Object key) {
            return entries.remove(key);
        }

        @Override
        public void clear() {
            entries.clear();
        }

        @Override
        public Integer put(String key, Integer value) {
            return entries.put(key, value);
        }
    }

    @Test
    void theKeySetAsksTheMap() {
        CountingMap m = new CountingMap();
        m.put("one", 1);
        m.put("two", 2);
        m.put("three", 3);
        TSet<String> keys = m.keySet();

        assertTrue(keys.contains("two"));
        assertFalse(keys.contains("four"));
        assertTrue(keys.remove("one"));
        assertFalse(keys.remove("one"));
        assertEquals(0, m.entrySets, "a key set lookup or removal opened the map's entry set");
        assertEquals(Map.of("two", 2, "three", 3), Map.copyOf(m.entries));

        keys.clear();
        assertTrue(m.entries.isEmpty());
        assertEquals(0, m.entrySets);
    }

    @Test
    void theUnmodifiableMapsKeySetLooksUpWithoutAnEntrySetAndStillRefusesMutation() {
        CountingMap m = new CountingMap();
        m.put("one", 1);
        m.put("two", 2);
        TSet<String> keys = TCollections.unmodifiableMap(m).keySet();

        assertTrue(keys.contains("one"));
        assertFalse(keys.contains("three"));
        assertEquals(0, m.entrySets, "a lookup through the wrapper's key set opened the wrapped map's entry set");

        // in the module both are the one java.lang.UnsupportedOperationException (TCollectionsTest.refused)
        for (Runnable mutation : new Runnable[] {() -> keys.remove("one"), keys::clear}) {
            try {
                mutation.run();
                fail("a mutation through the wrapper's key set was not refused");
            } catch (UnsupportedOperationException | TUnsupportedOperationException e) {
                // refused
            }
        }
        assertEquals(Map.of("one", 1, "two", 2), Map.copyOf(m.entries), "a refused mutation changed the map");
    }
}
