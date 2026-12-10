// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.testbackend.TestBackends;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A KEPT SESSION'S WAIT IS BOUNDED (the Arrow data path's P0, decision 9, "Lock-wait timeout", accepted by the owner
 * 2026-12-09 as a stopgap, until each read has its own connection and lite's API a "busy, retry later" status, #171): a
 * request that cannot take a kept session another request holds is refused by name once its wait runs out ({@link
 * Sessions#LOCK_WAIT_SECONDS}; one second here), so the requests queued behind a stalled client free their threads; the
 * same request's nested views wait on nothing; and a released session is taken at once.
 */
final class KeptSessionWaitTest {

    @Test
    @DisplayName("a kept session another request holds is refused by name once the wait runs out, and taken once freed")
    void aHeldKeptSessionIsRefusedByNameAfterTheWait() throws Exception {
        try (Connection c = TestBackends.platform().open()) {
            Sessions.Session kept = Sessions.borrowed(c);
            Sessions.Session held = Sessions.locked(kept, 1);
            try {
                // the holder's own nested view takes the lock again at once (reentrant)
                Sessions.locked(held, 1).close();
                AtomicReference<Throwable> refused = new AtomicReference<>();
                Thread other = Thread.ofPlatform().start(() -> {
                    try {
                        Sessions.locked(kept, 1).close();
                    } catch (Throwable e) {
                        refused.set(e);
                    }
                });
                other.join(10_000);
                assertInstanceOf(IllegalStateException.class, refused.get());
                assertTrue(refused.get().getMessage().contains("a kept database is busy"), refused.get().getMessage());
            } finally {
                held.close();
            }
            AtomicReference<Throwable> after = new AtomicReference<>();
            Thread again = Thread.ofPlatform().start(() -> {
                try {
                    Sessions.locked(kept, 1).close();
                } catch (Throwable e) {
                    after.set(e);
                }
            });
            again.join(10_000);
            assertNull(after.get(), "a freed kept session is taken at once");
        }
    }
}
