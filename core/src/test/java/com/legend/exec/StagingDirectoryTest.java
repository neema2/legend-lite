// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import org.junit.jupiter.api.Test;

/**
 * THE RUNNER'S STAGING DIRECTORY, ITS OWN (the orchestrator's review of A2b, 2026-12-10): a fixed name in a shared
 * temporary directory, so what another user put there first -- a link, a file, a directory open to group or others --
 * is refused by name, never written into; an absent one is made owner-only. Each case asserts what its platform does
 * (POSIX permissions, or a file system without them), never skips. (Another OWNER needs the right to give a directory
 * away, root's alone: requireSameOwner's refusal is not set up here.)
 */
class StagingDirectoryTest {

    private static boolean posix(Path p) {
        return p.getFileSystem().supportedFileAttributeViews().contains("posix");
    }

    @Test
    void anAbsentDirectoryIsMadeTheRunnersAlone() throws Exception {
        Path dir = Files.createTempDirectory("staging-made").resolve("legend-staging");
        assertEquals(dir, DataLoads.ownStaging(dir));
        assertTrue(Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS));
        if (posix(dir)) {
            assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(dir)));
        }
        // and again, as it is now: the runner's own, taken; a file the runner makes in it has its owner
        assertEquals(dir, DataLoads.ownStaging(dir));
        DataLoads.requireSameOwner(dir, Files.createTempFile(dir, "legend-load-", ".csv"));
    }

    @Test
    void aFileInItsPlaceIsRefused() throws Exception {
        Path file = Files.writeString(Files.createTempDirectory("staging-file").resolve("legend-staging"), "x");
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> DataLoads.ownStaging(file));
        assertTrue(e.getMessage().contains("not a directory of its own"), e.getMessage());
    }

    @Test
    void onPosixALinkInItsPlaceIsRefusedNeverFollowedAndAnOpenDirectoryIsRefused() throws Exception {
        Path root = Files.createTempDirectory("staging-posix");
        if (!posix(root)) {
            // no POSIX permissions: a directory is taken as the file system gives it
            Path dir = Files.createDirectory(root.resolve("legend-staging"));
            assertEquals(dir, DataLoads.ownStaging(dir));
            return;
        }
        Path elsewhere = Files.createDirectory(root.resolve("elsewhere"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        Path link = Files.createSymbolicLink(root.resolve("legend-staging"), elsewhere);
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> DataLoads.ownStaging(link));
        assertTrue(e.getMessage().contains("not a directory of its own"), e.getMessage());
        for (String perms : new String[] {"rwxrwx---", "rwx---r-x", "rwxrwxrwx", "rwx-w----"}) {
            Path dir = Files.createDirectory(root.resolve("legend-staging-" + perms.replace('-', '_')));
            Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString(perms));
            IllegalStateException open = assertThrows(IllegalStateException.class, () -> DataLoads.ownStaging(dir),
                    perms);
            assertTrue(open.getMessage().contains("is open to"), open.getMessage());
        }
    }
}
