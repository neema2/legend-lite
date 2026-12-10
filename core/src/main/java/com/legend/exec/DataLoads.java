// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.error.DataError;
import com.legend.executionplan.DataRef;
import com.legend.executionplan.DataStores;

import java.io.UncheckedIOException;

/**
 * A FILE'S LOAD, ITS DATA (docs/DATA_IN_THE_PLAN_2026_11_09.md 2.7, 2026-11-09): the reference resolved through the
 * stores the run was given, the bytes refused unless their size and digest are the plan's, then written to a copy of the
 * runner's own, which the database reads with its own reader (the user's ruling, 2026-11-09: no streamer of lite's own;
 * until then the runner split the text into cells and streamed them). The plan runner sends the statements
 * ({@code PlanRunner.seed}: it is the one caller of a session's statements); nothing here touches a session.
 */
final class DataLoads {

    private DataLoads() {
    }

    /** The runner's own copy of verified bytes, deleted when closed: what the database reads is what was verified, at a
     *  short path of the runner's (a store's path may be long: Windows refuses past 260 characters). */
    static final class Staged implements AutoCloseable {
        private final java.nio.file.Path path;

        private Staged(java.nio.file.Path path) {
            this.path = path;
        }

        /** The copy's path, bound to each load statement's {@code ?}. */
        String path() {
            return path.toString();
        }

        @Override
        public void close() {
            try {
                java.nio.file.Files.deleteIfExists(path);
            } catch (java.io.IOException e) {
                // the copy is the runner's scratch: a delete that fails leaves it to the temporary directory's own
                // cleaning, and the load stands
                path.toFile().deleteOnExit();
            }
        }
    }

    /** {@code ref}'s verified {@code bytes}, within the load's size limit ({@code sizeLimitMegabytes}: the plan's, again
     *  on the bytes the run read, D-b), in a new file of the runner's own, in the runner's staging directory
     *  ({@link #stagingDirectory}), its path absolute: the reader may not share the runner's working directory. */
    static Staged stage(DataRef ref, byte[] bytes, int sizeLimitMegabytes) {
        try {
            com.legend.base.DataSize.requireSize(ref.namespace() == DataRef.Namespace.RESOURCE ? "/" + ref.name()
                    : ref.name(), bytes, sizeLimitMegabytes);
        } catch (com.legend.base.DataSize.TooLarge e) {
            // the refusal's record (J25, 2026-11-17; the one error model, 2026-11-21): legend-pure's sentence of it is
            // the edge's
            throw DataError.fileTooLarge(e.path(), e.bytes(), e.characters(), e.limitMegabytes(), e);
        }
        try {
            java.nio.file.Path staging = ownStaging(stagingDirectory());
            java.nio.file.Path staged = java.nio.file.Files.createTempFile(staging, "legend-load-", ".csv");
            try {
                requireSameOwner(staging, staged);
            } catch (IllegalStateException e) {
                java.nio.file.Files.deleteIfExists(staged);
                throw e;
            }
            java.nio.file.Files.write(staged, bytes);
            return new Staged(staged);
        } catch (java.io.IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The runner's staging directory, {@code <java.io.tmpdir>/legend-staging}, absolute: a folder of its own, named so
     *  a database that reads files only from a folder its own settings name (a server's import folder) can be given
     *  exactly it, and nothing else of the temporary directory (A2b, 2026-12-10; the warehouse lane's backend,
     *  testbackend.DuckDbWarehouseBackend, names it so). */
    static java.nio.file.Path stagingDirectory() {
        return java.nio.file.Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize()
                .resolve("legend-staging");
    }

    /**
     * {@code dir}, the staging directory, made the runner's own or refused by name (the orchestrator's review of A2b,
     * 2026-12-10: a FIXED name in a shared temporary directory, which another user may make first). Absent, it is
     * made owner-only ({@code rwx------} where the file system is POSIX). Present, it must be a real directory (its
     * link not followed) and, on a POSIX file system, give no permission to group or others; its owner is checked
     * against the runner's by the first file the runner makes in it ({@link #requireSameOwner}). Where the file system
     * is not POSIX (Windows) the directory is taken as the file system gives it, a link still refused.
     */
    static java.nio.file.Path ownStaging(java.nio.file.Path dir) throws java.io.IOException {
        boolean posix = dir.getFileSystem().supportedFileAttributeViews().contains("posix");
        if (java.nio.file.Files.notExists(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            try {
                if (posix) {
                    java.nio.file.Files.createDirectory(dir, java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                            java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")));
                } else {
                    java.nio.file.Files.createDirectory(dir);
                }
            } catch (java.nio.file.FileAlreadyExistsException raced) {
                // made meanwhile, by this runner or another: checked below like any that was there
            }
        }
        if (!java.nio.file.Files.isDirectory(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalStateException("the runner's staging directory " + dir + " is not a directory of its own"
                    + " (a link or a file is there): refused, never followed");
        }
        if (posix) {
            java.util.Set<java.nio.file.attribute.PosixFilePermission> open = java.util.EnumSet.noneOf(
                    java.nio.file.attribute.PosixFilePermission.class);
            open.addAll(java.nio.file.Files.getPosixFilePermissions(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS));
            open.retainAll(java.util.EnumSet.of(java.nio.file.attribute.PosixFilePermission.GROUP_READ,
                    java.nio.file.attribute.PosixFilePermission.GROUP_WRITE,
                    java.nio.file.attribute.PosixFilePermission.GROUP_EXECUTE,
                    java.nio.file.attribute.PosixFilePermission.OTHERS_READ,
                    java.nio.file.attribute.PosixFilePermission.OTHERS_WRITE,
                    java.nio.file.attribute.PosixFilePermission.OTHERS_EXECUTE));
            if (!open.isEmpty()) {
                throw new IllegalStateException("the runner's staging directory " + dir + " is open to " + open
                        + ": refused (it must be the runner's alone, rwx------)");
            }
        }
        return dir;
    }

    /** {@code made}, a file the runner just made in {@code dir}: refused by name unless {@code dir} has its owner, the
     *  runner's (where the file system knows owners). */
    static void requireSameOwner(java.nio.file.Path dir, java.nio.file.Path made) throws java.io.IOException {
        if (!dir.getFileSystem().supportedFileAttributeViews().contains("owner")) {
            return;
        }
        java.nio.file.attribute.UserPrincipal runner = java.nio.file.Files.getOwner(made,
                java.nio.file.LinkOption.NOFOLLOW_LINKS);
        java.nio.file.attribute.UserPrincipal owner = java.nio.file.Files.getOwner(dir,
                java.nio.file.LinkOption.NOFOLLOW_LINKS);
        if (!runner.equals(owner)) {
            throw new IllegalStateException("the runner's staging directory " + dir + " is " + owner.getName()
                    + "'s, not the runner's (" + runner.getName() + "): refused");
        }
    }

    /** {@code ref}'s bytes, read through {@code stores} and refused by name unless their size and SHA-256 are the
     *  reference's (the design's P6: the plan loads what it was planned against, on every machine). */
    static byte[] verified(DataRef ref, DataStores stores) {
        byte[] bytes;
        try {
            bytes = stores.read(ref.namespace(), ref.name());
        } catch (IllegalStateException | UncheckedIOException e) {
            throw new DataError("the plan's data '" + ref.name() + "': " + e.getMessage(), e);
        }
        if (bytes.length != ref.size() || !DataStores.sha256(bytes).equals(ref.digest())) {
            throw new DataError("the plan's data '" + ref.name() + "' is not the data it was planned against: "
                    + bytes.length + " bytes of digest " + DataStores.sha256(bytes) + ", where the plan names "
                    + ref.size() + " bytes of digest " + ref.digest(), new IllegalStateException(ref.name()));
        }
        return bytes;
    }

}
