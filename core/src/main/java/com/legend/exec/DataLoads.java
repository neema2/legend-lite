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
     *  on the bytes the run read, D-b), in a new file of the runner's own: a private temporary file, or a fresh file in
     *  {@code folder}, the one its session's database reads files from (null: none; A2b, 2026-12-10). */
    static Staged stage(DataRef ref, byte[] bytes, int sizeLimitMegabytes,
            Sessions.@com.legend.base.Nullable FileFolder folder) {
        try {
            com.legend.base.DataSize.requireSize(ref.namespace() == DataRef.Namespace.RESOURCE ? "/" + ref.name()
                    : ref.name(), bytes, sizeLimitMegabytes);
        } catch (com.legend.base.DataSize.TooLarge e) {
            // the refusal's record (J25, 2026-11-17; the one error model, 2026-11-21): legend-pure's sentence of it is
            // the edge's
            throw DataError.fileTooLarge(e.path(), e.bytes(), e.characters(), e.limitMegabytes(), e);
        }
        try {
            // a private temporary file; inside the folder the session's database reads files from where it names one
            // (Sessions.FileFolder, A2b): a fresh file there (owner-only where POSIX), its absolute path what the database reads
            java.nio.file.Path staged = folder == null ? java.nio.file.Files.createTempFile("legend-load-", ".csv")
                    : java.nio.file.Files.createTempFile(folder.path(), "legend-load-", ".csv");
            Staged copy = new Staged(staged);
            boolean written = false;
            try {
                java.nio.file.Files.write(staged, bytes);
                written = true;
            } finally {
                if (!written) {
                    // a copy half written is deleted, never left behind (A2b's follow-up, 3); the failure goes on
                    copy.close();
                }
            }
            return copy;
        } catch (java.io.IOException e) {
            throw new UncheckedIOException(e);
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
