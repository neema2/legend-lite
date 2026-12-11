// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.arrowipc;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;

/**
 * ONE ZSTANDARD FRAME OF RAW BLOCKS (RFC 8878 §3.1): the bytes stored as they are, in blocks of at most 128 KiB,
 * each flagged raw -- a frame any zstd decoder reads (pyarrow's, the browser's fzstd, libzstd), written with no
 * compressor and no library. legend-engine's Arrow answer to execute ({@code ?serializationFormat=ARROW_IPC}) is one
 * zstd frame around an Arrow IPC stream (docs/SEMANTICS_REGISTER.md S28; measured 2026-10-08), so legend-lite's is
 * the same frame, uncompressed: the format is upstream's, the bytes inside are the writer's own (track A, 2026-10-29).
 *
 * <p>The frame is written as its content is ({@link #writer}: the Arrow data path's P0, 2026-12-07), so its header
 * states no content size, as legend-engine's own frame states none (its two answers in
 * core/src/test/resources/upstream-api/e8-arrow-*.arrows.zst, read 2026-12-06: a header descriptor of 0x00, a window
 * descriptor, no size); the plan's decision 7, accepted by the owner 2026-12-09: "A streamed frame can't know its size
 * up front, and legend-engine's own frames carry none." Until then the header stated the content's 8-byte size and the
 * frame was written whole.
 */
public final class ZstdFrame {

    private ZstdFrame() {
    }

    /** The frame's first four bytes, little-endian 0xFD2FB528. */
    private static final byte[] MAGIC = {0x28, (byte) 0xB5, 0x2F, (byte) 0xFD};

    private static final int BLOCK = 128 * 1024;

    /** {@code content} as one frame ({@link #writer}'s). */
    public static byte[] of(byte[] content) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(content.length + 16 + 3 * (content.length / BLOCK + 2));
        try {
            Writer frame = writer(out);
            frame.write(content, 0, content.length);
            frame.finish();
        } catch (IOException e) {
            throw new IllegalStateException("a frame written to memory", e);
        }
        return out.toByteArray();
    }

    /** A frame written onto {@code out} as its content is: the magic and a header with a 128 KiB window and no content
     *  size, written with the content's first bytes; each write's bytes as raw blocks of at most 128 KiB; then, at
     *  {@link Writer#finish}, an empty raw block flagged last. No checksum. */
    public static Writer writer(OutputStream out) {
        return new Writer(out);
    }

    /** {@link #writer}'s stream. {@link #finish} ends the frame; {@link #close} ends it and closes {@code out}. */
    public static final class Writer extends OutputStream {
        private final OutputStream out;
        private final byte[] header = new byte[3];
        private boolean started;
        private boolean finished;

        private Writer(OutputStream out) {
            this.out = out;
        }

        @Override
        public void write(int b) throws IOException {
            write(new byte[] {(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            if (finished) {
                throw new IOException("a finished zstd frame takes no more bytes");
            }
            start();
            int at = off;
            int end = off + len;
            while (at < end) {
                int n = Math.min(BLOCK, end - at);
                block(n, false);
                out.write(b, at, n);
                at += n;
            }
        }

        @Override
        public void flush() throws IOException {
            out.flush();
        }

        /** The frame ended, with an empty raw block flagged last; {@code out} left open. */
        public void finish() throws IOException {
            if (!finished) {
                start();
                block(0, true);
                finished = true;
            }
            out.flush();
        }

        @Override
        public void close() throws IOException {
            finish();
            out.close();
        }

        private void start() throws IOException {
            if (!started) {
                started = true;
                out.write(MAGIC, 0, MAGIC.length);
                // Frame_Header_Descriptor: Frame_Content_Size_flag 0 and Single_Segment 0 (no size stated),
                // Content_Checksum 0, Dictionary_ID 0
                out.write(0x00);
                // Window_Descriptor: exponent 7, mantissa 0 -> 1 << (10 + 7) = 128 KiB, a block's largest size
                out.write(7 << 3);
            }
        }

        /** Block_Header, 3 bytes little-endian: Last_Block (bit 0), Block_Type raw (bits 1-2: 0), Block_Size. */
        private void block(int size, boolean last) throws IOException {
            int h = (size << 3) | (last ? 1 : 0);
            header[0] = (byte) h;
            header[1] = (byte) (h >>> 8);
            header[2] = (byte) (h >>> 16);
            out.write(header, 0, 3);
        }
    }
}
