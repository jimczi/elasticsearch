/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.IOUtils;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Sorted runs of the (hash, chunk) pairs of a {@link ChunkIndexWriter}, read back merged without repeats. Pairs compare as
 * unsigned values.
 */
final class PairRuns {

    /** Runs merged at once; more are first merged into longer runs. */
    static final int MAX_MERGE_RUNS = 64;
    private static final int MAX_BUCKET_BITS = 12;
    private static final int BATCH = 4096;

    private PairRuns() {}

    /** A run file and how many pairs it holds. */
    record Run(String name, long count) {}

    /**
     * Sorts the first {@code count} pairs into {@code target}: spread over buckets by their top bits, then each bucket sorted
     * in place, where signed and unsigned order agree.
     */
    static void sortUnsigned(long[] pairs, int count, long[] target) {
        final int bucketBits = Math.max(1, Math.min(MAX_BUCKET_BITS, 31 - Integer.numberOfLeadingZeros(Math.max(1, count >>> 10))));
        final int shift = Long.SIZE - bucketBits;
        final int[] starts = new int[(1 << bucketBits) + 1];
        for (int i = 0; i < count; i++) {
            starts[(int) (pairs[i] >>> shift) + 1]++;
        }
        for (int b = 0; b < 1 << bucketBits; b++) {
            starts[b + 1] += starts[b];
        }
        final int[] next = Arrays.copyOf(starts, 1 << bucketBits);
        for (int i = 0; i < count; i++) {
            final long pair = pairs[i];
            target[next[(int) (pair >>> shift)]++] = pair;
        }
        for (int b = 0; b < 1 << bucketBits; b++) {
            if (starts[b + 1] - starts[b] > 1) {
                Arrays.sort(target, starts[b], starts[b + 1]);
            }
        }
    }

    /** Drops repeated pairs from the first {@code count} sorted ones, answering how many are left. */
    static int dedup(long[] sorted, int count) {
        int distinct = 0;
        for (int i = 0; i < count; i++) {
            if (distinct == 0 || sorted[i] != sorted[distinct - 1]) {
                sorted[distinct++] = sorted[i];
            }
        }
        return distinct;
    }

    static Run write(Directory directory, IOContext context, String prefix, long[] sorted, int count) throws IOException {
        final IndexOutput out = directory.createTempOutput(prefix, "columnar-chunk-index-run", context);
        boolean success = false;
        try {
            for (int i = 0; i < count; i++) {
                out.writeLong(sorted[i]);
            }
            out.close();
            success = true;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(out);
                IOUtils.deleteFilesIgnoringExceptions(directory, out.getName());
            }
        }
        return new Run(out.getName(), count);
    }

    static void deleteAll(Directory directory, List<Run> runs) {
        for (Run run : runs) {
            IOUtils.deleteFilesIgnoringExceptions(directory, run.name());
        }
    }

    /** Pairs in order, a batch at a time, from the start again after {@link #rewind}. */
    abstract static class Source implements Closeable {
        long[] values;
        int length;

        /** Fills {@link #values} with the next {@code length} pairs, answering false when there are none left. */
        abstract boolean next() throws IOException;

        abstract void rewind() throws IOException;

        @Override
        public void close() throws IOException {}
    }

    /** The first {@code count} pairs of an array, in one batch. */
    static Source of(long[] pairs, int count) {
        return new Source() {
            private boolean taken;

            @Override
            boolean next() {
                if (taken) {
                    return false;
                }
                taken = true;
                values = pairs;
                length = count;
                return count > 0;
            }

            @Override
            void rewind() {
                taken = false;
            }
        };
    }

    /** The pairs of the runs merged. The source owns the runs and deletes them when closed. */
    static Source merged(Directory directory, IOContext context, String prefix, List<Run> runs) throws IOException {
        final List<Run> pending = new ArrayList<>(runs);
        boolean success = false;
        try {
            while (pending.size() > MAX_MERGE_RUNS) {
                final List<Run> batch = pending.subList(0, MAX_MERGE_RUNS);
                final Run longer;
                try (Merged merged = new Merged(directory, List.copyOf(batch))) {
                    longer = writeAll(directory, context, prefix, merged);
                }
                batch.clear();
                pending.add(longer);
            }
            final Source source = new Merged(directory, List.copyOf(pending));
            success = true;
            return source;
        } finally {
            if (success == false) {
                deleteAll(directory, pending);
            }
        }
    }

    private static Run writeAll(Directory directory, IOContext context, String prefix, Source source) throws IOException {
        final IndexOutput out = directory.createTempOutput(prefix, "columnar-chunk-index-run", context);
        boolean success = false;
        long count = 0;
        try {
            while (source.next()) {
                for (int i = 0; i < source.length; i++) {
                    out.writeLong(source.values[i]);
                }
                count += source.length;
            }
            out.close();
            success = true;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(out);
                IOUtils.deleteFilesIgnoringExceptions(directory, out.getName());
            }
        }
        return new Run(out.getName(), count);
    }

    /** A binary heap of runs keyed by their next pair, with the sign bit flipped so signed comparisons order them unsigned. */
    private static final class Merged extends Source {
        private final Directory directory;
        private final List<Run> runs;
        private final Reader[] readers;
        private final int[] heap;
        private final long[] heads;
        private int heapSize;
        private boolean started;
        private boolean hasLast;
        private long last;

        Merged(Directory directory, List<Run> runs) {
            this.directory = directory;
            this.runs = runs;
            this.readers = new Reader[runs.size()];
            this.heap = new int[runs.size()];
            this.heads = new long[runs.size()];
            this.values = new long[BATCH];
        }

        @Override
        boolean next() throws IOException {
            if (started == false) {
                start();
            }
            length = 0;
            while (length < BATCH && heapSize > 0) {
                final int top = heap[0];
                final long pair = heads[top] ^ Long.MIN_VALUE;
                if (hasLast == false || pair != last) {
                    values[length++] = pair;
                    last = pair;
                    hasLast = true;
                }
                if (readers[top].hasNext()) {
                    heads[top] = readers[top].next() ^ Long.MIN_VALUE;
                } else {
                    heap[0] = heap[--heapSize];
                }
                siftDown();
            }
            return length > 0;
        }

        private void start() throws IOException {
            started = true;
            hasLast = false;
            heapSize = 0;
            for (int r = 0; r < readers.length; r++) {
                readers[r] = new Reader(directory, runs.get(r));
                if (readers[r].hasNext()) {
                    heads[r] = readers[r].next() ^ Long.MIN_VALUE;
                    heap[heapSize++] = r;
                }
            }
            for (int i = heapSize / 2 - 1; i >= 0; i--) {
                siftDown(i);
            }
        }

        private void siftDown() {
            if (heapSize > 1) {
                siftDown(0);
            }
        }

        private void siftDown(int at) {
            final int run = heap[at];
            final long key = heads[run];
            while (true) {
                int child = 2 * at + 1;
                if (child >= heapSize) {
                    break;
                }
                if (child + 1 < heapSize && heads[heap[child + 1]] < heads[heap[child]]) {
                    child++;
                }
                if (heads[heap[child]] >= key) {
                    break;
                }
                heap[at] = heap[child];
                at = child;
            }
            heap[at] = run;
        }

        @Override
        void rewind() throws IOException {
            closeReaders();
            started = false;
        }

        private void closeReaders() throws IOException {
            try {
                IOUtils.close(readers);
            } finally {
                Arrays.fill(readers, null);
            }
        }

        @Override
        public void close() throws IOException {
            try {
                closeReaders();
            } finally {
                deleteAll(directory, runs);
            }
        }
    }

    /** The pairs of one run, read a batch of longs at a time. */
    private static final class Reader implements Closeable {
        private final IndexInput in;
        private final long[] buffer;
        private long remaining;
        private int at;
        private int length;

        Reader(Directory directory, Run run) throws IOException {
            this.in = directory.openInput(run.name(), IOContext.READONCE);
            this.remaining = run.count();
            this.buffer = new long[(int) Math.min(BATCH, Math.max(1, run.count()))];
        }

        boolean hasNext() throws IOException {
            if (at < length) {
                return true;
            }
            if (remaining == 0) {
                return false;
            }
            length = (int) Math.min(buffer.length, remaining);
            in.readLongs(buffer, 0, length);
            remaining -= length;
            at = 0;
            return true;
        }

        long next() {
            return buffer[at++];
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }
}
