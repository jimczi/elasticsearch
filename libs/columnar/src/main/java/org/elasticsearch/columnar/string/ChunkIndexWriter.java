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
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Collects a (hash, chunk) pair per distinct value of each chunk and writes {@link ChunkIndex} at the end. A repeat
 * reuses the hash of the value before it. Up to {@code runPairs} pairs are held on heap; past that they are sorted into
 * runs on disk and merged into the encoder at the end.
 */
final class ChunkIndexWriter implements PlainSkipKind.Writer {

    /** 16 MB of pairs, and as much again to sort them. */
    static final int DEFAULT_RUN_PAIRS = 1 << 21;

    private final Directory directory;
    private final IOContext context;
    private final String prefix;
    private final long numValues;
    private final int budgetBitsPerValue;
    private final int runPairs;
    private final long heapLimit;

    private long[] pairs;
    private long[] sorted;
    private int pairCount;
    private final List<PairRuns.Run> runs = new ArrayList<>();
    private final ChunkIndexEncoder.Stats stats = new ChunkIndexEncoder.Stats();

    private final StagedOutput entryDirectory;
    private int entries;
    private int ownerChunk = -1;
    private long nextAddress;

    private long lastHash;
    private boolean lastAdded;

    private final BytesRefBuilder previous = new BytesRefBuilder();
    private boolean hasPrevious;
    private boolean ordered = true;
    private int direction;

    ChunkIndexWriter(
        Directory directory,
        IOContext context,
        String prefix,
        long numValues,
        int budgetBitsPerValue,
        int runPairs,
        long heapLimit
    ) {
        if (runPairs < 1) {
            throw new IllegalArgumentException("a run needs a pair, got " + runPairs);
        }
        this.directory = directory;
        this.context = context;
        this.prefix = prefix;
        this.numValues = numValues;
        this.budgetBitsPerValue = budgetBitsPerValue;
        this.runPairs = runPairs;
        this.heapLimit = heapLimit;
        this.pairs = new long[(int) Math.min(Math.min(numValues, runPairs), 1 << 16)];
        this.entryDirectory = new StagedOutput(directory, context, prefix, "columnar-chunk-index-directory", heapLimit);
    }

    @Override
    public void add(long address, int doc, int chunk, BytesRef value, boolean repeat) throws IOException {
        startSlot(address, doc, chunk);
        if (repeat == false) {
            if (value == null) {
                // A null is no term, and a column holding one is not in order.
                ordered = false;
                return;
            }
            lastHash = ChunkIndex.hash(value);
            lastAdded = false;
            if (ordered) {
                trackOrder(value);
            }
        }
        addPair();
    }

    private void startSlot(long address, int doc, int chunk) throws IOException {
        if (address != nextAddress) {
            throw new IllegalStateException("slot [" + address + "] arrived when [" + nextAddress + "] was expected");
        }
        nextAddress++;
        if (chunk != ownerChunk) {
            if (chunk < ownerChunk) {
                throw new IllegalStateException("slot [" + address + "] is owned by the chunk [" + chunk + "] after [" + ownerChunk + "]");
            }
            entryDirectory.writeLong(address);
            entryDirectory.writeInt(doc);
            entries++;
            lastAdded = false;
            ownerChunk = chunk;
        }
    }

    private void addPair() throws IOException {
        if (lastAdded) {
            return;
        }
        lastAdded = true;
        if (entries > 1 << ChunkIndex.CHUNK_BITS) {
            // More chunks than a pair can name: there will be no index.
            return;
        }
        if (pairCount == pairs.length) {
            if (pairCount == runPairs) {
                spill();
            } else {
                pairs = Arrays.copyOf(pairs, (int) Math.min(runPairs, pairCount + Math.max(16, (long) pairCount >>> 1)));
            }
        }
        pairs[pairCount++] = ((lastHash >>> ChunkIndex.CHUNK_BITS) << ChunkIndex.CHUNK_BITS) | (entries - 1);
    }

    private void spill() throws IOException {
        final int distinct = sortPairs();
        runs.add(PairRuns.write(directory, context, prefix, sorted, distinct));
        pairCount = 0;
    }

    /** Sorts the pairs into {@link #sorted} without repeats and adds them to {@link #stats}, answering how many there are. */
    private int sortPairs() {
        if (sorted == null || sorted.length < pairCount) {
            sorted = new long[pairs.length];
        }
        PairRuns.sortUnsigned(pairs, pairCount, sorted);
        final int distinct = PairRuns.dedup(sorted, pairCount);
        stats.startRun();
        for (int i = 0; i < distinct; i++) {
            stats.observe(sorted[i]);
        }
        return distinct;
    }

    @Override
    public void addRepeat(long address, int doc, int chunk) throws IOException {
        add(address, doc, chunk, null, true);
    }

    @Override
    public boolean ascending() {
        return ordered && direction >= 0;
    }

    private void trackOrder(BytesRef value) {
        if (hasPrevious) {
            final int comparison = value.compareTo(previous.get());
            if (comparison != 0) {
                final int step = comparison > 0 ? 1 : -1;
                if (direction == 0) {
                    direction = step;
                } else if (direction != step) {
                    ordered = false;
                    return;
                }
            }
        }
        previous.copyBytes(value);
        hasPrevious = true;
    }

    @Override
    public StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex) throws IOException {
        if (nextAddress != numValues) {
            throw new IllegalStateException("took [" + nextAddress + "] slots for [" + numValues + "] expected");
        }
        try {
            // A column in order is bisected, and one of a single chunk has nothing to skip.
            if (entries < 2 || ascending() || entries > 1 << ChunkIndex.CHUNK_BITS) {
                return null;
            }
            try (PairRuns.Source source = distinctPairs()) {
                return write(source, skipIndex);
            }
        } finally {
            close();
        }
    }

    /** The distinct pairs in order. */
    private PairRuns.Source distinctPairs() throws IOException {
        if (runs.isEmpty()) {
            final int distinct = sortPairs();
            pairs = null;
            return PairRuns.of(sorted, distinct);
        }
        if (pairCount > 0) {
            spill();
        }
        pairs = null;
        sorted = null;
        final PairRuns.Source source = PairRuns.merged(directory, context, prefix, runs);
        runs.clear();
        return source;
    }

    private StringColumnMetadata.Plain.Skipper write(PairRuns.Source source, IndexOutput skipIndex) throws IOException {
        final int hashBits = stats.hashBits();
        final long budgetBytes = (long) budgetBitsPerValue * numValues / Byte.SIZE;
        int shift = 0;
        while (shift < ChunkIndex.MAX_SHIFT && stats.estimateBytes(entries, hashBits, shift) > budgetBytes) {
            shift++;
        }
        for (; shift <= ChunkIndex.MAX_SHIFT; shift++) {
            try (
                ChunkIndexEncoder encoder = new ChunkIndexEncoder(
                    directory,
                    context,
                    prefix,
                    heapLimit,
                    entries,
                    hashBits,
                    shift,
                    budgetBytes
                )
            ) {
                if (encoder.encode(source)) {
                    final long regionOffset = skipIndex.getFilePointer();
                    final long payload = encoder.writeTo(skipIndex, entryDirectory);
                    return new StringColumnMetadata.Plain.Skipper(ChunkIndex.ID, regionOffset, entries, payload);
                }
            }
            source.rewind();
        }
        return null;
    }

    @Override
    public void close() throws IOException {
        pairs = null;
        sorted = null;
        try {
            entryDirectory.close();
        } finally {
            PairRuns.deleteAll(directory, runs);
            runs.clear();
        }
    }
}
