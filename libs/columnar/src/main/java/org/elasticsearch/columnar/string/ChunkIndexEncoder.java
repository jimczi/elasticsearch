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
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.IOUtils;

import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;

/**
 * Encodes the sorted distinct pairs of a column into the blocks of a {@link ChunkIndex} in one pass, a block at a time,
 * staging the blocks and the block index until the region is written.
 */
final class ChunkIndexEncoder implements Closeable {

    private static final long CHUNK_MASK = (1L << ChunkIndex.CHUNK_BITS) - 1;

    /**
     * Counts of the sorted distinct pairs that pick the key bits and the shift. Runs are counted one by one, so a hash held
     * in several runs counts once in each and the counts err large.
     */
    static final class Stats {
        long distinctHashes;
        /** Pairs by the highest bit at which their chunk differs from the chunk before, under the same hash. */
        final long[] highestChangedBit = new long[ChunkIndex.CHUNK_BITS + 1];
        private long previous;
        private boolean hasPrevious;

        void startRun() {
            hasPrevious = false;
        }

        void observe(long pair) {
            if (hasPrevious == false || (pair >>> ChunkIndex.CHUNK_BITS) != (previous >>> ChunkIndex.CHUNK_BITS)) {
                distinctHashes++;
            } else {
                highestChangedBit[Integer.SIZE - Integer.numberOfLeadingZeros((int) ((pair ^ previous) & CHUNK_MASK))]++;
            }
            previous = pair;
            hasPrevious = true;
        }

        /** Distinct (hash, group) pairs once chunks are grouped by {@code 2^shift}. */
        long groupedPairs(int shift) {
            long pairs = distinctHashes;
            for (int d = shift + 1; d < highestChangedBit.length; d++) {
                pairs += highestChangedBit[d];
            }
            return pairs;
        }

        int hashBits() {
            return Math.min(
                ChunkIndex.KEPT_HASH_BITS,
                Math.max(1, 64 - Long.numberOfLeadingZeros(Math.max(1, distinctHashes - 1)) + ChunkIndex.EXTRA_HASH_BITS)
            );
        }

        /** An estimate of the region's bytes at {@code shift}, from the mean of each kind of gap; it errs large. */
        long estimateBytes(int entries, int hashBits, int shift) {
            final double keys = Math.max(1, distinctHashes);
            final int groups = ((entries - 1) >>> shift) + 1;
            final double listed = groupedPairs(shift);
            final double perKey = listed / keys;
            double bits = keys * (riceBits(Math.pow(2, hashBits) / keys) + ChunkIndex.idBits(groups));
            if (listed > keys) {
                bits += keys * riceBits(perKey) + (listed - keys) * riceBits(groups / perKey);
            }
            final long blocks = (long) Math.ceil(keys / ChunkIndex.BLOCK_SIZE);
            return ChunkIndex.HEADER_BYTES + (long) entries * ChunkIndex.ENTRY_BYTES + (long) (bits / Byte.SIZE) + blocks
                * (ChunkIndex.BLOCK_HEADER_BYTES + ChunkIndex.BLOCK_INDEX_BYTES) + ChunkIndex.topIndexBytes(blocks);
        }

        private static double riceBits(double mean) {
            return mean <= 1 ? 2 : Math.log(mean) / Math.log(2) + 2;
        }
    }

    private final Directory directory;
    private final IOContext context;
    private final String prefix;
    private final long heapLimit;
    private final int entries;
    private final int hashBits;
    private final int shift;
    private final long budgetBytes;

    private final int keyShift;
    private final int groupCount;
    private final int denseAbove;
    private final int idBits;

    private StagedOutput table;
    private StagedOutput blockIndex;
    private long[] topIndex = new long[16];
    private int topCount;
    private int blockCount;

    private final long[] blockKeys = new long[ChunkIndex.BLOCK_SIZE];
    private final int[] blockCounts = new int[ChunkIndex.BLOCK_SIZE];
    private int[] blockGroups = new int[ChunkIndex.BLOCK_SIZE];
    private int blockKeyCount;
    private int blockGroupCount;

    private int[] list = new int[16];
    private int listLength;
    private boolean listSorted;
    private boolean listDense;
    private long listKey;
    private long listHash;
    private boolean hasKey;

    ChunkIndexEncoder(
        Directory directory,
        IOContext context,
        String prefix,
        long heapLimit,
        int entries,
        int hashBits,
        int shift,
        long budgetBytes
    ) {
        this.directory = directory;
        this.context = context;
        this.prefix = prefix;
        this.heapLimit = heapLimit;
        this.entries = entries;
        this.hashBits = hashBits;
        this.shift = shift;
        this.budgetBytes = budgetBytes;
        this.keyShift = Long.SIZE - hashBits;
        this.groupCount = ((entries - 1) >>> shift) + 1;
        this.denseAbove = groupCount / 2;
        this.idBits = ChunkIndex.idBits(groupCount);
    }

    /**
     * Encodes the pairs, answering false as soon as the region outgrows its budget. Hashes that share their top
     * {@code hashBits} bits become one key, and chunks become groups of {@code 2^shift}.
     */
    boolean encode(PairRuns.Source pairs) throws IOException {
        table = new StagedOutput(directory, context, prefix, "columnar-chunk-index-table", heapLimit);
        blockIndex = new StagedOutput(directory, context, prefix, "columnar-chunk-index-blocks", heapLimit);
        while (pairs.next()) {
            final long[] values = pairs.values;
            for (int i = 0, n = pairs.length; i < n; i++) {
                if (add(values[i]) == false) {
                    return false;
                }
            }
        }
        if (hasKey) {
            endKey();
        }
        if (blockKeyCount > 0) {
            writeBlock();
        }
        return regionBytes() <= budgetBytes;
    }

    private boolean add(long pair) throws IOException {
        final long key = pair >>> keyShift;
        final long hash = pair >>> ChunkIndex.CHUNK_BITS;
        if (hasKey == false || key != listKey) {
            if (hasKey && endKey() == false) {
                return false;
            }
            hasKey = true;
            listKey = key;
            listHash = hash;
            listLength = 0;
            listSorted = true;
            listDense = false;
        } else if (hash != listHash) {
            // The chunks of two hashes interleave.
            listHash = hash;
            listSorted = false;
        }
        if (listDense) {
            return true;
        }
        final int group = (int) (pair & CHUNK_MASK) >>> shift;
        if (listSorted && listLength > 0 && list[listLength - 1] == group) {
            return true;
        }
        if (listLength == list.length) {
            if (listSorted == false && listLength > groupCount) {
                compactList();
                if (listDense) {
                    return true;
                }
            }
            list = ArrayUtil.grow(list, listLength + 1);
        }
        list[listLength++] = group;
        if (listSorted && listLength > denseAbove) {
            listDense = true;
        }
        return true;
    }

    private void compactList() {
        Arrays.sort(list, 0, listLength);
        int unique = 0;
        for (int k = 0; k < listLength; k++) {
            if (unique == 0 || list[k] != list[unique - 1]) {
                list[unique++] = list[k];
            }
        }
        listLength = unique;
        listSorted = true;
        listDense = unique > denseAbove;
    }

    /** Adds the key to the block, writing the block once full; false once the region is past its budget. */
    private boolean endKey() throws IOException {
        if (listDense == false && listSorted == false) {
            compactList();
        }
        blockKeys[blockKeyCount] = listKey;
        if (listDense) {
            blockCounts[blockKeyCount] = 0;
        } else {
            blockCounts[blockKeyCount] = listLength;
            if (blockGroupCount + listLength > blockGroups.length) {
                blockGroups = ArrayUtil.grow(blockGroups, blockGroupCount + listLength);
            }
            System.arraycopy(list, 0, blockGroups, blockGroupCount, listLength);
            blockGroupCount += listLength;
        }
        blockKeyCount++;
        if (blockKeyCount == ChunkIndex.BLOCK_SIZE) {
            writeBlock();
            return regionBytes() <= budgetBytes;
        }
        return true;
    }

    private void writeBlock() throws IOException {
        final int n = blockKeyCount;
        if (blockCount % ChunkIndex.TOP_STRIDE == 0) {
            if (topCount == topIndex.length) {
                topIndex = ArrayUtil.grow(topIndex, topCount + 1);
            }
            topIndex[topCount++] = blockKeys[0];
        }
        blockIndex.writeLong(blockKeys[0]);
        blockIndex.writeLong(table.size());
        blockCount++;

        boolean singletons = true;
        long deltaSum = 0;
        long countSum = 0;
        long gapSum = 0;
        long gapCount = 0;
        int g = 0;
        for (int k = 0; k < n; k++) {
            final int count = blockCounts[k];
            singletons &= count == 1;
            if (k > 0) {
                deltaSum += blockKeys[k] - blockKeys[k - 1];
            }
            countSum += count;
            if (count > 0 && count - 1 < ChunkIndex.PACKED_LIST) {
                for (int c = 1; c < count; c++) {
                    gapSum += blockGroups[g + c] - blockGroups[g + c - 1] - 1;
                }
                gapCount += count - 1;
            }
            g += count;
        }
        final int keyK = RiceCoding.parameter(deltaSum, Math.max(1, n - 1));
        final int countK = RiceCoding.parameter(countSum, n);
        final int groupK = RiceCoding.parameter(gapSum, gapCount);
        table.writeByte((byte) keyK);
        table.writeByte((byte) countK);
        table.writeByte((byte) groupK);
        table.writeByte((byte) (singletons ? 1 : 0));
        table.writeByte((byte) n);
        final RiceCoding.Writer bits = new RiceCoding.Writer(table);
        int at = 0;
        for (int k = 0; k < n; k++) {
            if (k > 0) {
                bits.write(blockKeys[k] - blockKeys[k - 1], keyK);
            }
            final int count = blockCounts[k];
            if (singletons == false) {
                bits.write(count, countK);
            }
            if (count == 0) {
                continue;
            }
            bits.bits(blockGroups[at], idBits);
            if (count - 1 < ChunkIndex.PACKED_LIST) {
                for (int c = 1; c < count; c++) {
                    bits.write(blockGroups[at + c] - blockGroups[at + c - 1] - 1, groupK);
                }
            } else {
                int maxGap = 0;
                for (int c = 1; c < count; c++) {
                    maxGap = Math.max(maxGap, blockGroups[at + c] - blockGroups[at + c - 1] - 1);
                }
                final int width = maxGap == 0 ? 0 : 32 - Integer.numberOfLeadingZeros(maxGap);
                bits.bits(width, 6);
                for (int c = 1; c < count; c++) {
                    bits.bits(blockGroups[at + c] - blockGroups[at + c - 1] - 1, width);
                }
            }
            at += count;
        }
        bits.finish();
        blockKeyCount = 0;
        blockGroupCount = 0;
    }

    private long regionBytes() {
        return ChunkIndex.HEADER_BYTES + (long) entries * ChunkIndex.ENTRY_BYTES + table.size() + blockIndex.size() + (long) topCount
            * Long.BYTES;
    }

    /** Appends the region and answers its bytes after the directory. */
    long writeTo(IndexOutput out, StagedOutput entryDirectory) throws IOException {
        final long start = out.getFilePointer();
        final long tableStart = ChunkIndex.HEADER_BYTES + (long) entries * ChunkIndex.ENTRY_BYTES;
        out.writeInt(hashBits);
        out.writeInt(shift);
        out.writeInt(blockCount);
        out.writeLong(tableStart + table.size());
        entryDirectory.copyTo(out);
        table.copyTo(out);
        blockIndex.copyTo(out);
        for (int t = 0; t < topCount; t++) {
            out.writeLong(topIndex[t]);
        }
        return out.getFilePointer() - start - tableStart;
    }

    @Override
    public void close() throws IOException {
        IOUtils.close(table, blockIndex);
    }
}
