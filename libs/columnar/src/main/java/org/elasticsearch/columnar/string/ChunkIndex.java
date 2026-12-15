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
import org.apache.lucene.util.BitUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;

import java.io.IOException;

/**
 * A skip region that maps each value of a plain column to the chunks holding it, so a term or any-of query reads only
 * those chunks. Values are keyed by the top bits of a hash, so a key may list chunks that do not hold the value: the
 * values of the chunks kept are still compared.
 *
 * <p>Keys keep {@link #EXTRA_HASH_BITS} bits above the log2 of the distinct values. A key held by more than half of the
 * groups lists none and keeps them all. Groups are runs of {@code 2^shift} chunks: the writer takes the smallest shift
 * that fits the budget, and writes no region when none does.
 *
 * <p>The region is a header, the directory of chunks (first slot and first document of each), blocks of up to
 * {@link #BLOCK_SIZE} keys, the block index (first key and offset of each block) and the top index (first key of every
 * {@link #TOP_STRIDE}th block). A block holds its Rice parameters, then, for each key in one bit stream, the gap from the
 * key before, the count of groups (zero for all of them, left out when every key has one), the first group at a fixed
 * width and the gaps to the others, Rice coded or, for lists of {@link #PACKED_LIST} or more, packed at one width.
 */
final class ChunkIndex implements PlainSkipKind {

    static final byte ID = 3;

    static final ChunkIndex INSTANCE = new ChunkIndex(0, 0, 0);

    /** Key bits above the log2 of the distinct values: about one absent value in 64 finds a list. */
    static final int EXTRA_HASH_BITS = 6;
    /** Hash bits held per value while writing, the most a key can have. */
    static final int KEPT_HASH_BITS = 40;
    /** Bits of a pair that hold the chunk; a column of more chunks has no index. */
    static final int CHUNK_BITS = Long.SIZE - KEPT_HASH_BITS;
    static final int MAX_SHIFT = 8;
    static final int SEED = 0x3c074a61;
    static final int BLOCK_SIZE = 128;
    static final int TOP_STRIDE = 256;
    static final int PACKED_LIST = 32;

    /** The hash bits, the shift, the block count and the offset of the block index. */
    static final int HEADER_BYTES = 3 * Integer.BYTES + Long.BYTES;
    /** The first slot, then the first document. */
    static final int ENTRY_BYTES = Long.BYTES + Integer.BYTES;
    static final int DOC_FIELD = Long.BYTES;
    /** The first key of a block, then its offset from the first block. */
    static final int BLOCK_INDEX_BYTES = 2 * Long.BYTES;
    /** The Rice parameters of the keys, counts and gaps, whether every count is one, and the number of keys. */
    static final int BLOCK_HEADER_BYTES = 5;

    private final int budgetBitsPerValue;
    private final int runPairs;
    private final long heapLimit;

    private ChunkIndex(int budgetBitsPerValue, int runPairs, long heapLimit) {
        this.budgetBitsPerValue = budgetBitsPerValue;
        this.runPairs = runPairs;
        this.heapLimit = heapLimit;
    }

    /** The kind that writes an index of at most {@code budgetBitsPerValue} bits per value. */
    static ChunkIndex forWriting(int budgetBitsPerValue) {
        return forWriting(budgetBitsPerValue, ChunkIndexWriter.DEFAULT_RUN_PAIRS, StagedOutput.HEAP_LIMIT);
    }

    /** As {@link #forWriting(int)}, sorting runs of {@code runPairs} pairs and staging up to {@code heapLimit} bytes on heap. */
    static ChunkIndex forWriting(int budgetBitsPerValue, int runPairs, long heapLimit) {
        if (budgetBitsPerValue <= 0) {
            throw new IllegalArgumentException("an index needs a budget, got " + budgetBitsPerValue);
        }
        return new ChunkIndex(budgetBitsPerValue, runPairs, heapLimit);
    }

    static long topIndexBytes(long blocks) {
        return (blocks + TOP_STRIDE - 1) / TOP_STRIDE * Long.BYTES;
    }

    /** Bits a group takes when there are {@code groupCount} of them. */
    static int idBits(int groupCount) {
        return groupCount <= 1 ? 0 : 32 - Integer.numberOfLeadingZeros(groupCount - 1);
    }

    /**
     * The hash a value is keyed by: the first half of {@link StringHelper#murmurhash3_x64_128}, without allocating. Indices
     * on disk depend on it.
     */
    static long hash(BytesRef value) {
        final byte[] bytes = value.bytes;
        final int offset = value.offset;
        final int length = value.length;
        final long c1 = 0x87c37b91114253d5L;
        final long c2 = 0x4cf5ad432745937fL;
        long h1 = SEED & 0xFFFFFFFFL;
        long h2 = SEED & 0xFFFFFFFFL;
        final int end = offset + (length & ~15);
        for (int i = offset; i < end; i += 16) {
            long k1 = (long) BitUtil.VH_LE_LONG.get(bytes, i);
            long k2 = (long) BitUtil.VH_LE_LONG.get(bytes, i + 8);
            k1 *= c1;
            k1 = Long.rotateLeft(k1, 31);
            k1 *= c2;
            h1 ^= k1;
            h1 = Long.rotateLeft(h1, 27);
            h1 += h2;
            h1 = h1 * 5 + 0x52dce729;
            k2 *= c2;
            k2 = Long.rotateLeft(k2, 33);
            k2 *= c1;
            h2 ^= k2;
            h2 = Long.rotateLeft(h2, 31);
            h2 += h1;
            h2 = h2 * 5 + 0x38495ab5;
        }
        long k1 = 0;
        long k2 = 0;
        final int tail = length & 15;
        for (int t = tail - 1; t >= 8; t--) {
            k2 ^= (bytes[end + t] & 0xFFL) << ((t - 8) * 8);
        }
        if (tail > 8) {
            k2 *= c2;
            k2 = Long.rotateLeft(k2, 33);
            k2 *= c1;
            h2 ^= k2;
        }
        for (int t = Math.min(tail, 8) - 1; t >= 0; t--) {
            k1 ^= (bytes[end + t] & 0xFFL) << (t * 8);
        }
        if (tail > 0) {
            k1 *= c1;
            k1 = Long.rotateLeft(k1, 31);
            k1 *= c2;
            h1 ^= k1;
        }
        h1 ^= length;
        h2 ^= length;
        h1 += h2;
        h2 += h1;
        h1 = fmix64(h1);
        h2 = fmix64(h2);
        return h1 + h2;
    }

    private static long fmix64(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        k *= 0xc4ceb9fe1a85ec53L;
        k ^= k >>> 33;
        return k;
    }

    @Override
    public byte id() {
        return ID;
    }

    @Override
    public Writer newWriter(Directory directory, IOContext context, String dataName, long numValues) {
        if (budgetBitsPerValue <= 0) {
            throw new IllegalStateException("a kind made for reading cannot write");
        }
        return new ChunkIndexWriter(directory, context, dataName, numValues, budgetBitsPerValue, runPairs, heapLimit);
    }

    @Override
    public Reader newReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        return new ChunkIndexReader(skipper, numValues, skipIndex);
    }
}
