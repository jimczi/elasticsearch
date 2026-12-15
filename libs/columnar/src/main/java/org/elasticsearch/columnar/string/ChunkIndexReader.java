/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;

import java.io.IOException;

/**
 * Reads {@link ChunkIndex}. The terms of a query are looked up once, and every entry outside the groups they list is ruled
 * out. A query without terms rules out nothing.
 */
final class ChunkIndexReader implements PlainSkipKind.Reader {

    private final RandomAccessInput region;
    private final int entryCount;
    private final long numValues;
    private final int hashBits;
    private final int shift;
    private final int blockCount;
    private final long tableOffset;
    private final long indexOffset;
    private final long topOffset;
    private final int topCount;

    private PlainSkipQuery lastQuery;
    private FixedBitSet candidates;
    private int candidatesEnd;

    ChunkIndexReader(StringColumnMetadata.Plain.Skipper skipper, long numValues, IndexInput skipIndex) throws IOException {
        this.entryCount = skipper.entryCount();
        this.numValues = numValues;
        if (skipper.dataOffset() < 0 || skipper.dataOffset() + skipper.regionLength() > skipIndex.length()) {
            throw new CorruptIndexException("chunk index " + skipper + " is outside the skip index", skipIndex);
        }
        this.region = skipIndex.randomAccessSlice(skipper.dataOffset(), skipper.regionLength());
        this.hashBits = region.readInt(0);
        this.shift = region.readInt(Integer.BYTES);
        this.blockCount = region.readInt(2 * Integer.BYTES);
        this.indexOffset = region.readLong(3 * Integer.BYTES);
        this.tableOffset = ChunkIndex.HEADER_BYTES + (long) entryCount * ChunkIndex.ENTRY_BYTES;
        this.topOffset = indexOffset + (long) blockCount * ChunkIndex.BLOCK_INDEX_BYTES;
        this.topCount = (int) (ChunkIndex.topIndexBytes(blockCount) / Long.BYTES);
        if (hashBits < 1
            || hashBits > ChunkIndex.KEPT_HASH_BITS
            || shift < 0
            || shift > ChunkIndex.MAX_SHIFT
            || blockCount < 1
            || indexOffset < tableOffset
            || topOffset + (long) topCount * Long.BYTES != skipper.regionLength()) {
            throw new CorruptIndexException("invalid chunk index header for " + skipper, skipIndex);
        }
    }

    @Override
    public int entryCount() {
        return entryCount;
    }

    @Override
    public int firstDoc(int entry) throws IOException {
        checkEntry(entry);
        return region.readInt(entryPosition(entry) + ChunkIndex.DOC_FIELD);
    }

    @Override
    public long firstSlot(int entry) throws IOException {
        checkEntry(entry);
        final long slot = region.readLong(entryPosition(entry));
        if (slot < 0 || slot >= numValues || (entry == 0 && slot != 0)) {
            throw new CorruptIndexException("invalid chunk index entry [" + entry + "]: first slot [" + slot + "]", region.toString());
        }
        return slot;
    }

    @Override
    public long endSlot(int entry) throws IOException {
        return entry + 1 < entryCount ? firstSlot(entry + 1) : numValues;
    }

    @Override
    public int entryOf(long slot) throws IOException {
        int low = 0;
        int high = entryCount - 1;
        while (low < high) {
            final int middle = (low + high + 1) >>> 1;
            if (firstSlot(middle) <= slot) {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        return low;
    }

    @Override
    public boolean excludes(int entry, PlainSkipQuery query) throws IOException {
        checkEntry(entry);
        return query.terms() != null && candidates(query).get(entry >>> shift) == false;
    }

    @Override
    public boolean includes(int entry, PlainSkipQuery query) {
        return false;
    }

    @Override
    public int nextCandidate(int fromEntry, PlainSkipQuery query) throws IOException {
        final int from = Math.max(fromEntry, 0);
        if (from >= entryCount) {
            return entryCount;
        }
        if (query.terms() == null) {
            return from;
        }
        final FixedBitSet groups = candidates(query);
        final int group = from >>> shift;
        if (groups.get(group)) {
            return from;
        }
        final int next = group + 1 < groups.length() ? groups.nextSetBit(group + 1) : DocIdSetIterator.NO_MORE_DOCS;
        return next == DocIdSetIterator.NO_MORE_DOCS ? entryCount : Math.min(entryCount, next << shift);
    }

    @Override
    public int candidatesEnd(int fromEntry, PlainSkipQuery query) throws IOException {
        if (query.terms() == null) {
            return entryCount;
        }
        candidates(query);
        return candidatesEnd;
    }

    private FixedBitSet candidates(PlainSkipQuery query) throws IOException {
        if (query == lastQuery) {
            return candidates;
        }
        final int groupCount = ((entryCount - 1) >>> shift) + 1;
        final FixedBitSet groups = new FixedBitSet(groupCount);
        for (BytesRef term : query.terms()) {
            lookup(ChunkIndex.hash(term) >>> (Long.SIZE - hashBits), groups);
            if (groups.cardinality() == groupCount) {
                break;
            }
        }
        final int last = groups.prevSetBit(groupCount - 1);
        lastQuery = query;
        candidates = groups;
        candidatesEnd = last < 0 ? entryCount : Math.min(entryCount, (last + 1) << shift);
        return groups;
    }

    /** Sets the groups the key lists: all of them for a key held in most, none for an absent key. */
    private void lookup(long key, FixedBitSet groups) throws IOException {
        if (region.readLong(topOffset) > key) {
            return;
        }
        // The last block whose first key is at most this one, through the top index.
        final int stretch = lastAtMost(key, topOffset, Long.BYTES, 0, topCount - 1);
        final int from = stretch * ChunkIndex.TOP_STRIDE;
        final int to = Math.min(blockCount, from + ChunkIndex.TOP_STRIDE) - 1;
        final int block = lastAtMost(key, indexOffset, ChunkIndex.BLOCK_INDEX_BYTES, from, to);
        final long blockKey = region.readLong(indexOffset + (long) block * ChunkIndex.BLOCK_INDEX_BYTES);
        long at = tableOffset + region.readLong(indexOffset + (long) block * ChunkIndex.BLOCK_INDEX_BYTES + Long.BYTES);
        final int keyK = region.readByte(at++);
        final int countK = region.readByte(at++);
        final int groupK = region.readByte(at++);
        final boolean singletons = region.readByte(at++) != 0;
        final int n = region.readByte(at++) & 0xFF;
        final RiceCoding.Reader bits = new RiceCoding.Reader(region, at);
        final int idBits = ChunkIndex.idBits(groups.length());
        long current = blockKey;
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                current += bits.read(keyK);
            }
            if (current > key) {
                return;
            }
            final boolean match = current == key;
            final long count = singletons ? 1 : bits.read(countK);
            if (count == 0) {
                if (match) {
                    groups.set(0, groups.length());
                    return;
                }
                continue;
            }
            long group = bits.bits(idBits);
            if (match) {
                groups.set((int) group);
            }
            if (count - 1 < ChunkIndex.PACKED_LIST) {
                for (long c = 1; c < count; c++) {
                    group += bits.read(groupK) + 1;
                    if (match) {
                        groups.set((int) group);
                    }
                }
            } else {
                final int width = (int) bits.bits(6);
                for (long c = 1; c < count; c++) {
                    group += bits.bits(width) + 1;
                    if (match) {
                        groups.set((int) group);
                    }
                }
            }
            if (match) {
                return;
            }
        }
    }

    /** The last of the keys stored {@code stride} bytes apart from {@code offset}, in {@code [low, high]}, at most {@code key}. */
    private int lastAtMost(long key, long offset, int stride, int low, int high) throws IOException {
        while (low < high) {
            final int middle = (low + high + 1) >>> 1;
            if (region.readLong(offset + (long) middle * stride) <= key) {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        return low;
    }

    private void checkEntry(int entry) throws CorruptIndexException {
        if (entry < 0 || entry >= entryCount) {
            throw new CorruptIndexException("chunk index entry [" + entry + "] is outside [0, " + entryCount + ")", region.toString());
        }
    }

    private long entryPosition(int entry) {
        return ChunkIndex.HEADER_BYTES + (long) entry * ChunkIndex.ENTRY_BYTES;
    }
}
