/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;

import java.io.IOException;
import java.util.HashSet;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;

/** Checks the queries a {@link ChunkIndex} answers against a scan of the values. */
public class ChunkIndexTests extends ColumnarStringTestCase {

    private static BytesRef[] pool(int size) {
        final BytesRef[] pool = new BytesRef[size];
        for (int i = 0; i < size; i++) {
            pool[i] = new BytesRef(randomAlphaOfLengthBetween(0, 20) + i);
        }
        return pool;
    }

    /** Values from the pool, often repeating the one before, one to three a document. */
    private static BytesRef[][] column(BytesRef[] pool, int docs, boolean multiValued) {
        final BytesRef[][] docSlots = new BytesRef[docs][];
        BytesRef previous = randomFrom(pool);
        for (int doc = 0; doc < docs; doc++) {
            final BytesRef[] slots = new BytesRef[multiValued ? between(1, 3) : 1];
            for (int slot = 0; slot < slots.length; slot++) {
                previous = randomInt(3) == 0 ? randomFrom(pool) : previous;
                slots[slot] = previous;
            }
            docSlots[doc] = slots;
        }
        return docSlots;
    }

    private static StringColumnOptions indexed(int bitsPerValue) {
        return PlainStringColumnSkipperTests.plain(
            false,
            PlainStringColumnSkipperTests.sizes(randomFrom(128, 256), randomFrom(256, 1024, 4096), randomFrom(16, 64, 512))
        ).withIndex(bitsPerValue);
    }

    private static BytesRef someTerm(BytesRef[] pool) {
        return randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLengthBetween(0, 24) + "~");
    }

    public void testQueriesAgreeWithAScan() throws IOException {
        for (int round = 0; round < 30; round++) {
            final BytesRef[] pool = pool(between(1, 3000));
            final BytesRef[][] docSlots = column(pool, between(1, 4000), randomBoolean());
            // A small budget may leave the column without an index, which must answer the same.
            withColumn(docSlots, indexed(randomFrom(1, 4, 10, 16, 64)), (metadata, reader) -> {
                for (int q = 0; q < 20; q++) {
                    final BytesRef term = someTerm(pool);
                    StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
                    final NavigableSet<BytesRef> terms = new TreeSet<>();
                    for (int t = between(1, 40); t > 0; t--) {
                        terms.add(someTerm(pool));
                    }
                    final Set<BytesRef> membership = new HashSet<>(terms);
                    StringMatchOracle.assertMatches(docSlots, membership::contains, () -> reader.matchAnyOf(terms, membership));
                }
            });
        }
    }

    public void testAnUnorderedColumnWithRoomWritesAnIndex() throws IOException {
        final BytesRef[] pool = pool(2000);
        final BytesRef[][] docSlots = column(pool, 4000, false);
        withColumn(
            docSlots,
            PlainStringColumnSkipperTests.plain(false, PlainStringColumnSkipperTests.sizes(128, 1024, 64)).withIndex(64),
            (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                assertNotNull(skipper);
                assertEquals(ChunkIndex.ID, skipper.kind());
                final BytesRef term = new BytesRef("absent~");
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
        );
    }

    public void testAnAscendingColumnWritesNoIndex() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[3000][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(java.util.Locale.ROOT, "%08d", doc / 3)) };
        }
        withColumn(
            docSlots,
            PlainStringColumnSkipperTests.plain(false, PlainStringColumnSkipperTests.sizes(128, 1024, 64)).withIndex(64),
            (metadata, reader) -> {
                assertNull(((StringColumnMetadata.Plain) metadata).skipper());
                final BytesRef term = docSlots[1500][0];
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
        );
    }

    public void testTheHashIsTheFirstHalfOfMurmur3() {
        for (int i = 0; i < 1000; i++) {
            final byte[] bytes = randomByteArrayOfLength(between(0, 100));
            final int offset = between(0, bytes.length);
            final BytesRef value = new BytesRef(bytes, offset, between(0, bytes.length - offset));
            assertEquals(
                StringHelper.murmurhash3_x64_128(value.bytes, value.offset, value.length, ChunkIndex.SEED)[0],
                ChunkIndex.hash(value)
            );
        }
    }

    /**
     * Writes a region straight from the writer and checks that no chunk holding a term is ruled out and that no temporary
     * file is left, answering whether a region was written.
     */
    private static boolean writesRegion(Directory directory, BytesRef[] values, int valuesPerChunk, ChunkIndex kind) throws IOException {
        final StringColumnMetadata.Plain.Skipper skipper;
        try (IndexOutput out = directory.createOutput("region", IOContext.DEFAULT)) {
            try (PlainSkipKind.Writer writer = kind.newWriter(directory, IOContext.DEFAULT, "data", values.length)) {
                for (int i = 0; i < values.length; i++) {
                    final boolean repeat = i > 0 && values[i].equals(values[i - 1]);
                    writer.add(i, i, i / valuesPerChunk, values[i], repeat);
                }
                skipper = writer.finish(out);
            }
        }
        try {
            assertArrayEquals(new String[] { "region" }, directory.listAll());
            if (skipper == null) {
                return false;
            }
            try (IndexInput in = directory.openInput("region", IOContext.DEFAULT)) {
                assertEquals(skipper.regionLength(), in.length());
                final PlainSkipKind.Reader reader = ChunkIndex.INSTANCE.newReader(skipper, values.length, in);
                for (int q = 0; q < 50; q++) {
                    final BytesRef term = randomBoolean() ? randomFrom(values) : new BytesRef(randomAlphaOfLength(12) + "~");
                    final PlainSkipQuery query = PlainSkipQuery.term(term);
                    for (int i = 0; i < values.length; i++) {
                        if (values[i].equals(term)) {
                            assertFalse(reader.excludes(i / valuesPerChunk, query));
                        }
                    }
                }
                return true;
            }
        } finally {
            directory.deleteFile("region");
        }
    }

    public void testSpilledRunsKeepEveryChunkHoldingATerm() throws IOException {
        int indexed = 0;
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = pool(between(1, 50_000));
            // Enough keys, at times, for more than one stretch of the top index.
            final BytesRef[] values = new BytesRef[between(2, 80_000)];
            for (int i = 0; i < values.length; i++) {
                values[i] = i > 0 && randomInt(3) == 0 ? values[i - 1] : randomFrom(pool);
            }
            final int valuesPerChunk = randomFrom(1, 7, 64, 500);
            final int bits = randomFrom(2, 8, 24, 64);
            try (Directory directory = new ByteBuffersDirectory()) {
                final boolean inMemory = writesRegion(directory, values, valuesPerChunk, ChunkIndex.forWriting(bits));
                // Small runs merge in passes, and a small heap limit stages every part in a file.
                final boolean spilled = writesRegion(
                    directory,
                    values,
                    valuesPerChunk,
                    ChunkIndex.forWriting(bits, between(1, 64), between(1, 64))
                );
                indexed += inMemory && spilled ? 1 : 0;
            }
        }
        assertTrue(indexed > 0);
    }
}
