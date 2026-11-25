/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefHash;
import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * The node keys of one element type, each distinct key numbered with a dense {@code int} id, so a walk
 * works on ids. Backed by big arrays, charged to the breaker of the {@link BigArrays}.
 */
final class GraphKeys implements Releasable {

    private final ElementType type;
    private final BytesRefHash bytes;
    private final LongHash longs;
    private final BytesRef scratch = new BytesRef();
    private final BytesRef otherScratch = new BytesRef();

    GraphKeys(ElementType type, BigArrays bigArrays) {
        this.type = type;
        switch (type) {
            case BYTES_REF -> {
                this.bytes = new BytesRefHash(16, bigArrays);
                this.longs = null;
            }
            case LONG, INT, DOUBLE, BOOLEAN -> {
                this.bytes = null;
                this.longs = new LongHash(16, bigArrays);
            }
            default -> throw new IllegalArgumentException("graph keys of type [" + type + "] are not supported");
        }
    }

    /** The id of the value at {@code valueIndex} of {@code block}, numbering it if it is new. */
    int add(Block block, int valueIndex) {
        long id = type == ElementType.BYTES_REF
            ? bytes.add(((BytesRefBlock) block).getBytesRef(valueIndex, scratch))
            : longs.add(asLong(block, valueIndex));
        return toId(id);
    }

    /** The id of the value at {@code valueIndex} of {@code block}, or -1 if it has none. */
    int find(Block block, int valueIndex) {
        long id = type == ElementType.BYTES_REF
            ? bytes.find(((BytesRefBlock) block).getBytesRef(valueIndex, scratch))
            : longs.find(asLong(block, valueIndex));
        return (int) id;
    }

    /** The id of a key folded from the query: a {@link BytesRef}, {@link Long}, {@link Integer}, {@link Double} or {@link Boolean}. */
    int add(Object value) {
        long id = switch (type) {
            case BYTES_REF -> bytes.add((BytesRef) value);
            case LONG -> longs.add((Long) value);
            case INT -> longs.add((Integer) value);
            case DOUBLE -> longs.add(Double.doubleToLongBits((Double) value));
            case BOOLEAN -> longs.add((Boolean) value ? 1 : 0);
            default -> throw new IllegalStateException("unsupported key type [" + type + "]");
        };
        return toId(id);
    }

    /** The key of {@code id} as a Java value, to be written in a query as a literal. */
    Object value(int id) {
        return switch (type) {
            case BYTES_REF -> BytesRef.deepCopyOf(bytes.get(id, scratch));
            case LONG -> longs.get(id);
            case INT -> (int) longs.get(id);
            case DOUBLE -> Double.longBitsToDouble(longs.get(id));
            case BOOLEAN -> longs.get(id) == 1;
            default -> throw new IllegalStateException("unsupported key type [" + type + "]");
        };
    }

    /** Append the key of {@code id} to a builder of this element type. */
    void append(Block.Builder builder, int id) {
        switch (type) {
            case BYTES_REF -> ((BytesRefBlock.Builder) builder).appendBytesRef(bytes.get(id, scratch));
            case LONG -> ((LongBlock.Builder) builder).appendLong(longs.get(id));
            case INT -> ((IntBlock.Builder) builder).appendInt((int) longs.get(id));
            case DOUBLE -> ((DoubleBlock.Builder) builder).appendDouble(Double.longBitsToDouble(longs.get(id)));
            case BOOLEAN -> ((BooleanBlock.Builder) builder).appendBoolean(longs.get(id) == 1);
            default -> throw new IllegalStateException("unsupported key type [" + type + "]");
        }
    }

    /** Append the value at {@code valueIndex} of {@code block} to a builder of the same element type. */
    static void appendValue(Block.Builder builder, Block block, int valueIndex) {
        switch (block) {
            case BytesRefBlock bytes -> ((BytesRefBlock.Builder) builder).appendBytesRef(bytes.getBytesRef(valueIndex, new BytesRef()));
            case LongBlock longs -> ((LongBlock.Builder) builder).appendLong(longs.getLong(valueIndex));
            case IntBlock ints -> ((IntBlock.Builder) builder).appendInt(ints.getInt(valueIndex));
            case DoubleBlock doubles -> ((DoubleBlock.Builder) builder).appendDouble(doubles.getDouble(valueIndex));
            case BooleanBlock booleans -> ((BooleanBlock.Builder) builder).appendBoolean(booleans.getBoolean(valueIndex));
            default -> throw new IllegalStateException("unsupported type [" + block.elementType() + "]");
        }
    }

    /** Compare the keys of two ids by value. */
    int compare(int a, int b) {
        return switch (type) {
            case BYTES_REF -> bytes.get(a, scratch).compareTo(bytes.get(b, otherScratch));
            case LONG, INT, BOOLEAN -> Long.compare(longs.get(a), longs.get(b));
            case DOUBLE -> Double.compare(Double.longBitsToDouble(longs.get(a)), Double.longBitsToDouble(longs.get(b)));
            default -> throw new IllegalStateException("unsupported key type [" + type + "]");
        };
    }

    ElementType elementType() {
        return type;
    }

    private long asLong(Block block, int valueIndex) {
        return switch (type) {
            case LONG -> ((LongBlock) block).getLong(valueIndex);
            case INT -> ((IntBlock) block).getInt(valueIndex);
            case DOUBLE -> Double.doubleToLongBits(((DoubleBlock) block).getDouble(valueIndex));
            case BOOLEAN -> ((BooleanBlock) block).getBoolean(valueIndex) ? 1 : 0;
            default -> throw new IllegalStateException("unsupported key type [" + type + "]");
        };
    }

    private static int toId(long id) {
        return Math.toIntExact(id < 0 ? -1 - id : id);
    }

    @Override
    public void close() {
        Releasables.close(bytes, longs);
    }
}
