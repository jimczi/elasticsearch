/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.List;

/**
 * The walks of a {@code MATCH … BY columns}, one per distinct value of the columns, like a time bucket: each is numbered with
 * a dense {@code int}, so a step compares windows as it compares nodes. {@link #NONE} is the window of a match that followed
 * no link yet, which the first one it follows decides.
 */
final class Windows implements Releasable {

    static final int NONE = -1;

    private final List<ElementType> types;
    private final BigArrays bigArrays;
    /** Allocated with the first window. */
    private GraphKeys[] keys = new GraphKeys[0];
    /** For each column after the first, (the number of the columns before it, its own key). The last one numbers the windows. */
    private LongHash[] tuples = new LongHash[0];

    Windows(List<ElementType> types, BigArrays bigArrays) {
        this.types = types;
        this.bigArrays = bigArrays;
    }

    private void allocate() {
        // assigned first, so whatever was allocated is released if the breaker trips
        keys = new GraphKeys[types.size()];
        tuples = new LongHash[types.size() - 1];
        for (int c = 0; c < keys.length; c++) {
            keys[c] = new GraphKeys(types.get(c), bigArrays);
        }
        for (int c = 0; c < tuples.length; c++) {
            tuples[c] = new LongHash(16, bigArrays);
        }
    }

    /** Whether the walk has a {@code BY}. */
    boolean used() {
        return types.isEmpty() == false;
    }

    /**
     * The window of the link at {@code position}, whose columns start at {@code channel}. A link needs a single value of each
     * column to be in one, so it is {@link #NONE} otherwise and the walk does not follow it.
     */
    int add(Block[] blocks, int channel, int position) {
        for (int c = 0; c < types.size(); c++) {
            if (blocks[channel + c].getValueCount(position) != 1) {
                return NONE;
            }
        }
        if (keys.length == 0) {
            allocate();
        }
        int window = keys[0].add(blocks[channel], blocks[channel].getFirstValueIndex(position));
        for (int c = 1; c < keys.length; c++) {
            Block block = blocks[channel + c];
            long id = tuples[c - 1].add(pack(window, keys[c].add(block, block.getFirstValueIndex(position))));
            window = Math.toIntExact(id < 0 ? -1 - id : id);
        }
        return window;
    }

    /** Append the value of column {@code c} in {@code window}, or a null when the match followed no link. */
    void append(Block.Builder builder, int c, int window) {
        if (window == NONE) {
            builder.appendNull();
            return;
        }
        for (int t = keys.length - 1; t > c; t--) {
            window = (int) (tuples[t - 1].get(window) >>> 32);
        }
        keys[c].append(builder, c == 0 ? window : (int) tuples[c - 1].get(window));
    }

    ElementType elementType(int c) {
        return types.get(c);
    }

    static long pack(int high, int low) {
        return (long) high << 32 | (low & 0xFFFFFFFFL);
    }

    @Override
    public void close() {
        Releasables.close(Releasables.wrap(keys), Releasables.wrap(tuples));
        keys = new GraphKeys[0];
        tuples = new LongHash[0];
    }
}
