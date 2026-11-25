/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.IntroSorter;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.core.Releasable;

import java.util.Arrays;
import java.util.function.IntBinaryOperator;

/**
 * A growable {@code int} buffer for positions and ids, charged to the breaker. The walk keeps positions and key ids
 * in these rather than in blocks because it appends, sorts and truncates them, and hands them to a vector once done.
 */
final class Ints implements Releasable {

    private static final String BREAKER_LABEL = "esql_graph_match";

    private final BlockFactory blockFactory;
    private final CircuitBreaker breaker;
    private int[] values = new int[0];
    private int size;
    private long charged;

    Ints(BlockFactory blockFactory) {
        this.blockFactory = blockFactory;
        this.breaker = blockFactory.breaker();
    }

    /** {@code ints} filled with {@code 0..size-1}. */
    static Ints identity(Ints ints, int size) {
        for (int i = 0; i < size; i++) {
            ints.add(i);
        }
        return ints;
    }

    void add(int value) {
        if (size == values.length) {
            grow(size + 1);
        }
        values[size++] = value;
    }

    int get(int index) {
        assert index < size;
        return values[index];
    }

    void set(int index, int value) {
        assert index < size;
        values[index] = value;
    }

    void increment(int index) {
        values[index]++;
    }

    Ints fill(int value) {
        Arrays.fill(values, 0, size, value);
        return this;
    }

    int size() {
        return size;
    }

    void clear() {
        size = 0;
    }

    void truncate(int newSize) {
        size = Math.min(size, newSize);
    }

    /** The values at the positions held by {@code positions}. */
    Ints select(Ints positions) {
        Ints selected = new Ints(blockFactory);
        for (int k = 0; k < positions.size(); k++) {
            selected.add(values[positions.get(k)]);
        }
        return selected;
    }

    /** The positions of {@code block} held by this buffer, in order, possibly repeated. */
    Block filter(Block block) {
        return block.filter(true, values, 0, size);
    }

    /** Sort the values by {@code comparator}. */
    void sort(IntBinaryOperator comparator) {
        new IntroSorter() {
            private int pivot;

            @Override
            protected void setPivot(int i) {
                pivot = values[i];
            }

            @Override
            protected int comparePivot(int j) {
                return comparator.applyAsInt(pivot, values[j]);
            }

            @Override
            protected int compare(int i, int j) {
                return comparator.applyAsInt(values[i], values[j]);
            }

            @Override
            protected void swap(int i, int j) {
                int tmp = values[i];
                values[i] = values[j];
                values[j] = tmp;
            }
        }.sort(0, size);
    }

    /** Hand the values to a vector, which takes over the breaker charge. */
    IntVector toVector() {
        IntVector vector = blockFactory.newIntArrayVector(values, size, charged);
        values = new int[0];
        size = 0;
        charged = 0;
        return vector;
    }

    private void grow(int minSize) {
        int[] grown = ArrayUtil.grow(values, minSize);
        long bytes = RamUsageEstimator.sizeOf(grown);
        breaker.addEstimateBytesAndMaybeBreak(bytes - charged, BREAKER_LABEL);
        charged = bytes;
        values = grown;
    }

    @Override
    public void close() {
        breaker.addWithoutBreaking(-charged);
        charged = 0;
        values = new int[0];
        size = 0;
    }
}
