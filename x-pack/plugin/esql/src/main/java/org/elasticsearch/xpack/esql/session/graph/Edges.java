/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeType;

import java.util.List;
import java.util.function.BiFunction;

/**
 * The links of a hop as read by an {@link EdgeReader}, as ids, grouped in runs by start node then window:
 * {@code kept[runStart[r]..runEnd[r])} are the links of run {@code r}. {@code columns} holds the columns of a named edge,
 * one position per link, with the document of each link last when fields are read late, see {@link LateFields}.
 */
final class Edges implements Releasable {
    private final BlockFactory blockFactory;
    final EdgeBinding edge;
    final Ints from;
    final Ints to;
    /** the window of each link, when the walk has a {@code BY} */
    final Ints windowOf;
    /**
     * when typed, the type of each link, its target column, see {@link #describe}, and whether it was read backwards
     */
    final Ints typeOf;
    final Ints targetOf;
    final Ints reversedOf;
    /** the start nodes with more links than followed */
    final Ints hubs;
    /** the columns of a named edge, in the order of {@code columns} */
    final List<Attribute> fields;
    Block[] columns = new Block[0];
    /** the cost of each link when routes have one, owned by the reader */
    @Nullable
    LongArray costOf;
    final Ints kept;
    final Ints runStart;
    final Ints runEnd;
    /** the run of each start node, then of each start node and window */
    private final LongHash runs;

    /** The {@link Ints} passed in stay owned by the reader. */
    Edges(
        MatchState state,
        EdgeBinding edge,
        Ints from,
        Ints to,
        Ints windowOf,
        Ints typeOf,
        Ints targetOf,
        Ints reversedOf,
        List<Attribute> fields
    ) {
        this.blockFactory = state.blockFactory;
        this.edge = edge;
        this.from = from;
        this.to = to;
        this.windowOf = windowOf;
        this.typeOf = typeOf;
        this.targetOf = targetOf;
        this.reversedOf = reversedOf;
        this.fields = fields;
        this.hubs = state.ints();
        this.kept = state.ints();
        this.runStart = state.ints();
        this.runEnd = state.ints();
        this.runs = new LongHash(16, state.bigArrays);
    }

    /** A keyword per link of {@code taken}, from its type and the index of its target column in that type. */
    Block describe(Ints taken, BiFunction<EdgeType, Integer, String> text) {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(taken.size())) {
            for (int k = 0; k < taken.size(); k++) {
                int e = taken.get(k);
                builder.appendBytesRef(new BytesRef(text.apply(edge.types().get(typeOf.get(e)), targetOf.get(e))));
            }
            return builder.build();
        }
    }

    /** The window of link {@code e}, {@link Windows#NONE} without a {@code BY}. */
    int window(int e) {
        return windowOf.size() == 0 ? Windows.NONE : windowOf.get(e);
    }

    /** A run of the links kept from {@code start} on, of {@code source} in {@code window}, or in any of them. */
    void addRun(int source, int window, int start) {
        long run = runs.add(Windows.pack(source, window));
        assert run == runStart.size() : "each run is added once";
        runStart.add(start);
        runEnd.add(kept.size());
    }

    /** The run of links leaving {@code node} in {@code window}, all of them for {@link Windows#NONE}, or -1. */
    int run(int node, int window) {
        return (int) runs.find(Windows.pack(node, window));
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(Releasables.wrap(columns), kept, runStart, runEnd, runs, hubs);
    }
}
