/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * Partial matches, one position each: a block per output column, {@code null}-filled until a step sets it, and the key
 * id of the last node reached. A piped {@code MATCH} also keeps the key id of the seed each match started from, to join
 * it back to the input, and one with a {@code BY} the window each match stays in. Built by {@link MatchState#extend}.
 */
final class Bindings implements Releasable {
    final Block[] columns;
    private final IntVector keys;
    @Nullable
    final IntVector starts;
    @Nullable
    private final IntVector windows;

    Bindings(Block[] columns, IntVector keys, @Nullable IntVector starts, @Nullable IntVector windows) {
        this.columns = columns;
        this.keys = keys;
        this.starts = starts;
        this.windows = windows;
    }

    int size() {
        return keys.getPositionCount();
    }

    /** The key id of the last node binding {@code position} reached. */
    int key(int position) {
        return keys.getInt(position);
    }

    /** The window binding {@code position} is in, {@link Windows#NONE} before its first link or without a {@code BY}. */
    int window(int position) {
        return windows == null ? Windows.NONE : windows.getInt(position);
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(Releasables.wrap(columns), keys, starts, windows);
    }
}
