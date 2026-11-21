/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.local;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;

import java.io.IOException;

/**
 * A {@link LocalSupplier} over a breaker-tracked page that the plan reads as often as it needs, for the rows a coordinator
 * computes before the main plan runs. Each {@link #get()} hands out a {@link Page#shallowCopy() reference} to the same
 * blocks, which its reader releases like any page, so the page is neither copied nor released by the drivers. The owner
 * keeps its own reference and releases it with {@link #close()} once the query is done.
 * <p>
 * On the wire it is a {@link CopyingLocalSupplier}: the receiving node has no owner to release the page.
 */
public final class SharedLocalSupplier implements LocalSupplier, Releasable {

    private final Page page;

    /**
     * Takes over the page, which must be safe to pass between drivers: its blocks are read and released by the drivers
     * of every plan that reads the relation, on their threads.
     */
    public SharedLocalSupplier(Page page) {
        page.allowPassingToDifferentDriver();
        this.page = page;
    }

    @Override
    public Page get() {
        return page.shallowCopy();
    }

    @Override
    public Page peek() {
        return page;
    }

    @Override
    public boolean repeatable() {
        return true;
    }

    @Override
    public void close() {
        page.releaseBlocks();
    }

    @Override
    public String getWriteableName() {
        return CopyingLocalSupplier.ENTRY.name;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        new CopyingLocalSupplier(page).writeTo(out);
    }

    @Override
    public String toString() {
        return page.toString();
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof SharedLocalSupplier other && page.equals(other.page);
    }

    @Override
    public int hashCode() {
        return page.hashCode();
    }
}
