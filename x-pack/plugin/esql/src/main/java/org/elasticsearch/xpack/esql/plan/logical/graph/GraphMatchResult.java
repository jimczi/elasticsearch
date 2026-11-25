/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Stands in for what a {@link GraphMatch} computes in the main plan while the coordinator walks
 * the graph, and is replaced by it before the main plan runs. The {@code id} tells the walks of a
 * query apart, like those of the branches of a {@code FORK}.
 */
public class GraphMatchResult extends LeafPlan {

    /**
     * What the placeholder stands for. A {@code MATCH} over a graph is its {@link #MATCHES}. A piped one
     * joins its input to the {@link #ROWS} of the matches, numbered, through the {@link #SEEDS}: the matches
     * each seed key starts, as a multi-valued row number, so every join key is unique.
     */
    public enum Part {
        MATCHES,
        SEEDS,
        ROWS
    }

    private final int id;
    private final Part part;
    private final List<Attribute> output;
    private final List<Attribute> filterable;
    @Nullable
    private final Expression filter;

    /**
     * @param filterable the columns the walk can filter its matches on
     * @param filter     the condition the matches must pass, over {@code filterable}, or {@code null}
     */
    public GraphMatchResult(
        Source source,
        int id,
        Part part,
        List<Attribute> output,
        List<Attribute> filterable,
        @Nullable Expression filter
    ) {
        super(source);
        this.id = id;
        this.part = part;
        this.output = output;
        this.filterable = filterable;
        this.filter = filter;
    }

    public int id() {
        return id;
    }

    public Part part() {
        return part;
    }

    @Override
    public List<Attribute> output() {
        return output;
    }

    /** The placeholder with only the columns the plan reads, so the walk only computes those. */
    public GraphMatchResult withOutput(List<Attribute> newOutput) {
        return new GraphMatchResult(source(), id, part, newOutput, filterable, filter);
    }

    public List<Attribute> filterable() {
        return filterable;
    }

    @Nullable
    public Expression filter() {
        return filter;
    }

    public GraphMatchResult withFilter(Expression newFilter) {
        return new GraphMatchResult(source(), id, part, output, filterable, newFilter);
    }

    /** None: the filter reads columns the walk computes, which the output may no longer have. */
    @Override
    protected AttributeSet computeReferences() {
        return AttributeSet.EMPTY;
    }

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    @Override
    protected NodeInfo<GraphMatchResult> info() {
        return NodeInfo.create(this, GraphMatchResult::new, id, part, output, filterable, filter);
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, part, output, filterable, filter);
    }

    @Override
    public boolean equals(Object obj) {
        return this == obj
            || (obj instanceof GraphMatchResult other
                && id == other.id
                && part == other.part
                && output.equals(other.output)
                && filterable.equals(other.filterable)
                && Objects.equals(filter, other.filter));
    }
}
