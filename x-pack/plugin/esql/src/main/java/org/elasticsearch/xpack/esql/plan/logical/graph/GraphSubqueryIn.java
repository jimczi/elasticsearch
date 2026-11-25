/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;
import java.util.Objects;

/**
 * {@code value IN (subquery)} inside a {@code MATCH} pattern. The subquery is a child of the {@link GraphMatch},
 * resolved like any source, and this expression names it by its position among {@link GraphMatch#subqueries()}. The
 * walk reads it once before its first step, and replaces this expression with an {@code IN} over its values.
 */
public class GraphSubqueryIn extends Expression {

    private final Expression value;
    private final int subquery;

    public GraphSubqueryIn(Source source, Expression value, int subquery) {
        super(source, List.of(value));
        this.value = value;
        this.subquery = subquery;
    }

    public Expression value() {
        return value;
    }

    /** The position of the subquery among the subqueries of the {@code MATCH}. */
    public int subquery() {
        return subquery;
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    @Override
    public Nullability nullable() {
        return Nullability.TRUE;
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public void writeTo(StreamOutput out) {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    protected NodeInfo<GraphSubqueryIn> info() {
        return NodeInfo.create(this, GraphSubqueryIn::new, value, subquery);
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new GraphSubqueryIn(source(), newChildren.get(0), subquery);
    }

    @Override
    public int hashCode() {
        return Objects.hash(value, subquery);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        GraphSubqueryIn other = (GraphSubqueryIn) obj;
        return value.equals(other.value) && subquery == other.subquery;
    }
}
