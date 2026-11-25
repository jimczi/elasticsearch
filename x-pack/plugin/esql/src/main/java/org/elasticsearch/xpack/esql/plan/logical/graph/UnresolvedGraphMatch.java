/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.capabilities.Unresolvable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * A {@link GraphMatch} whose pattern could not be bound to its graph, with the reasons. It is {@link Unresolvable}, so the
 * Verifier reports every reason, as it does for any plan the Analyzer could not resolve.
 */
public class UnresolvedGraphMatch extends LogicalPlan implements Unresolvable {

    private final List<String> failures;

    public UnresolvedGraphMatch(Source source, List<LogicalPlan> children, List<String> failures) {
        // NodeInfo looks up properties among the children, which immutable lists refuse
        super(source, new ArrayList<>(children));
        this.failures = failures;
    }

    public List<String> failures() {
        return failures;
    }

    @Override
    public String unresolvedMessage() {
        return String.join("; ", failures);
    }

    @Override
    public List<Attribute> output() {
        return List.of();
    }

    @Override
    public boolean expressionsResolved() {
        return false;
    }

    @Override
    public LogicalPlan replaceChildren(List<LogicalPlan> newChildren) {
        return new UnresolvedGraphMatch(source(), newChildren, failures);
    }

    @Override
    protected NodeInfo<? extends LogicalPlan> info() {
        return NodeInfo.create(this, UnresolvedGraphMatch::new, children(), failures);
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
        return Objects.hash(children(), failures);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        UnresolvedGraphMatch other = (UnresolvedGraphMatch) obj;
        return children().equals(other.children()) && failures.equals(other.failures);
    }
}
