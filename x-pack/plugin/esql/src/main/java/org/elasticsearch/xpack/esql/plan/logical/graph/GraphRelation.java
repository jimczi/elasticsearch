/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NamedSubquery;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The {@code GRAPH} source command: declares node and edge types over ordinary ES|QL
 * sources. The sources are the children, so views, indices and subqueries are resolved
 * like any other relation. {@link GraphMatch} walks it and {@code DESCRIBE} lists its columns; read as a table, it is its
 * edge list, see {@code GraphEdgeList}.
 * <p>
 * Children are the node sources in declaration order, followed by the edge sources.
 */
public class GraphRelation extends LogicalPlan implements TelemetryAware {

    /** A node type: rows of its source, identified by {@code key}. */
    public record NodeDef(Source source, String label, String key) {}

    /**
     * An edge type from {@code srcLabel} to {@code dstLabel}, read from {@code srcKey -> dstKeys} of its
     * source. Several destination columns are pointer fields of one type, a row links to the values of all.
     */
    public record EdgeDef(
        Source source,
        String label,
        String srcLabel,
        String dstLabel,
        String srcKey,
        List<String> dstKeys,
        @Nullable String time
    ) {}

    private final List<NodeDef> nodes;
    private final List<EdgeDef> edges;

    public GraphRelation(Source source, List<LogicalPlan> children, List<NodeDef> nodes, List<EdgeDef> edges) {
        super(source, new ArrayList<>(children));
        this.nodes = nodes;
        this.edges = edges;
    }

    /**
     * The graph {@code plan} reads, through the subqueries that hold a view and the single branch a request filter
     * keeps a view in, or null when it is not a graph.
     */
    @Nullable
    public static GraphRelation unwrap(LogicalPlan plan) {
        while (isWrapper(plan)) {
            plan = plan.children().getFirst();
        }
        return plan instanceof GraphRelation graph ? graph : null;
    }

    /** Whether {@code plan} only holds a view or keeps one branch of it, see {@link #unwrap}. */
    public static boolean isWrapper(LogicalPlan plan) {
        return plan instanceof Subquery || plan instanceof NamedSubquery || (plan instanceof BranchPlan b && b.children().size() == 1);
    }

    /**
     * What every column of every node and edge source is in the graph, keyed by attribute id.
     */
    public Map<NameId, GraphColumn> graphColumns() {
        Map<NameId, GraphColumn> columns = new HashMap<>();
        for (int i = 0; i < nodes.size(); i++) {
            NodeDef node = nodes.get(i);
            for (Attribute column : nodeSource(i).output()) {
                columns.put(column.id(), GraphColumn.ofNode(node.label(), node.key(), column.name()));
            }
        }
        for (int j = 0; j < edges.size(); j++) {
            EdgeDef edge = edges.get(j);
            for (Attribute column : edgeSource(j).output()) {
                columns.put(
                    column.id(),
                    GraphColumn.ofEdge(
                        edge.label(),
                        edge.srcLabel(),
                        edge.dstLabel(),
                        edge.srcKey(),
                        edge.dstKeys(),
                        edge.time(),
                        column.name()
                    )
                );
            }
        }
        return columns;
    }

    /**
     * The columns {@code DESCRIBE} reports for the graph: those of every node source, then of every edge source.
     * Each is named after the type it belongs to, see {@link #graphColumns()}.
     */
    public List<Attribute> describedColumns() {
        List<Attribute> columns = new ArrayList<>();
        for (LogicalPlan source : children()) {
            columns.addAll(source.output());
        }
        return columns;
    }

    public List<NodeDef> nodes() {
        return nodes;
    }

    public List<EdgeDef> edges() {
        return edges;
    }

    public LogicalPlan nodeSource(int index) {
        return children().get(index);
    }

    public LogicalPlan edgeSource(int index) {
        return children().get(nodes.size() + index);
    }

    @Nullable
    public NodeDef node(String label) {
        for (NodeDef node : nodes) {
            if (node.label().equals(label)) {
                return node;
            }
        }
        return null;
    }

    public int nodeIndex(String label) {
        for (int i = 0; i < nodes.size(); i++) {
            if (nodes.get(i).label().equals(label)) {
                return i;
            }
        }
        return -1;
    }

    @Override
    public List<Attribute> output() {
        return List.of();
    }

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    @Override
    public LogicalPlan replaceChildren(List<LogicalPlan> newChildren) {
        return new GraphRelation(source(), newChildren, nodes, edges);
    }

    @Override
    protected NodeInfo<? extends LogicalPlan> info() {
        return NodeInfo.create(this, GraphRelation::new, children(), nodes, edges);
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
        return Objects.hash(children(), nodes, edges);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        GraphRelation other = (GraphRelation) obj;
        return children().equals(other.children()) && nodes.equals(other.nodes) && edges.equals(other.edges);
    }
}
