/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.capabilities.Resolvables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.NamedExpressions;
import org.elasticsearch.xpack.esql.plan.logical.CopiesColumns;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.Direction;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * The {@code MATCH} command: a walk over a {@link GraphRelation}. An edge is a part of the pattern, and a link is
 * what it reads, a pair of nodes.
 * <p>
 * Without a {@link #seed()}, the graph is the command's input and its only child. With one,
 * {@code MATCH g FROM type ON column}, the rows piped in are the first child and the graph the second: each row is
 * joined to the matches that start from its {@code column}. The subqueries of the pattern follow the graph, see {@link GraphSubqueryIn}.
 * <p>
 * Analysis binds it: the graph is replaced by a template for each node and edge that has to be read, see
 * {@link #templates()}. The coordinator runs them as queries of their own, never as part of the main plan.
 */
public class GraphMatch extends LogicalPlan
    implements
        TelemetryAware,
        ExecutesOn.Coordinator,
        PostAnalysisVerificationAware,
        CopiesColumns {

    /**
     * How a node of the pattern is read. {@code child} is the index of its template in
     * {@link #templates()}, or -1 when the node needs no query of its own.
     */
    public record NodeBinding(@Nullable String variable, String label, @Nullable String key, boolean hasSource, int child) {}

    /**
     * A type an edge of the pattern may have, read from its own template {@code child}: its source holds the key of
     * a {@code srcLabel} node in {@code srcKey} and of a {@code dstLabel} node in each of {@code dstKeys}.
     */
    public record EdgeType(
        String label,
        String srcLabel,
        String dstLabel,
        String srcKey,
        List<String> dstKeys,
        @Nullable String time,
        int child
    ) {}

    /**
     * How an edge of the pattern is read: from each of its types, {@code VIA a, b}, which all connect the same node types,
     * so the first one tells them.
     */
    public record EdgeBinding(
        @Nullable String variable,
        List<EdgeType> types,
        Direction direction,
        int minHops,
        int maxHops,
        boolean quantified
    ) {
        public EdgeType first() {
            return types.getFirst();
        }

        /** The labels of the types, as written in the pattern. */
        public String label() {
            return String.join(", ", types.stream().map(EdgeType::label).toList());
        }
    }

    /** Where an output column comes from. */
    public enum ColumnKind {
        NODE_KEY,
        NODE_FIELD,
        EDGE_FIELD,
        /** the type of a named edge */
        EDGE_TYPE,
        /** the column of a named edge its far end was read from, one of the edge type's target columns */
        EDGE_TARGET,
        /** with {@code "output": "edges"}, the source and target keys of an edge, as stored */
        EDGE_SRC,
        EDGE_DST,
        /** with {@code "output": "edges"}, the edges of a hub, which the walk did not follow */
        DEGREE,
        /** a column of {@code BY}, its position there */
        BY,
        /** the number of links of the route, and the keys of the nodes it went through */
        HOPS,
        PATH,
        /** the cost of the route, with {@code MIN} and {@code MAX} */
        COST,
        TRUNCATED
    }

    /**
     * An output column: {@code index} is the node or edge position in the pattern and
     * {@code field} the column of its template.
     */
    public record OutputColumn(ColumnKind kind, int index, @Nullable String field) {}

    /** Enables the {@code GRAPH} and {@code MATCH} commands, on by default in snapshot builds only. */
    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("esql_graph");

    /** The most links a step with {@code HOPS} follows in a row. */
    public static final int MAX_PATH_LENGTH = 5;

    public static final String HOPS = "_hops";
    public static final String EDGE_TYPE = "_type";
    public static final String EDGE_TARGET = "_target";
    public static final String EDGE_SRC = "_src";
    public static final String EDGE_DST = "_dst";
    public static final String DEGREE = "_degree";
    public static final String PATH = "_path";
    public static final String COST = "_cost";
    public static final String TRUNCATED = "_truncated";

    @Nullable
    private final Expression seed;
    private final int subqueryCount;
    private final GraphPattern pattern;
    private final MapExpression options;
    private final List<NodeBinding> nodeBindings;
    private final List<EdgeBinding> edgeBindings;
    private final List<Attribute> output;
    private final List<OutputColumn> columns;
    /** See {@link #conditions()}. */
    private final List<Expression> conditions;

    /** {@code MATCH} over the graph piped in. */
    public GraphMatch(
        Source source,
        LogicalPlan graph,
        List<LogicalPlan> subqueries,
        GraphPattern pattern,
        @Nullable MapExpression options
    ) {
        this(
            source,
            concat(List.of(graph), subqueries),
            null,
            subqueries.size(),
            pattern,
            options,
            List.of(),
            List.of(),
            List.of(),
            List.of(),
            List.of()
        );
    }

    /** {@code MATCH graph FROM type ON seed}: the rows of {@code input} seed the pattern. */
    public GraphMatch(
        Source source,
        LogicalPlan input,
        LogicalPlan graph,
        List<LogicalPlan> subqueries,
        Expression seed,
        GraphPattern pattern,
        @Nullable MapExpression options
    ) {
        this(
            source,
            concat(List.of(input, graph), subqueries),
            seed,
            subqueries.size(),
            pattern,
            options,
            List.of(),
            List.of(),
            List.of(),
            List.of(),
            List.of()
        );
    }

    private static List<LogicalPlan> concat(List<LogicalPlan> first, List<LogicalPlan> second) {
        List<LogicalPlan> all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    public GraphMatch(
        Source source,
        List<LogicalPlan> children,
        @Nullable Expression seed,
        int subqueryCount,
        GraphPattern pattern,
        @Nullable MapExpression options,
        List<NodeBinding> nodeBindings,
        List<EdgeBinding> edgeBindings,
        List<Attribute> output,
        List<OutputColumn> columns,
        List<Expression> conditions
    ) {
        // NodeInfo looks up nullable properties among the children, which immutable lists refuse
        super(source, new ArrayList<>(children));
        this.seed = seed;
        this.subqueryCount = subqueryCount;
        this.pattern = pattern;
        this.options = options;
        this.nodeBindings = nodeBindings;
        this.edgeBindings = edgeBindings;
        this.output = output;
        this.columns = columns;
        this.conditions = conditions;
    }

    public GraphPattern pattern() {
        return pattern;
    }

    /** The column of the input whose values are keys of the first node, or {@code null} when the graph is the input. */
    @Nullable
    public Expression seed() {
        return seed;
    }

    public boolean piped() {
        return seed != null;
    }

    /** The rows piped in, when {@link #piped()}. */
    public LogicalPlan input() {
        assert piped() : "MATCH over a graph has no rows piped in";
        return children().getFirst();
    }

    /**
     * The graph then the subqueries before binding; the subqueries then the templates after, so the bindings index
     * this list.
     */
    public List<LogicalPlan> templates() {
        return piped() ? children().subList(1, children().size()) : children();
    }

    /** The subqueries of the pattern's {@code IN (subquery)} predicates, see {@link GraphSubqueryIn#subquery()}. */
    public List<LogicalPlan> subqueries() {
        int first = bound() ? 0 : 1;
        return templates().subList(first, first + subqueryCount);
    }

    /** The columns the pattern produces, without the input's. */
    public List<Attribute> matchOutput() {
        return output;
    }

    @Nullable
    public MapExpression options() {
        return options;
    }

    public boolean bound() {
        return nodeBindings.isEmpty() == false;
    }

    public List<NodeBinding> nodeBindings() {
        return nodeBindings;
    }

    public List<EdgeBinding> edgeBindings() {
        return edgeBindings;
    }

    public List<OutputColumn> columns() {
        return columns;
    }

    /**
     * The conditions across elements, one per position of the pattern, {@code TRUE} when there is none. Until the
     * output is resolved they are the conjuncts that may name another element: whether {@code h.site} is a field of
     * the element's own source or the field {@code site} of {@code h} is only known then. Afterwards they are the
     * ones that do, over the output columns.
     */
    public List<Expression> conditions() {
        return conditions;
    }

    /** Whether the walk is a single query: one step over one edge type, from keys that no source has to be read for. */
    public boolean readsOnce() {
        EdgeBinding edge = edgeBindings.getFirst();
        return piped() == false
            && templates().size() == 1
            && edgeBindings.size() == 1
            && edge.quantified() == false
            && edge.types().size() == 1
            && edge.direction() != GraphPattern.Direction.BOTH;
    }

    /** The position in the pattern of node {@code i}. */
    public static int nodePosition(int i) {
        return 2 * i;
    }

    /** The position in the pattern of edge {@code j}. */
    public static int edgePosition(int j) {
        return 2 * j + 1;
    }

    /** Bind the pattern to its templates, which start with the {@link #subqueries()}. */
    public GraphMatch bind(List<LogicalPlan> templates, List<NodeBinding> nodes, List<EdgeBinding> edges, List<Expression> newConditions) {
        assert templates.subList(0, subqueryCount).equals(subqueries()) : "the templates must start with the subqueries";
        List<LogicalPlan> newChildren = new ArrayList<>(templates.size() + 1);
        if (piped()) {
            newChildren.add(input());
        }
        newChildren.addAll(templates);
        return new GraphMatch(
            source(),
            newChildren,
            seed,
            subqueryCount,
            pattern,
            options,
            nodes,
            edges,
            List.of(),
            List.of(),
            newConditions
        );
    }

    public GraphMatch withSeed(Expression newSeed) {
        return new GraphMatch(
            source(),
            children(),
            newSeed,
            subqueryCount,
            pattern,
            options,
            nodeBindings,
            edgeBindings,
            output,
            columns,
            conditions
        );
    }

    /**
     * Set the output once the templates are resolved, with the templates that took back the conjuncts naming no other
     * element, and the conditions across elements.
     */
    public GraphMatch withOutput(
        List<LogicalPlan> newTemplates,
        List<Attribute> newOutput,
        List<OutputColumn> newColumns,
        List<Expression> newConditions
    ) {
        List<LogicalPlan> newChildren = new ArrayList<>(newTemplates.size() + 1);
        if (piped()) {
            newChildren.add(input());
        }
        newChildren.addAll(newTemplates);
        return new GraphMatch(
            source(),
            newChildren,
            seed,
            subqueryCount,
            pattern,
            options,
            nodeBindings,
            edgeBindings,
            newOutput,
            newColumns,
            newConditions
        );
    }

    /** The conditions across elements, once their columns are resolved against the output. */
    public GraphMatch withConditions(List<Expression> newConditions) {
        return new GraphMatch(
            source(),
            children(),
            seed,
            subqueryCount,
            pattern,
            options,
            nodeBindings,
            edgeBindings,
            output,
            columns,
            newConditions
        );
    }

    /**
     * A node's fields, an edge's columns and those of {@code BY} copy the columns of their templates. A node's key copies the key of its
     * template, or the single endpoint column of the adjacent edge that holds it when the node has no source.
     */
    @Override
    public Map<NameId, Attribute> copiedColumns() {
        Map<NameId, Attribute> copies = new HashMap<>();
        List<LogicalPlan> templates = templates();
        for (int c = 0; c < columns.size(); c++) {
            OutputColumn column = columns.get(c);
            Attribute copied = switch (column.kind()) {
                case NODE_KEY -> nodeKeyColumn(column.index());
                case NODE_FIELD -> column(templates.get(nodeBindings.get(column.index()).child()), column.field());
                case EDGE_FIELD -> column(templates.get(edgeBindings.get(column.index()).first().child()), column.field());
                case BY -> column(templates.get(edgeBindings.getFirst().first().child()), column.field());
                case COST -> pattern.cost().function() == GraphPattern.Cost.Function.SUM
                    ? null
                    : column(templates.get(edgeBindings.get(column.index()).first().child()), column.field());
                case EDGE_TYPE, EDGE_TARGET, EDGE_SRC, EDGE_DST, DEGREE, HOPS, PATH, TRUNCATED -> null;
            };
            if (copied != null) {
                copies.put(output.get(c).id(), copied);
            }
        }
        return copies;
    }

    @Nullable
    private Attribute nodeKeyColumn(int i) {
        NodeBinding node = nodeBindings.get(i);
        if (node.child() >= 0) {
            return column(templates().get(node.child()), node.key());
        }
        int j = i < edgeBindings.size() ? i : i - 1;
        EdgeBinding edge = edgeBindings.get(j);
        if (edge.types().size() > 1) {
            return null;
        }
        List<String> keys = endpointKeys(edge.first().srcKey(), edge.first().dstKeys(), edge.direction(), j == i);
        return keys.size() == 1 ? column(templates().get(edge.first().child()), keys.getFirst()) : null;
    }

    /** The columns holding the key of the left or right end of an edge walked in {@code direction}. */
    public static List<String> endpointKeys(String srcKey, List<String> dstKeys, Direction direction, boolean leftEnd) {
        return switch (direction) {
            case OUT, BOTH -> leftEnd ? List.of(srcKey) : dstKeys;
            case IN -> leftEnd ? dstKeys : List.of(srcKey);
        };
    }

    @Nullable
    private static Attribute column(LogicalPlan template, String name) {
        for (Attribute attribute : template.output()) {
            if (attribute.name().equals(name)) {
                return attribute;
            }
        }
        return null;
    }

    /**
     * What each column of the pattern is in the graph, keyed by attribute id: a node's key and fields belong to its
     * type, an edge's columns to the edge type, and a path holds keys of the node type it stays on.
     */
    public Map<NameId, GraphColumn> graphColumns() {
        Map<NameId, GraphColumn> graph = new HashMap<>();
        for (int c = 0; c < columns.size(); c++) {
            OutputColumn column = columns.get(c);
            GraphColumn described = switch (column.kind()) {
                case NODE_KEY -> new GraphColumn(nodeBindings.get(column.index()).label(), GraphColumn.Role.KEY, null);
                case NODE_FIELD -> {
                    NodeBinding node = nodeBindings.get(column.index());
                    yield GraphColumn.ofNode(node.label(), node.key(), column.field());
                }
                case EDGE_FIELD -> {
                    EdgeBinding edge = edgeBindings.get(column.index());
                    EdgeType type = edge.first();
                    GraphColumn first = GraphColumn.ofEdge(
                        type.label(),
                        type.srcLabel(),
                        type.dstLabel(),
                        type.srcKey(),
                        type.dstKeys(),
                        type.time(),
                        column.field()
                    );
                    yield new GraphColumn(edge.label(), first.role(), first.references());
                }
                case EDGE_TYPE, EDGE_TARGET, DEGREE -> new GraphColumn(edgeBindings.get(column.index()).label(), null, null);
                case EDGE_SRC -> {
                    EdgeBinding edge = edgeBindings.get(column.index());
                    yield new GraphColumn(edge.label(), GraphColumn.Role.SOURCE, edge.first().srcLabel());
                }
                case EDGE_DST -> {
                    EdgeBinding edge = edgeBindings.get(column.index());
                    yield new GraphColumn(edge.label(), GraphColumn.Role.TARGET, edge.first().dstLabel());
                }
                case PATH -> {
                    // the route may go through nodes of several types
                    List<String> labels = nodeBindings.stream().map(NodeBinding::label).distinct().toList();
                    yield new GraphColumn(null, null, labels.size() == 1 ? labels.getFirst() : null);
                }
                case BY, HOPS, COST, TRUNCATED -> null;
            };
            if (described != null) {
                graph.put(output.get(c).id(), described);
            }
        }
        return graph;
    }

    /** The input's columns then the pattern's, which win on a clash, as the right side of a join does. */
    @Override
    public List<Attribute> output() {
        return piped() ? NamedExpressions.mergeOutputAttributes(output, input().output()) : output;
    }

    @Override
    public boolean expressionsResolved() {
        // the output always has the truncated column once resolved
        return columns.isEmpty() == false
            && (options == null || options.resolved())
            && (seed == null || seed.resolved())
            && Resolvables.resolved(conditions);
    }

    @Override
    public LogicalPlan replaceChildren(List<LogicalPlan> newChildren) {
        return new GraphMatch(
            source(),
            newChildren,
            seed,
            subqueryCount,
            pattern,
            options,
            nodeBindings,
            edgeBindings,
            output,
            columns,
            conditions
        );
    }

    @Override
    protected NodeInfo<? extends LogicalPlan> info() {
        return NodeInfo.create(
            this,
            GraphMatch::new,
            children(),
            seed,
            subqueryCount,
            pattern,
            options,
            nodeBindings,
            edgeBindings,
            output,
            columns,
            conditions
        );
    }

    @Override
    public String telemetryLabel() {
        return "MATCH";
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        if (bound() == false) {
            failures.add(fail(this, "MATCH requires a GRAPH source"));
            return;
        }
        GraphMatchOptions.verify(options, this, failures);
        int quantified = 0;
        for (GraphPattern.EdgePattern edge : pattern.edges()) {
            if (edge.quantified() == false) {
                continue;
            }
            quantified++;
            if (edge.maxHops() < 1 || edge.maxHops() > MAX_PATH_LENGTH || edge.minHops() < 0 || edge.minHops() > edge.maxHops()) {
                failures.add(
                    fail(this, "HOPS takes a minimum and a maximum of at most {} hops, [{}]", MAX_PATH_LENGTH, edge.source().text())
                );
            }
        }
        if (quantified > 1) {
            failures.add(fail(this, "MATCH supports a single step with HOPS"));
        }
        if (piped() == false && nodeBindings.getFirst().child() < 0 && edgeBindings.getFirst().quantified()) {
            failures.add(fail(this, "a walk with HOPS needs a condition on the node it starts from, e.g. FROM type WHERE id == \"x\""));
        }
        if (GraphMatchOptions.edgesOutput(options)) {
            // the links around the start nodes, read through one edge with HOPS
            if (pattern.edges().size() != 1 || pattern.edges().getFirst().quantified() == false || pattern.nodes().get(1).where() != null) {
                failures.add(
                    fail(
                        this,
                        "[\"output\": \"edges\"] walks a single step with HOPS to nodes without a condition, "
                            + "e.g. FROM type WHERE id == \"x\" VIA link HOPS(1, 3) TO type"
                    )
                );
            }
            if (pattern.by().isEmpty() == false
                || (pattern.mode() != GraphPattern.Mode.ANY && pattern.mode() != GraphPattern.Mode.SHORTEST)) {
                failures.add(fail(this, "[\"output\": \"edges\"] returns links rather than routes, so it takes no MIN, MAX, ALL or BY"));
            }
            if (piped()) {
                failures.add(fail(this, "[\"output\": \"edges\"] does not join the rows piped in, start from FROM graph"));
            }
        }
        for (EdgeBinding edge : edgeBindings) {
            for (EdgeType type : edge.types()) {
                if (type.time() != null && GraphTemplates.filtersOn(templates().get(type.child()), type.time()) == false) {
                    failures.add(
                        fail(
                            this,
                            "edge [{}] declares TIME [{}]; MATCH must filter it, e.g. VIA {} WHERE {} >= NOW() - 1 hour",
                            type.label(),
                            type.time(),
                            type.label(),
                            type.time()
                        )
                    );
                }
            }
        }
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
        return Objects.hash(children(), seed, subqueryCount, pattern, options, nodeBindings, edgeBindings, output, columns, conditions);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        GraphMatch other = (GraphMatch) obj;
        return children().equals(other.children())
            && Objects.equals(seed, other.seed)
            && subqueryCount == other.subqueryCount
            && pattern.equals(other.pattern)
            && Objects.equals(options, other.options)
            && Objects.equals(nodeBindings, other.nodeBindings)
            && Objects.equals(edgeBindings, other.edgeBindings)
            && Objects.equals(output, other.output)
            && Objects.equals(columns, other.columns)
            && Objects.equals(conditions, other.conditions);
    }
}
