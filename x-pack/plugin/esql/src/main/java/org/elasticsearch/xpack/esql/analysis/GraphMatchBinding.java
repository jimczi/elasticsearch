/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.ColumnKind;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeType;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.NodeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.OutputColumn;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.Direction;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.EdgePattern;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.NodePattern;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphRelation;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphRelation.EdgeDef;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphRelation.NodeDef;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphSubqueryIn;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphTemplates;
import org.elasticsearch.xpack.esql.plan.logical.graph.UnresolvedGraphMatch;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * Analyzer rules for {@code MATCH}.
 * <p>
 * {@link Bind} turns each node and edge of the pattern into a template: the source the graph declares for it,
 * filtered by its {@code WHERE} with the variable stripped ({@code a.risk} becomes {@code risk}). Templates are
 * ordinary plans that the other analyzer rules resolve. {@link ResolveOutput} then computes the output columns from
 * them.
 * <p>
 * A {@code WHERE} may also name the elements before its own, {@code TO account AS b WHERE b.risk < a.risk}.
 * {@link ResolveOutput} turns these conjuncts into the {@link GraphMatch#conditions()}.
 * <p>
 * A pattern that cannot be bound becomes an {@link UnresolvedGraphMatch} with every reason, which the Verifier
 * reports.
 */
public final class GraphMatchBinding {

    private GraphMatchBinding() {}

    public static class Bind extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            // the pattern's predicates, NOW() among them, are copied into the templates after their configuration was set
            return plan.transformUp(
                GraphMatch.class,
                gm -> gm.bound() ? gm : Analyzer.ResolveConfigurationAware.resolve(bind(gm), context.configuration())
            );
        }
    }

    public static class ResolveOutput extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            return plan.transformUp(GraphMatch.class, (GraphMatch gm) -> {
                if (gm.bound() && gm.columns().isEmpty() && gm.childrenResolved() && (gm.piped() == false || gm.seed().resolved())) {
                    return resolveOutput(gm);
                }
                return gm;
            });
        }
    }

    @Nullable
    private static GraphRelation graph(GraphMatch gm) {
        return GraphRelation.unwrap(gm.templates().getFirst());
    }

    private static UnresolvedGraphMatch unresolved(GraphMatch gm, List<String> failures) {
        return new UnresolvedGraphMatch(gm.source(), gm.children(), failures);
    }

    static LogicalPlan bind(GraphMatch gm) {
        GraphRelation graph = graph(gm);
        if (graph == null) {
            return unresolved(gm, List.of(error(gm.source().text(), "MATCH requires a GRAPH source")));
        }
        GraphPattern pattern = gm.pattern();
        List<NodePattern> nodes = pattern.nodes();
        List<EdgePattern> edgePatterns = pattern.edges();
        List<String> failures = new ArrayList<>();

        // the types of an edge all connect the same node types, so the first one tells them
        List<List<EdgeDef>> edgeTypes = new ArrayList<>();
        List<EdgeDef> edgeDefs = new ArrayList<>();
        for (int j = 0; j < edgePatterns.size(); j++) {
            EdgePattern edge = edgePatterns.get(j);
            List<EdgeDef> types = edgeDefs(graph, edge, failures);
            EdgeDef def = types == null ? null : types.getFirst();
            edgeTypes.add(types);
            edgeDefs.add(def);
            if (def != null
                && (edge.quantified() || edge.direction() == Direction.BOTH)
                && def.srcLabel().equals(def.dstLabel()) == false) {
                failures.add(
                    error(
                        edge.source().text(),
                        "{} needs links between nodes of the same type, [{}] connects [{}] to [{}]",
                        edge.quantified() ? "HOPS" : "BOTH",
                        def.label(),
                        def.srcLabel(),
                        def.dstLabel()
                    )
                );
            }
        }
        if (failures.isEmpty() == false) {
            return unresolved(gm, failures);
        }

        // the subqueries of the pattern keep their positions, so the predicates that name them need no change
        List<LogicalPlan> templates = new ArrayList<>(gm.subqueries());
        Set<String> variables = variables(pattern);
        // the conjuncts that may name another element, decided once the sources are resolved, see ResolveOutput
        Expression[] deferred = new Expression[2 * edgePatterns.size() + 1];
        List<NodeBinding> nodeBindings = new ArrayList<>();
        for (int i = 0; i < nodes.size(); i++) {
            NodePattern node = nodes.get(i);
            String label = nodeLabel(graph, node, i, edgePatterns, edgeDefs, failures);
            if (label == null) {
                continue;
            }
            int position = GraphMatch.nodePosition(i);
            Expression own = ownPart(node.where(), node.variable(), variables, deferred, position);
            int nodeIndex = graph.nodeIndex(label);
            if (nodeIndex >= 0) {
                NodeDef def = graph.nodes().get(nodeIndex);
                Expression predicate = nodePredicate(own, node.variable(), def.key(), failures);
                int child = -1;
                // a deferred conjunct needs the node's source to tell its own fields from another element's
                if (node.variable() != null || predicate != null || deferred[position] != null) {
                    child = templates.size();
                    templates.add(filtered(graph.nodeSource(nodeIndex), predicate));
                }
                nodeBindings.add(new NodeBinding(node.variable(), label, def.key(), true, child));
            } else {
                // without a node source the key is the endpoint column of an adjacent edge
                int edgeIndex = i < edgePatterns.size() ? i : i - 1;
                boolean leftEnd = edgeIndex == i;
                EdgePattern edge = edgePatterns.get(edgeIndex);
                EdgeDef def = edgeDefs.get(edgeIndex);
                List<String> keys = GraphMatch.endpointKeys(def.srcKey(), def.dstKeys(), edge.direction(), leftEnd);
                String key = keys.getFirst();
                Expression predicate = nodePredicate(own, node.variable(), key, failures);
                if (predicate != null && keys.size() > 1) {
                    failures.add(
                        error(
                            node.source().text(),
                            "node [{}] is read from several columns of edge [{}], declare a NODE source to filter it",
                            label,
                            def.label()
                        )
                    );
                    continue;
                }
                int child = -1;
                if (predicate != null
                    && edgeTypes.get(edgeIndex).size() > 1
                    && (i > 0 || gm.piped() || keyLiterals(predicate, key) == false)) {
                    // the node's keys are spread over the sources of the edge's types; only literal start keys need none
                    failures.add(
                        error(node.source().text(), "node [{}] next to an edge of several types needs a NODE source to be filtered", label)
                    );
                    continue;
                }
                if (predicate != null) {
                    if (edge.quantified() && leftEnd == false) {
                        failures.add(
                            error(
                                node.source().text(),
                                "node [{}] at the end of a step with HOPS needs a NODE source to be filtered",
                                label
                            )
                        );
                        continue;
                    }
                    child = templates.size();
                    templates.add(GraphEdgeList.edgeList(graph, graph.edges().indexOf(def), predicate));
                }
                nodeBindings.add(new NodeBinding(node.variable(), label, key, false, child));
            }
        }
        if (failures.isEmpty() == false) {
            return unresolved(gm, failures);
        }

        List<EdgeBinding> edgeBindings = new ArrayList<>();
        for (int j = 0; j < edgePatterns.size(); j++) {
            EdgePattern edge = edgePatterns.get(j);
            Expression own = ownPart(edge.where(), edge.variable(), variables, deferred, GraphMatch.edgePosition(j));
            Expression predicate = own == null ? null : rename(own, edge.variable(), null, failures);
            List<EdgeType> types = new ArrayList<>();
            for (EdgeDef def : edgeTypes.get(j)) {
                types.add(
                    new EdgeType(def.label(), def.srcLabel(), def.dstLabel(), def.srcKey(), def.dstKeys(), def.time(), templates.size())
                );
                // a walk reads the graph's edge list, the links of this type
                templates.add(GraphEdgeList.edgeList(graph, graph.edges().indexOf(def), predicate));
            }
            edgeBindings.add(new EdgeBinding(edge.variable(), types, edge.direction(), edge.minHops(), edge.maxHops(), edge.quantified()));
        }
        if (failures.isEmpty() == false) {
            return unresolved(gm, failures);
        }
        List<Expression> conditions = new ArrayList<>(deferred.length);
        for (Expression conjuncts : deferred) {
            conditions.add(conjuncts == null ? Literal.TRUE : conjuncts);
        }
        return gm.bind(templates, nodeBindings, edgeBindings, conditions);
    }

    /** The variables of the pattern's nodes and edges. */
    private static Set<String> variables(GraphPattern pattern) {
        Set<String> variables = new HashSet<>();
        pattern.nodes().stream().map(NodePattern::variable).filter(Objects::nonNull).forEach(variables::add);
        pattern.edges().stream().map(EdgePattern::variable).filter(Objects::nonNull).forEach(variables::add);
        return variables;
    }

    /**
     * The conjuncts of {@code where} that name no element of the pattern but its own: they filter the element's source.
     * The others are kept in {@code deferred} at {@code position}, until the sources are resolved.
     */
    @Nullable
    private static Expression ownPart(
        @Nullable Expression where,
        @Nullable String variable,
        Set<String> variables,
        Expression[] deferred,
        int position
    ) {
        if (where == null) {
            return null;
        }
        List<Expression> own = new ArrayList<>();
        List<Expression> other = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(where)) {
            boolean namesOther = conjunct.anyMatch(
                e -> e instanceof UnresolvedAttribute ua && otherVariable(ua, variable, variables) != null
            );
            (namesOther ? other : own).add(conjunct);
        }
        if (other.isEmpty() == false) {
            deferred[position] = Predicates.combineAnd(other);
        }
        return own.isEmpty() ? null : Predicates.combineAnd(own);
    }

    /**
     * The variable of another element of the pattern that {@code ua} may name: its qualifier, {@code [h].[site]}, or
     * the part of its name before the first dot, {@code h.site}, or its whole name, {@code h}.
     */
    @Nullable
    private static String otherVariable(UnresolvedAttribute ua, @Nullable String variable, Set<String> variables) {
        String name = ua.qualifier() != null ? ua.qualifier() : ua.name();
        int dot = ua.qualifier() != null ? -1 : name.indexOf('.');
        String candidate = dot < 0 ? name : name.substring(0, dot);
        return candidate.equals(variable) == false && variables.contains(candidate) ? candidate : null;
    }

    /** The types of an edge. */
    @Nullable
    private static List<EdgeDef> edgeDefs(GraphRelation graph, EdgePattern edge, List<String> failures) {
        List<EdgeDef> types = new ArrayList<>();
        for (String label : edge.labels().stream().distinct().toList()) {
            EdgeDef type = graph.edges().stream().filter(def -> def.label().equals(label)).findFirst().orElse(null);
            if (type == null) {
                failures.add(
                    error(
                        edge.source().text(),
                        "unknown edge type [{}], the graph has {}",
                        label,
                        graph.edges().stream().map(EdgeDef::label).toList()
                    )
                );
                return null;
            }
            EdgeDef first = types.isEmpty() ? type : types.getFirst();
            if (type.srcLabel().equals(first.srcLabel()) == false || type.dstLabel().equals(first.dstLabel()) == false) {
                failures.add(
                    error(
                        edge.source().text(),
                        "the types of a step must connect the same node types, [{}] connects [{}] to [{}] and [{}] [{}] to [{}]",
                        first.label(),
                        first.srcLabel(),
                        first.dstLabel(),
                        type.label(),
                        type.srcLabel(),
                        type.dstLabel()
                    )
                );
                return null;
            }
            types.add(type);
        }
        return types;
    }

    /** Whether {@code predicate} is {@code key == value} or {@code key IN (values)}, values that read no column. */
    private static boolean keyLiterals(Expression predicate, String key) {
        List<Expression> values = switch (predicate) {
            case Equals equals when isKey(equals.left(), key) -> List.of(equals.right());
            case In in when isKey(in.value(), key) -> in.list();
            default -> null;
        };
        return values != null && values.stream().noneMatch(v -> v.anyMatch(e -> e instanceof UnresolvedAttribute));
    }

    private static boolean isKey(Expression expression, String key) {
        return expression instanceof UnresolvedAttribute ua && ua.qualifier() == null && ua.name().equals(key);
    }

    /** The type of node {@code i}, which the edges before and after it must connect. */
    @Nullable
    private static String nodeLabel(
        GraphRelation graph,
        NodePattern node,
        int i,
        List<EdgePattern> edges,
        List<EdgeDef> defs,
        List<String> failures
    ) {
        Set<String> known = new TreeSet<>();
        graph.nodes().forEach(n -> known.add(n.label()));
        graph.edges().forEach(e -> {
            known.add(e.srcLabel());
            known.add(e.dstLabel());
        });
        if (known.contains(node.label()) == false) {
            failures.add(error(node.source().text(), "unknown node type [{}], the graph has {}", node.label(), known));
            return null;
        }
        for (int j = Math.max(0, i - 1); j <= Math.min(edges.size() - 1, i); j++) {
            EdgeDef def = defs.get(j);
            // the edge goes from its source to its target, walked one way or the other
            String expected = (edges.get(j).direction() == Direction.IN) == (j == i) ? def.dstLabel() : def.srcLabel();
            if (expected.equals(node.label()) == false) {
                failures.add(
                    error(
                        edges.get(j).source().text(),
                        "[{}] connects [{}] to [{}], so this step {} [{}] rather than [{}]",
                        def.label(),
                        def.srcLabel(),
                        def.dstLabel(),
                        j == i ? "starts from" : "lands on",
                        expected,
                        node.label()
                    )
                );
                return null;
            }
        }
        return node.label();
    }

    @Nullable
    private static Expression nodePredicate(@Nullable Expression own, @Nullable String variable, String key, List<String> failures) {
        return own == null ? null : rename(own, variable, key, failures);
    }

    /**
     * Strips the variable prefix: {@code a.risk} and {@code [a].[risk]} become {@code risk}, and {@code a} itself
     * becomes the key when there is one. An inline {@code WHERE} only sees its own element, so any other
     * qualifier is an error.
     */
    private static Expression rename(Expression expression, @Nullable String variable, @Nullable String key, List<String> failures) {
        String prefix = variable + ".";
        return expression.transformUp(UnresolvedAttribute.class, ua -> {
            String name = ua.name();
            if (ua.qualifier() != null) {
                if (ua.qualifier().equals(variable)) {
                    return new UnresolvedAttribute(ua.source(), name);
                }
                failures.add(error(ua.source().text(), "[{}] is not the name of this part", ua.qualifier()));
                return ua;
            }
            if (variable == null) {
                return ua;
            }
            if (key != null && name.equals(variable)) {
                return new UnresolvedAttribute(ua.source(), key);
            }
            if (name.startsWith(prefix)) {
                return new UnresolvedAttribute(ua.source(), name.substring(prefix.length()));
            }
            return ua;
        });
    }

    private static LogicalPlan filtered(LogicalPlan source, @Nullable Expression predicate) {
        return predicate == null ? source : new Filter(predicate.source(), source, predicate);
    }

    static LogicalPlan resolveOutput(GraphMatch gm) {
        List<Attribute> output = new ArrayList<>();
        List<OutputColumn> columns = new ArrayList<>();
        // the conjuncts deferred at binding that name no other element go back to their templates
        List<LogicalPlan> templates = new ArrayList<>(gm.templates());
        List<NodeBinding> nodes = gm.nodeBindings();
        List<EdgeBinding> edges = gm.edgeBindings();
        List<String> failures = new ArrayList<>();

        for (EdgeBinding edge : edges) {
            for (EdgeType type : edge.types()) {
                LogicalPlan template = templates.get(type.child());
                List<String> declared = new ArrayList<>(type.dstKeys());
                declared.add(type.srcKey());
                if (type.time() != null) {
                    declared.add(type.time());
                }
                for (String name : declared) {
                    if (column(template, name) == null) {
                        failures.add(error(gm.source().text(), "edge [{}] has no column [{}]", type.label(), name));
                    }
                }
            }
        }
        checkSubqueries(gm, failures);
        if (failures.isEmpty() == false) {
            return unresolved(gm, failures);
        }
        List<Expression> conditions = splitConditions(gm, templates, failures);
        if (failures.isEmpty() == false) {
            return unresolved(gm, failures);
        }
        DataType[] keyTypes = new DataType[nodes.size()];
        for (int i = 0; i < nodes.size(); i++) {
            keyTypes[i] = keyType(gm, i, failures);
        }
        if (gm.piped() && keyTypes[0] != null && compatible(keyTypes[0], gm.seed().dataType()) == false) {
            failures.add(
                error(
                    gm.seed().source().text(),
                    "the rows seed node [{}] with [{}] of type [{}], but its keys are [{}]",
                    nodes.getFirst().label(),
                    Expressions.name(gm.seed()),
                    gm.seed().dataType().typeName(),
                    keyTypes[0].typeName()
                )
            );
        }
        if (failures.isEmpty() == false) {
            return unresolved(gm, failures);
        }
        List<Attribute> by = byColumns(gm, templates, failures);
        Attribute cost = costColumn(gm, templates, failures);
        if (failures.isEmpty() == false) {
            return unresolved(gm, failures);
        }
        if (GraphMatchOptions.edgesOutput(gm.options())) {
            // one row per link, as stored, and one per hub, whose links were not followed
            output.add(attribute(gm, null, GraphMatch.EDGE_SRC, keyTypes[0]));
            columns.add(new OutputColumn(ColumnKind.EDGE_SRC, 0, null));
            output.add(attribute(gm, null, GraphMatch.EDGE_DST, keyTypes[keyTypes.length - 1]));
            columns.add(new OutputColumn(ColumnKind.EDGE_DST, 0, null));
            output.add(attribute(gm, null, GraphMatch.EDGE_TYPE, DataType.KEYWORD));
            columns.add(new OutputColumn(ColumnKind.EDGE_TYPE, 0, null));
            output.add(attribute(gm, null, GraphMatch.EDGE_TARGET, DataType.KEYWORD));
            columns.add(new OutputColumn(ColumnKind.EDGE_TARGET, 0, null));
            output.add(attribute(gm, null, GraphMatch.HOPS, DataType.INTEGER));
            columns.add(new OutputColumn(ColumnKind.HOPS, 0, null));
            output.add(attribute(gm, null, GraphMatch.DEGREE, DataType.LONG));
            columns.add(new OutputColumn(ColumnKind.DEGREE, 0, null));
            output.add(attribute(gm, null, GraphMatch.TRUNCATED, DataType.BOOLEAN));
            columns.add(new OutputColumn(ColumnKind.TRUNCATED, -1, null));
            return gm.withOutput(templates, output, columns, conditions);
        }
        for (int i = 0; i < nodes.size(); i++) {
            NodeBinding node = nodes.get(i);
            DataType keyType = keyTypes[i];
            if (node.variable() == null) {
                continue;
            }
            output.add(attribute(gm, null, node.variable(), keyType));
            columns.add(new OutputColumn(ColumnKind.NODE_KEY, i, node.key()));
            if (node.hasSource()) {
                for (Attribute field : templates.get(node.child()).output()) {
                    output.add(attribute(gm, node.variable(), field.name(), field.dataType()));
                    columns.add(new OutputColumn(ColumnKind.NODE_FIELD, i, field.name()));
                }
            }
        }
        for (int j = 0; j < edges.size(); j++) {
            EdgeBinding edge = edges.get(j);
            if (edge.variable() != null) {
                // the columns every type of the edge has; the ends of each link are read from the edge list, the edge's
                // fields are those of its source
                for (Attribute field : templates.get(edge.first().child()).output()) {
                    if (GraphEdgeList.COLUMNS.contains(field.name()) == false
                        // with HOPS a field is the list of its values along the route
                        && (edge.quantified() == false || GraphTemplates.canNumber(PlannerUtils.toElementType(field.dataType())))
                        && edge.types()
                            .stream()
                            .allMatch(t -> column(templates.get(t.child()), field.name()) instanceof Attribute a && sameType(a, field))) {
                        output.add(attribute(gm, edge.variable(), field.name(), field.dataType()));
                        columns.add(new OutputColumn(ColumnKind.EDGE_FIELD, j, field.name()));
                    }
                }
                output.add(attribute(gm, edge.variable(), GraphMatch.EDGE_TYPE, DataType.KEYWORD));
                columns.add(new OutputColumn(ColumnKind.EDGE_TYPE, j, null));
                output.add(attribute(gm, edge.variable(), GraphMatch.EDGE_TARGET, DataType.KEYWORD));
                columns.add(new OutputColumn(ColumnKind.EDGE_TARGET, j, null));
            }
        }
        for (int b = 0; b < by.size(); b++) {
            output.add(attribute(gm, null, by.get(b).name(), by.get(b).dataType()));
            columns.add(new OutputColumn(ColumnKind.BY, b, by.get(b).name()));
        }
        output.add(attribute(gm, null, GraphMatch.HOPS, DataType.INTEGER));
        columns.add(new OutputColumn(ColumnKind.HOPS, 0, null));
        if (Arrays.stream(keyTypes).allMatch(t -> compatible(t, keyTypes[0]))) {
            // a list holds keys of one type
            output.add(attribute(gm, null, GraphMatch.PATH, keyTypes[0]));
            columns.add(new OutputColumn(ColumnKind.PATH, 0, null));
        }
        if (cost != null) {
            output.add(attribute(gm, null, GraphMatch.COST, cost.dataType().isWholeNumber() ? DataType.LONG : DataType.DOUBLE));
            columns.add(new OutputColumn(ColumnKind.COST, costEdge(gm), cost.name()));
        }
        output.add(attribute(gm, null, GraphMatch.TRUNCATED, DataType.BOOLEAN));
        columns.add(new OutputColumn(ColumnKind.TRUNCATED, -1, null));
        return gm.withOutput(templates, output, columns, conditions);
    }

    /** The columns of {@code BY}, which the links of every step have: a walk stays on the links of one value of each. */
    private static List<Attribute> byColumns(GraphMatch gm, List<LogicalPlan> templates, List<String> failures) {
        List<Attribute> by = new ArrayList<>();
        for (String name : gm.pattern().by()) {
            Attribute first = null;
            for (EdgeBinding edge : gm.edgeBindings()) {
                for (EdgeType type : edge.types()) {
                    Attribute column = column(templates.get(type.child()), name);
                    if (column == null) {
                        failures.add(error("BY " + name, "edge [{}] has no column [{}]", type.label(), name));
                    } else if (GraphTemplates.canNumber(PlannerUtils.toElementType(column.dataType())) == false) {
                        failures.add(error("BY " + name, "[{}] of type [{}] is not supported", name, column.dataType().typeName()));
                    } else if (first == null) {
                        first = column;
                    } else if (sameType(first, column) == false) {
                        failures.add(
                            error(
                                "BY " + name,
                                "[{}] is [{}] on some links and [{}] on others",
                                name,
                                first.dataType().typeName(),
                                column.dataType().typeName()
                            )
                        );
                    }
                }
            }
            by.add(first);
        }
        return by;
    }

    /** The position of the edge whose links have the cost of the route. */
    private static int costEdge(GraphMatch gm) {
        for (int j = 0; j < gm.edgeBindings().size(); j++) {
            if (gm.pattern().cost().variable().equals(gm.edgeBindings().get(j).variable())) {
                return j;
            }
        }
        throw new IllegalStateException("the cost names no step");
    }

    /** The field of the links that {@code MIN} or {@code MAX} compares routes by, a number. */
    @Nullable
    private static Attribute costColumn(GraphMatch gm, List<LogicalPlan> templates, List<String> failures) {
        GraphPattern.Cost cost = gm.pattern().cost();
        if (cost == null) {
            return null;
        }
        Attribute first = null;
        for (EdgeType type : gm.edgeBindings().get(costEdge(gm)).types()) {
            Attribute column = column(templates.get(type.child()), cost.field());
            if (column == null) {
                failures.add(error(cost.source().text(), "edge [{}] has no column [{}]", type.label(), cost.field()));
                continue;
            }
            DataType dataType = column.dataType();
            if (dataType != DataType.INTEGER && dataType != DataType.LONG && dataType != DataType.DOUBLE) {
                failures.add(
                    error(
                        cost.source().text(),
                        "the cost of a route is an [integer], [long] or [double], but [{}] is [{}]",
                        cost.field(),
                        dataType.typeName()
                    )
                );
            } else if (first != null && first.dataType() != dataType) {
                failures.add(
                    error(
                        cost.source().text(),
                        "[{}] is [{}] on some links and [{}] on others",
                        cost.field(),
                        first.dataType().typeName(),
                        dataType.typeName()
                    )
                );
            }
            first = first == null ? column : first;
        }
        return first;
    }

    /**
     * Decide each deferred conjunct, now that the sources are resolved. A name that is a field of the element's own
     * source stays that field, so {@code host.name} is a column of the source even with an element named
     * {@code host}. A conjunct that then names no other element filters the element's templates. The others become
     * conditions over the output columns.
     */
    private static List<Expression> splitConditions(GraphMatch gm, List<LogicalPlan> templates, List<String> failures) {
        GraphPattern pattern = gm.pattern();
        Map<String, Integer> positions = new HashMap<>();
        for (int i = 0; i < pattern.nodes().size(); i++) {
            if (pattern.nodes().get(i).variable() != null) {
                positions.put(pattern.nodes().get(i).variable(), GraphMatch.nodePosition(i));
            }
        }
        for (int j = 0; j < pattern.edges().size(); j++) {
            if (pattern.edges().get(j).variable() != null) {
                positions.put(pattern.edges().get(j).variable(), GraphMatch.edgePosition(j));
            }
        }
        List<Expression> conditions = new ArrayList<>(gm.conditions().size());
        for (int position = 0; position < gm.conditions().size(); position++) {
            Expression deferred = gm.conditions().get(position);
            if (Literal.TRUE.equals(deferred)) {
                conditions.add(Literal.TRUE);
                continue;
            }
            boolean isNode = position % 2 == 0;
            String variable;
            String key = null;
            List<Integer> own = new ArrayList<>();
            boolean quantified = false;
            if (isNode) {
                NodeBinding node = gm.nodeBindings().get(position / 2);
                variable = node.variable();
                if (node.hasSource()) {
                    key = node.key();
                    own.add(node.child());
                }
            } else {
                EdgeBinding edge = gm.edgeBindings().get(position / 2);
                variable = edge.variable();
                quantified = edge.quantified();
                edge.types().forEach(t -> own.add(t.child()));
            }
            List<Attribute> fields = own.isEmpty() ? List.of() : templates.get(own.getFirst()).output();
            List<Expression> across = new ArrayList<>();
            List<Expression> back = new ArrayList<>();
            for (Expression conjunct : Predicates.splitAnd(deferred)) {
                Expression condition = acrossElements(conjunct, position, variable, fields, positions, gm, failures);
                if (condition == null) {
                    back.add(conjunct);
                    continue;
                }
                if (quantified) {
                    failures.add(
                        error(
                            conjunct.source().text(),
                            "the links of a step with HOPS cannot be compared with another part, filter after MATCH"
                        )
                    );
                } else if (conjunct.anyMatch(GraphSubqueryIn.class::isInstance)) {
                    failures.add(error(conjunct.source().text(), "an IN subquery cannot be compared with another part"));
                }
                across.add(condition);
            }
            if (back.isEmpty() == false) {
                Expression predicate = rename(Predicates.combineAnd(back), variable, key, failures);
                for (int child : own) {
                    templates.set(child, GraphTemplates.withFilter(templates.get(child), predicate));
                }
            }
            conditions.add(across.isEmpty() ? Literal.TRUE : Predicates.combineAnd(across));
        }
        return conditions;
    }

    /**
     * {@code conjunct} over the output columns when it names an element before the one at {@code position}, or
     * {@code null} when it names none and filters the element's own source.
     */
    @Nullable
    private static Expression acrossElements(
        Expression conjunct,
        int position,
        @Nullable String variable,
        List<Attribute> fields,
        Map<String, Integer> positions,
        GraphMatch gm,
        List<String> failures
    ) {
        boolean[] across = new boolean[1];
        conjunct.forEachDown(UnresolvedAttribute.class, ua -> {
            String other = otherElement(ua, variable, fields, positions);
            if (other != null) {
                across[0] = true;
                if (positions.get(other) > position) {
                    failures.add(
                        error(ua.source().text(), "[{}] comes after this part, a condition can only name the parts before it", other)
                    );
                }
            }
        });
        if (across[0] == false) {
            return null;
        }
        return conjunct.transformUp(UnresolvedAttribute.class, ua -> {
            String other = otherElement(ua, variable, fields, positions);
            String element = other != null ? other : variable;
            String name = other != null ? memberOf(ua, other) : ownMember(ua, variable);
            if (element == null) {
                failures.add(error(ua.source().text(), "name this part with AS to compare its [{}] with another one", ua.name()));
                return ua;
            }
            if (name == null) {
                if (positions.get(element) % 2 == 1) {
                    failures.add(
                        error(ua.source().text(), "edge [{}] has no key, compare one of its columns, e.g. [{}.field]", element, element)
                    );
                    return ua;
                }
                return new UnresolvedAttribute(ua.source(), element);
            }
            return new UnresolvedAttribute(ua.source(), element, name, null);
        });
    }

    /** The other element {@code ua} names, unless it is a field of the element's own source, which wins. */
    @Nullable
    private static String otherElement(
        UnresolvedAttribute ua,
        @Nullable String variable,
        List<Attribute> fields,
        Map<String, Integer> positions
    ) {
        if (ua.qualifier() == null && column(fields, ua.name()) != null) {
            return null;
        }
        return otherVariable(ua, variable, positions.keySet());
    }

    /** The column of element {@code element} that {@code ua} names, or {@code null} for its key. */
    @Nullable
    private static String memberOf(UnresolvedAttribute ua, String element) {
        if (ua.qualifier() != null) {
            return ua.name();
        }
        return ua.name().equals(element) ? null : ua.name().substring(element.length() + 1);
    }

    /** The column of the element's own source that {@code ua} names, or {@code null} for its key. */
    @Nullable
    private static String ownMember(UnresolvedAttribute ua, @Nullable String variable) {
        if (variable == null) {
            return ua.name();
        }
        if (ua.qualifier() != null) {
            return ua.name();
        }
        if (ua.name().equals(variable)) {
            return null;
        }
        return ua.name().startsWith(variable + ".") ? ua.name().substring(variable.length() + 1) : ua.name();
    }

    /** Each subquery of the pattern returns a single column, of the type of the value it is compared with. */
    private static void checkSubqueries(GraphMatch gm, List<String> failures) {
        List<LogicalPlan> subqueries = gm.subqueries();
        for (LogicalPlan template : gm.templates().subList(subqueries.size(), gm.templates().size())) {
            template.forEachExpressionDown(GraphSubqueryIn.class, in -> {
                List<Attribute> output = subqueries.get(in.subquery()).output();
                if (output.size() != 1) {
                    failures.add(error(in.sourceText(), "an IN subquery must return a single column, found [{}]", output.size()));
                } else if (compatible(in.value().dataType(), output.getFirst().dataType()) == false) {
                    failures.add(
                        error(
                            in.sourceText(),
                            "the subquery returns [{}] of type [{}], but [{}] is [{}]",
                            output.getFirst().name(),
                            output.getFirst().dataType().typeName(),
                            in.value().sourceText(),
                            in.value().dataType().typeName()
                        )
                    );
                }
            });
        }
    }

    /** The key type of node {@code i}, checked against every edge touching it. */
    @Nullable
    private static DataType keyType(GraphMatch gm, int i, List<String> failures) {
        List<NodeBinding> nodes = gm.nodeBindings();
        List<EdgeBinding> edges = gm.edgeBindings();
        NodeBinding node = nodes.get(i);
        DataType type = null;
        if (node.hasSource() && node.child() >= 0) {
            Attribute key = column(gm.templates().get(node.child()), node.key());
            if (key == null) {
                failures.add(error(gm.source().text(), "node [{}] has no column [{}]", node.label(), node.key()));
                return null;
            }
            type = key.dataType();
        }
        for (int j = Math.max(0, i - 1); j <= Math.min(edges.size() - 1, i); j++) {
            EdgeBinding edge = edges.get(j);
            for (EdgeType edgeDef : edge.types()) {
                for (String key : GraphMatch.endpointKeys(edgeDef.srcKey(), edgeDef.dstKeys(), edge.direction(), j == i)) {
                    // the edge columns were checked before
                    DataType edgeType = column(gm.templates().get(edgeDef.child()), key).dataType();
                    if (type == null) {
                        type = edgeType;
                    } else if (compatible(type, edgeType) == false) {
                        failures.add(
                            error(
                                gm.source().text(),
                                "node [{}] key is [{}] but edge [{}] column [{}] is [{}]",
                                node.label(),
                                type.typeName(),
                                edgeDef.label(),
                                key,
                                edgeType.typeName()
                            )
                        );
                        return null;
                    }
                }
            }
        }
        return type;
    }

    /** Whether two columns read into blocks of the same element type, so the edges of several types share a column. */
    private static boolean sameType(Attribute a, Attribute b) {
        return a.dataType() == b.dataType() || (DataType.isString(a.dataType()) && DataType.isString(b.dataType()));
    }

    private static boolean compatible(DataType a, DataType b) {
        return a == b || (DataType.isString(a) && DataType.isString(b));
    }

    @Nullable
    private static Attribute column(LogicalPlan template, String name) {
        return column(template.output(), name);
    }

    @Nullable
    private static Attribute column(List<Attribute> fields, String name) {
        for (Attribute attribute : fields) {
            if (attribute.name().equals(name)) {
                return attribute;
            }
        }
        return null;
    }

    /** A column of the match; a variable's fields are qualified by it, so {@code a.owner} and {@code b.owner} are two columns. */
    private static Attribute attribute(GraphMatch gm, @Nullable String qualifier, String name, DataType type) {
        return new ReferenceAttribute(gm.source(), qualifier, name, type, Nullability.TRUE, null, false);
    }

    private static String error(String context, String message, Object... args) {
        return "[" + context + "]: " + LoggerMessageFormat.format(message, args);
    }
}
