/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PushDownFilterBelowAggregate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.ColumnKind;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeType;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.NodeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.OutputColumn;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphTemplates;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Applies a {@code WHERE} after the {@code MATCH} during the walk. A condition on one element filters its source, as
 * it would inside the {@code MATCH}. Any other is checked on the matches, once the last element it names is read.
 */
final class MatchFilter {
    private final MatchState state;
    private final GraphMatch match;
    private final Map<NameId, Integer> channels = new HashMap<>();

    private MatchFilter(MatchState state) {
        this.state = state;
        this.match = state.match;
        for (int c = 0; c < match.matchOutput().size(); c++) {
            channels.put(match.matchOutput().get(c).id(), c);
        }
    }

    /** The output columns a walk can filter on. The links of a step with {@code HOPS} are lists, only complete at its end. */
    static List<Attribute> filterable(GraphMatch match) {
        if (GraphMatchOptions.edgesOutput(match.options())) {
            return List.of();
        }
        List<Attribute> filterable = new ArrayList<>();
        for (int c = 0; c < match.columns().size(); c++) {
            OutputColumn column = match.columns().get(c);
            boolean pushed = switch (column.kind()) {
                case NODE_KEY, NODE_FIELD, BY, HOPS, PATH, COST -> true;
                case EDGE_FIELD, EDGE_TYPE, EDGE_TARGET -> match.edgeBindings().get(column.index()).quantified() == false;
                case EDGE_SRC, EDGE_DST, DEGREE, TRUNCATED -> false;
            };
            if (pushed) {
                filterable.add(match.matchOutput().get(c));
            }
        }
        return filterable;
    }

    static void apply(MatchState state, Expression filter) {
        MatchFilter matchFilter = new MatchFilter(state);
        for (Expression conjunct : Predicates.splitAnd(filter)) {
            matchFilter.add(conjunct);
        }
    }

    private void add(Expression conjunct) {
        Set<Integer> read = new TreeSet<>();
        conjunct.forEachDown(Attribute.class, a -> read.add(channels.get(a.id())));
        // the same columns as the matches have, whatever the optimizer made of them
        Expression condition = conjunct.transformUp(Attribute.class, a -> match.matchOutput().get(channels.get(a.id())));
        if (startFrom(condition, read) || filterSource(condition, read)) {
            return;
        }
        int position = 0;
        for (int c : read) {
            position = Math.max(position, readyAt(match.columns().get(c)));
        }
        state.addCondition(position, condition);
    }

    /** Starts the walk from the keys a condition gives to a first node that has none, rather than from every link. */
    private boolean startFrom(Expression condition, Set<Integer> read) {
        if (match.piped() || match.nodeBindings().getFirst().child() >= 0 || state.startKeys() != null || read.size() != 1) {
            return false;
        }
        int c = read.iterator().next();
        if (state.nodeColumn(c, 0) != ColumnKind.NODE_KEY) {
            return false;
        }
        List<Object> keys = GraphPlans.literalKeys(condition, match.matchOutput().get(c));
        if (keys == null) {
            return false;
        }
        state.startFrom(keys);
        return true;
    }

    /** Adds the condition to the source of the one element it names. {@code false} when the matches still have to be checked. */
    private boolean filterSource(Expression condition, Set<Integer> read) {
        List<Integer> sources = null;
        boolean exact = true;
        for (int c : read) {
            OutputColumn column = match.columns().get(c);
            List<Integer> of = sources(column);
            if (of == null || (sources != null && sources.equals(of) == false)) {
                return false;
            }
            sources = of;
            for (int child : of) {
                Attribute field = field(column, child);
                if (field.dataType() != match.matchOutput().get(c).dataType()) {
                    return false;
                }
                // a source row with several keys is a node per key
                exact &= column.kind() != ColumnKind.NODE_KEY || field.singleValued();
            }
            // a route without links is in no window, which only the matches tell
            exact &= column.kind() != ColumnKind.BY || match.edgeBindings().stream().allMatch(e -> e.minHops() > 0);
        }
        boolean byKey = read.stream().anyMatch(c -> match.columns().get(c).kind() == ColumnKind.NODE_KEY);
        for (int child : sources) {
            Expression predicate = condition.transformUp(Attribute.class, a -> field(match.columns().get(channels.get(a.id())), child));
            if (byKey && exact == false) {
                predicate = PushDownFilterBelowAggregate.anyValue(predicate);
                if (predicate == null) {
                    return false;
                }
            }
            state.setTemplate(child, GraphTemplates.withFilter(state.template(child), predicate));
        }
        return exact;
    }

    /** The templates that read {@code column}, or {@code null} when it is not read from a source. */
    @Nullable
    private List<Integer> sources(OutputColumn column) {
        return switch (column.kind()) {
            case NODE_KEY, NODE_FIELD -> {
                NodeBinding node = match.nodeBindings().get(column.index());
                yield node.hasSource() ? List.of(node.child()) : null;
            }
            case EDGE_FIELD, EDGE_TYPE, EDGE_TARGET -> children(match.edgeBindings().get(column.index()));
            // the links of every step are in the window
            case BY -> match.edgeBindings().stream().flatMap(e -> children(e).stream()).toList();
            case HOPS, PATH, COST, EDGE_SRC, EDGE_DST, DEGREE, TRUNCATED -> null;
        };
    }

    private static List<Integer> children(EdgeBinding edge) {
        return edge.types().stream().map(EdgeType::child).toList();
    }

    private Attribute field(OutputColumn column, int child) {
        LogicalPlan template = state.template(child);
        return switch (column.kind()) {
            case NODE_KEY, NODE_FIELD, EDGE_FIELD, BY -> GraphPlans.column(template, column.field());
            case EDGE_TYPE -> GraphPlans.column(template, GraphMatch.EDGE_TYPE);
            case EDGE_TARGET -> GraphPlans.column(template, GraphMatch.EDGE_TARGET);
            case HOPS, PATH, COST, EDGE_SRC, EDGE_DST, DEGREE, TRUNCATED -> throw new IllegalStateException(
                "[" + column.kind() + "] is not read from a source"
            );
        };
    }

    /** The position in the pattern from which the matches hold {@code column}. */
    private int readyAt(OutputColumn column) {
        return switch (column.kind()) {
            case NODE_KEY -> {
                boolean readFromLinks = column.index() == 0 && match.piped() == false && match.nodeBindings().getFirst().child() < 0;
                yield readFromLinks ? GraphMatch.edgePosition(0) : GraphMatch.nodePosition(column.index());
            }
            case NODE_FIELD -> GraphMatch.nodePosition(column.index());
            case EDGE_FIELD, EDGE_TYPE, EDGE_TARGET, COST -> GraphMatch.edgePosition(column.index());
            case BY, HOPS, PATH -> GraphMatch.nodePosition(match.nodeBindings().size() - 1);
            case EDGE_SRC, EDGE_DST, DEGREE, TRUNCATED -> throw new IllegalStateException("cannot filter on [" + column.kind() + "]");
        };
    }
}
