/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

/**
 * Helpers over the node and edge templates of a bound {@link GraphMatch}.
 */
public final class GraphTemplates {

    private GraphTemplates() {}

    /** Whether a walk can number the values of this type, as it does with the keys of nodes. */
    public static boolean canNumber(ElementType type) {
        return switch (type) {
            case BYTES_REF, LONG, INT, DOUBLE, BOOLEAN -> true;
            default -> false;
        };
    }

    /**
     * Whether the pattern's inline predicate on this template references {@code column}. An edge template reads the graph's
     * edge list, whose columns are added by an {@code EVAL} over the edge source: the pattern's own conditions filter the
     * source right below it, and conditions decided later filter the template itself.
     */
    public static boolean filtersOn(LogicalPlan template, String column) {
        return mentions(template, column) || template.anyMatch(p -> isEdgeListColumns(p) && mentions(((Eval) p).child(), column));
    }

    /**
     * The filter of the pattern's own conditions on {@code template}: the template itself for a node, the filter right
     * below the edge list's columns for an edge, or {@code null} when it has none.
     */
    @Nullable
    public static Filter ownFilter(LogicalPlan template) {
        if (template instanceof Filter filter) {
            return filter;
        }
        Holder<Filter> found = new Holder<>();
        template.forEachDown(p -> {
            if (found.get() == null && isEdgeListColumns(p) && ((Eval) p).child() instanceof Filter filter) {
                found.set(filter);
            }
        });
        return found.get();
    }

    /** {@code template} also filtered on {@code predicate}, in the same filter so the checks on it see both. */
    public static LogicalPlan withFilter(LogicalPlan template, Expression predicate) {
        if (template instanceof Filter filter) {
            return new Filter(filter.source(), filter.child(), new And(filter.source(), filter.condition(), predicate));
        }
        return new Filter(predicate.source(), template, predicate);
    }

    private static boolean isEdgeListColumns(LogicalPlan plan) {
        return plan instanceof Eval eval && eval.fields().stream().anyMatch(f -> f.name().equals(GraphMatch.EDGE_TYPE));
    }

    private static boolean mentions(LogicalPlan plan, String column) {
        return plan instanceof Filter filter
            && filter.condition().anyMatch(e -> e instanceof Attribute attribute && attribute.name().equals(column));
    }
}
