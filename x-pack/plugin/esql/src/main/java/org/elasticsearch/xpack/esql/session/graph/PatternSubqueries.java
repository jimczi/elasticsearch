/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphSubqueryIn;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphTemplates;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.List;

/**
 * The {@code IN} subqueries of the pattern, read once before the first step. The distinct values of each, up to
 * {@code max_frontier}, replace its {@link GraphSubqueryIn} in the templates.
 */
final class PatternSubqueries {

    private final MatchState state;
    private final List<LogicalPlan> subqueries;
    /** The values each subquery returned, in order. */
    private final List<List<Object>> values = new ArrayList<>();

    PatternSubqueries(MatchState state) {
        this.state = state;
        this.subqueries = state.match.subqueries();
    }

    /** Whether every subquery was read. */
    boolean done() {
        return values.size() == subqueries.size();
    }

    /** Plan the read of the next subquery. */
    void readNext() {
        LogicalPlan subquery = subqueries.get(values.size());
        Attribute column = subquery.output().getFirst();
        LogicalPlan plan = GraphPlans.distinctValues(state.source(), subquery, column, state.options.maxFrontier());
        state.run(plan, List.of(column), blocks -> onValues(blocks[0], column));
    }

    private void onValues(Block block, Attribute column) {
        ElementType type = PlannerUtils.toElementType(column.dataType());
        if (GraphTemplates.canNumber(type) == false) {
            throw new VerificationException(
                "[{}]: a subquery in a MATCH pattern of type [{}] is not supported",
                state.source().text(),
                column.dataType().typeName()
            );
        }
        GraphKeys keys = state.dictionary(type);
        try (Ints ids = state.ints(); BitArray seen = new BitArray(16, state.bigArrays)) {
            for (int p = 0; p < block.getPositionCount(); p++) {
                int first = block.getFirstValueIndex(p);
                for (int v = first; v < first + block.getValueCount(p); v++) {
                    int id = keys.add(block, v);
                    if (seen.getAndSet(id) == false) {
                        ids.add(id);
                    }
                }
            }
            state.bound(ids, keys, state.options.maxFrontier());
            values.add(GraphPlans.literals(keys, ids, 0, ids.size()));
        }
        if (done()) {
            // the subqueries come first among the templates
            state.transformTemplates(subqueries.size(), t -> t.transformExpressionsUp(GraphSubqueryIn.class, this::filter));
        }
    }

    /** {@code value IN (subquery)} as an {@code IN} over the values the subquery returned. */
    private Expression filter(GraphSubqueryIn in) {
        List<Object> returned = values.get(in.subquery());
        if (returned.isEmpty()) {
            return new Literal(in.source(), false, DataType.BOOLEAN);
        }
        List<Expression> literals = new ArrayList<>(returned.size());
        for (Object value : returned) {
            literals.add(new Literal(in.source(), value, in.value().dataType()));
        }
        return new In(in.source(), in.value(), literals);
    }
}
