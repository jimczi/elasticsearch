/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NonDeterministic;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchResult;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * Moves a {@code WHERE} after a {@code MATCH} into its {@link GraphMatchResult}, so the walk only follows what passes it.
 * After a piped {@code MATCH}, the conditions on the rows piped in filter these rows before they start the walk.
 */
public final class PushDownFilterIntoGraphMatch extends OptimizerRules.OptimizerRule<Filter> {

    @Override
    protected LogicalPlan rule(Filter filter) {
        if (filter.child() instanceof GraphMatchResult matches) {
            AttributeSet filterable = AttributeSet.of(matches.filterable());
            return push(filter, filterable, pushed -> withFilter(matches, pushed));
        }
        if (filter.child() instanceof HashJoin join && join.kind() == HashJoin.Kind.ESQL_MATCH) {
            LogicalPlan plan = push(
                filter,
                join.left().outputSet(),
                pushed -> join.replaceLeft(new Filter(filter.source(), join.left(), pushed))
            );
            if (plan == filter && join.right() instanceof GraphMatchResult matches) {
                AttributeSet filterable = AttributeSet.of(matches.filterable());
                return push(filter, filterable, pushed -> join.replaceRight(withFilter(matches, pushed)));
            }
            return plan;
        }
        return filter;
    }

    private static GraphMatchResult withFilter(GraphMatchResult matches, Expression pushed) {
        return matches.withFilter(matches.filter() == null ? pushed : Predicates.combineAnd(List.of(matches.filter(), pushed)));
    }

    /** The child with the conjuncts that only read {@code columns}, below a filter with the others. */
    private static LogicalPlan push(Filter filter, AttributeSet columns, Function<Expression, LogicalPlan> child) {
        List<Expression> pushed = new ArrayList<>();
        List<Expression> kept = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
            boolean pushable = conjunct.references().isEmpty() == false
                && columns.containsAll(conjunct.references())
                && conjunct.anyMatch(e -> e instanceof NonDeterministic || e instanceof FullTextFunction) == false;
            (pushable ? pushed : kept).add(conjunct);
        }
        if (pushed.isEmpty()) {
            return filter;
        }
        LogicalPlan plan = child.apply(Predicates.combineAnd(pushed));
        return kept.isEmpty() ? plan : filter.with(plan, Predicates.combineAnd(kept));
    }
}
