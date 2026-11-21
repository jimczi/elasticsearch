/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.NonDeterministic;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.AnyValueIn;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Copies the conjuncts of a filter above an {@link Aggregate} that only reference its grouping keys below it, so they reach
 * the source and drop the rows of the groups the filter rejects before they are aggregated:
 * <pre>
 *     FROM flows | EVAL day = DATE_TRUNC(1 day, @timestamp) | STATS bytes = SUM(bytes) BY src, day
 *                | WHERE src IN ("a", "b") AND day &gt;= "2026-11-01"
 * </pre>
 * The filter stays above the {@link Aggregate}. A row with a multi-valued key joins the group of each of its values, so the
 * copy must keep a row when any of its values passes, and the filter above drops the other groups. A conjunct is copied as
 * it is when the keys it references are {@link Expression#singleValued()}, like a field the mapping declares single-valued
 * or a {@code DATE_TRUNC}: then a row joins a single group and the conjunct has the same value on the row. Otherwise
 * {@code IN} and {@code ==}, which are {@code null} on a multi-valued value, are copied as an {@link AnyValueIn} when every
 * node knows it; a data node turns it into a terms query.
 * <p>
 * The keys computed by an {@link Eval} below the {@link Aggregate} are replaced by their definition, so the copy is pushed
 * further down by {@link PushDownAndCombineFilters}, and {@link RewriteDateFunctionComparisons} turns a bound on a
 * truncated date into a range on the field.
 * <p>
 * Runs once after the operator optimizations converged, like {@link PushDownFilterIntoInlineJoinAggregate}: the copy
 * changes shape on its way down, so a fixed-point rule could not recognize it on the next iteration. The data nodes
 * reapply the operator optimizations to the copy.
 */
public final class PushDownFilterBelowAggregate extends OptimizerRules.ParameterizedOptimizerRule<Filter, LogicalOptimizerContext> {

    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("esql_filter_below_stats");

    public PushDownFilterBelowAggregate() {
        super(OptimizerRules.TransformDirection.UP);
    }

    @Override
    protected LogicalPlan rule(Filter filter, LogicalOptimizerContext ctx) {
        // Subclasses of Aggregate, like the time-series aggregation, plan their child themselves.
        if (FEATURE_FLAG.isEnabled() == false || filter.child().getClass() != Aggregate.class) {
            return filter;
        }
        boolean anyValueIn = ctx.minimumVersion().supports(AnyValueIn.ESQL_ANY_VALUE_IN);
        Aggregate aggregate = (Aggregate) filter.child();
        Map<Attribute, Expression> keys = groupingKeys(aggregate);
        if (keys.isEmpty()) {
            return filter;
        }
        List<Expression> copies = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
            if (conjunct.anyMatch(NonDeterministic.class::isInstance)) {
                continue;
            }
            AttributeSet references = conjunct.references();
            if (references.isEmpty() || references.stream().allMatch(keys::containsKey) == false) {
                continue;
            }
            Expression below = conjunct.transformUp(Attribute.class, a -> keys.getOrDefault(a, a));
            Expression copy = null;
            if (references.stream().allMatch(a -> singleValued(aggregate.child(), keys.get(a)))) {
                copy = below;
            } else if (anyValueIn) {
                copy = anyValue(below);
            }
            if (copy != null) {
                copies.add(copy);
            }
        }
        if (copies.isEmpty()) {
            return filter;
        }
        return filter.replaceChild(aggregate.replaceChild(filterBelowEvals(filter, aggregate.child(), copies)));
    }

    /**
     * The grouping keys of the aggregation by the attributes that reference them above it, each mapped to the attribute
     * of the child it groups on. A key is either an attribute of the child, or an alias of a grouping that the output
     * renames.
     */
    private static Map<Attribute, Expression> groupingKeys(Aggregate aggregate) {
        Map<Attribute, Expression> keys = new HashMap<>();
        AttributeSet childOutput = aggregate.child().outputSet();
        AttributeSet.Builder grouped = AttributeSet.builder();
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof Attribute attribute && childOutput.contains(attribute)) {
                keys.put(attribute, attribute);
                grouped.add(attribute);
            }
        }
        AttributeSet groupedAttributes = grouped.build();
        for (NamedExpression output : aggregate.aggregates()) {
            if (output instanceof Alias alias && alias.child() instanceof Attribute attribute && groupedAttributes.contains(attribute)) {
                keys.put(alias.toAttribute(), attribute);
            }
        }
        return keys;
    }

    /**
     * The conjunct as an {@link AnyValueIn} when it compares a key with constants of its type, or {@code null}.
     */
    @Nullable
    public static Expression anyValue(Expression conjunct) {
        Expression value;
        List<Expression> constants;
        if (conjunct instanceof Equals equals) {
            value = equals.left();
            constants = List.of(equals.right());
        } else if (conjunct instanceof In in) {
            value = in.value();
            constants = in.list();
        } else if (conjunct instanceof AnyValueIn any) {
            return any;
        } else {
            return null;
        }
        if (value instanceof Attribute == false || AnyValueIn.accepts(value, constants) == false) {
            return null;
        }
        return new AnyValueIn(conjunct.source(), value, constants);
    }

    /**
     * Whether the key has a single value on every row: its definition when an {@link Eval} feeding the aggregation
     * computes it, the attribute itself otherwise.
     */
    private static boolean singleValued(LogicalPlan plan, Expression key) {
        while (plan instanceof Eval eval) {
            for (Alias field : eval.fields()) {
                if (field.toAttribute().semanticEquals(key)) {
                    return field.child().singleValued();
                }
            }
            plan = eval.child();
        }
        return key.singleValued();
    }

    /**
     * Places the conjuncts below the evals feeding the aggregation, with the attributes they define replaced by their
     * definition, as long as everything they reference is available below.
     */
    private static LogicalPlan filterBelowEvals(Filter filter, LogicalPlan plan, List<Expression> conjuncts) {
        if (plan instanceof Eval eval) {
            Map<Attribute, Expression> defined = new HashMap<>();
            for (Alias field : eval.fields()) {
                defined.put(field.toAttribute(), field.child());
            }
            List<Expression> substituted = new ArrayList<>(conjuncts.size());
            for (Expression conjunct : conjuncts) {
                substituted.add(conjunct.transformUp(Attribute.class, a -> defined.getOrDefault(a, a)));
            }
            AttributeSet below = eval.child().outputSet();
            if (substituted.stream().allMatch(c -> below.containsAll(c.references()))) {
                return eval.replaceChild(filterBelowEvals(filter, eval.child(), substituted));
            }
        }
        return new Filter(filter.source(), plan, Predicates.combineAnd(conjuncts));
    }
}
