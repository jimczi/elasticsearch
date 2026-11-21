/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.expression.function.scalar.date.DateTrunc;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.ToLower;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.AnyValueIn;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.junit.Before;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class PushDownFilterBelowAggregateTests extends AbstractLogicalPlanOptimizerTests {

    public PushDownFilterBelowAggregateTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireFeatureFlag() {
        assumeTrue("requires the esql_filter_below_stats feature flag", PushDownFilterBelowAggregate.FEATURE_FLAG.isEnabled());
    }

    /**
     * An equality on a grouping key is copied below the aggregation as an {@link AnyValueIn}, and stays above.
     */
    public void testEqualityOnKey() {
        LogicalPlan plan = latest("""
            FROM test
            | STATS c = COUNT() BY first_name
            | WHERE first_name == "Georgi"
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        as(above.condition(), Equals.class);
        Aggregate aggregate = as(above.child(), Aggregate.class);
        Filter below = as(aggregate.child(), Filter.class);
        AnyValueIn any = as(below.condition(), AnyValueIn.class);
        assertThat(Expressions.name(as(any.value(), FieldAttribute.class)), equalTo("first_name"));
        assertThat(any.keys().size(), equalTo(1));
        assertThat(BytesRefs.toString(as(any.keys().getFirst(), Literal.class).value()), equalTo("Georgi"));
        as(below.child(), EsRelation.class);
    }

    /**
     * An {@code IN} on a key renamed by the grouping is copied on the field it groups on.
     */
    public void testInOnRenamedKey() {
        LogicalPlan plan = latest("""
            FROM test
            | STATS c = COUNT() BY name = first_name
            | WHERE name IN ("Georgi", "Bezalel")
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        as(above.condition(), In.class);
        Filter below = findBelow(above);
        AnyValueIn any = as(below.condition(), AnyValueIn.class);
        assertThat(Expressions.name(as(any.value(), FieldAttribute.class)), equalTo("first_name"));
        assertThat(any.keys().size(), equalTo(2));
    }

    /**
     * A key computed below the aggregation is replaced by its definition, so the copy lands on the source.
     */
    public void testEqualityOnComputedKey() {
        LogicalPlan plan = latest("""
            FROM test
            | EVAL name = TO_LOWER(first_name)
            | STATS c = COUNT() BY name
            | WHERE name == "georgi"
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        Filter below = findBelow(above);
        AnyValueIn any = as(below.condition(), AnyValueIn.class);
        assertThat(any.value(), instanceOf(ToLower.class));
        as(below.child(), EsRelation.class);
    }

    /**
     * A range is {@code null} on a multi-valued key, so it is not copied unless the mapping guarantees a single value.
     */
    public void testRangeOnMultiValuedKeyStaysAbove() {
        LogicalPlan plan = latest("""
            FROM test
            | STATS c = COUNT() BY emp_no
            | WHERE emp_no > 10
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        Aggregate aggregate = as(above.child(), Aggregate.class);
        as(aggregate.child(), EsRelation.class);
    }

    /**
     * A truncated date has a single value, so a range on it is copied, with the truncation in place of the key.
     */
    public void testRangeOnTruncatedDate() {
        LogicalPlan plan = latest("""
            FROM test
            | EVAL day = DATE_TRUNC(1 day, hire_date)
            | STATS c = COUNT() BY day
            | WHERE day >= "1990-01-01"
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        Filter below = findBelow(above);
        assertThat(below.condition().anyMatch(DateTrunc.class::isInstance), equalTo(true));
        as(below.child(), EsRelation.class);
    }

    /**
     * An equality on a truncated date is copied as it is, not as an {@link AnyValueIn}, so it still becomes a range.
     */
    public void testEqualityOnTruncatedDate() {
        LogicalPlan plan = latest("""
            FROM test
            | EVAL day = DATE_TRUNC(1 day, hire_date)
            | STATS c = COUNT() BY day
            | WHERE day == "1990-01-01"
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        Filter below = findBelow(above);
        assertThat(below.condition().anyMatch(AnyValueIn.class::isInstance), equalTo(false));
        assertThat(below.condition().anyMatch(DateTrunc.class::isInstance), equalTo(true));
    }

    /**
     * {@code ==} widens an integer to compare it with a long; {@link AnyValueIn} does not, so the filter stays above.
     */
    public void testWidenedConstantStaysAbove() {
        LogicalPlan plan = latest("""
            FROM test
            | EVAL l = TO_LONG(languages)
            | STATS c = COUNT() BY l
            | WHERE l == 2
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        LogicalPlan child = as(above.child(), Aggregate.class).child();
        while (child instanceof Eval eval) {
            child = eval.child();
        }
        as(child, EsRelation.class);
    }

    /**
     * {@code TO_LOWER} keeps every value of a multi-valued field, so a range on it stays above.
     */
    public void testRangeOnMultiValuedComputedKeyStaysAbove() {
        LogicalPlan plan = latest("""
            FROM test
            | EVAL name = TO_LOWER(first_name)
            | STATS c = COUNT() BY name
            | WHERE name >= "g"
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        LogicalPlan child = as(above.child(), Aggregate.class).child();
        while (child instanceof Eval eval) {
            child = eval.child();
        }
        as(child, EsRelation.class);
    }

    /**
     * Only the conjuncts on the keys are copied, not those on the aggregated values.
     */
    public void testOnlyKeyConjuncts() {
        LogicalPlan plan = latest("""
            FROM test
            | STATS c = COUNT() BY first_name
            | WHERE c > 1 AND first_name == "Georgi"
            """);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        assertThat(Expressions.names(above.condition().references()), contains("c", "first_name"));
        Filter below = findBelow(above);
        as(below.condition(), AnyValueIn.class);
    }

    /**
     * Nodes that do not know {@link AnyValueIn} get no {@link AnyValueIn} copy.
     */
    public void testOldNodes() {
        LogicalPlanOptimizer old = new LogicalPlanOptimizer(
            logicalOptimizerContext(
                logicalOptimizerCtx.configuration(),
                logicalOptimizerCtx.foldCtx(),
                TransportVersionUtils.getPreviousVersion(AnyValueIn.ESQL_ANY_VALUE_IN)
            )
        );
        LogicalPlan plan = plan("""
            FROM test
            | STATS c = COUNT() BY first_name
            | WHERE first_name == "Georgi"
            """, old);
        Filter above = as(as(plan, Limit.class).child(), Filter.class);
        Aggregate aggregate = as(above.child(), Aggregate.class);
        as(aggregate.child(), EsRelation.class);

        // a key with a single value needs no AnyValueIn: its copy is still made
        plan = plan("""
            FROM test
            | EVAL day = DATE_TRUNC(1 day, hire_date)
            | STATS c = COUNT() BY day
            | WHERE day >= "1990-01-01"
            """, old);
        findBelow(as(as(plan, Limit.class).child(), Filter.class));
    }

    /** Plans with every node on the current version; {@link #testOldNodes} covers the others. */
    private LogicalPlan latest(String query) {
        return plan(query, logicalOptimizerWithLatestVersion);
    }

    /** The copy below the aggregation, under the evals that feed it. */
    private static Filter findBelow(Filter above) {
        LogicalPlan plan = as(above.child(), Aggregate.class).child();
        while (plan instanceof Eval eval) {
            plan = eval.child();
        }
        return as(plan, Filter.class);
    }
}
