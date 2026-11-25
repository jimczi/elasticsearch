/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvAppend;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.junit.Before;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class PushDownJoinBelowAggregateTests extends AbstractLogicalPlanOptimizerTests {

    public PushDownJoinBelowAggregateTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireFeatureFlag() {
        assumeTrue("requires the esql_filter_below_stats feature flag", PushDownFilterBelowAggregate.FEATURE_FLAG.isEnabled());
    }

    /** A semi-join on a grouping key is copied below the aggregation, on the field it groups on, and stays above. */
    public void testJoinOnKey() {
        Aggregate aggregate = aggregate("FROM test | STATS c = COUNT() BY first_name, last_name");
        Join join = join(aggregate, attribute(aggregate, "first_name"), false);
        Join above = as(new PushDownJoinBelowAggregate().apply(join), Join.class);
        Join below = as(as(above.left(), Aggregate.class).child(), Join.class);
        assertThat(Expressions.name(as(below.config().leftFields().getFirst(), FieldAttribute.class)), equalTo("first_name"));
        // the copy reads the same rows under new attributes
        LocalRelation copied = as(below.right(), LocalRelation.class);
        assertThat(copied.supplier(), sameInstance(((LocalRelation) join.right()).supplier()));
        assertThat(copied.output().getFirst().id(), not(equalTo(join.right().output().getFirst().id())));
    }

    /** A key appended from grouping keys above the aggregation is appended below it the same way. */
    public void testJoinOnKeyAppendedFromKeys() {
        Aggregate aggregate = aggregate("FROM test | STATS c = COUNT() BY first_name, last_name");
        Alias k = new Alias(
            Source.EMPTY,
            "k",
            new MvAppend(Source.EMPTY, attribute(aggregate, "first_name"), attribute(aggregate, "last_name"))
        );
        Eval eval = new Eval(Source.EMPTY, aggregate, List.of(k));
        Join above = as(new PushDownJoinBelowAggregate().apply(join(eval, k.toAttribute(), false)), Join.class);
        Join below = as(as(as(as(above.left(), Eval.class).child(), Aggregate.class).child(), Project.class).child(), Join.class);
        Eval keys = as(below.left(), Eval.class);
        as(keys.fields().getFirst().child(), MvAppend.class);
    }

    /** A join that adds columns would add them to each row of a group. */
    public void testJoinAddingColumnsStaysAbove() {
        Aggregate aggregate = aggregate("FROM test | STATS c = COUNT() BY first_name");
        Join join = join(aggregate, attribute(aggregate, "first_name"), true);
        assertThat(new PushDownJoinBelowAggregate().apply(join), sameInstance(join));
    }

    /** The count is computed by the aggregation, not a value of its rows. */
    public void testJoinOnAggregateStaysAbove() {
        Aggregate aggregate = aggregate("FROM test | STATS c = COUNT() BY first_name");
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "$$key", DataType.LONG);
        LocalRelation build = new LocalRelation(
            Source.EMPTY,
            List.of(buildKey),
            LocalSupplier.of(new Page(BlockUtils.constantBlock(TestBlockFactory.getNonBreakingInstance(), 1L, 1)))
        );
        Join join = new Join(
            Source.EMPTY,
            aggregate,
            build,
            JoinTypes.INNER,
            List.of(attribute(aggregate, "c")),
            List.of(buildKey),
            null,
            ExecuteLocation.ANY
        );
        assertThat(new PushDownJoinBelowAggregate().apply(join), sameInstance(join));
    }

    private Aggregate aggregate(String query) {
        LogicalPlan plan = plan(query, logicalOptimizerWithLatestVersion);
        return as(as(plan, Limit.class).child(), Aggregate.class);
    }

    private static Attribute attribute(LogicalPlan plan, String name) {
        return plan.output().stream().filter(a -> a.name().equals(name)).findFirst().orElseThrow();
    }

    /** {@code left} joined with one keyword key on {@code key}, with a value column when {@code addsColumn}. */
    private static Join join(LogicalPlan left, Attribute key, boolean addsColumn) {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "$$key", DataType.KEYWORD);
        ReferenceAttribute value = new ReferenceAttribute(Source.EMPTY, "v", DataType.KEYWORD);
        List<Attribute> output = addsColumn ? List.of(buildKey, value) : List.of(buildKey);
        Page page = addsColumn
            ? new Page(
                BlockUtils.constantBlock(blockFactory, new BytesRef("Georgi"), 1),
                BlockUtils.constantBlock(blockFactory, new BytesRef("v"), 1)
            )
            : new Page(BlockUtils.constantBlock(blockFactory, new BytesRef("Georgi"), 1));
        LocalRelation build = new LocalRelation(Source.EMPTY, output, LocalSupplier.of(page));
        return new Join(Source.EMPTY, left, build, JoinTypes.INNER, List.of(key), List.of(buildKey), null, ExecuteLocation.ANY);
    }
}
