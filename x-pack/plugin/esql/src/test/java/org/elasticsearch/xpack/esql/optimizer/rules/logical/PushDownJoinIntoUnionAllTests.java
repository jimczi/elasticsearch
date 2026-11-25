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
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinType;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.SharedLocalSupplier;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class PushDownJoinIntoUnionAllTests extends AbstractLogicalPlanOptimizerTests {

    public PushDownJoinIntoUnionAllTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * Each branch joins the rows on its own column at the key's position, reading them as a relation of its own, and the
     * union keeps the join's output, so the plan above reads the same columns.
     */
    public void testJoinIsSplitIntoTheBranches() {
        UnionAll union = union();
        try (SharedLocalSupplier rows = rows()) {
            Join join = join(union, attribute(union, "first_name"), rows, JoinTypes.INNER);
            UnionAll split = as(new PushDownJoinIntoUnionAll().apply(join), UnionAll.class);
            assertThat(split.output(), equalTo(join.output()));
            assertThat(split.children().size(), equalTo(2));
            for (int b = 0; b < 2; b++) {
                Join branch = as(split.children().get(b), Join.class);
                assertThat(branch.left(), sameInstance(union.children().get(b)));
                assertThat(branch.config().leftFields(), equalTo(List.of(attribute(union.children().get(b), "first_name"))));
                LocalRelation branchRows = as(branch.right(), LocalRelation.class);
                assertThat(branchRows.supplier(), sameInstance(rows));
                assertThat(branchRows.output().getFirst().id(), not(equalTo(join.right().output().getFirst().id())));
                assertThat(branch.config().rightFields(), equalTo(branchRows.output()));
                assertThat(Expressions.names(branch.output()), equalTo(Expressions.names(join.output())));
            }
        }
    }

    /** Rows that can only be read once cannot be read by every branch. */
    public void testRowsReadOnceStayAbove() {
        UnionAll union = union();
        Join join = join(union, attribute(union, "first_name"), LocalSupplier.of(page()), JoinTypes.INNER);
        assertThat(new PushDownJoinIntoUnionAll().apply(join), sameInstance(join));
    }

    /** A {@code LEFT} join keeps the rows that match nothing, which a branch cannot tell from the others' rows. */
    public void testLeftJoinStaysAbove() {
        UnionAll union = union();
        try (SharedLocalSupplier rows = rows()) {
            Join join = join(union, attribute(union, "first_name"), rows, JoinTypes.LEFT);
            assertThat(new PushDownJoinIntoUnionAll().apply(join), sameInstance(join));
        }
    }

    /** Two reads of the same index under a union whose branches line up with its output. */
    private UnionAll union() {
        LogicalPlan first = relation();
        LogicalPlan second = relation();
        List<Attribute> output = first.output()
            .stream()
            .<Attribute>map(a -> new ReferenceAttribute(Source.EMPTY, a.name(), a.dataType()))
            .toList();
        return new UnionAll(Source.EMPTY, List.of(first, second), output);
    }

    private LogicalPlan relation() {
        return plan("FROM test | KEEP first_name, last_name", logicalOptimizerWithLatestVersion);
    }

    private static Attribute attribute(LogicalPlan plan, String name) {
        return plan.output().stream().filter(a -> a.name().equals(name)).findFirst().orElseThrow();
    }

    private static Page page() {
        return new Page(BlockUtils.constantBlock(TestBlockFactory.getNonBreakingInstance(), new BytesRef("Georgi"), 1));
    }

    private static SharedLocalSupplier rows() {
        return new SharedLocalSupplier(page());
    }

    private static Join join(LogicalPlan left, Attribute key, LocalSupplier rows, JoinType type) {
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "$$key", DataType.KEYWORD);
        LocalRelation build = new LocalRelation(Source.EMPTY, List.of(buildKey), rows);
        return new Join(Source.EMPTY, left, build, type, List.of(key), List.of(buildKey), null, ExecuteLocation.ANY);
    }
}
