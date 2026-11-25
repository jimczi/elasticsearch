/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.optimizer.AbstractLocalPhysicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinType;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.querydsl.query.JoinKeysQueryBuilder;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.of;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * The keys of a join against rows the plan holds reach the scan of its probe side, when the join drops the rows that do
 * not match and nothing between the scan and the join changes which rows reach it.
 */
public class PushJoinKeysToSourceTests extends AbstractLocalPhysicalPlanOptimizerTests {

    public PushJoinKeysToSourceTests(String name, Configuration config) {
        super(name, config);
    }

    public void testInnerJoinFiltersTheScan() {
        PhysicalPlan plan = planJoin("FROM test | KEEP first_name, emp_no", "first_name", JoinTypes.INNER, false);
        assertThat(joinKeys(plan), equalTo(List.of(List.of("first_name"))));
        assertThat(plan.collect(HashJoinExec.class), hasSize(1));
    }

    /** {@code IN (subquery)} plans a {@code LEFT} join under a filter that its build column is not {@code null}. */
    public void testLeftJoinThatRequiresAMatchFiltersTheScan() {
        PhysicalPlan plan = planJoin("FROM test | KEEP first_name, emp_no", "first_name", JoinTypes.LEFT, true);
        assertThat(joinKeys(plan), equalTo(List.of(List.of("first_name"))));
    }

    /** A {@code LEFT} join keeps the rows it does not match, so every document is read. */
    public void testLeftJoinKeepsTheScan() {
        PhysicalPlan plan = planJoin("FROM test | KEEP first_name, emp_no", "first_name", JoinTypes.LEFT, false);
        assertThat(joinKeys(plan), empty());
    }

    /** A key appended from several fields is matched on any of them. */
    public void testKeyFromSeveralFields() {
        PhysicalPlan plan = planJoin("FROM test | EVAL k = MV_APPEND(first_name, last_name) | KEEP k, emp_no", "k", JoinTypes.INNER, false);
        assertThat(joinKeys(plan), equalTo(List.of(List.of("first_name", "last_name"))));
    }

    public void testKeyThroughMvExpand() {
        PhysicalPlan plan = planJoin("FROM test | MV_EXPAND first_name | KEEP first_name, emp_no", "first_name", JoinTypes.INNER, false);
        assertThat(joinKeys(plan), equalTo(List.of(List.of("first_name"))));
    }

    public void testKeyOfAnotherFieldName() {
        PhysicalPlan plan = planJoin("FROM test | EVAL k = first_name | KEEP k, emp_no", "k", JoinTypes.INNER, false);
        assertThat(joinKeys(plan), equalTo(List.of(List.of("first_name"))));
    }

    /** A key computed from its fields has values the fields do not hold. */
    public void testComputedKeyKeepsTheScan() {
        PhysicalPlan plan = planJoin("FROM test | EVAL k = CONCAT(first_name, \"x\") | KEEP k, emp_no", "k", JoinTypes.INNER, false);
        assertThat(joinKeys(plan), empty());
    }

    /** A date field is a disjunction of a clause per key, so its keys are only checked by the join. */
    public void testDateKeyKeepsTheScan() {
        PhysicalPlan plan = planJoin("FROM test | KEEP hire_date, emp_no", "hire_date", JoinTypes.INNER, false);
        assertThat(joinKeys(plan), empty());
    }

    /** Filtering below a {@code LIMIT} would change which rows the join sees. */
    public void testLimitBelowTheJoinKeepsTheScan() {
        PhysicalPlan plan = planJoin("FROM test | LIMIT 10 | KEEP first_name, emp_no", "first_name", JoinTypes.INNER, false);
        assertThat(joinKeys(plan), empty());
    }

    public void testFilterOnTheProbeSideIsKept() {
        PhysicalPlan plan = planJoin("FROM test | WHERE emp_no > 10 | KEEP first_name, emp_no", "first_name", JoinTypes.INNER, false);
        assertThat(joinKeys(plan), equalTo(List.of(List.of("first_name"))));
        BoolQueryBuilder bool = (BoolQueryBuilder) plan.collect(EsQueryExec.class).getFirst().query();
        assertThat(bool.filter(), hasSize(2));
    }

    /**
     * The data node plan of {@code probe | <join keys> | LIMIT 1000}, the probe side's key named {@code probeKey}; with
     * {@code requireMatch}, the join is under a filter that its build column is not {@code null}.
     */
    private PhysicalPlan planJoin(String probeQuery, String probeKey, JoinType type, boolean requireMatch) {
        // without the default LIMIT the query text gets, which would sit between the scan and the join
        LogicalPlan probe = plannerOptimizer.logicalPlan(probeQuery)
            .transformUp(Limit.class, limit -> limit.limit().fold(FoldContext.small()).equals(1000) ? limit.child() : limit);
        Attribute key = probe.output().stream().filter(a -> a.name().equals(probeKey)).findFirst().orElseThrow();
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "$$key", key.dataType());
        ReferenceAttribute matched = new ReferenceAttribute(Source.EMPTY, "$$matched", DataType.BOOLEAN);
        BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();
        Object value = key.dataType() == DataType.DATETIME ? (Object) 0L : new BytesRef("Georgi");
        Block keys = BlockUtils.constantBlock(blockFactory, value, 1);
        Block trues = blockFactory.newConstantBooleanBlockWith(true, 1);
        LocalRelation build = new LocalRelation(Source.EMPTY, List.of(buildKey, matched), LocalSupplier.of(new Page(keys, trues)));
        LogicalPlan plan = new Join(Source.EMPTY, probe, build, type, List.of(key), List.of(buildKey), null, ExecuteLocation.ANY);
        if (requireMatch) {
            plan = new Filter(Source.EMPTY, plan, new IsNotNull(Source.EMPTY, matched));
        }
        plan = new Limit(Source.EMPTY, of(1000), plan);
        return plannerOptimizer.plan(plan, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    /** The fields of each join keys filter in the scans of {@code plan}. */
    private static List<List<String>> joinKeys(PhysicalPlan plan) {
        List<List<String>> fields = new ArrayList<>();
        for (EsQueryExec scan : plan.collect(EsQueryExec.class)) {
            collect(scan.query(), fields);
        }
        return fields;
    }

    private static void collect(QueryBuilder query, List<List<String>> fields) {
        if (query instanceof JoinKeysQueryBuilder joinKeys) {
            fields.add(joinKeys.fields());
        } else if (query instanceof BoolQueryBuilder bool) {
            bool.filter().forEach(q -> collect(q, fields));
            bool.must().forEach(q -> collect(q, fields));
        }
    }
}
