/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinType;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.of;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.relation;
import static org.elasticsearch.xpack.esql.planner.mapper.Mapper.JOIN_MARKER_PREFIX;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

/**
 * A {@link Join} against a {@link LocalRelation} runs as a {@link HashJoinExec} on the node that holds its probe side;
 * {@code INNER} keeps only the probe rows that matched.
 */
public class LocalRelationJoinMapperTests extends ESTestCase {

    /** Over an index the join is part of the fragment the data nodes run, not run on the coordinator. */
    public void testInnerJoinOverAnIndexStaysInTheFragment() {
        Alias key = new Alias(Source.EMPTY, "k", of(10L));
        LogicalPlan probe = new Eval(Source.EMPTY, relation(), List.of(key));
        Join join = join(probe, key.toAttribute(), JoinTypes.INNER);
        PhysicalPlan physical = new Mapper().map(new Versioned<>(join, TransportVersion.current()));
        FragmentExec fragment = as(physical, FragmentExec.class);
        assertThat(fragment.fragment(), sameInstance(join));
    }

    public void testInnerJoinFiltersOnTheMarker() {
        Join join = join(probe(), probeKey(), JoinTypes.INNER);
        for (PhysicalPlan physical : List.of(
            new Mapper().map(new Versioned<>(join, TransportVersion.current())),
            LocalMapper.INSTANCE.map(join)
        )) {
            ProjectExec project = as(physical, ProjectExec.class);
            assertThat(project.projections(), equalTo(join.output()));
            FilterExec filter = as(project.child(), FilterExec.class);
            Attribute marker = as(as(filter.condition(), IsNotNull.class).field(), Attribute.class);
            assertThat(marker.name(), startsWith(JOIN_MARKER_PREFIX));
            HashJoinExec hashJoin = as(filter.child(), HashJoinExec.class);
            assertThat(hashJoin.addedFields(), hasItem(sameInstance(marker)));
            as(hashJoin.joinData(), LocalSourceExec.class);
        }
    }

    public void testLeftJoinHasNoMarker() {
        Join join = join(probe(), probeKey(), JoinTypes.LEFT);
        HashJoinExec hashJoin = as(LocalMapper.INSTANCE.map(join), HashJoinExec.class);
        assertThat(hashJoin.addedFields().stream().anyMatch(a -> a.name().startsWith(JOIN_MARKER_PREFIX)), equalTo(false));
    }

    /** The probe side keeps its columns, and the build side adds those that are not its keys, as for {@code LEFT}. */
    public void testInnerJoinOutput() {
        Join join = join(probe(), probeKey(), JoinTypes.INNER);
        assertThat(join.output().stream().map(Attribute::name).toList(), equalTo(List.of("k", "bval")));
    }

    public void testInnerJoinNeedsLocalData() {
        Join join = new Join(
            Source.EMPTY,
            probe(),
            relation(),
            JoinTypes.INNER,
            List.of(probeKey()),
            List.of(probeKey()),
            null,
            ExecuteLocation.ANY
        );
        expectThrows(EsqlIllegalArgumentException.class, () -> LocalMapper.INSTANCE.map(join));
    }

    private static final ReferenceAttribute PROBE_KEY = new ReferenceAttribute(Source.EMPTY, "k", DataType.LONG);

    private static ReferenceAttribute probeKey() {
        return PROBE_KEY;
    }

    private static LocalRelation probe() {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        return new LocalRelation(
            Source.EMPTY,
            List.of(PROBE_KEY),
            LocalSupplier.of(new Page(blockFactory.newLongArrayVector(new long[] { 10, 20 }, 2).asBlock()))
        );
    }

    private static Join join(LogicalPlan probe, Attribute probeKey, JoinType type) {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "k", DataType.LONG);
        ReferenceAttribute buildValue = new ReferenceAttribute(Source.EMPTY, "bval", DataType.LONG);
        LocalRelation build = new LocalRelation(
            Source.EMPTY,
            List.of(buildKey, buildValue),
            LocalSupplier.of(
                new Page(
                    blockFactory.newLongArrayVector(new long[] { 10 }, 1).asBlock(),
                    blockFactory.newLongArrayVector(new long[] { 100 }, 1).asBlock()
                )
            )
        );
        return new Join(Source.EMPTY, probe, build, type, List.of(probeKey), List.of(buildKey), null, ExecuteLocation.ANY);
    }
}
