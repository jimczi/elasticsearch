/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.List;

/**
 * Splits an {@code INNER} join of a {@code UNION ALL} with rows the plan holds into one join per branch:
 * {@code (a UNION ALL b) JOIN r} is {@code (a JOIN r) UNION ALL (b JOIN r)}. A union runs its branches as separate plans
 * and merges them on the coordinator, so a join above it reads every row of every branch there. Below it, each branch
 * joins on its own data nodes, and the join's keys reach the scan of its source, see {@code PushJoinKeysToSource}. That
 * serves a join over a view or subquery that spans several sources, like the edges of a graph.
 * <p>
 * The rows must be readable by every branch, which a repeatable {@link LocalRelation} is. The branches line up with the
 * union's output by position, so the keys and the output of each branch join are those of the join, position for position.
 */
public final class PushDownJoinIntoUnionAll extends OptimizerRules.OptimizerRule<Join> {

    public PushDownJoinIntoUnionAll() {
        super(OptimizerRules.TransformDirection.UP);
    }

    @Override
    protected LogicalPlan rule(Join join) {
        JoinConfig config = join.config();
        if (config.type() != JoinTypes.INNER
            || config.joinOnConditions() != null
            || (join.left() instanceof UnionAll) == false
            || (join.right() instanceof LocalRelation) == false) {
            return join;
        }
        UnionAll union = (UnionAll) join.left();
        LocalRelation rows = (LocalRelation) join.right();
        if (rows.supplier().repeatable() == false) {
            return join;
        }
        int[] keyPositions = positions(union.output(), config.leftFields());
        int[] rowKeyPositions = positions(rows.output(), config.rightFields());
        if (keyPositions == null || rowKeyPositions == null) {
            return join;
        }
        List<String> names = Expressions.names(join.output());
        List<LogicalPlan> branches = new ArrayList<>(union.children().size());
        for (LogicalPlan branch : union.children()) {
            if (branch.output().size() != union.output().size()) {
                return join;
            }
            // each branch reads the rows as a relation of its own, so no attribute is shared between branch plans
            List<Attribute> columns = new ArrayList<>(rows.output().size());
            for (Attribute column : rows.output()) {
                columns.add(column.withId(new NameId()));
            }
            LocalRelation branchRows = new LocalRelation(rows.source(), columns, rows.supplier());
            JoinConfig branchConfig = new JoinConfig(
                JoinTypes.INNER,
                select(branch.output(), keyPositions),
                select(columns, rowKeyPositions),
                null
            );
            Join branchJoin = new Join(join.source(), branch, branchRows, branchConfig, join.executesOn());
            if (Expressions.names(branchJoin.output()).equals(names) == false) {
                return join;
            }
            branches.add(branchJoin);
        }
        return union.replaceSubPlansAndOutput(branches, join.output());
    }

    /** The position of each of {@code fields} in {@code output}, or {@code null} if one is missing. */
    private static int[] positions(List<Attribute> output, List<Attribute> fields) {
        int[] positions = new int[fields.size()];
        for (int f = 0; f < fields.size(); f++) {
            positions[f] = output.indexOf(fields.get(f));
            if (positions[f] < 0) {
                return null;
            }
        }
        return positions;
    }

    private static List<Attribute> select(List<Attribute> output, int[] positions) {
        List<Attribute> selected = new ArrayList<>(positions.length);
        for (int position : positions) {
            selected.add(output.get(position));
        }
        return selected;
    }
}
