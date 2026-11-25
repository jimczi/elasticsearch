/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Copies an {@code INNER} join against rows the plan holds below an {@link Aggregate}, when it joins on grouping keys and
 * adds no column, a semi-join:
 * <pre>
 *     FROM flows | STATS bytes = SUM(bytes) BY src, dst | INNER JOIN &lt;keys&gt; ON src
 * </pre>
 * reads only the flows of the keys. A row with a multi-valued key joins the group of each of its values, and the copy keeps
 * a row when any of its values is a key, so every group of a key gets all of its rows; the join above drops the groups of
 * the other values. Filters, evals, projections and {@code MV_EXPAND} between the join and the {@link Aggregate} are looked
 * through, not
 * a {@code LIMIT} or a sort, which choose groups. A key computed above the {@link Aggregate} from grouping keys only,
 * such as {@code MV_UNION(dst1, dst2)}, is computed below the copy the same way.
 * <p>
 * The copy reads the same rows as the join above, under new attributes, so the scan below it can be filtered on the keys,
 * see {@code PushJoinKeysToSource}. Runs once, with {@link PushDownFilterBelowAggregate}.
 */
public final class PushDownJoinBelowAggregate extends OptimizerRules.OptimizerRule<Join> {

    public PushDownJoinBelowAggregate() {
        super(OptimizerRules.TransformDirection.UP);
    }

    @Override
    protected LogicalPlan rule(Join join) {
        JoinConfig config = join.config();
        if (PushDownFilterBelowAggregate.FEATURE_FLAG.isEnabled() == false
            || config.type() != JoinTypes.INNER
            || config.joinOnConditions() != null
            || (join.right() instanceof LocalRelation) == false
            || join.rightOutputFields().isEmpty() == false) {
            return join;
        }
        LocalRelation keys = (LocalRelation) join.right();
        // down to the aggregation through the nodes that do not choose rows by their order or count; the definitions of
        // the aliases on the way give the keys in terms of the aggregation's output
        Map<Attribute, Expression> defined = new HashMap<>();
        LogicalPlan plan = join.left();
        while (plan instanceof Filter || plan instanceof Eval || plan instanceof Project || plan instanceof MvExpand) {
            List<? extends NamedExpression> named = switch (plan) {
                case Eval eval -> eval.fields();
                case Project project -> project.projections();
                // each value of the expanded column is a value of the column it expands
                case MvExpand expand -> List.of(
                    new Alias(expand.source(), expand.expanded().name(), expand.target(), expand.expanded().id())
                );
                default -> List.of();
            };
            for (NamedExpression ne : named) {
                if (ne instanceof Alias alias) {
                    defined.put(alias.toAttribute(), alias.child());
                }
            }
            plan = ((UnaryPlan) plan).child();
        }
        // Subclasses of Aggregate, like the time-series aggregation, plan their child themselves.
        if (plan.getClass() != Aggregate.class) {
            return join;
        }
        Aggregate aggregate = (Aggregate) plan;
        Map<Attribute, Attribute> grouped = groupingKeys(aggregate);
        // the keys below: a grouped attribute as it is, or computed from grouped attributes under a name of its own
        List<Alias> computed = new ArrayList<>();
        List<Attribute> leftKeys = new ArrayList<>(config.leftFields().size());
        for (Attribute key : config.leftFields()) {
            Expression definition = key;
            for (int depth = 0; depth < defined.size()
                && definition.anyMatch(e -> e instanceof Attribute a && defined.containsKey(a)); depth++) {
                definition = definition.transformUp(Attribute.class, a -> defined.getOrDefault(a, a));
            }
            Expression substituted = definition.transformUp(Attribute.class, a -> grouped.getOrDefault(a, a));
            if (substituted.references().isEmpty() || grouped.values().containsAll(substituted.references()) == false) {
                return join;
            }
            if (substituted instanceof Attribute attribute) {
                leftKeys.add(attribute);
            } else {
                Alias alias = new Alias(key.source(), "$$join_key_" + key.name(), substituted, null, true);
                computed.add(alias);
                leftKeys.add(alias.toAttribute());
            }
        }
        List<Attribute> copiedKeys = new ArrayList<>(keys.output().size());
        for (Attribute attribute : keys.output()) {
            copiedKeys.add(attribute.withId(new NameId()));
        }
        List<Attribute> copiedRightFields = new ArrayList<>(config.rightFields().size());
        for (Attribute field : config.rightFields()) {
            copiedRightFields.add(copiedKeys.get(keys.output().indexOf(field)));
        }
        LogicalPlan child = computed.isEmpty() ? aggregate.child() : new Eval(aggregate.source(), aggregate.child(), computed);
        LogicalPlan copy = new Join(
            join.source(),
            child,
            new LocalRelation(keys.source(), copiedKeys, keys.supplier()),
            JoinTypes.INNER,
            leftKeys,
            copiedRightFields,
            null,
            join.executesOn()
        );
        // computed keys are only there to join on: the aggregation reads the child's columns
        LogicalPlan narrowed = computed.isEmpty()
            ? copy
            : new Project(aggregate.source(), copy, new ArrayList<NamedExpression>(aggregate.child().output()));
        return join.replaceLeft(join.left().transformUp(Aggregate.class, a -> a == aggregate ? a.replaceChild(narrowed) : a));
    }

    /** The attributes above the aggregation that name a grouping key, each mapped to the attribute of the child it groups on. */
    private static Map<Attribute, Attribute> groupingKeys(Aggregate aggregate) {
        Map<Attribute, Attribute> keys = new HashMap<>();
        AttributeSet childOutput = aggregate.child().outputSet();
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof Attribute attribute && childOutput.contains(attribute)) {
                keys.put(attribute, attribute);
            }
        }
        for (NamedExpression output : aggregate.aggregates()) {
            if (output instanceof Alias alias && alias.child() instanceof Attribute attribute && keys.containsKey(attribute)) {
                keys.put(alias.toAttribute(), keys.get(attribute));
            }
        }
        return keys;
    }
}
