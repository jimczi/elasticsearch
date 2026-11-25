/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvUnion;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphTemplates;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.List;

/**
 * The plans of the walk's queries, built from the templates of the bound {@code MATCH}. They only say what the walk
 * reads, and go through the optimizers like any other query.
 */
final class GraphPlans {

    private GraphPlans() {}

    /**
     * The distinct non-null values of {@code column}, up to {@code limit + 1}: one more than the limit shows it was
     * reached.
     */
    static LogicalPlan distinctValues(Source source, LogicalPlan plan, Attribute column, int limit) {
        LogicalPlan distinct = new Aggregate(
            source,
            new Filter(source, plan, new IsNotNull(source, column)),
            List.of(column),
            List.of(column)
        );
        return new Limit(source, Literal.integer(source, limit + 1), distinct);
    }

    /**
     * The rows of a node template, the first one of each key only, up to {@code limit + 1}: only the first row of
     * a key is used, so the data nodes drop the others, and one more row than the limit shows it was reached.
     */
    static LogicalPlan firstRowPerKey(Source source, LogicalPlan template, List<Attribute> columns, Attribute key, int limit) {
        LogicalPlan plan = new LimitBy(source, Literal.integer(source, 1), project(source, template, columns), List.of(key));
        return new Limit(source, Literal.integer(source, limit + 1), plan);
    }

    static LogicalPlan project(Source source, LogicalPlan template, List<Attribute> columns) {
        if (columns.size() == template.output().size()) {
            return template;
        }
        return new Project(source, template, new ArrayList<NamedExpression>(columns));
    }

    /**
     * {@code plan} joined with {@code keys}, a relation of one column: its rows where any value of any of the columns is a
     * key. The columns are often multi-valued pointer fields, any of whose values may match, and an edge may point
     * through several of them, which {@code MV_UNION} reads as one key. A data node reads only the documents holding a
     * key, see {@code PushJoinKeysToSource}.
     */
    static LogicalPlan joinKeys(Source source, LogicalPlan plan, List<Attribute> columns, LocalRelation keys) {
        Attribute probe;
        if (columns.size() == 1) {
            probe = columns.getFirst();
        } else {
            Expression any = columns.getFirst();
            for (int c = 1; c < columns.size(); c++) {
                any = new MvUnion(source, any, columns.get(c));
            }
            Alias key = new Alias(source, "$$any_key", any, null, true);
            plan = new Eval(source, plan, List.of(key));
            probe = key.toAttribute();
        }
        return new Join(source, plan, keys, JoinTypes.INNER, List.of(probe), List.of(keys.output().getFirst()), null, ExecuteLocation.ANY);
    }

    /** The keys of {@code ids[from..to)} as Java values, for the {@code IN} of a pattern subquery. */
    static List<Object> literals(GraphKeys keys, Ints ids, int from, int to) {
        List<Object> values = new ArrayList<>(to - from);
        for (int k = from; k < to; k++) {
            values.add(keys.value(ids.get(k)));
        }
        return values;
    }

    /**
     * The keys of a template filtered only by {@code key == literal} or {@code key IN (literals)}, else
     * {@code null}.
     */
    @Nullable
    static List<Object> literalKeys(LogicalPlan template, Attribute key) {
        Filter own = GraphTemplates.ownFilter(template);
        if (own == null) {
            return null;
        }
        return literalKeys(own.condition(), key);
    }

    /** The literals of {@code key == literal} or {@code key IN (literals)}, or {@code null} for any other condition. */
    @Nullable
    static List<Object> literalKeys(Expression condition, Attribute key) {
        List<Expression> literals;
        if (condition instanceof Equals equals && equals.left().semanticEquals(key)) {
            literals = List.of(equals.right());
        } else if (condition instanceof In in && in.value().semanticEquals(key)) {
            literals = in.list();
        } else {
            return null;
        }
        List<Object> keys = new ArrayList<>();
        for (Expression literal : literals) {
            // conversions such as TO_IP("10.0.0.1") only fold once replaced by their surrogate
            Expression constant = literal.transformUp(e -> e instanceof SurrogateExpression s && s.surrogate() != null ? s.surrogate() : e);
            if (constant.foldable() == false || constant.dataType() != key.dataType()) {
                return null;
            }
            Object value = constant.fold(FoldContext.small());
            if (value == null) {
                return null;
            }
            keys.add(value);
        }
        return keys;
    }

    static Attribute column(LogicalPlan template, String name) {
        for (Attribute attribute : template.output()) {
            if (attribute.name().equals(name)) {
                return attribute;
            }
        }
        throw new IllegalStateException("graph template has no column [" + name + "]");
    }

    static List<Attribute> columns(LogicalPlan template, List<String> names) {
        return names.stream().map(name -> column(template, name)).toList();
    }

    static int channel(List<Attribute> columns, String name) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).name().equals(name)) {
                return i;
            }
        }
        throw new IllegalStateException("graph step has no column [" + name + "]");
    }

    static int[] channels(List<Attribute> columns, List<Attribute> wanted) {
        return wanted.stream().mapToInt(columns::indexOf).toArray();
    }
}
