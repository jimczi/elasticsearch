/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Queries;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvAppend;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvSingleValueOrNull;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvUnion;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.MvExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.querydsl.query.JoinKeysQueryBuilder;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Pushes the keys of a join against rows the plan holds into the scan of its probe side, a dynamic filter.
 * <p>
 * A {@link HashJoinExec} whose build side is a {@link LocalSourceExec} knows its keys before the probe side is read.
 * When the join drops the probe rows that do not match, as an {@code INNER} join does, or a join under a filter that
 * a build column is not {@code null}, as {@code IN (subquery)} plans, the scan only needs the documents whose key
 * fields hold a build key. The rule follows the probe key down to the fields its values come from, through
 * {@code EVAL} (including {@code MV_APPEND} and {@code MV_UNION} of fields), {@code KEEP}, {@code WHERE} and
 * {@code MV_EXPAND}, and adds a {@link JoinKeysQueryBuilder} on them to
 * the scan. That filter matches a superset of the rows the join keeps, and the join still checks every row, so it
 * applies only where no {@code LIMIT}, sort or aggregation sits between the scan and the join.
 */
public class PushJoinKeysToSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<FilterExec, LocalPhysicalOptimizerContext> {

    /** The types whose fields match a set of keys with one query; the others are a clause per key. */
    private static final Set<DataType> SET_QUERY_TYPES = EnumSet.of(
        DataType.KEYWORD,
        DataType.TEXT,
        DataType.IP,
        DataType.LONG,
        DataType.INTEGER,
        DataType.DOUBLE,
        DataType.BOOLEAN
    );

    @Override
    protected PhysicalPlan rule(FilterExec filter, LocalPhysicalOptimizerContext ctx) {
        if ((filter.child() instanceof HashJoinExec) == false) {
            return filter;
        }
        HashJoinExec join = (HashJoinExec) filter.child();
        if ((join.joinData() instanceof LocalSourceExec) == false || dropsUnmatched(filter.condition(), join) == false) {
            return filter;
        }
        LocalSourceExec build = (LocalSourceExec) join.joinData();
        Page rows = build.supplier().peek();
        if (rows.getPositionCount() == 0) {
            // an empty page may hold no blocks, and the join reads nothing anyway
            return filter;
        }
        LucenePushdownPredicates pushdown = LucenePushdownPredicates.from(ctx.searchStats(), ctx.flags());
        EsQueryExec scan = null;
        List<QueryBuilder> keyFilters = new ArrayList<>();
        for (int k = 0; k < join.leftFields().size(); k++) {
            Attribute probeKey = join.leftFields().get(k);
            int channel = channel(build.output(), join.rightFields().get(k));
            KeySource source = channel < 0 ? null : source(join.left(), probeKey, pushdown);
            if (source == null || (scan != null && source.scan != scan)) {
                continue;
            }
            scan = source.scan;
            Block keys = rows.getBlock(channel);
            keyFilters.add(new JoinKeysQueryBuilder(source.fields, probeKey.dataType(), keys));
        }
        if (scan == null) {
            return filter;
        }
        EsQueryExec target = scan;
        QueryBuilder query = combine(scan, keyFilters);
        PhysicalPlan left = join.left().transformUp(EsQueryExec.class, q -> q == target ? q.withQuery(query) : q);
        return filter.replaceChild(join.replaceChildren(left, join.joinData()));
    }

    /** Whether the filter drops the rows the join did not match: it requires a build column not to be {@code null}. */
    private static boolean dropsUnmatched(Expression condition, HashJoinExec join) {
        AttributeSet added = AttributeSet.of(join.addedFields());
        for (Expression conjunct : Predicates.splitAnd(condition)) {
            if (conjunct instanceof IsNotNull isNotNull && isNotNull.field() instanceof Attribute a && added.contains(a)) {
                return true;
            }
        }
        return false;
    }

    private static int channel(List<Attribute> output, Attribute attribute) {
        for (int i = 0; i < output.size(); i++) {
            if (output.get(i).id().equals(attribute.id())) {
                return i;
            }
        }
        return -1;
    }

    /** The scan a probe key is read from, and the fields of the index its values come from. */
    private record KeySource(EsQueryExec scan, List<String> fields) {}

    /**
     * The fields of the scan below {@code plan} whose values can be those of {@code key}, or {@code null} when the key
     * is computed some other way, comes from a field the shard cannot match a set of keys on, or when a node between
     * them changes which rows reach the join.
     */
    @Nullable
    private static KeySource source(PhysicalPlan plan, Attribute key, LucenePushdownPredicates pushdown) {
        List<Attribute> attributes = List.of(key);
        while (true) {
            switch (plan) {
                case FilterExec f -> plan = f.child();
                case EvalExec eval -> {
                    attributes = replace(attributes, eval.fields());
                    plan = eval.child();
                }
                case ProjectExec project -> {
                    attributes = replace(attributes, project.projections());
                    plan = project.child();
                }
                case MvExpandExec expand -> {
                    attributes = replace(
                        attributes,
                        List.of(new Alias(expand.source(), expand.expanded().name(), expand.target(), expand.expanded().id()))
                    );
                    plan = expand.child();
                }
                case EsQueryExec scan -> {
                    return fields(scan, attributes, pushdown);
                }
                default -> {
                    return null;
                }
            }
            if (attributes == null) {
                return null;
            }
        }
    }

    @Nullable
    private static KeySource fields(EsQueryExec scan, List<Attribute> attributes, LucenePushdownPredicates pushdown) {
        if (scan.limit() != null || (scan.sorts() != null && scan.sorts().isEmpty() == false)) {
            return null;
        }
        List<String> fields = new ArrayList<>(attributes.size());
        for (Attribute attribute : attributes) {
            if ((attribute instanceof FieldAttribute) == false) {
                return null;
            }
            FieldAttribute field = (FieldAttribute) attribute;
            if (SET_QUERY_TYPES.contains(field.dataType()) == false || pushdown.isPushableFieldAttribute(field) == false) {
                return null;
            }
            String name = LucenePushdownPredicates.pushableAttributeName(field);
            if (fields.contains(name) == false) {
                fields.add(name);
            }
        }
        return new KeySource(scan, fields);
    }

    /** {@code attributes}, each one an alias of {@code named} defines replaced by the attributes its values come from. */
    @Nullable
    private static List<Attribute> replace(List<Attribute> attributes, List<? extends NamedExpression> named) {
        List<Attribute> replaced = new ArrayList<>(attributes.size());
        for (Attribute attribute : attributes) {
            Expression definition = null;
            for (NamedExpression ne : named) {
                if (ne instanceof Alias alias && alias.id().equals(attribute.id())) {
                    definition = alias.child();
                }
            }
            if (definition == null) {
                replaced.add(attribute);
            } else if (valuesFrom(definition, replaced) == false) {
                return null;
            }
        }
        return replaced;
    }

    /** Adds to {@code into} the attributes whose values make up those of {@code e}, or returns {@code false}. */
    private static boolean valuesFrom(Expression e, List<Attribute> into) {
        return switch (e) {
            case Attribute a -> into.add(a);
            case MvSingleValueOrNull single -> valuesFrom(single.field(), into);
            case MvAppend append -> valuesFrom(append.children().get(0), into) && valuesFrom(append.children().get(1), into);
            case MvUnion union -> valuesFrom(union.children().get(0), into) && valuesFrom(union.children().get(1), into);
            default -> false;
        };
    }

    private static QueryBuilder combine(EsQueryExec scan, List<QueryBuilder> keyFilters) {
        QueryBuilder existing = scan.query();
        if (scan.hasScoring()) {
            // the scan scores its documents: the keys only filter them
            var bool = QueryBuilders.boolQuery().must(existing == null ? QueryBuilders.matchAllQuery() : existing);
            keyFilters.forEach(bool::filter);
            return bool;
        }
        List<QueryBuilder> queries = new ArrayList<>(keyFilters.size() + 1);
        queries.add(existing);
        queries.addAll(keyFilters);
        return Queries.combine(Queries.Clause.FILTER, queries);
    }
}
