/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedStar;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphRelation;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphRelation.EdgeDef;
import org.elasticsearch.xpack.esql.plan.logical.graph.UnresolvedGraphMatch;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * A graph read as a table is its edge list: one row per link, {@code _src}, {@code _dst}, {@code _type} and
 * {@code _target}, then the columns of its edge sources, merged by name like the branches of any union. So
 * {@code FROM graph | STATS …} works as over any view.
 * <p>
 * {@code MATCH} and {@code DESCRIBE} read the declaration instead, so a graph under them is left as it is. A walk
 * reads the same edge list, one type at a time, see {@link #edgeList(GraphRelation, int, Expression)}.
 */
public final class GraphEdgeList extends Rule<LogicalPlan, LogicalPlan> {

    /** The columns the edge list adds to those of its edge sources. */
    public static final Set<String> COLUMNS = Set.of(
        GraphMatch.EDGE_SRC,
        GraphMatch.EDGE_DST,
        GraphMatch.EDGE_TYPE,
        GraphMatch.EDGE_TARGET
    );

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        if (GraphRelation.unwrap(plan) != null) {
            return replaceGraph(plan);
        }
        return plan.transformUp(parent -> {
            if (parent instanceof Describe
                || parent instanceof GraphMatch
                || parent instanceof UnresolvedGraphMatch
                || GraphRelation.isWrapper(parent)) {
                return parent;
            }
            List<LogicalPlan> children = parent.children();
            List<LogicalPlan> replaced = null;
            for (int c = 0; c < children.size(); c++) {
                if (GraphRelation.unwrap(children.get(c)) != null) {
                    if (replaced == null) {
                        replaced = new ArrayList<>(children);
                    }
                    replaced.set(c, replaceGraph(children.get(c)));
                }
            }
            return replaced == null ? parent : parent.replaceChildren(replaced);
        });
    }

    /** Replaces the graph under the subqueries that hold its view, which stay. */
    private static LogicalPlan replaceGraph(LogicalPlan plan) {
        if (plan instanceof GraphRelation graph) {
            return edgeList(graph);
        }
        return plan.replaceChildren(List.of(replaceGraph(plan.children().getFirst())));
    }

    /** Every link of the graph: the links of each of its edge types, see {@link #edgeList(GraphRelation, int, Expression)}. */
    private static LogicalPlan edgeList(GraphRelation graph) {
        List<LogicalPlan> branches = new ArrayList<>();
        for (int j = 0; j < graph.edges().size(); j++) {
            branches.addAll(branches(graph, j, null));
        }
        return union(graph.source(), branches);
    }

    /**
     * The links of edge type {@code j}: the part of the edge list a walk over that type reads. Each column the type points
     * through is a branch of its own, so a row of an edge pointing through several gives a link per value.
     */
    public static LogicalPlan edgeList(GraphRelation graph, int j, @Nullable Expression where) {
        return union(graph.edges().get(j).source(), branches(graph, j, where));
    }

    /**
     * The branches of edge type {@code j}, each reading the edge source filtered by {@code where}, a condition on its columns:
     * it filters the source as a {@code WHERE} right after it would, so the functions that need to read an index directly,
     * like full-text ones, can be part of it.
     */
    private static List<LogicalPlan> branches(GraphRelation graph, int j, @Nullable Expression where) {
        EdgeDef edge = graph.edges().get(j);
        LogicalPlan edgeSource = where == null ? graph.edgeSource(j) : new Filter(where.source(), graph.edgeSource(j), where);
        List<LogicalPlan> branches = new ArrayList<>(edge.dstKeys().size());
        for (String target : edge.dstKeys()) {
            branches.add(branch(edge, edgeSource, target));
        }
        return branches;
    }

    private static LogicalPlan union(Source source, List<LogicalPlan> branches) {
        return branches.size() == 1 ? branches.getFirst() : new UnionAll(source, branches, List.of());
    }

    private static LogicalPlan branch(EdgeDef edge, LogicalPlan edgeSource, String target) {
        Source source = edge.source();
        LogicalPlan plan = new Eval(
            source,
            edgeSource,
            List.of(
                new Alias(source, GraphMatch.EDGE_SRC, new UnresolvedAttribute(source, edge.srcKey())),
                new Alias(source, GraphMatch.EDGE_DST, new UnresolvedAttribute(source, target)),
                new Alias(source, GraphMatch.EDGE_TYPE, Literal.keyword(source, edge.label())),
                new Alias(source, GraphMatch.EDGE_TARGET, Literal.keyword(source, target))
            )
        );
        // a pointer field with several values links to each of them, as the walk follows it
        plan = expand(source, plan, GraphMatch.EDGE_SRC);
        plan = expand(source, plan, GraphMatch.EDGE_DST);
        plan = new Filter(
            source,
            plan,
            new And(
                source,
                new IsNotNull(source, new UnresolvedAttribute(source, GraphMatch.EDGE_SRC)),
                new IsNotNull(source, new UnresolvedAttribute(source, GraphMatch.EDGE_DST))
            )
        );
        // the ends first; the pointer columns stay with the other columns, as conditions on the edge may name them
        return new Keep(
            source,
            plan,
            List.of(
                new UnresolvedAttribute(source, GraphMatch.EDGE_SRC),
                new UnresolvedAttribute(source, GraphMatch.EDGE_DST),
                new UnresolvedAttribute(source, GraphMatch.EDGE_TYPE),
                new UnresolvedAttribute(source, GraphMatch.EDGE_TARGET),
                new UnresolvedStar(source, null)
            )
        );
    }

    private static LogicalPlan expand(Source source, LogicalPlan child, String name) {
        UnresolvedAttribute column = new UnresolvedAttribute(source, name);
        return new MvExpand(source, child, column, new UnresolvedAttribute(source, name));
    }
}
