/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchResult;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class PushDownFilterIntoGraphMatchTests extends ESTestCase {

    private final Attribute node = new ReferenceAttribute(EMPTY, "a", KEYWORD);
    private final Attribute site = new ReferenceAttribute(EMPTY, "a.site", KEYWORD);
    private final Attribute links = new ReferenceAttribute(EMPTY, "l.site", KEYWORD);
    private final GraphMatchResult matches = matches(GraphMatchResult.Part.MATCHES);

    public void testFilterIsPushedIntoTheWalk() {
        Expression onNode = equal(node, site);
        GraphMatchResult pushed = as(apply(new Filter(EMPTY, matches, onNode)), GraphMatchResult.class);
        assertThat(pushed.filter(), equalTo(onNode));
        assertThat(pushed.references().isEmpty(), equalTo(true));
        assertThat(pushed.withOutput(List.of(site)).filter(), equalTo(onNode));

        Expression another = equal(site, node);
        pushed = as(apply(new Filter(EMPTY, pushed, another)), GraphMatchResult.class);
        assertThat(pushed.filter(), equalTo(Predicates.combineAnd(List.of(onNode, another))));
    }

    public void testOtherColumnsStayAbove() {
        Filter onLinks = new Filter(EMPTY, matches, equal(links, node));
        assertThat(apply(onLinks), sameInstance(onLinks));

        Expression onNode = equal(node, site);
        Filter kept = as(apply(new Filter(EMPTY, matches, Predicates.combineAnd(List.of(onNode, onLinks.condition())))), Filter.class);
        assertThat(kept.condition(), equalTo(onLinks.condition()));
        assertThat(as(kept.child(), GraphMatchResult.class).filter(), equalTo(onNode));
    }

    /** After a piped {@code MATCH} each condition goes to the side it reads: the rows piped in, or the matches. */
    public void testFilterAfterPipedMatch() {
        Attribute key = new ReferenceAttribute(EMPTY, "key", INTEGER);
        Attribute team = new ReferenceAttribute(EMPTY, "team", KEYWORD);
        Attribute row = new ReferenceAttribute(EMPTY, "row", INTEGER);
        LocalRelation input = new LocalRelation(EMPTY, List.of(key, team), EmptyLocalSupplier.EMPTY);
        GraphMatchResult rows = matches(GraphMatchResult.Part.ROWS);
        HashJoin join = new HashJoin(EMPTY, input, rows, List.of(key), List.of(row), List.of(node, site, links), HashJoin.Kind.ESQL_MATCH);
        Expression onInput = equal(team, team);
        Expression onMatches = equal(node, site);
        Expression onBoth = equal(team, node);
        Expression condition = Predicates.combineAnd(List.of(onInput, onMatches, onBoth));
        Filter kept = as(apply(apply(new Filter(EMPTY, join, condition))), Filter.class);
        assertThat(kept.condition(), equalTo(onBoth));
        HashJoin pushed = as(kept.child(), HashJoin.class);
        assertThat(as(pushed.left(), Filter.class).condition(), equalTo(onInput));
        assertThat(as(pushed.right(), GraphMatchResult.class).filter(), equalTo(onMatches));
    }

    private GraphMatchResult matches(GraphMatchResult.Part part) {
        return new GraphMatchResult(EMPTY, 0, part, List.of(node, site, links), List.of(node, site), null);
    }

    private static Expression equal(Attribute left, Attribute right) {
        return new Equals(EMPTY, left, right);
    }

    private static LogicalPlan apply(LogicalPlan plan) {
        return new PushDownFilterIntoGraphMatch().apply(plan);
    }
}
