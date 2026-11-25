/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.Direction;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.Mode;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphRelation;
import org.junit.Before;

import java.util.List;
import java.util.Locale;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class GraphParserTests extends AbstractStatementParserTests {

    private static final String FRAUD = """
        GRAPH
          NODE account (FROM accounts) KEY account_id
          NODE device (FROM devices | WHERE os != "unknown") KEY device_id
          EDGE used account -> device (FROM transactions) ON user_id -> device_id, backup_device_id TIME @timestamp
        """;

    @Before
    public void requireFeatureFlag() {
        assumeTrue("requires the esql_graph feature flag", EsqlCapabilities.Cap.GRAPH_MATCH.isEnabled());
    }

    public void testGraphDefinition() {
        GraphRelation graph = as(query(FRAUD + "| MATCH FROM account VIA used TO device").children().getFirst(), GraphRelation.class);
        assertThat(graph.nodes().size(), equalTo(2));
        assertThat(graph.nodes().get(0), equalTo(new GraphRelation.NodeDef(graph.nodes().get(0).source(), "account", "account_id")));
        assertThat(graph.nodes().get(1).key(), equalTo("device_id"));
        GraphRelation.EdgeDef edge = graph.edges().getFirst();
        assertThat(edge.label(), equalTo("used"));
        assertThat(edge.srcLabel(), equalTo("account"));
        assertThat(edge.dstLabel(), equalTo("device"));
        assertThat(edge.srcKey(), equalTo("user_id"));
        assertThat(edge.dstKeys(), equalTo(List.of("device_id", "backup_device_id")));
        assertThat(edge.time(), equalTo("@timestamp"));
        // node sources first, then edge sources
        assertThat(as(graph.nodeSource(0), UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("accounts"));
        as(graph.nodeSource(1), Filter.class);
        assertThat(as(graph.edgeSource(0), UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("transactions"));
    }

    public void testPattern() {
        GraphMatch match = match(
            "FROM account AS a WHERE a.risk > 50 VIA used AS t WHERE t.amount > 10 TO device AS d " + "VIA INCOMING used TO account"
        );
        GraphPattern pattern = match.pattern();
        assertThat(pattern.mode(), equalTo(Mode.ANY));
        assertThat(pattern.cost(), nullValue());
        assertThat(pattern.nodes().size(), equalTo(3));
        GraphPattern.NodePattern a = pattern.nodes().get(0);
        assertThat(a.variable(), equalTo("a"));
        assertThat(a.label(), equalTo("account"));
        assertThat(as(a.where().children().getFirst(), UnresolvedAttribute.class).name(), equalTo("a.risk"));
        GraphPattern.NodePattern b = pattern.nodes().get(2);
        assertThat(b.variable(), nullValue());
        assertThat(b.label(), equalTo("account"));
        assertThat(b.where(), nullValue());
        GraphPattern.EdgePattern t = pattern.edges().get(0);
        assertThat(t.variable(), equalTo("t"));
        assertThat(t.direction(), equalTo(Direction.OUT));
        assertThat(t.quantified(), equalTo(false));
        assertThat(pattern.edges().get(1).direction(), equalTo(Direction.IN));
    }

    public void testHops() {
        GraphMatch match = match("SHORTEST FROM account WHERE id == \"x\" VIA BOTH used HOPS(0, 3) WHERE amount > 1 TO account");
        assertThat(match.pattern().mode(), equalTo(Mode.SHORTEST));
        GraphPattern.EdgePattern edge = match.pattern().edges().getFirst();
        assertThat(edge.direction(), equalTo(Direction.BOTH));
        assertThat(edge.quantified(), equalTo(true));
        assertThat(edge.minHops(), equalTo(0));
        assertThat(edge.maxHops(), equalTo(3));
        assertThat(edge.where(), notNullValue());
        assertThat(match("FROM account VIA OUTGOING used TO device").pattern().edges().getFirst().direction(), equalTo(Direction.OUT));
        expectError(FRAUD + "| MATCH FROM a VIA used HOPS(0, 99999999999) TO b", "invalid number of hops [99999999999]");
    }

    public void testModes() {
        String walk = " FROM a VIA used AS hop HOPS(1, 2) TO b";
        assertThat(match("ANY" + walk).pattern().mode(), equalTo(Mode.ANY));
        assertThat(match("SHORTEST" + walk).pattern().mode(), equalTo(Mode.SHORTEST));
        assertThat(match("ALL" + walk).pattern().mode(), equalTo(Mode.ALL));
        assertThat(match("MIN(_hops)" + walk).pattern().mode(), equalTo(Mode.SHORTEST));
        assertThat(match("MIN(_hops)" + walk).pattern().cost(), nullValue());
        for (String cost : List.of("MIN(SUM(hop.ms))", "min(max(hop.ms))", "MAX(MIN(hop.ms))", "MIN(SUM([hop].[ms]))")) {
            GraphPattern pattern = match(cost + walk).pattern();
            assertThat(pattern.mode(), equalTo(cost.toUpperCase(Locale.ROOT).startsWith("MIN") ? Mode.MIN : Mode.MAX));
            assertThat(pattern.cost().variable(), equalTo("hop"));
            assertThat(pattern.cost().field(), equalTo("ms"));
            assertThat(pattern.cost().function().name(), equalTo(cost.toUpperCase(Locale.ROOT).substring(4, 7)));
        }
    }

    /** With any other cost one more link can improve a route, so the best one may go round in circles. */
    public void testUnsupportedCosts() {
        String walk = " FROM a VIA used AS hop HOPS(1, 2) TO b VIA used AS leg TO c";
        for (String cost : List.of(
            "MAX(SUM(hop.ms))",
            "MAX(MAX(hop.ms))",
            "MIN(MIN(hop.ms))",
            "MIN(AVG(hop.ms))",
            "MIN(hop.ms)",
            "MAX(_hops)"
        )) {
            expectError(FRAUD + "| MATCH " + cost + walk, "MIN and MAX compare routes by MIN(SUM(link.field))");
        }
        for (String cost : List.of("MIN(SUM(ms))", "MIN(SUM(leg.ms))", "MIN(SUM(other.ms))")) {
            expectError(FRAUD + "| MATCH " + cost + walk, "the cost of a route is a field of the links of a step with HOPS");
        }
    }

    public void testBy() {
        assertThat(match("FROM a VIA used HOPS(1, 2) TO b BY bucket, region.name").pattern().by(), contains("bucket", "region.name"));
        assertThat(match("FROM a VIA used TO b WHERE x > 1 BY bucket WITH {\"max_rows\": 1}").pattern().by(), contains("bucket"));
    }

    /** The words of MATCH that follow a condition end it, whatever the condition holds. */
    public void testConditionsEndAtTheNextWord() {
        GraphMatch match = match("FROM a WHERE (x > 1 AND (tags == \")\" OR name == \"via to\")) VIA used WHERE t IN (1, 2) TO b WHERE c");
        assertThat(match.pattern().nodes().size(), equalTo(2));
        assertThat(match.pattern().edges().getFirst().where(), notNullValue());
        assertThat(as(match.pattern().nodes().getLast().where(), UnresolvedAttribute.class).name(), equalTo("c"));
        // where a column is expected they name one
        match = match("FROM a WHERE via > 1 AND a.to > 2 AND 3 < to VIA used TO b");
        assertThat(match.pattern().nodes().getFirst().where().references().names(), equalTo(Set.of("via", "a.to", "to")));
    }

    /** The words of MATCH are ordinary names everywhere else. */
    public void testWordsOfMatchAreNamesElsewhere() {
        LogicalPlan plan = query(
            "FROM idx | EVAL via = 1, to = 2, hops = via + to, shortest = 3 | WHERE via > to AND hops > 1 | KEEP via, to, incoming, both"
        );
        as(plan, Project.class);
        plan = query(FRAUD + "| MATCH FROM a WHERE x > 1 VIA used TO b WHERE y > 1 | WHERE via > to | KEEP via, to");
        Filter filter = as(as(plan, Project.class).child(), Filter.class);
        assertThat(filter.condition().references().names(), equalTo(Set.of("via", "to")));
    }

    /** A subquery in a condition is a query of its own, with a walk of its own. */
    public void testWalkInASubqueryOfACondition() {
        GraphMatch match = match(
            "FROM a WHERE id IN (FROM other | MATCH FROM c WHERE x == 1 VIA sent TO d AS e WHERE y == 2 | KEEP e) VIA used TO b WHERE z"
        );
        assertThat(match.pattern().nodes().stream().map(GraphPattern.NodePattern::label).toList(), contains("a", "b"));
        GraphMatch inner = as(as(match.templates().getLast(), Project.class).child(), GraphMatch.class);
        assertThat(inner.pattern().nodes().stream().map(GraphPattern.NodePattern::label).toList(), contains("c", "d"));
    }

    public void testNamesAreUnique() {
        expectError(FRAUD + "| MATCH FROM account AS a VIA used TO device AS a", "[a] already names another part of this MATCH");
    }

    public void testOptions() {
        GraphMatch match = as(query(FRAUD + "| MATCH FROM account VIA used TO device WITH {\"max_rows\": 10}"), GraphMatch.class);
        assertThat(match.options().keyFoldedMap().keySet(), equalTo(Set.of("max_rows")));
    }

    public void testDuplicateLabel() {
        expectError("GRAPH NODE a (FROM x) KEY k EDGE a a -> a (FROM y) ON s -> d | MATCH FROM a VIA a TO a", "duplicate graph label [a]");
    }

    public void testGraphNeedsAnEdge() {
        expectError("GRAPH NODE a (FROM x) KEY k | MATCH FROM a VIA b TO a", "GRAPH requires at least one EDGE");
    }

    public void testEdgeWithoutNodeTypes() {
        LogicalPlan plan = query("GRAPH NODE a (FROM x) KEY k EDGE e (FROM y) ON s -> d | MATCH FROM a VIA e TO a");
        GraphRelation.EdgeDef edge = as(plan.children().getFirst(), GraphRelation.class).edges().getFirst();
        assertThat(edge.srcLabel(), equalTo("a"));
        assertThat(edge.dstLabel(), equalTo("a"));
        expectError("GRAPH NODE a (FROM x) KEY k NODE b (FROM x) KEY k EDGE e (FROM y) ON s -> d", "EDGE e");
    }

    /** The words of GRAPH are only keywords where GRAPH expects them: they can still name a label or a column. */
    public void testGraphWordsAsNames() {
        GraphRelation graph = as(
            query(
                "GRAPH NODE time (FROM x) KEY node EDGE edge time -> time (FROM y) ON node -> time TIME time"
                    + " | MATCH FROM time VIA edge TO time"
            ).children().getFirst(),
            GraphRelation.class
        );
        assertThat(graph.nodes().getFirst().label(), equalTo("time"));
        assertThat(graph.nodes().getFirst().key(), equalTo("node"));
        GraphRelation.EdgeDef edge = graph.edges().getFirst();
        assertThat(edge.label(), equalTo("edge"));
        assertThat(edge.srcKey(), equalTo("node"));
        assertThat(edge.dstKeys(), equalTo(List.of("time")));
        assertThat(edge.time(), equalTo("time"));
    }

    public void testSeveralEdgeTypes() {
        LogicalPlan plan = query(FRAUD + "| MATCH FROM a VIA used, sent AS r WHERE r.amount > 1 TO d VIA INCOMING sent TO b | KEEP a, d");
        GraphMatch match = as(as(plan, Project.class).child(), GraphMatch.class);
        List<GraphPattern.EdgePattern> edges = match.pattern().edges();
        assertThat(edges.get(0).labels(), contains("used", "sent"));
        assertThat(edges.get(0).variable(), equalTo("r"));
        assertThat(edges.get(0).where(), notNullValue());
        assertThat(edges.get(1).labels(), contains("sent"));
    }

    /** {@code MATCH g FROM type ON column}: the rows piped in seed the pattern, the graph is named. */
    public void testPipedMatch() {
        GraphMatch match = as(
            query("FROM alerts | MATCH fraud ALL FROM host ON host.name AS h VIA used HOPS(1, 2) TO device"),
            GraphMatch.class
        );
        assertThat(match.piped(), equalTo(true));
        assertThat(as(match.seed(), UnresolvedAttribute.class).name(), equalTo("host.name"));
        assertThat(as(match.input(), UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("alerts"));
        assertThat(as(match.templates().getFirst(), UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("fraud"));
        assertThat(match.pattern().mode(), equalTo(Mode.ALL));
    }

    public void testPipedMatchNeedsOn() {
        expectError("FROM alerts | MATCH fraud FROM host VIA used TO d", "[fraud] is read as the graph to walk, which needs the column");
        expectError("FROM alerts | MATCH LONGEST FROM host VIA used TO d", "The modes are ANY, SHORTEST, MIN(cost), MAX(cost) and ALL");
        expectError("FROM alerts | MATCH FROM host ON id VIA used TO d", "starts from the rows coming in, so it needs the graph to walk");
    }

    public void testGraphNames() {
        for (String name : List.of("fraud", "entities-graph", "\"fraud\"", "any_graph", "from-here")) {
            GraphMatch match = as(query("ROW x = \"a\" | MATCH " + name + " SHORTEST FROM host ON x VIA e TO d"), GraphMatch.class);
            assertThat(match.pattern().mode(), equalTo(Mode.SHORTEST));
            assertThat(
                as(match.templates().getFirst(), UnresolvedRelation.class).indexPattern().indexPattern(),
                equalTo(name.replace("\"", ""))
            );
            as(match.input(), Row.class);
        }
    }

    /** The graph of a piped {@code MATCH} is inlined as a subquery, as a view is: {@code MATCH g} is {@code MATCH (FROM g)}. */
    public void testPipedMatchOverInlineGraph() {
        GraphMatch match = as(
            query("FROM alerts | MATCH (\n" + FRAUD + ") FROM account ON host.name VIA used TO device AS d WHERE [d].[os] == \"ios\""),
            GraphMatch.class
        );
        assertThat(match.piped(), equalTo(true));
        GraphRelation graph = as(match.templates().getFirst(), GraphRelation.class);
        assertThat(graph.nodes().size(), equalTo(2));
        assertThat(graph.edges().getFirst().label(), equalTo("used"));
        assertThat(as(match.input(), UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("alerts"));
    }

    public void testPipedMatchOverGraphView() {
        GraphMatch match = as(
            query("FROM alerts | MATCH ( /* the view */ FROM fraud) FROM account ON host.name VIA used TO device"),
            GraphMatch.class
        );
        assertThat(as(match.templates().getFirst(), UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("fraud"));
    }

    /** {@code GRAPH} is a source like any other, so it is also a {@code FROM} subquery. */
    public void testGraphAsFromSubquery() {
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        GraphMatch match = as(query("FROM (\n" + FRAUD + ") | MATCH FROM account VIA used TO device"), GraphMatch.class);
        GraphRelation graph = as(match.templates().getFirst(), GraphRelation.class);
        assertThat(graph.nodes().size(), equalTo(2));
    }

    private GraphMatch match(String walk) {
        return as(query(FRAUD + "| MATCH " + walk), GraphMatch.class);
    }
}
