/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.fetch.FetchOperator;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.Before;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * {@code MATCH} over flow events spread over several shards, checked against a
 * breadth-first search computed in the test, and checked to push each hop's frontier
 * and time range to Lucene, also through an aggregating edge source.
 */
public class GraphMatchIT extends AbstractEsqlIntegTestCase {

    private static final long DAY_ONE = Instant.parse("2026-09-01T00:00:00Z").toEpochMilli();
    private static final long DAY_TWO = Instant.parse("2026-09-02T00:00:00Z").toEpochMilli();
    private static final String FLOW_GRAPH = "flow_graph";
    private static final String FLOWS = "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination";
    private static final String EDGES = "(FROM flows | STATS flows = COUNT(*), bytes = SUM(bytes) "
        + "BY src = source, dst = destination, day = DATE_TRUNC(1 day, @timestamp))";

    /** day two adjacency, which the time filter keeps */
    private final Map<String, Set<String>> dayTwo = new HashMap<>();
    private int hosts;

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        // a standard request breaker, which the test may lower, rather than a randomly picked noop one
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getDefault(Settings.EMPTY)
            )
            .build();
    }

    @Before
    public void setupFlows() {
        assumeTrue("requires snapshot", EsqlCapabilities.Cap.GRAPH_MATCH.isEnabled());
        client().admin()
            .indices()
            .prepareCreate("flows")
            .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, between(1, 5)))
            .setMapping("@timestamp", "type=date", "source", "type=keyword", "destination", "type=keyword", "bytes", "type=long")
            .get();
        hosts = between(10, 40);
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        int events = between(100, 400);
        for (int i = 0; i < events; i++) {
            String src = host(between(0, hosts - 1));
            String dst = host(between(0, hosts - 1));
            boolean second = randomBoolean();
            long timestamp = (second ? DAY_TWO : DAY_ONE) + between(0, 86_399) * 1000L;
            if (second) {
                dayTwo.computeIfAbsent(src, k -> new HashSet<>()).add(dst);
            }
            bulk.add(
                client().prepareIndex("flows")
                    .setSource("@timestamp", timestamp, "source", src, "destination", dst, "bytes", between(1, 1000))
            );
        }
        assertFalse(bulk.get().hasFailures());
    }

    private static String host(int i) {
        return "h" + i;
    }

    public void testShortestPathsMatchBreadthFirstSearch() {
        String seed = host(between(0, hosts - 1));
        int minHops = between(0, 2);
        int maxHops = between(Math.max(1, minHops), 3);
        Map<String, Integer> expected = bfs(seed, minHops, maxHops);
        String query = "GRAPH EDGE flow host -> host "
            + EDGES
            + " ON src -> dst TIME day"
            + " | MATCH SHORTEST FROM host AS h WHERE h == \""
            + seed
            + "\" VIA flow HOPS("
            + minHops
            + ", "
            + maxHops
            + ") WHERE day >= \"2026-09-02T00:00:00Z\" TO host AS x"
            + " | KEEP x, _hops | SORT x | LIMIT 1000";
        try (EsqlQueryResponse response = run(query)) {
            Map<String, Integer> actual = new LinkedHashMap<>();
            for (List<Object> row : getValuesList(response)) {
                actual.put((String) row.get(0), (Integer) row.get(1));
            }
            assertThat(actual, equalTo(expected));
        }
    }

    public void testHopsPushFrontierAndTimeToLucene() {
        String seed = host(0);
        EsqlQueryRequest request = syncEsqlQueryRequest(
            "GRAPH EDGE flow host -> host "
                + EDGES
                + " ON src -> dst TIME day"
                + " | MATCH FROM host AS h WHERE h == \""
                + seed
                + "\" VIA flow WHERE day >= \"2026-09-02T00:00:00Z\" TO host AS x"
                + " | KEEP x"
        );
        request.profile(true);
        try (EsqlQueryResponse response = run(request)) {
            List<String> queries = luceneQueries(response);
            // the hop runs one Lucene conjunction: the frontier as a terms query and the day bucket as a time
            // range, both pushed below the STATS of the edge source and through its DATE_TRUNC eval
            assertThat(
                queries,
                hasItem(both(containsString("source:(" + seed + ")")).and(containsString("@timestamp:[" + DAY_TWO + " TO")))
            );
            // the seed is a literal key: no query reads the edges outside the window
            assertThat(queries, everyItem(containsString("@timestamp:[" + DAY_TWO + " TO")));
        }
    }

    /**
     * A walk under a small request breaker either completes or fails with a breaker exception, and in both
     * cases releases everything it charged: the key dictionaries, the walk state and the partial matches.
     */
    public void testBreakerTripReleasesTheWalk() {
        String seed = host(between(0, hosts - 1));
        String graph = "GRAPH NODE host (FROM flows) KEY source EDGE flow host -> host (FROM flows) ON source -> destination";
        // every kind of step: a walk, seeds read from a node source, node checks, and named edges carrying their columns
        List<String> queries = List.of(
            graph
                + " | MATCH SHORTEST FROM host AS h WHERE h == \""
                + seed
                + "\" VIA flow HOPS(1, 4) TO host AS x | STATS reached = COUNT(*)",
            graph + " | MATCH FROM host VIA flow AS f TO host VIA flow AS g TO host | STATS c = COUNT(*), b = SUM(f.bytes + g.bytes)",
            graph
                + " | MATCH SHORTEST FROM host WHERE bytes > 10 VIA flow HOPS(0, 2) TO host | STATS c = COUNT(*), p = MAX(MV_COUNT(_path))",
            // the edges output, its hubs counted, and a pattern subquery and an edge of several types read before and in the walk
            graph
                + " EDGE again host -> host (FROM flows) ON source -> destination"
                + " | MATCH FROM host AS h WHERE h IN (FROM flows | WHERE bytes > 900 | KEEP source)"
                + " VIA BOTH flow, again HOPS(1, 3) TO host"
                + " WITH {\"output\": \"edges\", \"max_degree\": 2} | STATS c = COUNT(*), d = SUM(_degree)",
            // piped: the seeds read from the input, and the relations the input is joined to
            "FROM flows | WHERE bytes > 500 | MATCH "
                + FLOW_GRAPH
                + " SHORTEST FROM host ON source VIA flow HOPS(1, 2) TO host AS x | STATS c = COUNT(*), d = COUNT_DISTINCT(x)",
            // the values along the routes, a cost, and a walk per value
            graph
                + " | MATCH MIN(SUM(f.bytes)) FROM host AS h WHERE h == \""
                + seed
                + "\" VIA flow AS f HOPS(1, 4) TO host BY @timestamp, bytes | STATS c = COUNT(*), b = SUM(MV_SUM(f.bytes)), m = SUM(_cost)",
            graph
                + " | MATCH ALL FROM host AS h WHERE h == \""
                + seed
                + "\" VIA flow AS f HOPS(1, 3) TO host | STATS c = COUNT(*), b = SUM(MV_SUM(f.bytes))"
        );
        putView(FLOW_GRAPH, "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination");
        for (int i = 0; i < 6; i++) {
            String query = randomFrom(queries);
            setRequestCircuitBreakerLimit(ByteSizeValue.ofBytes(between(1024, 64 * 1024)));
            try (EsqlQueryResponse response = run(query)) {
                assertThat(getValuesList(response).size(), equalTo(1));
            } catch (Exception e) {
                assertNotNull("expected a breaker trip but got " + e, ExceptionsHelper.unwrap(e, CircuitBreakingException.class));
            } finally {
                setRequestCircuitBreakerLimit(null);
            }
            ensureBlocksReleased();
        }
        deleteView(FLOW_GRAPH);
    }

    /**
     * Piped: each row of the input seeds the walk with its column, and is joined to the matches it starts, which are the
     * shortest paths a breadth-first search from that seed finds. A seed without a match drops its row.
     */
    public void testPipedMatchJoinsEachRowToItsMatches() {
        putView(FLOW_GRAPH, "GRAPH EDGE flow host -> host " + EDGES + " ON src -> dst TIME day");
        try {
            List<String> seeds = randomSubsetOf(between(1, 4), IntStream.range(0, hosts).mapToObj(GraphMatchIT::host).toList());
            int maxHops = between(1, 3);
            Map<String, Map<String, Integer>> expected = new TreeMap<>();
            for (String seed : seeds) {
                Map<String, Integer> reached = bfs(seed, 1, maxHops);
                if (reached.isEmpty() == false) {
                    expected.put(seed, reached);
                }
            }
            String rows = seeds.stream().map(seed -> "\"" + seed + "\"").collect(Collectors.joining(", "));
            String query = "ROW seed = ["
                + rows
                + "] | MV_EXPAND seed | EVAL tag = CONCAT(\"row-\", seed) | MATCH "
                + FLOW_GRAPH
                + " SHORTEST FROM host ON seed VIA flow HOPS(1, "
                + maxHops
                + ") WHERE day >= \"2026-09-02T00:00:00Z\" TO host AS x | KEEP seed, tag, x, _hops | LIMIT 10000";
            try (EsqlQueryResponse response = run(query)) {
                Map<String, Map<String, Integer>> actual = new TreeMap<>();
                for (List<Object> row : getValuesList(response)) {
                    assertThat(row.get(1), equalTo("row-" + row.get(0)));
                    Integer previous = actual.computeIfAbsent((String) row.get(0), k -> new TreeMap<>())
                        .put((String) row.get(2), (Integer) row.get(3));
                    assertNull("one shortest path per pair of endpoints", previous);
                }
                assertThat(actual, equalTo(expected));
            }
        } finally {
            deleteView(FLOW_GRAPH);
        }
    }

    /**
     * A request filter applies to every source of a graph: with a day-two time range the walk only sees the flows of
     * day two.
     */
    public void testRequestFilterAppliesToEveryHop() {
        putView(FLOW_GRAPH, "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination");
        try {
            String seed = host(between(0, hosts - 1));
            int maxHops = between(1, 3);
            EsqlQueryRequest request = syncEsqlQueryRequest(
                "FROM "
                    + FLOW_GRAPH
                    + " | MATCH SHORTEST FROM host AS h WHERE h == \""
                    + seed
                    + "\" VIA flow HOPS(1, "
                    + maxHops
                    + ") TO host AS x"
                    + " | KEEP x, _hops | SORT x | LIMIT 1000"
            );
            request.filter(QueryBuilders.rangeQuery("@timestamp").gte(DAY_TWO));
            try (EsqlQueryResponse response = run(request)) {
                Map<String, Integer> actual = new TreeMap<>();
                for (List<Object> row : getValuesList(response)) {
                    actual.put((String) row.get(0), (Integer) row.get(1));
                }
                assertThat(actual, equalTo(bfs(seed, 1, maxHops)));
            }
        } finally {
            deleteView(FLOW_GRAPH);
        }
    }

    public void testPipedSeedMustHaveTheKeyType() {
        putView(FLOW_GRAPH, "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination");
        try {
            VerificationException e = expectThrows(
                VerificationException.class,
                () -> run("ROW n = 1 | MATCH " + FLOW_GRAPH + " FROM host ON n VIA flow TO host AS x")
            );
            assertThat(e.getMessage(), containsString("the rows seed node [host] with [n] of type [integer], but its keys are [keyword]"));
        } finally {
            deleteView(FLOW_GRAPH);
        }
    }

    public void testPipedMatchNamesAGraph() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("ROW h = \"h0\" | MATCH flows FROM host ON h VIA flow TO host AS b")
        );
        assertThat(e.getMessage(), containsString("MATCH requires a GRAPH source"));
    }

    public void testTimeFilterIsRequired() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host "
                    + EDGES
                    + " ON src -> dst TIME day | MATCH FROM host AS h WHERE h == \"h0\" VIA flow TO host AS x"
            )
        );
        assertThat(e.getMessage(), containsString("declares TIME [day]"));
    }

    public void testHopsBounds() {
        for (String hops : List.of("HOPS(1, 6)", "HOPS(2, 1)", "HOPS(0, 0)")) {
            VerificationException e = expectThrows(
                VerificationException.class,
                () -> run(FLOWS + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow " + hops + " TO host")
            );
            assertThat(e.getMessage(), containsString("HOPS takes a minimum and a maximum of at most 5 hops"));
        }
    }

    public void testASingleStepWithHops() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(FLOWS + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow HOPS(1, 2) TO host VIA flow HOPS(1, 2) TO host AS x")
        );
        assertThat(e.getMessage(), containsString("MATCH supports a single step with HOPS"));
    }

    /** Read as a table, a graph is its edge list: one row per link, as many as its edge source holds pairs of ends. */
    public void testGraphIsItsEdgeList() {
        String graph = "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination";
        try (var resp = run(graph + " | LIMIT 0")) {
            List<String> names = resp.columns().stream().map(ColumnInfoImpl::name).toList();
            assertThat(names.subList(0, 4), equalTo(List.of("_src", "_dst", "_type", "_target")));
            // the pointer columns stay, conditions on the edge may name them
            assertThat(names, hasItem("source"));
            assertThat(names, hasItem("destination"));
            assertThat(names, hasItem("bytes"));
        }
        long expected;
        try (
            var resp = run(
                "FROM flows | MV_EXPAND source | MV_EXPAND destination"
                    + " | WHERE source IS NOT NULL AND destination IS NOT NULL | STATS c = COUNT(*)"
            )
        ) {
            expected = (Long) getValuesList(resp).getFirst().getFirst();
        }
        try (var resp = run(graph + " | STATS c = COUNT(*), types = VALUES(_type), targets = VALUES(_target)")) {
            List<Object> row = getValuesList(resp).getFirst();
            assertThat(row.get(0), equalTo(expected));
            assertThat(row.get(1), equalTo("flow"));
            assertThat(row.get(2), equalTo("destination"));
        }
    }

    /** DESCRIBE lists the declaration when it follows the graph directly, and the edge list after any other command. */
    public void testDescribeGraphOrItsEdgeList() {
        String graph = "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination";
        try (var resp = run(graph + " | DESCRIBE | WHERE graph_role IS NOT NULL")) {
            assertThat(resp.columns().stream().map(ColumnInfoImpl::name).toList(), hasItem("graph_role"));
            assertFalse(getValuesList(resp).isEmpty());
        }
        try (var resp = run(graph + " | WHERE true | DESCRIBE | KEEP name")) {
            List<Object> names = getValuesList(resp).stream().map(List::getFirst).toList();
            assertThat(names.subList(0, 4), equalTo(List.of("_src", "_dst", "_type", "_target")));
        }
    }

    public void testUnknownEdge() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h == \"h0\" VIA nope TO host"
            )
        );
        assertThat(e.getMessage(), containsString("unknown edge type [nope]"));
    }

    /** Every reason a pattern cannot be bound is reported, as for any query the analyzer cannot resolve. */
    public void testEveryBindingFailureIsReported() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h == \"h0\" VIA nope TO host VIA nada TO host"
            )
        );
        assertThat(e.getMessage(), containsString("unknown edge type [nope]"));
        assertThat(e.getMessage(), containsString("unknown edge type [nada]"));
    }

    public void testNodeTypesAreChecked() {
        String graph = "GRAPH EDGE login user -> host (FROM flows) ON source -> destination";
        VerificationException e = expectThrows(VerificationException.class, () -> run(graph + " | MATCH FROM nope VIA login TO host"));
        assertThat(e.getMessage(), containsString("unknown node type [nope], the graph has [host, user]"));
        e = expectThrows(VerificationException.class, () -> run(graph + " | MATCH FROM host VIA login TO host"));
        assertThat(e.getMessage(), containsString("[login] connects [user] to [host], so this step starts from [user] rather than [host]"));
        e = expectThrows(VerificationException.class, () -> run(graph + " | MATCH FROM host VIA INCOMING login TO host"));
        assertThat(e.getMessage(), containsString("so this step lands on [user] rather than [host]"));
        e = expectThrows(VerificationException.class, () -> run(graph + " | MATCH FROM user VIA BOTH login TO host"));
        assertThat(e.getMessage(), containsString("BOTH needs links between nodes of the same type"));
        e = expectThrows(
            VerificationException.class,
            () -> run(graph + " | MATCH FROM user AS u WHERE u == \"h0\" VIA login HOPS(1, 2) TO host")
        );
        assertThat(e.getMessage(), containsString("HOPS needs links between nodes of the same type"));
    }

    public void testByAndCostColumnsAreChecked() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(FLOWS + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow HOPS(1, 2) TO host BY nope")
        );
        assertThat(e.getMessage(), containsString("edge [flow] has no column [nope]"));
        e = expectThrows(
            VerificationException.class,
            () -> run(FLOWS + " | MATCH MIN(SUM(f.nope)) FROM host AS h WHERE h == \"h0\" VIA flow AS f HOPS(1, 2) TO host")
        );
        assertThat(e.getMessage(), containsString("edge [flow] has no column [nope]"));
        e = expectThrows(
            VerificationException.class,
            () -> run(FLOWS + " | MATCH MIN(SUM(f.source)) FROM host AS h WHERE h == \"h0\" VIA flow AS f HOPS(1, 2) TO host")
        );
        assertThat(e.getMessage(), containsString("the cost of a route is an [integer], [long] or [double], but [source] is [keyword]"));
    }

    public void testQuantifiedEdgeNeedsFilteredStart() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination | MATCH FROM host VIA flow HOPS(1, 2) TO host AS x"
            )
        );
        assertThat(e.getMessage(), containsString("a walk with HOPS needs a condition on the node it starts from"));
    }

    /** A subquery inside the pattern is read once, and each of its values starts a walk, as if they were written out. */
    public void testPatternSubquerySeedsTheWalk() {
        putView(FLOW_GRAPH, "GRAPH EDGE flow host -> host " + EDGES + " ON src -> dst TIME day");
        try {
            int threshold = between(1, 1000);
            int maxHops = between(1, 3);
            String subquery = "FROM flows | WHERE bytes >= " + threshold + " | KEEP source";
            Map<String, Map<String, Integer>> expected = new TreeMap<>();
            try (EsqlQueryResponse response = run(subquery + " | STATS BY source | LIMIT 10000")) {
                for (List<Object> row : getValuesList(response)) {
                    Map<String, Integer> reached = bfs((String) row.get(0), 1, maxHops);
                    if (reached.isEmpty() == false) {
                        expected.put((String) row.get(0), reached);
                    }
                }
            }
            String query = "FROM "
                + FLOW_GRAPH
                + " | MATCH SHORTEST FROM host AS h WHERE h IN ("
                + subquery
                + ") VIA flow HOPS(1, "
                + maxHops
                + ") WHERE day >= \"2026-09-02T00:00:00Z\" TO host AS x | KEEP h, x, _hops | LIMIT 10000";
            try (EsqlQueryResponse response = run(query)) {
                Map<String, Map<String, Integer>> actual = new TreeMap<>();
                for (List<Object> row : getValuesList(response)) {
                    actual.computeIfAbsent((String) row.get(0), k -> new TreeMap<>()).put((String) row.get(1), (Integer) row.get(2));
                }
                assertThat(actual, equalTo(expected));
            }
        } finally {
            deleteView(FLOW_GRAPH);
        }
    }

    public void testPatternSubqueryReturnsOneColumn() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h IN (FROM flows | KEEP source, destination) VIA flow TO host"
            )
        );
        assertThat(e.getMessage(), containsString("an IN subquery must return a single column, found [2]"));
    }

    public void testPatternSubqueryHasTheValueType() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h IN (FROM flows | KEEP bytes) VIA flow TO host"
            )
        );
        assertThat(e.getMessage(), containsString("the subquery returns [bytes] of type [long], but [h] is [keyword]"));
    }

    /** An edge of several types reads each of them: over two types with the same edges, it finds what one finds. */
    public void testSeveralEdgeTypesFromLiteralStart() {
        String seed = host(between(0, hosts - 1));
        String graph = "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
            + " EDGE again host -> host (FROM flows) ON source -> destination | MATCH ";
        String walk = "FROM host AS h WHERE h == \"" + seed + "\" VIA %s TO host AS x | STATS BY x | SORT x | LIMIT 1000";
        try (
            EsqlQueryResponse one = run(graph + String.format(Locale.ROOT, walk, "flow"));
            EsqlQueryResponse both = run(graph + String.format(Locale.ROOT, walk, "flow, again"))
        ) {
            assertThat(getValuesList(both), equalTo(getValuesList(one)));
        }
    }

    public void testEdgeTypesConnectTheSameNodes() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " EDGE logged user -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow, logged TO host"
            )
        );
        assertThat(e.getMessage(), containsString("the types of a step must connect the same node types"));
    }

    /** Without a node source, a node's keys are spread over the sources of the edge's types: only literal start keys need none. */
    public void testSeveralEdgeTypesNeedANodeSourceToFilter() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " EDGE again host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h LIKE \"h1*\" VIA flow, again TO host"
            )
        );
        assertThat(e.getMessage(), containsString("node [host] next to an edge of several types needs a NODE source to be filtered"));
    }

    /** The edges output is every edge among the nodes the walk reached, each once, as stored. */
    public void testEdgesOutputIsTheEdgesAmongReachedNodes() {
        putView(FLOW_GRAPH, "GRAPH EDGE flow host -> host " + EDGES + " ON src -> dst TIME day");
        try {
            String seed = host(between(0, hosts - 1));
            int maxHops = between(1, 3);
            Set<String> reached = new HashSet<>(bfs(seed, 1, maxHops).keySet());
            reached.add(seed);
            Set<List<String>> expected = new HashSet<>();
            for (String from : reached) {
                for (String to : dayTwo.getOrDefault(from, Set.of())) {
                    if (reached.contains(to)) {
                        expected.add(List.of(from, to));
                    }
                }
            }
            String query = "FROM "
                + FLOW_GRAPH
                + " | MATCH FROM host AS h WHERE h == \""
                + seed
                + "\" VIA flow HOPS(1, "
                + maxHops
                + ") WHERE day >= \"2026-09-02T00:00:00Z\" TO host WITH {\"output\": \"edges\"} | KEEP _src, _dst | LIMIT 10000";
            try (EsqlQueryResponse response = run(query)) {
                List<List<Object>> rows = getValuesList(response);
                Set<List<String>> actual = new HashSet<>();
                for (List<Object> row : rows) {
                    actual.add(List.of((String) row.get(0), (String) row.get(1)));
                }
                assertThat("each edge once", actual.size(), equalTo(rows.size()));
                assertThat(actual, equalTo(expected));
            }
        } finally {
            deleteView(FLOW_GRAPH);
        }
    }

    /** A start node with more neighbours than max_degree is a hub: a row of its own, with all of its neighbours counted. */
    public void testEdgesOutputCountsTheEdgesOfAHub() {
        putView(FLOW_GRAPH, "GRAPH EDGE flow host -> host " + EDGES + " ON src -> dst TIME day");
        try {
            String seed = dayTwo.entrySet()
                .stream()
                .max((a, b) -> Integer.compare(a.getValue().size(), b.getValue().size()))
                .get()
                .getKey();
            int degree = dayTwo.get(seed).size();
            assumeTrue("the busiest host has more than one neighbour", degree > 1);
            String query = "FROM "
                + FLOW_GRAPH
                + " | MATCH FROM host AS h WHERE h == \""
                + seed
                + "\" VIA flow HOPS(1, 2) WHERE day >= \"2026-09-02T00:00:00Z\" TO host WITH {\"output\": \"edges\", \"max_degree\": "
                + (degree - 1)
                + "} | WHERE _degree IS NOT NULL AND _hops == 0 | KEEP _src, _dst, _hops, _degree";
            try (EsqlQueryResponse response = run(query)) {
                assertThat(getValuesList(response), equalTo(List.of(Arrays.asList(seed, null, 0, (long) degree))));
            }
        } finally {
            deleteView(FLOW_GRAPH);
        }
    }

    public void testEdgesOutputWalksOneQuantifiedEdge() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow TO host VIA flow TO host WITH {\"output\": \"edges\"}"
            )
        );
        assertThat(e.getMessage(), containsString("[\"output\": \"edges\"] walks a single step with HOPS"));
        e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow HOPS(1, 2) TO host WITH {\"output\": \"rows\"}"
            )
        );
        assertThat(e.getMessage(), containsString("MATCH option [output] must be [paths] or [edges]"));
    }

    /** A WHERE reads its own part and the named ones before it: any other qualifier is an error. */
    public void testInlineQualifierIsAVariable() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow AS f WHERE [g].[bytes] > 1 TO host"
            )
        );
        assertThat(e.getMessage(), containsString("[g] is not the name of this part"));
    }

    /**
     * A condition naming the elements before its own gives the rows the same condition gives after {@code MATCH}, on a
     * walk that reaches no cap: it only drops the matches earlier.
     */
    public void testConditionAcrossElementsFiltersLikeAWhereAfterMatch() {
        String seed = host(between(0, hosts - 1));
        String graph = "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination | MATCH FROM host AS h WHERE h == \""
            + seed
            + "\"";
        String keep = " | KEEP x, y, e.bytes, f.bytes | SORT x, y, e.bytes, f.bytes | LIMIT 10000";
        String inPattern = graph
            + " VIA flow AS e TO host AS x VIA flow AS f WHERE f.bytes > e.bytes TO host AS y WHERE y != h AND y != x"
            + keep;
        String after = graph
            + " VIA flow AS e TO host AS x VIA flow AS f TO host AS y | WHERE f.bytes > e.bytes AND y != h AND y != x"
            + keep;
        List<List<Object>> expected = rows(after, between(1, 10_000));
        assertThat(rows(inPattern, between(1, 10_000)), equalTo(expected));
    }

    public void testConditionNamesOnlyEarlierElements() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h != x VIA flow TO host AS x"
            )
        );
        assertThat(e.getMessage(), containsString("[x] comes after this part, a condition can only name the parts before it"));
    }

    public void testConditionAcrossElementsNamesItsElement() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow AS e TO host VIA flow WHERE bytes > e.bytes TO host"
            )
        );
        assertThat(e.getMessage(), containsString("name this part with AS to compare its [bytes] with another one"));
    }

    public void testQuantifiedEdgeConditionNamesNoOtherElement() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH NODE host (FROM flows | STATS BY source) KEY source EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH SHORTEST FROM host AS h WHERE h == \"h0\" VIA flow HOPS(1, 3) WHERE destination != h TO host"
            )
        );
        assertThat(
            e.getMessage(),
            containsString("the links of a step with HOPS cannot be compared with another part, filter after MATCH")
        );
    }

    public void testEdgeHasNoKeyToCompare() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(
                "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination"
                    + " | MATCH FROM host AS h WHERE h == \"h0\" VIA flow AS e TO host AS x WHERE x != e"
            )
        );
        assertThat(e.getMessage(), containsString("edge [e] has no key, compare one of its columns, e.g. [e.field]"));
    }

    /** Each MATCH of a query walks its own graph, like each view read by a FROM reads its own source. */
    public void testEveryMatchWalks() {
        String graph = "GRAPH EDGE flow host -> host (FROM flows) ON source -> destination";
        List<String> views = List.of("match_one", "match_two");
        long expected = 0;
        for (int i = 0; i < views.size(); i++) {
            String match = graph + " | MATCH FROM host AS h WHERE h == \"" + host(i) + "\" VIA flow TO host AS x";
            try (EsqlQueryResponse response = run(match + " | STATS c = COUNT(*)")) {
                expected += (Long) getValuesList(response).getFirst().getFirst();
            }
            assertAcked(
                client().execute(
                    PutViewAction.INSTANCE,
                    new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View(views.get(i), match))
                )
            );
        }
        try (EsqlQueryResponse response = run("FROM match_one, match_two | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response).getFirst().getFirst(), equalTo(expected));
        } finally {
            assertAcked(
                client().execute(
                    DeleteViewAction.INSTANCE,
                    new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, views.toArray(String[]::new))
                )
            );
        }
    }

    /** The frontier read in batches of a few keys reaches the nodes a breadth-first search does. */
    public void testBatchedWalkMatchesBreadthFirstSearch() {
        String seed = host(between(0, hosts - 1));
        int maxHops = between(1, 3);
        Map<String, Integer> expected = bfs(seed, 1, maxHops);
        String query = "GRAPH EDGE flow host -> host "
            + EDGES
            + " ON src -> dst TIME day"
            + " | MATCH SHORTEST FROM host AS h WHERE h == \""
            + seed
            + "\" VIA flow HOPS(1, "
            + maxHops
            + ") WHERE day >= \"2026-09-02T00:00:00Z\" TO host AS x"
            + " | KEEP x, _hops | SORT x | LIMIT 1000";
        Map<String, Integer> actual = new LinkedHashMap<>();
        for (List<Object> row : rows(query, between(1, 3))) {
            actual.put((String) row.get(0), (Integer) row.get(1));
        }
        assertThat(actual, equalTo(expected));
    }

    /**
     * Each kind of step gives the same rows whatever the number of keys one of its queries joins with: hops, named edges,
     * node checks, and the edges output.
     */
    public void testBatchSizeDoesNotChangeTheAnswer() {
        String seed = host(between(0, hosts - 1));
        String graph = "GRAPH NODE host (FROM flows) KEY source EDGE flow host -> host (FROM flows) ON source -> destination";
        List<String> queries = List.of(
            graph
                + " | MATCH SHORTEST FROM host AS h WHERE h == \""
                + seed
                + "\" VIA flow HOPS(1, 3) TO host AS x | KEEP x, _hops | SORT x | LIMIT 1000",
            graph
                + " | MATCH FROM host AS h WHERE h == \""
                + seed
                + "\" VIA flow AS f TO host AS x VIA flow AS g TO host"
                + " | STATS c = COUNT(*), b = SUM(f.bytes + g.bytes) BY x | SORT x | LIMIT 1000",
            graph
                + " | MATCH FROM host AS h WHERE h == \""
                + seed
                + "\" VIA BOTH flow HOPS(1, 2) TO host WITH {\"output\": \"edges\"}"
                + " | KEEP _src, _dst, _hops, _degree | SORT _src, _dst | LIMIT 1000"
        );
        for (String query : queries) {
            assertThat(query, rows(query, between(1, 3)), equalTo(rows(query, 10_000)));
        }
    }

    /**
     * An edge read backwards through several target columns: a row whose columns hold keys of two batches is read by both
     * queries, and each keeps only its own keys, so every edge is matched once.
     */
    public void testEdgeOverSeveralColumnsIsReadOnceAcrossBatches() {
        client().admin()
            .indices()
            .prepareCreate("links")
            .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, between(1, 3)))
            .setMapping("src", "type=keyword", "a", "type=keyword", "b", "type=keyword")
            .get();
        Set<String> frontier = Set.of(host(0), host(1), host(2));
        int expected = 0;
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < between(20, 60); i++) {
            String a = host(between(0, 5));
            String b = host(between(0, 5));
            // a named edge is one per column its far end was read from
            expected += (frontier.contains(a) ? 1 : 0) + (frontier.contains(b) ? 1 : 0);
            bulk.add(client().prepareIndex("links").setSource("src", host(between(0, 5)), "a", a, "b", b));
        }
        assertFalse(bulk.get().hasFailures());
        // a node read through several columns is filtered on its own source, which holds every host
        client().admin().indices().prepareCreate("nodes").setMapping("k", "type=keyword").get();
        BulkRequestBuilder nodes = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i <= 5; i++) {
            nodes.add(client().prepareIndex("nodes").setSource("k", host(i)));
        }
        assertFalse(nodes.get().hasFailures());
        String query = "GRAPH NODE host (FROM nodes) KEY k EDGE link host -> host (FROM links) ON src -> a, b"
            + " | MATCH FROM host AS x WHERE x IN (\"h0\", \"h1\", \"h2\") VIA INCOMING link AS l TO host | STATS c = COUNT(*)";
        assertThat(rows(query, 1), equalTo(List.of(List.of((long) expected))));
        assertThat(rows(query, 10_000), equalTo(List.of(List.of((long) expected))));
    }

    /** The rows a hop may read are capped over all its batches: a walk that is not truncated is the full answer. */
    public void testRowCapSpansTheBatches() {
        String seed = host(between(0, hosts - 1));
        int maxRows = between(1, 5);
        Map<String, Integer> expected = bfs(seed, 1, 2);
        String query = "GRAPH EDGE flow host -> host "
            + EDGES
            + " ON src -> dst TIME day"
            + " | MATCH SHORTEST FROM host AS h WHERE h == \""
            + seed
            + "\" VIA flow HOPS(1, 2) WHERE day >= \"2026-09-02T00:00:00Z\" TO host AS x WITH {\"max_rows\": "
            + maxRows
            + "}"
            + " | KEEP x, _hops, _truncated | SORT x | LIMIT 1000";
        List<List<Object>> rows = rows(query, 1);
        assertThat(rows.size() <= maxRows, equalTo(true));
        boolean truncated = rows.isEmpty() == false && (Boolean) rows.getFirst().get(2);
        if (truncated == false) {
            Map<String, Integer> actual = new LinkedHashMap<>();
            for (List<Object> row : rows) {
                actual.put((String) row.get(0), (Integer) row.get(1));
            }
            assertThat(actual, equalTo(expected));
        }
    }

    /** A link of the random graph the routes are checked on. */
    private record Link(String src, String dst, int cost, int slot) {}

    private record Route(List<String> nodes, List<Integer> costs, int slot) {
        Route with(Link link) {
            List<String> longer = new ArrayList<>(nodes);
            longer.add(link.dst);
            List<Integer> more = new ArrayList<>(costs);
            more.add(link.cost);
            return new Route(longer, more, link.slot);
        }

        String end() {
            return nodes.getLast();
        }

        int hops() {
            return costs.size();
        }
    }

    /** Every route of up to {@code maxHops} links, all in one slot when {@code bySlot}. */
    private static List<Route> routes(List<Link> links, String seed, int minHops, int maxHops, boolean bySlot) {
        List<Route> all = new ArrayList<>();
        List<Route> last = List.of(new Route(List.of(seed), List.of(), -1));
        for (int d = 0; d <= maxHops; d++) {
            if (d >= minHops) {
                all.addAll(last);
            }
            List<Route> next = new ArrayList<>();
            for (Route route : last) {
                for (Link link : links) {
                    if (link.src.equals(route.end()) && (bySlot == false || route.slot == -1 || route.slot == link.slot)) {
                        next.add(route.with(link));
                    }
                }
            }
            last = next;
        }
        return all;
    }

    private List<Link> indexLinks() {
        client().admin()
            .indices()
            .prepareCreate("costs")
            .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, between(1, 3)))
            .setMapping(
                "src",
                "type=keyword",
                "dst",
                "type=keyword",
                "cost",
                "type=integer",
                "ratio",
                "type=double",
                "slot",
                "type=integer"
            )
            .get();
        List<Link> links = new ArrayList<>();
        int nodes = between(4, 8);
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        int count = between(10, 30);
        for (int i = 0; i < count; i++) {
            Link link = new Link(host(between(0, nodes - 1)), host(between(0, nodes - 1)), between(0, 20), between(0, 2));
            links.add(link);
            bulk.add(
                client().prepareIndex("costs")
                    .setSource("src", link.src, "dst", link.dst, "cost", link.cost, "ratio", link.cost / 2.0, "slot", link.slot)
            );
        }
        assertFalse(bulk.get().hasFailures());
        return links;
    }

    /** {@code MIN} and {@code MAX} return the best of all the routes between two nodes, per slot with {@code BY}. */
    public void testBestRouteIsTheBestOfAllRoutes() {
        List<Link> links = indexLinks();
        int minHops = between(0, 3);
        int maxHops = between(Math.max(1, minHops), 4);
        boolean bySlot = randomBoolean();
        boolean whole = randomBoolean();
        record Mode(String text, ToLongFunction<List<Integer>> cost, boolean lowest) {}
        Mode mode = randomFrom(
            new Mode("MIN(SUM(l.%s))", costs -> costs.stream().mapToLong(c -> c).sum(), true),
            new Mode("MIN(MAX(l.%s))", costs -> costs.stream().mapToLong(c -> c).max().orElse(-1), true),
            new Mode("MAX(MIN(l.%s))", costs -> costs.stream().mapToLong(c -> c).min().orElse(-1), false)
        );
        Map<String, Double> expected = new TreeMap<>();
        for (Route route : routes(links, "h0", minHops, maxHops, bySlot)) {
            // the routes of no link are the start itself, which a walk of at most one minimum hop does not come back to
            if (minHops <= 1 && route.hops() > 0 && route.end().equals("h0")) {
                continue;
            }
            double cost = mode.cost.applyAsLong(route.costs) / (whole ? 1.0 : 2.0);
            String key = route.end() + "/" + (bySlot ? route.slot : "");
            expected.merge(key, cost, mode.lowest ? Math::min : Math::max);
        }
        String query = "GRAPH EDGE link host -> host (FROM costs) ON src -> dst | MATCH "
            + String.format(Locale.ROOT, mode.text, whole ? "cost" : "ratio")
            + " FROM host AS h WHERE h == \"h0\" VIA link AS l HOPS("
            + minHops
            + ", "
            + maxHops
            + ") TO host AS x"
            + (bySlot ? " BY slot" : " | EVAL slot = 0")
            + " | KEEP x, slot, _cost, _hops, _path, l.cost | LIMIT 10000";
        Map<String, Double> actual = new TreeMap<>();
        for (List<Object> row : rows(query, between(1, 10))) {
            int hops = (Integer) row.get(3);
            List<?> path = row.get(4) instanceof List<?> list ? list : List.of(row.get(4));
            List<Integer> costs = row.get(5) == null ? List.of()
                : row.get(5) instanceof List<?> list ? list.stream().map(c -> (Integer) c).toList()
                : List.of((Integer) row.get(5));
            assertThat(query, path.size(), equalTo(hops + 1));
            assertThat(query, costs.size(), equalTo(hops));
            assertThat(path.getLast(), equalTo(row.get(0)));
            double cost = row.get(2) == null ? -1 / (whole ? 1.0 : 2.0) : ((Number) row.get(2)).doubleValue();
            assertThat(query, cost, equalTo(mode.cost.applyAsLong(costs) / (whole ? 1.0 : 2.0)));
            for (int i = 0; i < hops; i++) {
                String from = (String) path.get(i);
                String to = (String) path.get(i + 1);
                int linkCost = costs.get(i);
                Object slot = row.get(1);
                assertTrue(
                    query,
                    links.stream()
                        .anyMatch(
                            l -> l.src.equals(from) && l.dst.equals(to) && l.cost == linkCost && (bySlot == false || slot.equals(l.slot))
                        )
                );
            }
            String key = row.get(0) + "/" + (bySlot ? (row.get(1) == null ? -1 : row.get(1)) : "");
            assertNull(query, actual.put(key, cost));
        }
        assertThat(query, actual, equalTo(expected));
    }

    /** {@code ALL} returns every route, with the links of a named step counted one by one and the others as one. */
    public void testAllReturnsEveryRoute() {
        List<Link> links = indexLinks();
        int minHops = between(0, 2);
        int maxHops = between(Math.max(1, minHops), 3);
        String query = "GRAPH EDGE link host -> host (FROM costs) ON src -> dst | MATCH ALL FROM host AS h WHERE h == \"h0\" VIA link%s"
            + " HOPS("
            + minHops
            + ", "
            + maxHops
            + ") TO host AS x%s | STATS c = COUNT(*)";
        assumeTrue("not cut at max_nodes", routes(links, "h0", 0, maxHops, false).size() < 50_000);
        assertThat(
            rows(String.format(Locale.ROOT, query, " AS l", ""), between(1, 10)),
            equalTo(List.of(List.of((long) routes(links, "h0", minHops, maxHops, false).size())))
        );
        assertThat(
            rows(String.format(Locale.ROOT, query, " AS l", " BY slot"), between(1, 10)),
            equalTo(List.of(List.of((long) routes(links, "h0", minHops, maxHops, true).size())))
        );
        List<Link> pairs = links.stream().map(l -> new Link(l.src, l.dst, 0, 0)).distinct().toList();
        assertThat(
            rows(String.format(Locale.ROOT, query, "", ""), between(1, 10)),
            equalTo(List.of(List.of((long) routes(pairs, "h0", minHops, maxHops, false).size())))
        );
    }

    /** With {@code BY}, each value gives the routes the walk finds on its links alone, also through fixed steps. */
    public void testByWalksEachValueApart() {
        indexLinks();
        String graph = "GRAPH EDGE link host -> host (FROM costs%s) ON src -> dst | MATCH %s";
        for (String walk : List.of(
            "SHORTEST FROM host AS h WHERE h == \"h0\" VIA link HOPS(1, 3) TO host AS x",
            "FROM host AS h WHERE h == \"h0\" VIA link TO host AS y VIA link TO host AS x",
            "SHORTEST FROM host AS h WHERE h == \"h0\" VIA link TO host AS y VIA BOTH link HOPS(0, 2) TO host AS x",
            "FROM host AS y VIA link TO host AS x WHERE x == \"h1\""
        )) {
            List<List<Object>> expected = new ArrayList<>();
            for (int slot = 0; slot < 3; slot++) {
                for (List<Object> row : rows(
                    String.format(Locale.ROOT, graph, " | WHERE slot == " + slot, walk) + " | KEEP x, _hops | SORT x, _hops | LIMIT 10000",
                    10
                )) {
                    expected.add(List.of(slot, row.get(0), row.get(1)));
                }
            }
            String query = String.format(Locale.ROOT, graph, "", walk)
                + " BY slot | KEEP slot, x, _hops | SORT slot, x, _hops | LIMIT 10000";
            assertThat(query, rows(query, between(1, 10)), equalTo(expected));
        }
    }

    /**
     * The fields read at the end from the documents of the matches are the ones the walk would have read, for every kind of step,
     * and each match fetches a document it shares with others once.
     */
    public void testLateFieldsAreTheFieldsOfTheWalk() {
        String graph = indexDevices();
        String start = "FROM device AS a WHERE a.name IN (\"h0\", \"h1\", \"h2\") ";
        for (String walk : List.of(
            start
                + "VIA wired AS l TO device AS b VIA BOTH wireless AS m TO device AS c"
                + " | KEEP a.note, a.site, l.speed, l.note, b.site, m.seen, m.speed, c.note, c.site",
            start + "VIA wired, wireless AS l TO device AS b WHERE b.site == \"s1\" | KEEP a.name, l._type, l.note, l.speed, b.note",
            "SHORTEST "
                + start
                + "VIA wired, wireless AS l HOPS(0, 3) TO device AS b | KEEP a.note, l.note, l.seen, l.speed, b.note, _path",
            "ALL " + start + "VIA BOTH wired AS l HOPS(1, 2) TO device AS b | KEEP a.note, l.seen, l.speed, b.site",
            "MIN(SUM(l.speed)) " + start + "VIA wired, wireless AS l HOPS(1, 3) TO device AS b | KEEP l.speed, l.note, b.note, _cost",
            start + "VIA wired AS l TO device AS b WHERE b.note != a.note | KEEP a.note, b.note, l.seen"
        )) {
            String query = graph + walk + " | LIMIT 10000";
            List<List<Object>> late;
            try (EsqlQueryResponse response = run(lateFields(query, true))) {
                late = getValuesList(response);
                if (late.isEmpty() == false) {
                    assertThat(
                        query,
                        response.profile()
                            .drivers()
                            .stream()
                            .flatMap(d -> d.operators().stream())
                            .filter(o -> o.status() instanceof FetchOperator.Status)
                            .count(),
                        greaterThan(0L)
                    );
                }
            }
            try (EsqlQueryResponse response = run(lateFields(query, false))) {
                assertThat(query, sorted(late), equalTo(sorted(getValuesList(response))));
            }
        }
    }

    /** Devices and their wired and wireless links, and the graph over them up to its {@code MATCH}. */
    private String indexDevices() {
        for (String index : List.of("devices", "wired", "wireless")) {
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, between(1, 5)))
                .setMapping(
                    "name",
                    "type=keyword",
                    "from",
                    "type=keyword",
                    "to",
                    "type=keyword",
                    "site",
                    "type=keyword",
                    "note",
                    "type=text",
                    "speed",
                    "type=long",
                    "seen",
                    "type=date"
                )
                .get();
        }
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        int devices = between(5, 15);
        for (int i = 0; i < devices; i++) {
            Map<String, Object> device = new HashMap<>();
            device.put("name", host(i));
            device.put("site", randomBoolean() ? "s" + between(0, 3) : List.of("s1", "s2"));
            device.put("note", "device number " + i);
            bulk.add(client().prepareIndex("devices").setSource(device));
            for (int to : randomSubsetOf(between(1, 4), IntStream.range(0, devices).boxed().toList())) {
                Map<String, Object> link = new HashMap<>();
                link.put("from", host(i));
                link.put("to", host(to));
                link.put("note", "link to " + to);
                link.put("seen", DAY_ONE + between(0, 86_399) * 1000L);
                if (rarely() == false) {
                    link.put("speed", between(1, 100));
                }
                bulk.add(client().prepareIndex(randomFrom("wired", "wireless")).setSource(link));
            }
        }
        assertFalse(bulk.get().hasFailures());
        return "GRAPH NODE device (FROM devices) KEY name EDGE wired device -> device (FROM wired) ON from -> to"
            + " EDGE wireless device -> device (FROM wireless) ON from -> to | MATCH ";
    }

    /** A {@code WHERE} after the {@code MATCH} keeps the rows it keeps when a {@code LIMIT} stops it from reaching the walk. */
    public void testFilterAfterMatchFiltersTheWalk() {
        String graph = indexDevices();
        // a device with two names is two nodes, each with both names in its source
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        bulk.add(client().prepareIndex("devices").setSource("name", List.of("m0", "m1"), "site", "s1", "note", "two names"));
        bulk.add(client().prepareIndex("wired").setSource("from", "m0", "to", "h0", "speed", 5, "note", "from m0"));
        bulk.add(client().prepareIndex("wired").setSource("from", "h0", "to", List.of("m1", "m0"), "speed", 7, "note", "to both"));
        assertFalse(bulk.get().hasFailures());
        String start = "FROM device AS a WHERE a.name IN (\"h0\", \"h1\", \"h2\", \"m0\") ";
        String links = "GRAPH EDGE wired device -> device (FROM wired) ON from -> to | MATCH ";
        record Walk(String match, List<String> columns, List<String> conditions) {}
        for (Walk walk : List.of(
            new Walk(
                graph + "FROM device AS a VIA wired AS l TO device AS b VIA BOTH wireless AS m TO device AS c",
                List.of("a", "a.site", "l.speed", "b", "b.note", "m._target", "c", "c.site", "_path"),
                List.of(
                    "a == \"h0\"",
                    "a == \"m0\"",
                    "a.name == \"h1\"",
                    "b IN (\"h0\", \"m1\")",
                    "c > \"h2\"",
                    "a.site == \"s1\"",
                    "MV_COUNT(b.site) == 1",
                    "l.speed > 20",
                    "l.speed IS NULL",
                    "c.note LIKE \"*1*\"",
                    "a != c",
                    "l.speed < m.speed",
                    "MV_CONTAINS(_path, \"h1\")",
                    "(a == \"h0\" OR b == \"h1\")",
                    "a.site == \"s1\" AND l.speed > 5 AND b != c AND _truncated == false"
                )
            ),
            new Walk(
                graph + start + "VIA wired, wireless AS l TO device AS b",
                List.of("a", "l._type", "l._target", "l.speed", "b"),
                List.of("l._type == \"wired\"", "l._type == \"other\"", "l._target == \"to\" AND l.speed >= 7", "b == \"m1\"")
            ),
            new Walk(
                graph + "SHORTEST " + start + "VIA wired, wireless AS l HOPS(0, 3) TO device AS b",
                List.of("a", "b", "b.site", "_hops"),
                List.of("a == \"h1\"", "b.site == \"s2\"", "b == \"m0\"", "_hops == 2", "_hops < 2 AND a != b", "MV_COUNT(l._type) == 2")
            ),
            new Walk(
                graph + "MIN(SUM(l.speed)) " + start + "VIA wired AS l HOPS(1, 3) TO device AS b",
                List.of("a", "b", "_cost"),
                List.of("_cost < 60", "b.site == \"s1\" AND _cost > 10")
            ),
            new Walk(
                links + "SHORTEST FROM device AS a WHERE a == \"h0\" VIA wired HOPS(" + between(0, 1) + ", 3) TO device AS b BY speed",
                List.of("a", "b", "speed", "_hops"),
                List.of("speed > 30", "speed IS NULL", "speed < 50 AND b != \"h0\"", "speed > 20 OR _hops == 1")
            ),
            new Walk(
                links + "FROM device AS a VIA " + randomFrom("", "INCOMING ", "BOTH ") + "wired AS l TO device AS b",
                List.of("a", "b", "l.speed"),
                List.of(
                    "a == \"h0\"",
                    "a IN (\"h1\", \"m0\", \"h1\")",
                    "a == \"h0\" AND a == \"h1\"",
                    "a == \"none\"",
                    "a > \"h2\" AND b == \"h1\"",
                    "l.speed > 50"
                )
            )
        )) {
            String columns = String.join(", ", walk.columns);
            for (String condition : walk.conditions) {
                String query = walk.match + "%s | WHERE " + condition + " | KEEP " + columns + " | LIMIT 10000";
                assertThat(
                    query,
                    sorted(rows(String.format(Locale.ROOT, query, ""), between(1, 10))),
                    equalTo(sorted(rows(String.format(Locale.ROOT, query, " | LIMIT 10000"), 10)))
                );
            }
        }
        // after a piped MATCH, on the rows piped in and on the matches
        for (String condition : List.of(
            "site == \"s1\"",
            "name == \"h0\"",
            "b.site == \"s1\"",
            "site == \"s1\" AND l.speed > 5 AND b != name"
        )) {
            String query = "FROM devices | WHERE name != \"m0\" | KEEP name, site | MATCH ("
                + graph.substring(0, graph.lastIndexOf(" | MATCH"))
                + ") FROM device ON name VIA wired AS l TO device AS b%s | WHERE "
                + condition
                + " | KEEP name, site, l.speed, b | LIMIT 10000";
            assertThat(
                query,
                sorted(rows(String.format(Locale.ROOT, query, ""), between(1, 10))),
                equalTo(sorted(rows(String.format(Locale.ROOT, query, " | LIMIT 10000"), 10)))
            );
        }
    }

    /** The conditions of a {@code WHERE} after the {@code MATCH} reach Lucene in the hop, and start the walk. */
    public void testFilterAfterMatchIsPushedToLucene() {
        String query = "GRAPH EDGE flow host -> host "
            + EDGES
            + " ON src -> dst | MATCH FROM host AS h VIA flow AS f TO host AS x"
            + " | EVAL start = h | WHERE start == \"h0\" AND f.day >= \"2026-09-02T00:00:00Z\" | KEEP x";
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.profile(true);
        try (EsqlQueryResponse response = run(request)) {
            List<String> queries = luceneQueries(response);
            assertThat(queries, not(empty()));
            assertThat(queries, everyItem(both(containsString("source:(h0)")).and(containsString("@timestamp:[" + DAY_TWO + " TO"))));
        }
    }

    private static List<String> luceneQueries(EsqlQueryResponse response) {
        return response.profile()
            .drivers()
            .stream()
            .flatMap(driver -> driver.operators().stream())
            .map(OperatorStatus::status)
            .filter(LuceneSourceOperator.Status.class::isInstance)
            .flatMap(status -> ((LuceneSourceOperator.Status) status).processedQueries().stream())
            .toList();
    }

    private static List<String> sorted(List<List<Object>> rows) {
        return rows.stream().map(Object::toString).sorted().toList();
    }

    private static EsqlQueryRequest lateFields(String query, boolean late) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query).pragmas(
            new QueryPragmas(
                Settings.builder()
                    .put(QueryPragmas.GRAPH_LATE_FIELDS.getKey(), late)
                    .put(QueryPragmas.GRAPH_KEYS_PER_QUERY.getKey(), between(1, 10))
                    .build()
            )
        );
        request.profile(true);
        return request;
    }

    /** The rows of {@code query} when each query of a {@code MATCH} step joins with at most {@code keysPerQuery} keys. */
    private List<List<Object>> rows(String query, int keysPerQuery) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query).pragmas(
            new QueryPragmas(Settings.builder().put(QueryPragmas.GRAPH_KEYS_PER_QUERY.getKey(), keysPerQuery).build())
        );
        try (EsqlQueryResponse response = run(request)) {
            return getValuesList(response);
        }
    }

    private static void putView(String name, String query) {
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View(name, query))
            )
        );
    }

    private static void deleteView(String name) {
        assertAcked(
            client().execute(
                DeleteViewAction.INSTANCE,
                new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { name })
            )
        );
    }

    private Map<String, Integer> bfs(String seed, int minHops, int maxHops) {
        Map<String, Integer> shortest = new TreeMap<>();
        Set<String> visited = new HashSet<>();
        visited.add(seed + "@0");
        List<String> frontier = List.of(seed);
        if (minHops == 0) {
            shortest.put(seed, 0);
        }
        for (int d = 1; d <= maxHops && frontier.isEmpty() == false; d++) {
            // a node is reached once, or once per number of hops up to the minimum when it is above one
            int level = minHops <= 1 ? 0 : Math.min(d, minHops);
            List<String> next = new ArrayList<>();
            for (String node : frontier) {
                for (String to : dayTwo.getOrDefault(node, Set.of())) {
                    if (visited.add(to + "@" + level)) {
                        next.add(to);
                        if (d >= minHops) {
                            shortest.putIfAbsent(to, d);
                        }
                    }
                }
            }
            frontier = next;
        }
        return shortest;
    }
}
