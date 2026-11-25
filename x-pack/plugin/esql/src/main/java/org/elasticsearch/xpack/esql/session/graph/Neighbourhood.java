/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.IntArray;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.common.util.LongLongHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinct;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeType;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.OutputColumn;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.Direction;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;

/**
 * The links around the start nodes, for {@code "output": "edges"}: breadth-first from all of them at once, up to the
 * maximum number of hops, each node expanded once and each link returned once, as stored. A last read from the nodes
 * reached last adds the links between nodes already reached.
 * <p>
 * A hub, a node with more links than {@code max_degree}, is also a row of its own, with the number of its neighbours,
 * counted once the walk is done.
 */
final class Neighbourhood implements Releasable {

    /** The precision of the distinct count of a hub's neighbours: exact up to this many. */
    private static final int COUNT_DISTINCT_PRECISION = 40_000;

    private final MatchState state;
    private final GraphMatchOptions options;
    private final int j;
    private final EdgeBinding edge;
    private final GraphKeys keys;
    /** the depth each node was reached at, plus one, 0 for a node not reached */
    private IntArray depthOf;
    private Ints frontier;
    private int depth;
    private int reached;
    /** the rows: the stored source and target, type, target column and hop of each link */
    private final Ints rowFrom;
    private final Ints rowTo;
    private final Ints rowType;
    private final Ints rowTarget;
    private final Ints rowHops;
    /** each link once: (source, target) then (type, target column) */
    private final LongLongHash seen;
    /** the hubs in the order they were reached, numbered by this hash, and their neighbours once counted */
    private final LongHash hubs;
    private final Ints hubIds;
    private LongArray degrees;
    private final List<LogicalPlan> degreePlans = new ArrayList<>();
    private final List<List<Attribute>> degreeColumns = new ArrayList<>();

    Neighbourhood(MatchState state, int j, EdgeBinding edge) {
        this.state = state;
        this.options = state.options;
        this.j = j;
        this.edge = edge;
        this.frontier = state.ints();
        this.rowFrom = state.ints();
        this.rowTo = state.ints();
        this.rowType = state.ints();
        this.rowTarget = state.ints();
        this.rowHops = state.ints();
        this.hubIds = state.ints();
        state.begin(this);
        this.keys = state.keys(j);
        this.depthOf = state.bigArrays.newIntArray(16, true);
        this.seen = new LongLongHash(16, state.bigArrays);
        this.hubs = new LongHash(16, state.bigArrays);
        this.degrees = state.bigArrays.newLongArray(16, true);
    }

    void start() {
        Bindings bindings = state.bindings();
        for (int p = 0; p < bindings.size(); p++) {
            reach(bindings.key(p));
        }
        next();
    }

    /** Marks {@code node} reached at the current depth, and adds it to the frontier unless it was already. */
    private boolean reach(int node) {
        depthOf = state.bigArrays.grow(depthOf, node + 1);
        if (depthOf.get(node) > 0) {
            return false;
        }
        depthOf.set(node, depth + 1);
        frontier.add(node);
        return true;
    }

    private void next() {
        if (frontier.size() == 0) {
            countHubs();
            return;
        }
        boolean last = depth >= edge.maxHops();
        Ints nodes = frontier;
        frontier = state.ints();
        state.bound(nodes, keys, options.maxFrontier());
        int from = depth;
        new EdgeReader(state, j, edge, nodes).read(edges -> {
            depth++;
            for (int h = 0; h < edges.hubs.size(); h++) {
                if (hubs.add(edges.hubs.get(h)) >= 0) {
                    hubIds.add(edges.hubs.get(h));
                }
            }
            for (int k = 0; k < edges.kept.size(); k++) {
                int e = edges.kept.get(k);
                int target = edges.to.get(e);
                boolean known = target < depthOf.size() && depthOf.get(target) > 0;
                if (known == false) {
                    if (last) {
                        // the last read keeps the links between the nodes reached
                        continue;
                    }
                    if (reached >= options.maxNodes()) {
                        state.limitHit(GraphMatchOptions.MAX_NODES);
                        continue;
                    }
                    reached++;
                    reach(target);
                }
                // the hop by which both ends are reached
                addRow(edges, e, Math.max(from, depthOf.get(target) - 1));
            }
            if (last) {
                frontier.clear();
            }
            next();
        });
    }

    private void addRow(Edges edges, int e, int hop) {
        boolean reversed = edges.reversedOf.get(e) == 1;
        int source = reversed ? edges.to.get(e) : edges.from.get(e);
        int target = reversed ? edges.from.get(e) : edges.to.get(e);
        long kind = (long) edges.typeOf.get(e) << 32 | edges.targetOf.get(e);
        if (seen.add((long) source << 32 | (target & 0xFFFFFFFFL), kind) < 0) {
            return;
        }
        if (rowFrom.size() >= options.maxRows()) {
            state.limitHit(GraphMatchOptions.MAX_ROWS);
            return;
        }
        rowFrom.add(source);
        rowTo.add(target);
        rowType.add(edges.typeOf.get(e));
        rowTarget.add(edges.targetOf.get(e));
        rowHops.add(hop);
    }

    /**
     * One query per type, direction and batch of hubs, which counts their distinct neighbours through each column the
     * type points through.
     */
    private void countHubs() {
        Source source = state.source();
        if (hubIds.size() > 0) {
            for (EdgeReader.Leg leg : EdgeReader.legs(edge)) {
                EdgeType type = edge.types().get(leg.type());
                LogicalPlan template = state.template(type.child());
                boolean in = leg.direction() == Direction.IN;
                Attribute fromColumn = GraphPlans.column(template, in ? GraphMatch.EDGE_DST : GraphMatch.EDGE_SRC);
                Attribute toColumn = GraphPlans.column(template, in ? GraphMatch.EDGE_SRC : GraphMatch.EDGE_DST);
                Attribute targetColumn = GraphPlans.column(template, GraphMatch.EDGE_TARGET);
                Alias count = new Alias(
                    source,
                    "$$degree",
                    new CountDistinct(source, toColumn, Literal.integer(source, COUNT_DISTINCT_PRECISION))
                );
                // a row per hub and target column, whose counts add up
                List<NamedExpression> aggregates = List.of(count, fromColumn, targetColumn);
                List<Attribute> read = List.of(fromColumn, count.toAttribute());
                for (int from = 0; from < hubIds.size(); from += state.keysPerQuery) {
                    int to = Math.min(hubIds.size(), from + state.keysPerQuery);
                    LocalRelation batch = state.keyRelation(keys, hubIds, from, to, fromColumn.dataType());
                    LogicalPlan plan = GraphPlans.joinKeys(source, template, List.of(fromColumn), batch);
                    degreePlans.add(new Aggregate(source, plan, List.<Expression>of(fromColumn, targetColumn), aggregates));
                    degreeColumns.add(read);
                }
            }
        }
        nextDegree();
    }

    private void nextDegree() {
        if (degreePlans.isEmpty()) {
            finish();
            return;
        }
        state.run(degreePlans.removeFirst(), degreeColumns.removeFirst(), this::onDegrees);
    }

    private void onDegrees(Block[] blocks) {
        Block keyBlock = blocks[0];
        for (int p = 0; p < keyBlock.getPositionCount(); p++) {
            if (keyBlock.isNull(p)) {
                continue;
            }
            int id = keys.find(keyBlock, keyBlock.getFirstValueIndex(p));
            long hub = id < 0 ? -1 : hubs.find(id);
            if (hub < 0) {
                continue;
            }
            long count = 0;
            for (int b = 1; b < blocks.length; b++) {
                LongBlock counts = (LongBlock) blocks[b];
                count += counts.getLong(counts.getFirstValueIndex(p));
            }
            degrees = state.bigArrays.grow(degrees, hub + 1);
            degrees.increment(hub, count);
        }
        nextDegree();
    }

    private void finish() {
        int edgeRows = rowFrom.size();
        int count = edgeRows + hubIds.size();
        try (Ints sources = state.ints(); Ints last = state.ints()) {
            for (int r = 0; r < edgeRows; r++) {
                sources.add(rowFrom.get(r));
                last.add(rowTo.get(r));
            }
            for (int h = 0; h < hubIds.size(); h++) {
                sources.add(hubIds.get(h));
                last.add(hubIds.get(h));
            }
            state.setBindings(state.extend(null, count, last, c -> {
                if (c >= state.match.columns().size()) {
                    return null;
                }
                OutputColumn column = state.match.columns().get(c);
                return switch (column.kind()) {
                    case EDGE_SRC -> state.keyColumn(keys, sources);
                    case EDGE_DST -> targets(edgeRows, count);
                    case EDGE_TYPE -> describe(edgeRows, count, (type, target) -> type.label());
                    case EDGE_TARGET -> describe(edgeRows, count, (type, target) -> type.dstKeys().get(target));
                    case HOPS -> hops(edgeRows);
                    case DEGREE -> hubDegrees(edgeRows, count);
                    case NODE_KEY, NODE_FIELD, EDGE_FIELD, BY, PATH, COST, TRUNCATED -> null;
                };
            }));
        } finally {
            state.end(this);
        }
    }

    private Block targets(int edgeRows, int count) {
        try (Block.Builder builder = keys.elementType().newBlockBuilder(count, state.blockFactory)) {
            for (int r = 0; r < edgeRows; r++) {
                keys.append(builder, rowTo.get(r));
            }
            for (int r = edgeRows; r < count; r++) {
                builder.appendNull();
            }
            return builder.build();
        }
    }

    private Block describe(int edgeRows, int count, BiFunction<EdgeType, Integer, String> text) {
        try (BytesRefBlock.Builder builder = state.blockFactory.newBytesRefBlockBuilder(count)) {
            for (int r = 0; r < edgeRows; r++) {
                builder.appendBytesRef(new BytesRef(text.apply(edge.types().get(rowType.get(r)), rowTarget.get(r))));
            }
            for (int r = edgeRows; r < count; r++) {
                builder.appendNull();
            }
            return builder.build();
        }
    }

    /** The hop of each link, and the depth each hub was reached at. */
    private Block hops(int edgeRows) {
        try (Ints hops = state.ints()) {
            for (int r = 0; r < edgeRows; r++) {
                hops.add(rowHops.get(r));
            }
            for (int h = 0; h < hubIds.size(); h++) {
                hops.add(depthOf.get(hubIds.get(h)) - 1);
            }
            return hops.toVector().asBlock();
        }
    }

    private Block hubDegrees(int edgeRows, int count) {
        try (LongBlock.Builder builder = state.blockFactory.newLongBlockBuilder(count)) {
            for (int r = 0; r < edgeRows; r++) {
                builder.appendNull();
            }
            for (int h = 0; h < hubIds.size(); h++) {
                builder.appendLong(h < degrees.size() ? degrees.get(h) : 0);
            }
            return builder.build();
        }
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(depthOf, frontier, rowFrom, rowTo, rowType, rowTarget, rowHops, seen, hubs, hubIds, degrees);
    }
}
