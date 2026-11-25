/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeType;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.Direction;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Reads the links of edge {@code j} that leave a frontier, one query per type, direction and batch of the frontier,
 * and groups them by start node as {@link Edges}. A {@code null} frontier reads every link, up to {@code max_rows}.
 * <p>
 * When only one link between two nodes matters, the data nodes drop the others: with a {@code STATS} on the two ends
 * when nothing else is read, else with a {@code LIMIT BY} that keeps the best cost.
 */
final class EdgeReader implements Releasable {

    /** One read of a hop: an edge type in one direction. */
    record Leg(int type, Direction direction) {}

    /** Every type of the edge, in both directions when the edge is undirected. */
    static List<Leg> legs(EdgeBinding edge) {
        List<Direction> directions = edge.direction() == Direction.BOTH ? List.of(Direction.OUT, Direction.IN) : List.of(edge.direction());
        List<Leg> legs = new ArrayList<>();
        for (int t = 0; t < edge.types().size(); t++) {
            for (Direction direction : directions) {
                legs.add(new Leg(t, direction));
            }
        }
        return legs;
    }

    private final MatchState state;
    private final GraphMatchOptions options;
    private final EdgeBinding edge;
    private final GraphKeys fromKeys;
    private final GraphKeys toKeys;
    @Nullable
    private final Ints frontier;
    /** The keys of the batch being read: a row read backwards through several target columns can match two batches. */
    @Nullable
    private final BitArray inBatch;
    /** whether only one link between two nodes is kept, or each of them for a named edge whose every link is a match */
    private final boolean collapsed;
    /** whether to keep the type, target column and direction of each link, for a named edge or the edges output */
    private final boolean typed;
    /** the fields read for a named edge, one builder each in {@code columns}, as the first type has them */
    private final List<Attribute> fields;
    /**
     * the document of each link, when some of its fields are only read once the walk is done, see {@link LateFields}
     */
    @Nullable
    private final Attribute doc;
    private final List<Leg> legs;
    private int leg;
    /** The first key of the frontier the current query reads, and the rows the current leg read so far. */
    private int batch;
    private int legRowsRead;
    private final Ints from;
    private final Ints to;
    private final Ints windowOf;
    /**
     * When typed, the type of each link, the target column of that type its far end was read from, and 1 when it was
     * read backwards, from its target
     */
    private final Ints typeOf;
    private final Ints targetOf;
    private final Ints reversedOf;
    /** the columns of a named edge, one position per link */
    private final Block.Builder[] columns;
    /** how the cost of a link counts, its column in {@code fields}, and the cost of each link */
    @Nullable
    private final RouteCost cost;
    private final int costField;
    @Nullable
    private LongArray costOf;
    private Consumer<Edges> done;

    /** Takes over {@code frontier}, released with the reader. */
    EdgeReader(MatchState state, int j, EdgeBinding edge, @Nullable Ints frontier) {
        this.state = state;
        this.options = state.options;
        this.frontier = frontier;
        this.collapsed = edge.variable() == null
            || options.edges()
            || (edge.quantified() && state.match.pattern().mode() != GraphPattern.Mode.ALL);
        this.typed = edge.variable() != null || options.edges();
        this.cost = RouteCost.of(state.match, j);
        List<String> names = state.edgeFields(j);
        if (cost != null && names.contains(cost.field) == false) {
            names.add(cost.field);
        }
        this.costField = cost == null ? -1 : names.indexOf(cost.field);
        this.fields = GraphPlans.columns(state.template(edge.first().child()), names);
        this.doc = state.lateFields().doc(GraphMatch.edgePosition(j));
        this.columns = new Block.Builder[fields.size() + (doc == null ? 0 : 1)];
        this.from = state.ints();
        this.to = state.ints();
        this.windowOf = state.ints();
        this.typeOf = state.ints();
        this.targetOf = state.ints();
        this.reversedOf = state.ints();
        state.begin(this);
        this.edge = edge;
        this.fromKeys = state.keys(j);
        this.toKeys = state.keys(j + 1);
        this.legs = legs(edge);
        inBatch = frontier == null ? null : new BitArray(16, state.bigArrays);
        for (int c = 0; c < fields.size(); c++) {
            columns[c] = PlannerUtils.toElementType(fields.get(c).dataType()).newBlockBuilder(16, state.blockFactory);
        }
        if (doc != null) {
            columns[fields.size()] = state.blockFactory.newIntBlockBuilder(16);
        }
        if (cost != null) {
            costOf = state.bigArrays.newLongArray(16, false);
        }
    }

    /** Read every leg, then hand the links to {@code onEdges}, which may plan the next query. */
    void read(Consumer<Edges> onEdges) {
        this.done = onEdges;
        readLeg();
    }

    /** The end of the batch that starts at {@link #batch}. */
    private int batchEnd() {
        return Math.min(frontier.size(), batch + state.keysPerQuery);
    }

    /**
     * Plans one leg for one batch of the frontier: the links of the edge type joined with the keys of the batch, with
     * the caps as {@code LIMIT BY} and {@code LIMIT}.
     */
    private void readLeg() {
        Source source = state.source();
        EdgeType type = edge.types().get(legs.get(leg).type());
        LogicalPlan template = state.template(type.child());
        // the template reads the type's links from the graph's edge list, one row per link
        boolean in = legs.get(leg).direction() == Direction.IN;
        Attribute fromColumn = GraphPlans.column(template, in ? GraphMatch.EDGE_DST : GraphMatch.EDGE_SRC);
        Attribute toColumn = GraphPlans.column(template, in ? GraphMatch.EDGE_SRC : GraphMatch.EDGE_DST);
        Attribute targetColumn = GraphPlans.column(template, GraphMatch.EDGE_TARGET);
        List<Attribute> by = GraphPlans.columns(template, state.match.pattern().by());

        LogicalPlan plan = template;
        if (frontier != null) {
            int end = batchEnd();
            for (int k = batch; k < end; k++) {
                inBatch.set(frontier.get(k));
            }
            LocalRelation keys = state.keyRelation(fromKeys, frontier, batch, end, fromColumn.dataType());
            plan = GraphPlans.joinKeys(source, plan, List.of(fromColumn), keys);
        }
        // the fields and the document first, in the order of the builders, then the ends and windows of the link
        List<Attribute> read = new ArrayList<>(GraphPlans.columns(template, fields.stream().map(Attribute::name).toList()));
        if (doc != null) {
            read.add(doc);
        }
        int endsChannel = read.size();
        read.add(fromColumn);
        read.add(toColumn);
        read.addAll(by);
        if (typed) {
            read.add(targetColumn);
        }
        // only what the hop reads leaves the source, not every column of the edge
        List<Attribute> once = read.stream().distinct().toList();
        plan = GraphPlans.project(source, plan, once);
        List<Expression> pair = new ArrayList<>(by);
        pair.addFirst(toColumn);
        pair.addFirst(fromColumn);
        if (collapsed && endsChannel == 0) {
            // read each once, collapsed on the data nodes
            plan = new Aggregate(source, plan, new ArrayList<>(once), new ArrayList<NamedExpression>(once));
        } else {
            if (cost != null) {
                Attribute costColumn = read.get(costField);
                plan = new Filter(source, plan, cost.usable(source, costColumn));
                plan = new OrderBy(source, plan, List.of(cost.bestFirst(source, costColumn)));
            }
            if (collapsed) {
                plan = new LimitBy(source, Literal.integer(source, 1), plan, pair);
            }
        }
        Integer perNode = options.perNodeReadLimit();
        if (perNode != null) {
            // each window is a walk of its own
            List<Expression> node = new ArrayList<>(by);
            node.addFirst(fromColumn);
            plan = new LimitBy(source, Literal.integer(source, perNode), plan, node);
        }
        // the rows the leg may still read, over all its batches
        plan = new Limit(source, Literal.integer(source, options.maxRows() + 1 - legRowsRead), plan);
        List<BytesRef> targets = type.dstKeys().stream().map(BytesRef::new).toList();
        state.run(plan, read, blocks -> onRows(blocks, endsChannel, by.size(), targets));
    }

    /** Every link read, from a frontier value to the node it reaches. */
    private void onRows(Block[] blocks, int endsChannel, int byCount, List<BytesRef> targets) {
        int positions = blocks[0].getPositionCount();
        legRowsRead += positions;
        if (legRowsRead > options.maxRows()) {
            state.limitHit(GraphMatchOptions.MAX_ROWS);
        }
        boolean in = legs.get(leg).direction() == Direction.IN;
        // the reverse leg of an undirected edge reads a self-loop again
        boolean reverse = edge.direction() == Direction.BOTH && in;
        Block fromBlock = blocks[endsChannel];
        Block toBlock = blocks[endsChannel + 1];
        int byChannel = endsChannel + 2;
        BytesRefBlock targetBlock = typed ? (BytesRefBlock) blocks[byChannel + byCount] : null;
        BytesRef scratch = new BytesRef();
        for (int p = 0; p < positions; p++) {
            if (fromBlock.isNull(p) || toBlock.isNull(p) || (cost != null && RouteCost.has(blocks[costField], p) == false)) {
                continue;
            }
            int fromValue = fromBlock.getFirstValueIndex(p);
            int source = inBatch == null ? fromKeys.add(fromBlock, fromValue) : fromKeys.find(fromBlock, fromValue);
            if (inBatch != null && (source < 0 || inBatch.get(source) == false)) {
                continue;
            }
            int window = Windows.NONE;
            if (byCount > 0) {
                window = state.windows().add(blocks, byChannel, p);
                if (window == Windows.NONE) {
                    continue;
                }
            }
            int target = toKeys.add(toBlock, toBlock.getFirstValueIndex(p));
            if (reverse && fromKeys == toKeys && target == source) {
                continue;
            }
            if (cost != null) {
                costOf = state.bigArrays.grow(costOf, from.size() + 1);
                costOf.set(from.size(), RouteCost.link(blocks[costField], p));
            }
            from.add(source);
            to.add(target);
            if (byCount > 0) {
                windowOf.add(window);
            }
            if (typed) {
                typeOf.add(legs.get(leg).type());
                targetOf.add(targets.indexOf(targetBlock.getBytesRef(targetBlock.getFirstValueIndex(p), scratch)));
                reversedOf.add(in ? 1 : 0);
            }
            for (int c = 0; c < columns.length; c++) {
                columns[c].copyFrom(blocks[c], p, p + 1);
            }
        }
        if (frontier != null) {
            int end = batchEnd();
            for (int k = batch; k < end; k++) {
                inBatch.clear(frontier.get(k));
            }
            if (end < frontier.size() && legRowsRead <= options.maxRows()) {
                batch = end;
                readLeg();
                return;
            }
        }
        leg++;
        batch = 0;
        legRowsRead = 0;
        if (leg < legs.size()) {
            readLeg();
            return;
        }
        try (Edges edges = index()) {
            done.accept(edges);
        } finally {
            state.end(this);
        }
    }

    /**
     * Sort the links by start node, window, then end key. Keep one between two nodes when collapsed, as each type and
     * direction was read apart, and at most {@code max_degree} out of a node.
     */
    private Edges index() {
        Edges edges = new Edges(state, edge, from, to, windowOf, typeOf, targetOf, reversedOf, fields);
        boolean success = false;
        try (Ints order = Ints.identity(state.ints(), from.size())) {
            edges.columns = Block.Builder.buildAll(columns);
            edges.costOf = costOf;
            boolean windows = windowOf.size() > 0;
            // by key value rather than id, so the order does not depend on the order the rows were read in
            order.sort((a, b) -> {
                int cmp = fromKeys.compare(from.get(a), from.get(b));
                if (cmp == 0 && windows) {
                    cmp = Integer.compare(windowOf.get(a), windowOf.get(b));
                }
                if (cmp == 0) {
                    cmp = toKeys.compare(to.get(a), to.get(b));
                }
                if (cmp == 0 && cost != null) {
                    cmp = cost.better(costOf.get(a), costOf.get(b)) ? -1 : cost.better(costOf.get(b), costOf.get(a)) ? 1 : 0;
                }
                return cmp != 0 ? cmp : Integer.compare(a, b);
            });
            for (int k = 0; k < order.size();) {
                int source = from.get(order.get(k));
                int sourceStart = edges.kept.size();
                boolean hub = false;
                while (k < order.size() && from.get(order.get(k)) == source) {
                    int window = edges.window(order.get(k));
                    int windowStart = edges.kept.size();
                    int previous = -1;
                    for (; k < order.size() && from.get(order.get(k)) == source && edges.window(order.get(k)) == window; k++) {
                        int e = order.get(k);
                        if (collapsed && options.edges() == false && to.get(e) == previous) {
                            continue;
                        }
                        previous = to.get(e);
                        if (options.maxDegree() != null && edges.kept.size() - windowStart >= options.maxDegree()) {
                            hub = true;
                            continue;
                        }
                        edges.kept.add(e);
                    }
                    if (windows) {
                        edges.addRun(source, window, windowStart);
                    }
                }
                edges.addRun(source, Windows.NONE, sourceStart);
                if (hub) {
                    state.limitHit(GraphMatchOptions.MAX_DEGREE);
                    edges.hubs.add(source);
                }
            }
            success = true;
            return edges;
        } finally {
            if (success == false) {
                edges.close();
            }
        }
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(
            Releasables.wrap(columns),
            from,
            to,
            windowOf,
            typeOf,
            targetOf,
            reversedOf,
            frontier,
            inBatch,
            costOf
        );
    }
}
