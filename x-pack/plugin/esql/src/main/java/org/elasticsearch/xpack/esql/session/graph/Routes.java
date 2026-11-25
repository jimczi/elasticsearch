/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.common.util.LongLongHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.OutputColumn;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.List;

/**
 * The walk of a step with {@code HOPS(m, n)}, one hop at a time from every start at once. Every node reached is an entry, with
 * its depth, the entry it was reached from and the link followed, so the entries hold the routes. Each hop is one
 * {@link EdgeReader} over the nodes of the entries of the last one. The mode says which entries a hop adds:
 * <ul>
 *     <li>{@code ANY} and {@code SHORTEST}: a node is reached once per start, in as few hops as possible, so the walk never
 *     goes back to one;</li>
 *     <li>{@code MIN} and {@code MAX}: a node is reached again when the route is better than every route found so far. Such a
 *     route has more hops than the others, and the entries already reached from the node stay as they are, so the best route is
 *     exact within the bound on hops;</li>
 *     <li>{@code ALL}: every route, also those that go back to a node.</li>
 * </ul>
 * With {@code m} above 1 a node reached in fewer hops can be reached again by a longer route, the start included, and is kept
 * once reached in {@code m} hops or more: a node counts once per start and number of hops, capped at {@code m}.
 * <p>
 * With a {@code BY}, the first link of a route gives its window, the others have to be in the same one, and a node is reached
 * once per start and window.
 */
final class Routes implements Releasable {
    /** The bits of a visit holding its level, at most the minimum hops. */
    private static final int LEVEL_BITS = 3;

    private final MatchState state;
    private final GraphMatchOptions options;
    private final int j;
    private final EdgeBinding edge;
    private final GraphKeys keys;
    private final boolean all;
    @Nullable
    private final RouteCost cost;
    /** (key, window) of each start */
    private final LongHash starts;
    /** (start, window) of each walk: the window of the start, or the one the first link of a route gives it */
    private final LongHash walks;
    /** (walk and level, node) of each node reached, and the best entry that reached it; empty for {@code ALL} */
    private final LongLongHash visited;
    private final Ints best;
    /** the entries */
    private final Ints node;
    private final Ints walk;
    private final Ints depthOf;
    private final Ints parent;
    /** the link of each entry, its position among those followed at its depth, or -1 for a start */
    private final Ints link;
    @Nullable
    private LongArray costOf;
    /** the columns of the links followed at each depth, when the edge is named */
    private final List<Block[]> links = new ArrayList<>();
    private final List<Block> linkTypes = new ArrayList<>();
    private final List<Block> linkTargets = new ArrayList<>();
    private List<Attribute> fields = List.of();
    private Ints frontier;
    private int depth;
    /** the first entry the current hop added */
    private int firstOfDepth;

    Routes(MatchState state, int j, EdgeBinding edge) {
        this.state = state;
        this.options = state.options;
        this.j = j;
        this.edge = edge;
        this.all = state.match.pattern().mode() == GraphPattern.Mode.ALL;
        this.cost = RouteCost.of(state.match, j);
        this.frontier = state.ints();
        this.best = state.ints();
        this.node = state.ints();
        this.walk = state.ints();
        this.depthOf = state.ints();
        this.parent = state.ints();
        this.link = state.ints();
        this.keys = state.keys(j);
        this.starts = new LongHash(16, state.bigArrays);
        state.begin(this);
        this.walks = new LongHash(16, state.bigArrays);
        this.visited = new LongLongHash(16, state.bigArrays);
        if (cost != null) {
            costOf = state.bigArrays.newLongArray(16, false);
        }
    }

    void start() {
        Bindings bindings = state.bindings();
        for (int p = 0; p < bindings.size(); p++) {
            int key = bindings.key(p);
            int window = bindings.window(p);
            long start = starts.add(Windows.pack(key, window));
            if (start >= 0) {
                int startWalk = add(walks, Windows.pack((int) start, window));
                int entry = addEntry(startWalk, key, -1, -1, 0);
                if (all == false) {
                    visited.add(visit(startWalk), key);
                    best.add(entry);
                }
                frontier.add(entry);
            }
        }
        next();
    }

    private static int add(LongHash hash, long key) {
        long id = hash.add(key);
        return Math.toIntExact(id < 0 ? -1 - id : id);
    }

    private int addEntry(int walkId, int nodeId, int from, int followed, long routeCost) {
        int entry = node.size();
        node.add(nodeId);
        walk.add(walkId);
        depthOf.add(depth);
        parent.add(from);
        link.add(followed);
        if (cost != null) {
            costOf = state.bigArrays.grow(costOf, entry + 1);
            costOf.set(entry, routeCost);
        }
        return entry;
    }

    /** The walk and the level of a visit at the current depth: the depth, capped at the minimum hops when above one. */
    private long visit(int walkId) {
        return (long) walkId << LEVEL_BITS | (edge.minHops() <= 1 ? 0 : Math.min(depth, edge.minHops()));
    }

    private int startOf(int entry) {
        return (int) (walks.get(walk.get(entry)) >>> 32);
    }

    private int windowOf(int entry) {
        return (int) walks.get(walk.get(entry));
    }

    private void next() {
        if (depth >= edge.maxHops() || frontier.size() == 0) {
            finish();
            return;
        }
        Ints nodes = state.ints();
        try (BitArray seen = new BitArray(16, state.bigArrays)) {
            for (int k = 0; k < frontier.size(); k++) {
                int id = node.get(frontier.get(k));
                if (seen.getAndSet(id) == false) {
                    nodes.add(id);
                }
            }
            state.bound(nodes, keys, options.maxFrontier());
        } catch (RuntimeException e) {
            nodes.close();
            throw e;
        }
        new EdgeReader(state, j, edge, nodes).read(edges -> {
            depth++;
            firstOfDepth = node.size();
            fields = edges.fields;
            Ints nextFrontier = state.ints();
            try (Ints followed = state.ints()) {
                for (int k = 0; k < frontier.size(); k++) {
                    int entry = frontier.get(k);
                    int window = windowOf(entry);
                    int run = edges.run(node.get(entry), window);
                    if (run < 0) {
                        continue;
                    }
                    for (int r = edges.runStart.get(run); r < edges.runEnd.get(run); r++) {
                        follow(entry, window, edges, edges.kept.get(r), followed, nextFrontier);
                    }
                }
                keepLinks(edges, followed);
            } finally {
                frontier.close();
                frontier = nextFrontier;
            }
            next();
        });
    }

    /** Follow link {@code e} from {@code entry}, and add the node it reaches unless a route as good already did. */
    private void follow(int entry, int window, Edges edges, int e, Ints followed, Ints nextFrontier) {
        int target = edges.to.get(e);
        int walkId = walk.get(entry);
        if (window != edges.window(e)) {
            // the first link of the route gives its window
            long added = walks.add(Windows.pack(startOf(entry), edges.window(e)));
            walkId = Math.toIntExact(added < 0 ? -1 - added : added);
            if (added >= 0 && all == false && edge.minHops() <= 1) {
                // where the start counts as reached
                visited.add(visit(walkId), node.get(entry));
                best.add(entry);
            }
        }
        long routeCost = cost == null ? 0 : cost.add(costOf.get(entry), depth - 1, edges.costOf.get(e));
        long slot = -1;
        if (all == false) {
            slot = visited.find(visit(walkId), target);
            if (slot >= 0) {
                int known = best.get((int) slot);
                // nothing is better than being at the start
                if (cost == null || parent.get(known) < 0 || cost.better(routeCost, costOf.get(known)) == false) {
                    return;
                }
                if (known >= firstOfDepth) {
                    // reached in this hop already: nothing was reached from it yet, so it takes the better route
                    parent.set(known, entry);
                    link.set(known, followed.size());
                    costOf.set(known, routeCost);
                    followed.add(e);
                    return;
                }
            }
        }
        if (node.size() - starts.size() >= options.maxNodes()) {
            state.limitHit(GraphMatchOptions.MAX_NODES);
            return;
        }
        int added = addEntry(walkId, target, entry, followed.size(), routeCost);
        followed.add(e);
        nextFrontier.add(added);
        if (all) {
            return;
        }
        if (slot >= 0) {
            best.set((int) slot, added);
        } else {
            visited.add(visit(walkId), target);
            best.add(added);
        }
    }

    /** Keep the columns of the links followed in this hop, in the order of {@link #link}. */
    private void keepLinks(Edges edges, Ints followed) {
        if (edge.variable() == null) {
            return;
        }
        Block[] kept = new Block[edges.columns.length];
        links.add(kept);
        for (int c = 0; c < kept.length; c++) {
            kept[c] = followed.filter(edges.columns[c]);
        }
        linkTypes.add(edges.describe(followed, (type, target) -> type.label()));
        linkTargets.add(edges.describe(followed, (type, target) -> type.dstKeys().get(target)));
    }

    /** Whether {@code entry} is a route to return: long enough, and not replaced by a better one. */
    private boolean returned(int entry) {
        if (depthOf.get(entry) < edge.minHops()) {
            return false;
        }
        if (cost == null) {
            return true;
        }
        long level = edge.minHops() <= 1 ? 0 : Math.min(depthOf.get(entry), edge.minHops());
        long slot = visited.find((long) walk.get(entry) << LEVEL_BITS | level, node.get(entry));
        return best.get((int) slot) == entry;
    }

    private void finish() {
        Bindings bindings = state.bindings();
        // the entries of each start, in the order they were reached
        int entries = node.size();
        int startCount = Math.toIntExact(starts.size());
        try (
            Ints offsets = Ints.identity(state.ints(), startCount + 1).fill(0);
            Ints byStart = Ints.identity(state.ints(), entries);
            Ints from = state.ints();
            Ints taken = state.ints();
            Ints next = state.ints();
            Ints windows = state.ints()
        ) {
            for (int e = 0; e < entries; e++) {
                offsets.increment(startOf(e) + 1);
            }
            for (int s = 0; s < startCount; s++) {
                offsets.set(s + 1, offsets.get(s + 1) + offsets.get(s));
            }
            try (Ints cursor = Ints.identity(state.ints(), startCount)) {
                for (int s = 0; s < startCount; s++) {
                    cursor.set(s, offsets.get(s));
                }
                for (int e = 0; e < entries; e++) {
                    int s = startOf(e);
                    byStart.set(cursor.get(s), e);
                    cursor.increment(s);
                }
            }
            extend: for (int p = 0; p < bindings.size(); p++) {
                int s = (int) starts.find(Windows.pack(bindings.key(p), bindings.window(p)));
                for (int k = offsets.get(s); k < offsets.get(s + 1); k++) {
                    int entry = byStart.get(k);
                    if (returned(entry) == false) {
                        continue;
                    }
                    if (taken.size() >= options.maxRows()) {
                        state.limitHit(GraphMatchOptions.MAX_ROWS);
                        break extend;
                    }
                    from.add(p);
                    taken.add(entry);
                    next.add(node.get(entry));
                    if (state.windows().used()) {
                        windows.add(windowOf(entry));
                    }
                }
            }
            MatchState.Reached reached = new MatchState.Reached() {
                @Override
                public int hops(int position) {
                    return depthOf.get(taken.get(position));
                }

                @Override
                public void nodes(int position, Ints into) {
                    for (int entry = taken.get(position); parent.get(entry) >= 0; entry = parent.get(entry)) {
                        into.add(node.get(entry));
                    }
                }
            };
            state.setBindings(state.extend(from, from.size(), next, windows, reached, c -> column(c, taken)));
        } finally {
            state.end(this);
        }
    }

    @Nullable
    private Block column(int c, Ints taken) {
        int position = GraphMatch.edgePosition(j);
        if (c == state.docColumn(position) && state.lateFields().doc(position) != null) {
            if (links.isEmpty()) {
                return null;
            }
            return alongRoutes(taken, ElementType.INT, d -> links.get(d)[fields.size()]);
        }
        if (c >= state.match.columns().size()) {
            return null;
        }
        OutputColumn column = state.match.columns().get(c);
        if (column.index() != j) {
            return null;
        }
        return switch (column.kind()) {
            case EDGE_FIELD -> {
                if (links.isEmpty() || state.lateFields().contains(position, column.field())) {
                    yield null;
                }
                int channel = GraphPlans.channel(fields, column.field());
                ElementType type = PlannerUtils.toElementType(fields.get(channel).dataType());
                yield alongRoutes(taken, type, d -> links.get(d)[channel]);
            }
            case EDGE_TYPE -> alongRoutes(taken, ElementType.BYTES_REF, linkTypes::get);
            case EDGE_TARGET -> alongRoutes(taken, ElementType.BYTES_REF, linkTargets::get);
            case COST -> costs(taken);
            case NODE_KEY, NODE_FIELD, EDGE_SRC, EDGE_DST, DEGREE, BY, HOPS, PATH, TRUNCATED -> null;
        };
    }

    /** The links of one depth, as a column with a position each. */
    private interface LinkColumn {
        Block at(int depth);
    }

    /**
     * The values of a column of the links along each route, from its first link to its last. A list holds no null in place, so
     * the list is null when a link has no value or several: a list with fewer values would no longer tell which link each is from.
     */
    private Block alongRoutes(Ints taken, ElementType type, LinkColumn column) {
        if (links.isEmpty()) {
            return state.blockFactory.newConstantNullBlock(taken.size());
        }
        try (Block.Builder builder = type.newBlockBuilder(taken.size(), state.blockFactory); Ints route = state.ints()) {
            for (int k = 0; k < taken.size(); k++) {
                route.clear();
                boolean complete = true;
                for (int entry = taken.get(k); parent.get(entry) >= 0; entry = parent.get(entry)) {
                    complete &= column.at(depthOf.get(entry) - 1).getValueCount(link.get(entry)) == 1;
                    route.add(entry);
                }
                if (complete == false || route.size() == 0) {
                    builder.appendNull();
                    continue;
                }
                if (route.size() > 1) {
                    builder.beginPositionEntry();
                }
                for (int r = route.size() - 1; r >= 0; r--) {
                    int entry = route.get(r);
                    Block values = column.at(depthOf.get(entry) - 1);
                    GraphKeys.appendValue(builder, values, values.getFirstValueIndex(link.get(entry)));
                }
                if (route.size() > 1) {
                    builder.endPositionEntry();
                }
            }
            return builder.build();
        }
    }

    private Block costs(Ints taken) {
        try (Block.Builder builder = cost.newBuilder(state, taken.size())) {
            for (int k = 0; k < taken.size(); k++) {
                int entry = taken.get(k);
                cost.append(builder, costOf.get(entry), depthOf.get(entry));
            }
            return builder.build();
        }
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(starts, walks, visited, best, node, walk, depthOf, parent, link, costOf, frontier);
        links.forEach(Releasables::closeExpectNoException);
        Releasables.closeExpectNoException(Releasables.wrap(linkTypes), Releasables.wrap(linkTargets));
        links.clear();
        linkTypes.clear();
        linkTargets.clear();
    }
}
