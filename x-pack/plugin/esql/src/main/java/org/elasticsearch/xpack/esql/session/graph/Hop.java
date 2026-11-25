/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.ColumnKind;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.OutputColumn;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;

/**
 * A step without {@code HOPS}: reads the links leaving the frontier and extends every binding with each, or, when the
 * first node is unconstrained, starts a match per link.
 */
final class Hop {

    private Hop() {}

    static void read(MatchState state, int j, EdgeBinding edge) {
        Ints frontier = state.bindings() == null ? null : state.distinctKeys(state.keys(j));
        new EdgeReader(state, j, edge, frontier).read(edges -> extend(state, j, edges));
    }

    private static void extend(MatchState state, int j, Edges edges) {
        Bindings bindings = state.bindings();
        int maxRows = state.options.maxRows();
        try (Ints from = state.ints(); Ints taken = state.ints(); Ints next = state.ints(); Ints windows = state.ints()) {
            if (bindings == null) {
                // the first node is unconstrained: every link read starts a match
                for (int k = 0; k < edges.kept.size(); k++) {
                    if (taken.size() >= maxRows) {
                        state.limitHit(GraphMatchOptions.MAX_ROWS);
                        break;
                    }
                    int e = edges.kept.get(k);
                    taken.add(e);
                    next.add(edges.to.get(e));
                    if (state.windows().used()) {
                        windows.add(edges.window(e));
                    }
                }
            } else {
                extend: for (int p = 0; p < bindings.size(); p++) {
                    int run = edges.run(bindings.key(p), bindings.window(p));
                    if (run < 0) {
                        continue;
                    }
                    for (int k = edges.runStart.get(run); k < edges.runEnd.get(run); k++) {
                        if (taken.size() >= maxRows) {
                            state.limitHit(GraphMatchOptions.MAX_ROWS);
                            break extend;
                        }
                        int e = edges.kept.get(k);
                        from.add(p);
                        taken.add(e);
                        next.add(edges.to.get(e));
                        if (state.windows().used()) {
                            windows.add(edges.window(e));
                        }
                    }
                }
            }
            MatchState.Reached reached = new MatchState.Reached() {
                @Override
                public int hops(int position) {
                    return 1;
                }

                @Override
                public void nodes(int position, Ints into) {
                    int e = taken.get(position);
                    into.add(edges.to.get(e));
                    if (bindings == null) {
                        into.add(edges.from.get(e));
                    }
                }
            };
            state.setBindings(state.extend(bindings == null ? null : from, taken.size(), next, windows, reached, c -> {
                int position = GraphMatch.edgePosition(j);
                if (c == state.docColumn(position) && state.lateFields().doc(position) != null) {
                    return taken.filter(edges.columns[edges.fields.size()]);
                }
                if (c >= state.match.columns().size()) {
                    return null;
                }
                OutputColumn column = state.match.columns().get(c);
                if (column.index() == j) {
                    switch (column.kind()) {
                        case EDGE_FIELD -> {
                            if (state.lateFields().contains(position, column.field())) {
                                return null;
                            }
                            return taken.filter(edges.columns[GraphPlans.channel(edges.fields, column.field())]);
                        }
                        case EDGE_TYPE -> {
                            return edges.describe(taken, (type, target) -> type.label());
                        }
                        case EDGE_TARGET -> {
                            return edges.describe(taken, (type, target) -> type.dstKeys().get(target));
                        }
                        case NODE_KEY, NODE_FIELD, EDGE_SRC, EDGE_DST, DEGREE, BY, HOPS, PATH, COST, TRUNCATED -> {
                        }
                    }
                }
                if (bindings == null && state.nodeColumn(c, 0) == ColumnKind.NODE_KEY) {
                    try (Ints starts = edges.from.select(taken)) {
                        return state.keyColumn(state.keys(0), starts);
                    }
                }
                return null;
            }));
        }
    }
}
