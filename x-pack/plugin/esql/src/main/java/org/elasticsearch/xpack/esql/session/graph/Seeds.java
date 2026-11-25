/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.ColumnKind;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.NodeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;

import java.util.List;

/**
 * The first node of the pattern, which starts the matches: from the literal keys it is filtered on, from its source, or,
 * for a piped {@code MATCH}, from the values of the seed column of the input. At most {@code max_frontier} seeds, the
 * smallest keys first, so the matches do not depend on the order the rows were read in.
 */
final class Seeds {

    private Seeds() {}

    /** Seed from the first node's template. */
    static void read(MatchState state, NodeBinding node) {
        LogicalPlan template = state.template(node.child());
        Attribute key = GraphPlans.column(template, node.key());
        GraphKeys keys = state.keys(0);
        List<Object> literalKeys = node.hasSource() ? null : GraphPlans.literalKeys(template, key);
        if (literalKeys != null) {
            startFrom(state, literalKeys);
            return;
        }
        List<Attribute> columns = state.nodeColumns(0, node, template, key);
        LogicalPlan plan = GraphPlans.firstRowPerKey(state.source(), template, columns, key, state.options.maxFrontier());
        state.run(plan, columns, blocks -> onRows(state, blocks, columns, key, keys));
    }

    /** Seed from {@code literalKeys}, the only condition on a node without a source: no query is needed. */
    static void startFrom(MatchState state, List<Object> literalKeys) {
        GraphKeys keys = state.keys(0);
        try (Ints ids = state.ints(); BitArray seen = new BitArray(literalKeys.size(), state.bigArrays)) {
            for (Object value : literalKeys) {
                int id = keys.add(value);
                if (seen.getAndSet(id) == false) {
                    ids.add(id);
                }
            }
            state.setBindings(
                state.extend(null, ids.size(), ids, c -> state.nodeColumn(c, 0) == ColumnKind.NODE_KEY ? state.keyColumn(keys, ids) : null)
            );
        }
    }

    /**
     * Seed from the distinct values of {@code seed} in {@code input}, which the data nodes collapse. The first node's
     * template, when it has one, then checks them like any node.
     */
    static void readInput(MatchState state, LogicalPlan input, Attribute seed, NodeBinding node) {
        LogicalPlan plan = GraphPlans.distinctValues(state.source(), input, seed, state.options.maxFrontier());
        state.run(plan, List.of(seed), blocks -> onInput(state, blocks[0], node));
    }

    private static void onInput(MatchState state, Block keyBlock, NodeBinding node) {
        GraphKeys keys = state.keys(0);
        try (Ints ids = state.ints(); BitArray seen = new BitArray(16, state.bigArrays)) {
            for (int p = 0; p < keyBlock.getPositionCount(); p++) {
                int first = keyBlock.getFirstValueIndex(p);
                for (int v = first; v < first + keyBlock.getValueCount(p); v++) {
                    int id = keys.add(keyBlock, v);
                    if (seen.getAndSet(id) == false) {
                        ids.add(id);
                    }
                }
            }
            state.bound(ids, keys, state.options.maxFrontier());
            ids.sort(keys::compare);
            state.setBindings(
                state.extend(null, ids.size(), ids, c -> state.nodeColumn(c, 0) == ColumnKind.NODE_KEY ? state.keyColumn(keys, ids) : null)
            );
        }
        if (node.child() >= 0 && state.bindings().size() > 0) {
            new NodeCheck(state, 0, node).start();
        }
    }

    /** The first node's rows: each distinct key starts a match. */
    private static void onRows(MatchState state, Block[] blocks, List<Attribute> columns, Attribute key, GraphKeys keys) {
        Block keyBlock = blocks[columns.indexOf(key)];
        if (keyBlock.getPositionCount() > state.options.maxFrontier()) {
            state.limitHit(GraphMatchOptions.MAX_FRONTIER);
        }
        try (
            Ints rowOf = state.ints();
            Ints order = state.ints();
            BitArray seen = new BitArray(16, state.bigArrays);
            LongHash firstRow = new LongHash(16, state.bigArrays)
        ) {
            for (int p = 0; p < keyBlock.getPositionCount(); p++) {
                int first = keyBlock.getFirstValueIndex(p);
                for (int v = first; v < first + keyBlock.getValueCount(p); v++) {
                    int id = keys.add(keyBlock, v);
                    if (seen.getAndSet(id) == false) {
                        firstRow.add(id);
                        rowOf.add(p);
                        order.add(id);
                    }
                }
            }
            state.bound(order, keys, state.options.maxFrontier());
            try (Ints ids = Ints.identity(state.ints(), order.size()); Ints rows = Ints.identity(state.ints(), order.size())) {
                order.sort(keys::compare);
                for (int k = 0; k < order.size(); k++) {
                    ids.set(k, order.get(k));
                    rows.set(k, rowOf.get((int) firstRow.find(order.get(k))));
                }
                state.setBindings(state.extend(null, ids.size(), ids, c -> state.nodeStep(c, 0, keys, ids, rows, blocks, columns)));
            }
        }
    }
}
