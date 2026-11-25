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
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.NodeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.List;

/**
 * Keep the bindings whose last node is in the node template, reading the keys in batches of {@code graph_keys_per_query}, and
 * fill in the node's columns. Applies the node predicates of the pattern, which the template carries.
 */
final class NodeCheck implements Releasable {
    private final MatchState state;
    private final int i;
    private final LogicalPlan template;
    private final Attribute key;
    private final List<Attribute> columns;
    private final GraphKeys keys;
    /** the distinct keys of the bindings, and whether each was asked for */
    private final Ints wanted;
    private final BitArray asked;
    /** the first node row found for each key, keyed by its id */
    private final LongHash found;
    private final Block.Builder[] rows;
    private int offset;

    NodeCheck(MatchState state, int i, NodeBinding node) {
        this.state = state;
        this.i = i;
        this.template = state.template(node.child());
        this.key = GraphPlans.column(template, node.key());
        this.columns = state.nodeColumns(i, node, template, key);
        this.keys = state.keys(i);
        this.wanted = state.ints();
        this.rows = new Block.Builder[columns.size()];
        state.begin(this);
        this.asked = new BitArray(16, state.bigArrays);
        this.found = new LongHash(16, state.bigArrays);
        for (int c = 0; c < rows.length; c++) {
            ElementType type = PlannerUtils.toElementType(columns.get(c).dataType());
            // documents come numbered, see LateFields
            rows[c] = (type == ElementType.DOC ? ElementType.INT : type).newBlockBuilder(16, state.blockFactory);
        }
        Bindings bindings = state.bindings();
        for (int p = 0; p < bindings.size(); p++) {
            int id = bindings.key(p);
            if (asked.getAndSet(id) == false) {
                wanted.add(id);
            }
        }
    }

    void start() {
        int end = Math.min(wanted.size(), offset + state.keysPerQuery);
        LocalRelation batch = state.keyRelation(keys, wanted, offset, end, key.dataType());
        offset = end;
        LogicalPlan joined = GraphPlans.joinKeys(state.source(), template, List.of(key), batch);
        state.run(GraphPlans.firstRowPerKey(state.source(), joined, columns, key, state.options.maxRows()), columns, this::onRows);
    }

    private void onRows(Block[] blocks) {
        Block keyBlock = blocks[columns.indexOf(key)];
        if (keyBlock.getPositionCount() > state.options.maxRows()) {
            state.limitHit(GraphMatchOptions.MAX_ROWS);
        }
        for (int p = 0; p < keyBlock.getPositionCount(); p++) {
            int first = keyBlock.getFirstValueIndex(p);
            for (int v = first; v < first + keyBlock.getValueCount(p); v++) {
                int id = keys.find(keyBlock, v);
                if (id >= 0 && asked.get(id) && found.add(id) >= 0) {
                    for (int c = 0; c < rows.length; c++) {
                        rows[c].copyFrom(blocks[c], p, p + 1);
                    }
                }
            }
        }
        if (offset < wanted.size()) {
            start();
            return;
        }
        Block[] nodeRows = Block.Builder.buildAll(rows);
        Bindings bindings = state.bindings();
        try (Ints from = state.ints(); Ints rowOf = state.ints(); Ints next = state.ints()) {
            for (int p = 0; p < bindings.size(); p++) {
                int id = bindings.key(p);
                long row = found.find(id);
                if (row >= 0) {
                    from.add(p);
                    rowOf.add((int) row);
                    next.add(id);
                }
            }
            state.setBindings(state.extend(from, from.size(), next, c -> state.nodeStep(c, i, keys, next, rowOf, nodeRows, columns)));
        } finally {
            Releasables.closeExpectNoException(nodeRows);
            state.end(this);
        }
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(Releasables.wrap(rows), wanted, asked, found);
    }
}
