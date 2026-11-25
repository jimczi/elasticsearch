/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.ColumnKind;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.SharedLocalSupplier;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Keeps the matches that pass a condition on several elements, like {@code TO host AS dc WHERE dc.site != h.site},
 * once the last of them is read: a query with the {@code WHERE} over the columns it names, as a relation.
 */
final class ConditionCheck implements Releasable {
    private final MatchState state;
    private final SharedLocalSupplier rows;

    private ConditionCheck(MatchState state, SharedLocalSupplier rows) {
        this.state = state;
        this.rows = rows;
    }

    static void start(MatchState state, Expression condition) {
        Bindings bindings = state.bindings();
        List<Attribute> output = state.match.matchOutput();
        Set<Attribute> read = new LinkedHashSet<>();
        condition.forEachDown(Attribute.class, read::add);
        List<Attribute> columns = new ArrayList<>(read.size() + 1);
        Attribute position = new ReferenceAttribute(state.source(), null, "$$position", DataType.INTEGER, Nullability.FALSE, null, true);
        columns.add(position);
        Block[] blocks = new Block[read.size() + 1];
        try {
            blocks[0] = state.blockFactory.newIntRangeVector(0, bindings.size()).asBlock();
            int b = 1;
            for (Attribute attribute : read) {
                columns.add(attribute);
                int c = output.indexOf(attribute);
                if (state.match.columns().get(c).kind() == ColumnKind.BY) {
                    blocks[b++] = state.windowColumn(state.match.columns().get(c).index());
                } else {
                    blocks[b] = bindings.columns[c];
                    blocks[b++].incRef();
                }
            }
        } catch (RuntimeException e) {
            Releasables.closeExpectNoException(blocks);
            throw e;
        }
        ConditionCheck check = new ConditionCheck(state, new SharedLocalSupplier(new Page(blocks)));
        state.begin(check);
        LocalRelation matches = new LocalRelation(state.source(), columns, check.rows);
        Filter passing = new Filter(condition.source(), matches, condition);
        state.run(new Project(state.source(), passing, List.<NamedExpression>of(position)), List.of(position), check::onRows);
    }

    private void onRows(Block[] blocks) {
        IntBlock passing = (IntBlock) blocks[0];
        Bindings bindings = state.bindings();
        try (Ints from = state.ints(); Ints keys = state.ints()) {
            for (int p = 0; p < passing.getPositionCount(); p++) {
                from.add(passing.getInt(passing.getFirstValueIndex(p)));
            }
            // the query may return the passing rows in any order, the matches keep theirs
            from.sort(Integer::compare);
            for (int k = 0; k < from.size(); k++) {
                keys.add(bindings.key(from.get(k)));
            }
            state.setBindings(state.extend(from, from.size(), keys, c -> null));
        } finally {
            state.end(this);
        }
    }

    @Override
    public void close() {
        rows.close();
    }
}
