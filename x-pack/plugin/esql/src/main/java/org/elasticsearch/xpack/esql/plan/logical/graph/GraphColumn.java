/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.elasticsearch.core.Nullable;

import java.util.List;
import java.util.Locale;

/**
 * What a column is in a graph, as {@code DESCRIBE} reports it: the node or edge type it belongs to, what the graph
 * declares it as, and the node type whose keys it holds. That is what a query needs to write a {@code MATCH}.
 *
 * @param element    the label of the node or edge type, or null for a column of the walk itself such as {@code _path}
 * @param role       what the graph declares the column as, or null for any other column
 * @param references the label of the node type whose keys the column holds, for the endpoints of an edge and a path
 */
public record GraphColumn(@Nullable String element, @Nullable Role role, @Nullable String references) {

    /** The declarations of a graph that name a column. */
    public enum Role {
        /** The {@code KEY} of a node type. */
        KEY,
        /** The column an edge type reads its source node from, left of the arrow in {@code ON}. */
        SOURCE,
        /** A column an edge type reads its target node from, right of the arrow in {@code ON}. */
        TARGET,
        /** The {@code TIME} of an edge type, which every walk over it must filter on. */
        TIME;

        public String label() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** A column of node type {@code label} identified by {@code key}. */
    public static GraphColumn ofNode(String label, String key, String column) {
        return new GraphColumn(label, column.equals(key) ? Role.KEY : null, null);
    }

    /** A column of edge type {@code label}, from {@code srcLabel} to {@code dstLabel}. */
    public static GraphColumn ofEdge(
        String label,
        String srcLabel,
        String dstLabel,
        String srcKey,
        List<String> dstKeys,
        @Nullable String time,
        String column
    ) {
        if (column.equals(srcKey)) {
            return new GraphColumn(label, Role.SOURCE, srcLabel);
        }
        if (dstKeys.contains(column)) {
            return new GraphColumn(label, Role.TARGET, dstLabel);
        }
        return new GraphColumn(label, column.equals(time) ? Role.TIME : null, null);
    }
}
