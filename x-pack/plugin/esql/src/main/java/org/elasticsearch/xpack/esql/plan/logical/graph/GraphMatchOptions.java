/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * The bounds of a {@code MATCH}, set with {@code WITH {...}}. They keep the work and the
 * coordinator state of a walk bounded; hitting one sets the {@code _truncated} column.
 *
 * @param maxFrontier the most distinct nodes expanded by one hop
 * @param maxNodes    the most nodes a step with {@code HOPS} visits, over all its starts
 * @param maxRows     the most routes returned, and the most links read by one query
 * @param maxDegree   the most links followed out of one node in one hop, or {@code null}. Which ones are followed when
 *                    there are more is not defined.
 * @param edges       {@code "output": "edges"}: the links a step with {@code HOPS} reaches, one row each, rather than one row
 *                    per route
 */
public record GraphMatchOptions(int maxFrontier, int maxNodes, int maxRows, @Nullable Integer maxDegree, boolean edges) {

    public static final int DEFAULT_MAX_FRONTIER = 10_000;
    public static final int DEFAULT_MAX_NODES = 100_000;
    public static final int DEFAULT_MAX_ROWS = 100_000;

    public static final String MAX_FRONTIER = "max_frontier";
    public static final String MAX_NODES = "max_nodes";
    public static final String MAX_ROWS = "max_rows";
    public static final String MAX_DEGREE = "max_degree";
    public static final String OUTPUT = "output";
    public static final String OUTPUT_PATHS = "paths";
    public static final String OUTPUT_EDGES = "edges";

    private static final Set<String> NAMES = new TreeSet<>(Set.of(MAX_FRONTIER, MAX_NODES, MAX_ROWS, MAX_DEGREE, OUTPUT));

    public static GraphMatchOptions of(@Nullable MapExpression options) {
        if (options == null) {
            return new GraphMatchOptions(DEFAULT_MAX_FRONTIER, DEFAULT_MAX_NODES, DEFAULT_MAX_ROWS, null, false);
        }
        Map<String, Expression> values = options.keyFoldedMap();
        return new GraphMatchOptions(
            value(values, MAX_FRONTIER, DEFAULT_MAX_FRONTIER),
            value(values, MAX_NODES, DEFAULT_MAX_NODES),
            value(values, MAX_ROWS, DEFAULT_MAX_ROWS),
            values.containsKey(MAX_DEGREE) ? value(values, MAX_DEGREE, 0) : null,
            edgesOutput(options)
        );
    }

    /** Whether {@code options} ask for {@code "output": "edges"}; any other value is reported by {@link #verify}. */
    public static boolean edgesOutput(@Nullable MapExpression options) {
        if (options == null) {
            return false;
        }
        return OUTPUT_EDGES.equals(text(options.keyFoldedMap().get(OUTPUT)));
    }

    @Nullable
    private static String text(@Nullable Expression value) {
        if (value == null || value.foldable() == false) {
            return null;
        }
        return value.fold(FoldContext.small()) instanceof BytesRef bytes ? bytes.utf8ToString() : null;
    }

    /** Reports unknown names, values that are not positive integer literals, and an unknown output. */
    public static void verify(@Nullable MapExpression options, GraphMatch match, Failures failures) {
        if (options == null) {
            return;
        }
        options.keyFoldedMap().forEach((name, value) -> {
            if (NAMES.contains(name) == false) {
                failures.add(fail(match, "unknown MATCH option [{}], expected one of {}", name, NAMES));
                return;
            }
            if (name.equals(OUTPUT)) {
                String output = text(value);
                if (OUTPUT_PATHS.equals(output) == false && OUTPUT_EDGES.equals(output) == false) {
                    failures.add(
                        fail(
                            match,
                            "MATCH option [{}] must be [{}] or [{}], got [{}]",
                            name,
                            OUTPUT_PATHS,
                            OUTPUT_EDGES,
                            value.sourceText()
                        )
                    );
                }
                return;
            }
            Object folded = value.foldable() ? value.fold(FoldContext.small()) : null;
            if ((folded instanceof Integer) == false || (Integer) folded <= 0) {
                failures.add(fail(match, "MATCH option [{}] must be a positive integer, got [{}]", name, value.sourceText()));
            }
        });
    }

    private static int value(Map<String, Expression> values, String name, int defaultValue) {
        Expression value = values.get(name);
        return value == null ? defaultValue : (Integer) value.fold(FoldContext.small());
    }

    /** The links read out of each node of a hop: one more than followed, to know that some were left out. */
    @Nullable
    public Integer perNodeReadLimit() {
        return maxDegree == null ? null : maxDegree + 1;
    }
}
