/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.graph;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.util.List;

/**
 * The walk as written in {@code MATCH}: nodes alternating with edges, so one more node than edges, as the grammar produces
 * them. The conditions are kept here, unresolved, until {@link GraphMatch} binds each node and edge to its source plan.
 *
 * @param mode which routes come back from a step with {@code HOPS}
 * @param cost what {@code MIN} and {@code MAX} compare routes by, {@code null} for the other modes
 * @param by   the edge columns of {@code BY}: a separate walk for each of their values
 */
public record GraphPattern(Mode mode, @Nullable Cost cost, List<NodePattern> nodes, List<EdgePattern> edges, List<String> by) {

    /**
     * Which routes a step with {@code HOPS} returns. All but {@code ALL} keep one route per start and end: any of them,
     * one with the fewest hops, or the one of lowest or highest {@link Cost}.
     */
    public enum Mode {
        ANY,
        SHORTEST,
        MIN,
        MAX,
        ALL
    }

    /** The cost of a route, {@code function} over the {@code field} of each link of the edge named {@code variable}. */
    public record Cost(Source source, Function function, String variable, String field) {

        public enum Function {
            SUM,
            MIN,
            MAX
        }
    }

    public enum Direction {
        OUT,
        IN,
        BOTH
    }

    public record NodePattern(Source source, @Nullable String variable, String label, @Nullable Expression where) {}

    /**
     * An edge, with {@code minHops == maxHops == 1} unless it has {@code HOPS}, which makes it {@code quantified}. Several
     * {@code labels} match an edge of any of the types.
     */
    public record EdgePattern(
        Source source,
        @Nullable String variable,
        List<String> labels,
        Direction direction,
        @Nullable Expression where,
        int minHops,
        int maxHops,
        boolean quantified
    ) {}
}
