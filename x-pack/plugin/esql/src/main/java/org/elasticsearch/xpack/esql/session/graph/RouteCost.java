/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphPattern.Cost.Function;

/**
 * The cost of a route with {@code MIN(cost)} or {@code MAX(cost)}: how the costs of its links add up, and which of two costs is
 * better. A cost is held in a {@code long}, as it is for a whole number and as its bits for a double. One more link never makes
 * a cost better, which is what lets a walk drop the routes that are already worse.
 */
final class RouteCost {
    private final Function function;
    /** whether the lowest cost is the best */
    private final boolean lowest;
    /** whether the field is a whole number */
    private final boolean whole;
    final String field;

    private RouteCost(GraphPattern pattern, boolean whole) {
        this.function = pattern.cost().function();
        this.lowest = pattern.mode() == GraphPattern.Mode.MIN;
        this.whole = whole;
        this.field = pattern.cost().field();
    }

    /** The cost of the routes over edge {@code j}, or {@code null} when they have none. */
    @Nullable
    static RouteCost of(GraphMatch match, int j) {
        GraphPattern.Cost cost = match.pattern().cost();
        if (cost == null || cost.variable().equals(match.edgeBindings().get(j).variable()) == false) {
            return null;
        }
        Attribute column = GraphPlans.column(match.templates().get(match.edgeBindings().get(j).first().child()), cost.field());
        return new RouteCost(match.pattern(), column.dataType().isWholeNumber());
    }

    /** The links that can be followed: those with a cost, which cannot be negative in a total. */
    Expression usable(Source source, Attribute column) {
        if (function == Function.SUM) {
            return new GreaterThanOrEqual(source, column, Literal.integer(source, 0), null);
        }
        return new IsNotNull(source, column);
    }

    /** The best of several links between two nodes first. */
    Order bestFirst(Source source, Attribute column) {
        return new Order(source, column, lowest ? Order.OrderDirection.ASC : Order.OrderDirection.DESC, Order.NullsPosition.LAST);
    }

    /** Whether the link at {@code position} has a single cost, see {@link #link}. */
    static boolean has(Block block, int position) {
        return block.getValueCount(position) == 1;
    }

    /** The cost of the link at {@code position}. */
    static long link(Block block, int position) {
        int index = block.getFirstValueIndex(position);
        return switch (block) {
            case LongBlock longs -> longs.getLong(index);
            case IntBlock ints -> ints.getInt(index);
            case DoubleBlock doubles -> Double.doubleToRawLongBits(doubles.getDouble(index));
            default -> throw new IllegalStateException("a cost cannot be read from [" + block.elementType() + "]");
        };
    }

    /** The cost of a route of {@code hops} links that cost {@code cost}, with one more link. */
    long add(long cost, int hops, long link) {
        if (hops == 0) {
            return link;
        }
        if (function == Function.SUM) {
            if (whole) {
                // both are positive, so an overflow is negative
                long sum = cost + link;
                return sum < 0 ? Long.MAX_VALUE : sum;
            }
            return Double.doubleToRawLongBits(Double.longBitsToDouble(cost) + Double.longBitsToDouble(link));
        }
        boolean linkIsLower = compare(link, cost) < 0;
        return linkIsLower == (function == Function.MIN) ? link : cost;
    }

    /** Whether {@code a} is strictly better than {@code b}. */
    boolean better(long a, long b) {
        int cmp = compare(a, b);
        return lowest ? cmp < 0 : cmp > 0;
    }

    private int compare(long a, long b) {
        return whole ? Long.compare(a, b) : Double.compare(Double.longBitsToDouble(a), Double.longBitsToDouble(b));
    }

    Block.Builder newBuilder(MatchState state, int size) {
        return whole ? state.blockFactory.newLongBlockBuilder(size) : state.blockFactory.newDoubleBlockBuilder(size);
    }

    /** Append the cost of a route of {@code hops} links: the total of none is zero, and they have no lowest or highest one. */
    void append(Block.Builder builder, long cost, int hops) {
        if (hops == 0 && function != Function.SUM) {
            builder.appendNull();
        } else if (whole) {
            ((LongBlock.Builder) builder).appendLong(hops == 0 ? 0 : cost);
        } else {
            ((DoubleBlock.Builder) builder).appendDouble(hops == 0 ? 0 : Double.longBitsToDouble(cost));
        }
    }
}
