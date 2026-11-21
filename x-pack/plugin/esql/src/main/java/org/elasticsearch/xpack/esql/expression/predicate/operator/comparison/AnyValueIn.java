/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate.operator.comparison;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.VersionedNamedWriteable;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.querydsl.query.MatchAll;
import org.elasticsearch.xpack.esql.core.querydsl.query.NotQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * True when any value of {@code value} is one of {@code keys}.
 * <p>
 * {@code IN} is {@code null} on a multi-valued field, but {@code STATS … BY} adds such a row to the group of each
 * value, and {@code MATCH} makes it a node of each key. The optimizer copies a filter on these keys to their source
 * as this predicate, which keeps every row the filter may need. On an indexed field it is a terms query, with no
 * single-value wrapping. It is not a function users can call.
 */
public class AnyValueIn extends EsqlScalarFunction implements TranslationAware, VersionedNamedWriteable {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "AnyValueIn",
        AnyValueIn::new
    );

    public static final TransportVersion ESQL_ANY_VALUE_IN = TransportVersion.fromName("esql_graph_match");

    public AnyValueIn(Source source, Expression value, List<Expression> keys) {
        super(source, CollectionUtils.combine(List.of(value), keys));
    }

    private AnyValueIn(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteableCollectionAsList(Expression.class)
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(value());
        out.writeNamedWriteableCollection(keys());
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return ESQL_ANY_VALUE_IN;
    }

    /**
     * Whether values of this type can be looked up. {@code unsigned_long} is excluded: its blocks hold an encoded
     * long that only its own comparisons decode.
     */
    public static boolean supports(DataType type) {
        if (type == DataType.UNSIGNED_LONG) {
            return false;
        }
        return switch (PlannerUtils.toElementType(type)) {
            case BYTES_REF, LONG, INT, DOUBLE, BOOLEAN -> true;
            case FLOAT, NULL, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE, DOUBLE_RANGE ->
                false;
        };
    }

    /**
     * Whether {@code value} can be looked up among {@code keys}. The keys are compared as they are, without the
     * numeric widening {@code ==} applies, so each must have the type of the value, or be {@code null}.
     */
    public static boolean accepts(Expression value, List<Expression> keys) {
        if (supports(value.dataType()) == false || Expressions.foldable(keys) == false) {
            return false;
        }
        for (Expression key : keys) {
            DataType type = key.dataType();
            if (type != DataType.NULL
                && type != value.dataType()
                && (DataType.isString(type) && DataType.isString(value.dataType())) == false) {
                return false;
            }
        }
        return true;
    }

    public Expression value() {
        return children().getFirst();
    }

    public List<Expression> keys() {
        return children().subList(1, children().size());
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    @Override
    public Nullability nullable() {
        return Nullability.FALSE;
    }

    @Override
    protected TypeResolution resolveType() {
        if (accepts(value(), keys()) == false) {
            return new TypeResolution("keys of [" + sourceText() + "] must be constants of the type of the value");
        }
        return TypeResolution.TYPE_RESOLVED;
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new AnyValueIn(source(), newChildren.getFirst(), newChildren.subList(1, newChildren.size()));
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, AnyValueIn::new, value(), keys());
    }

    @Override
    public Translatable translatable(LucenePushdownPredicates pushdownPredicates) {
        return pushdownPredicates.isPushableFieldAttribute(value()) ? Translatable.YES : Translatable.NO;
    }

    /**
     * The terms query of the same {@code IN}, which skips the {@code null} keys and knows how each type is indexed.
     * {@code IN} wraps it in a single-value query through the handler; called directly, any value of the field
     * may match.
     */
    @Override
    public Query asQuery(LucenePushdownPredicates pushdownPredicates, TranslatorHandler handler) {
        if (keys().stream().allMatch(Expressions::isGuaranteedNull)) {
            return new NotQuery(source(), new MatchAll(source()));
        }
        return new In(source(), value(), keys()).translate(pushdownPredicates, handler);
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        if (accepts(value(), keys()) == false) {
            throw EsqlIllegalArgumentException.illegalDataType(value().dataType());
        }
        ElementType type = PlannerUtils.toElementType(value().dataType());
        Set<Object> folded = new HashSet<>();
        for (Expression key : keys()) {
            Object value = key.fold(toEvaluator.foldCtx());
            if (value != null) {
                folded.add(value instanceof Double d ? normalize(d) : value);
            }
        }
        return new EvaluatorFactory(toEvaluator.apply(value()), Set.copyOf(folded), type);
    }

    /** {@code -0.0 == 0.0} like {@code ==}, which {@link Double#equals} does not see. */
    private static double normalize(double value) {
        return value == 0.0 ? 0.0 : value;
    }

    private record EvaluatorFactory(ExpressionEvaluator.Factory value, Set<Object> keys, ElementType type)
        implements
            ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new Evaluator(value.get(context), keys, type, context.blockFactory());
        }

        @Override
        public String toString() {
            return "AnyValueInEvaluator[value=" + value + ", keys=" + keys.size() + "]";
        }
    }

    /** Looks every value of a position up in the key set. */
    private record Evaluator(ExpressionEvaluator value, Set<Object> keys, ElementType type, BlockFactory blockFactory)
        implements
            ExpressionEvaluator {

        private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(Evaluator.class);

        @Override
        public Block eval(Page page) {
            try (Block block = value.eval(page)) {
                int positions = page.getPositionCount();
                try (BooleanVector.FixedBuilder result = blockFactory.newBooleanVectorFixedBuilder(positions)) {
                    BytesRef scratch = new BytesRef();
                    for (int p = 0; p < positions; p++) {
                        result.appendBoolean(anyIn(block, p, scratch));
                    }
                    return result.build().asBlock();
                }
            }
        }

        private boolean anyIn(Block block, int position, BytesRef scratch) {
            int first = block.getFirstValueIndex(position);
            int end = first + block.getValueCount(position);
            for (int i = first; i < end; i++) {
                Object value = switch (type) {
                    case BYTES_REF -> ((BytesRefBlock) block).getBytesRef(i, scratch);
                    case LONG -> ((LongBlock) block).getLong(i);
                    case INT -> ((IntBlock) block).getInt(i);
                    case DOUBLE -> normalize(((DoubleBlock) block).getDouble(i));
                    case BOOLEAN -> ((BooleanBlock) block).getBoolean(i);
                    default -> throw new IllegalStateException("unsupported type [" + type + "]");
                };
                if (keys.contains(value)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public long baseRamBytesUsed() {
            return BASE_RAM_BYTES_USED + value.baseRamBytesUsed();
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(value);
        }

        @Override
        public String toString() {
            return "AnyValueInEvaluator[value=" + value + ", keys=" + keys.size() + "]";
        }
    }
}
