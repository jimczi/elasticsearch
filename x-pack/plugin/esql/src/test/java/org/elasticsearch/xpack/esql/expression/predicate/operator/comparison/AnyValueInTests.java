/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate.operator.comparison;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.querydsl.query.MatchAll;
import org.elasticsearch.xpack.esql.core.querydsl.query.NotQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.querydsl.query.TermsQuery;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Unlike {@code IN}, which is null on a multi-valued position, {@link AnyValueIn} is true when
 * any value of the position is a key.
 */
public class AnyValueInTests extends ESTestCase {

    public void testKeywordPositions() {
        FieldAttribute field = field("pointers", DataType.KEYWORD);
        AnyValueIn anyIn = new AnyValueIn(Source.EMPTY, field, List.of(keyword("a"), keyword("c")));
        BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(5)) {
            builder.appendBytesRef(new BytesRef("a"));          // single value, a key
            builder.appendBytesRef(new BytesRef("b"));          // single value, not a key
            builder.beginPositionEntry();                        // multi-valued, one key
            builder.appendBytesRef(new BytesRef("b"));
            builder.appendBytesRef(new BytesRef("c"));
            builder.endPositionEntry();
            builder.beginPositionEntry();                        // multi-valued, no key
            builder.appendBytesRef(new BytesRef("b"));
            builder.appendBytesRef(new BytesRef("d"));
            builder.endPositionEntry();
            builder.appendNull();                                // missing
            assertResults(anyIn, field, builder.build(), true, false, true, false, false);
        }
    }

    public void testLongPositions() {
        FieldAttribute field = field("ids", DataType.LONG);
        AnyValueIn anyIn = new AnyValueIn(Source.EMPTY, field, List.of(new Literal(Source.EMPTY, 7L, DataType.LONG)));
        BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(3)) {
            builder.appendLong(7);
            builder.beginPositionEntry();
            builder.appendLong(1);
            builder.appendLong(7);
            builder.endPositionEntry();
            builder.appendLong(8);
            assertResults(anyIn, field, builder.build(), true, true, false);
        }
    }

    public void testKeysMustBeConstants() {
        FieldAttribute field = field("pointers", DataType.KEYWORD);
        AnyValueIn anyIn = new AnyValueIn(Source.EMPTY, field, List.of(field("other", DataType.KEYWORD)));
        assertTrue(anyIn.typeResolved().unresolved());
    }

    /** Keys are compared without widening, so an integer key cannot look up a long value. */
    public void testKeysMustHaveTheValueType() {
        FieldAttribute ids = field("ids", DataType.LONG);
        assertTrue(new AnyValueIn(Source.EMPTY, ids, List.of(new Literal(Source.EMPTY, 7, DataType.INTEGER))).typeResolved().unresolved());
        assertFalse(new AnyValueIn(Source.EMPTY, ids, List.of(new Literal(Source.EMPTY, 7L, DataType.LONG))).typeResolved().unresolved());
        assertFalse(new AnyValueIn(Source.EMPTY, ids, List.of(Literal.NULL)).typeResolved().unresolved());
        FieldAttribute text = field("message", DataType.TEXT);
        assertFalse(new AnyValueIn(Source.EMPTY, text, List.of(keyword("a"))).typeResolved().unresolved());
    }

    public void testNullKeysMatchNothing() {
        FieldAttribute field = field("pointers", DataType.KEYWORD);
        AnyValueIn anyIn = new AnyValueIn(Source.EMPTY, field, List.of(keyword("a"), Literal.NULL));
        BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(3)) {
            builder.appendBytesRef(new BytesRef("a"));
            builder.appendBytesRef(new BytesRef("b"));
            builder.appendNull();
            assertResults(anyIn, field, builder.build(), true, false, false);
        }
    }

    /** {@code -0.0 == 0.0}, as with {@code ==}. */
    public void testNegativeZero() {
        FieldAttribute field = field("ratio", DataType.DOUBLE);
        AnyValueIn anyIn = new AnyValueIn(Source.EMPTY, field, List.of(new Literal(Source.EMPTY, 0.0, DataType.DOUBLE)));
        BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();
        try (DoubleBlock.Builder builder = blockFactory.newDoubleBlockBuilder(2)) {
            builder.appendDouble(-0.0);
            builder.appendDouble(1.0);
            assertResults(anyIn, field, builder.build(), true, false);
        }
    }

    /** One terms query without the single-value wrapping of {@code IN}, and without the {@code null} keys. */
    public void testTermsQuery() {
        FieldAttribute field = field("pointers", DataType.KEYWORD);
        AnyValueIn anyIn = new AnyValueIn(Source.EMPTY, field, List.of(keyword("a"), Literal.NULL, keyword("b")));
        assertEquals(
            new TermsQuery(Source.EMPTY, "pointers", Set.of(new BytesRef("a"), new BytesRef("b"))),
            anyIn.asQuery(LucenePushdownPredicates.DEFAULT, TranslatorHandler.TRANSLATOR_HANDLER)
        );
    }

    public void testOnlyNullKeysMatchNoDocuments() {
        FieldAttribute field = field("pointers", DataType.KEYWORD);
        AnyValueIn anyIn = new AnyValueIn(Source.EMPTY, field, List.of(Literal.NULL));
        assertEquals(
            new NotQuery(Source.EMPTY, new MatchAll(Source.EMPTY)),
            anyIn.asQuery(LucenePushdownPredicates.DEFAULT, TranslatorHandler.TRANSLATOR_HANDLER)
        );
    }

    /** A text field is looked up on its keyword sub-field, with any of its values matching. */
    public void testTextTermsQuery() {
        EsField raw = new EsField("raw", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        FieldAttribute text = new FieldAttribute(
            Source.EMPTY,
            "message",
            new TextEsField("message", Map.of("raw", raw), false, false, EsField.TimeSeriesFieldType.NONE)
        );
        AnyValueIn anyIn = new AnyValueIn(Source.EMPTY, text, List.of(keyword("a")));
        Query query = anyIn.asQuery(LucenePushdownPredicates.DEFAULT, TranslatorHandler.TRANSLATOR_HANDLER);
        assertEquals(new TermsQuery(Source.EMPTY, "message.raw", Set.of(new BytesRef("a"))), query);
    }

    private static void assertResults(Expression expression, FieldAttribute field, Block input, boolean... expected) {
        Layout layout = new Layout.Builder().append(field).build();
        ExpressionEvaluator.Factory factory = EvalMapper.toEvaluator(FoldContext.small(), expression, layout);
        DriverContext context = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        try (ExpressionEvaluator evaluator = factory.get(context); BooleanBlock result = (BooleanBlock) evaluator.eval(new Page(input))) {
            assertEquals(expected.length, result.getPositionCount());
            for (int p = 0; p < expected.length; p++) {
                assertEquals("position " + p, expected[p], result.getBoolean(result.getFirstValueIndex(p)));
            }
        }
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }
}
