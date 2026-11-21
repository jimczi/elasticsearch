/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate.operator.comparison;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;
import java.util.List;

public class AnyValueInSerializationTests extends AbstractExpressionSerializationTests<AnyValueIn> {
    @Override
    protected AnyValueIn createTestInstance() {
        Source source = randomSource();
        Expression value = randomChild();
        List<Expression> keys = randomList(1, 10, AbstractExpressionSerializationTests::randomChild);
        return new AnyValueIn(source, value, keys);
    }

    @Override
    protected AnyValueIn mutateInstance(AnyValueIn instance) throws IOException {
        Expression value = instance.value();
        List<Expression> keys = instance.keys();
        if (randomBoolean()) {
            value = randomValueOtherThan(value, AbstractExpressionSerializationTests::randomChild);
        } else {
            keys = randomValueOtherThan(keys, () -> randomList(1, 10, AbstractExpressionSerializationTests::randomChild));
        }
        return new AnyValueIn(instance.source(), value, keys);
    }
}
