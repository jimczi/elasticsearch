/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;

import java.util.Map;

/**
 * A plan whose output holds the values of columns of its children under new attributes, as a rename does, but
 * without an {@link Alias} that says so. {@code DESCRIBE} follows these copies like renames, so a copied column
 * keeps the field, unit and interval of the column it copies.
 */
public interface CopiesColumns {

    /**
     * The child column each copied output column holds, keyed by the id of the output column.
     */
    Map<NameId, Attribute> copiedColumns();
}
