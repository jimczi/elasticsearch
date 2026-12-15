/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;

import java.util.Collection;
import java.util.List;

/**
 * What a term, any-of, range or prefix query asks of a plain column, for a skip region to rule entries out. It holds
 * values only, so each kind of region derives what it needs from them.
 *
 * @param terms the values a term or any-of query looks for, or null for any other query
 */
record PlainSkipQuery(
    BytesRef lower,
    boolean includeLower,
    BytesRef upper,
    boolean includeUpper,
    BytesRef prefix,
    Collection<BytesRef> terms
) {

    static PlainSkipQuery range(BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper) {
        return new PlainSkipQuery(lower, includeLower, upper, includeUpper, null, null);
    }

    static PlainSkipQuery prefix(BytesRef prefix) {
        return new PlainSkipQuery(null, false, null, false, prefix, null);
    }

    /** The range of {@code term} alone, and the term. */
    static PlainSkipQuery term(BytesRef term) {
        return new PlainSkipQuery(term, true, term, true, null, List.of(term));
    }

    /** Any of {@code terms}, without bounds. */
    static PlainSkipQuery anyOf(Collection<BytesRef> terms) {
        return new PlainSkipQuery(null, false, null, false, null, terms);
    }
}
