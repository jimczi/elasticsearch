/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querydsl.query;

import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.MaxClauseCountQueryVisitor;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.enrich.AbstractLookupService;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The documents where any of {@code fields} holds one of the keys of a join's build side: what a join against rows the
 * plan already holds can read, pushed into the scan of its probe side.
 * <p>
 * Each field is matched with its one set query, built on the shard from the build side's block, so the keys reach Lucene
 * as they are read, never as literals. The filter only needs to cover the rows the join can keep, the join checking
 * each of them, so a shard that cannot query a field reads all of its documents. It is built on the data node that runs
 * it, from the plan it received, so it is never serialized.
 */
public class JoinKeysQueryBuilder extends AbstractQueryBuilder<JoinKeysQueryBuilder> {
    private static final String NAME = "esql_join_keys";

    private final List<String> fields;
    private final DataType type;
    private final Block keys;

    /**
     * @param fields the fields whose values can be the probe key, any of them matching
     * @param type   the type of the fields and of the keys
     * @param keys   the build keys, one per position, owned by the plan that holds the build side
     */
    public JoinKeysQueryBuilder(List<String> fields, DataType type, Block keys) {
        this.fields = List.copyOf(fields);
        this.type = Objects.requireNonNull(type);
        this.keys = Objects.requireNonNull(keys);
    }

    public List<String> fields() {
        return fields;
    }

    @Override
    protected Query doToQuery(SearchExecutionContext context, MaxClauseCountQueryVisitor visitor) throws IOException {
        List<Query> perField = new ArrayList<>(fields.size());
        for (String field : fields) {
            MappedFieldType fieldType = context.getFieldType(field);
            if (fieldType == null) {
                // no document of this shard has the field: none matches through it
                continue;
            }
            // The keys are compared as the join reads them; a field the index normalizes matches the normalized keys, a
            // superset of what the join keeps.
            if (SearchContextStats.isQueryable(context, field, type, false) == false) {
                Query all = Queries.ALL_DOCS_INSTANCE;
                all.visit(visitor);
                return all;
            }
            perField.add(AbstractLookupService.termQueryList(fieldType, AliasFilter.EMPTY, 0, type).termsQuery(keys, context));
        }
        Query query;
        if (perField.isEmpty()) {
            query = new MatchNoDocsQuery("no field of [" + String.join(", ", fields) + "] on this shard");
        } else if (perField.size() == 1) {
            query = perField.getFirst();
        } else {
            BooleanQuery.Builder any = new BooleanQuery.Builder();
            for (Query q : perField) {
                any.add(q, BooleanClause.Occur.SHOULD);
            }
            query = any.build();
        }
        query.visit(visitor);
        return query;
    }

    @Override
    protected QueryBuilder doRewrite(QueryRewriteContext queryRewriteContext) {
        // Only the shard knows whether it can query the fields, so the query is built there
        return this;
    }

    /** The fields and the number of keys, not the keys: a build side may hold thousands. */
    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        builder.startArray("fields");
        for (String field : fields) {
            builder.value(field);
        }
        builder.endArray();
        builder.field("keys", keys.getPositionCount());
        printBoostAndQueryName(builder);
        builder.endObject();
    }

    @Override
    protected void doWriteTo(StreamOutput out) {
        throw new UnsupportedOperationException("Not serialized");
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        throw new UnsupportedOperationException("Not serialized");
    }

    /** By identity of the keys: they are the build side of one join, and comparing their values would read them all. */
    @Override
    protected boolean doEquals(JoinKeysQueryBuilder other) {
        return fields.equals(other.fields) && type == other.type && keys == other.keys;
    }

    @Override
    protected int doHashCode() {
        return Objects.hash(fields, type, System.identityHashCode(keys));
    }
}
