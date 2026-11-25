/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querydsl.query;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.LowercaseNormalizer;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/** The keys of a block match what the {@code terms} query of the same values matches, on each type with a set query. */
public class JoinKeysQueryBuilderTests extends MapperServiceTestCase {

    public void testKeyword() throws IOException {
        assertSameAsTerms("keyword", DataType.KEYWORD, List.of(new BytesRef("a"), new BytesRef("b")), List.of("a", "b"));
    }

    /** The field normalizes the keys, as it does those of a {@code terms} query. */
    public void testNormalizedKeyword() throws IOException {
        SearchExecutionContext context = context("""
            { "_doc": { "properties": { "k": { "type": "keyword", "normalizer": "lowercase" } } } }""");
        Block keys = keys(DataType.KEYWORD, List.of(new BytesRef("A")));
        Query query = new JoinKeysQueryBuilder(List.of("k"), DataType.KEYWORD, keys).toQuery(context);
        assertThat(query, equalTo(QueryBuilders.termsQuery("k", "A").toQuery(context)));
    }

    public void testIp() throws IOException {
        BytesRef ip = new BytesRef(InetAddressPoint.encode(InetAddresses.forString("10.0.0.1")));
        assertSameAsTerms("ip", DataType.IP, List.of(ip), List.of("10.0.0.1"));
    }

    public void testLong() throws IOException {
        assertSameAsTerms("long", DataType.LONG, List.of(1L, 7L), List.of(1L, 7L));
    }

    public void testInteger() throws IOException {
        assertSameAsTerms("integer", DataType.INTEGER, List.of(1, 7), List.of(1, 7));
    }

    public void testDouble() throws IOException {
        assertSameAsTerms("double", DataType.DOUBLE, List.of(1.5, -2.0), List.of(1.5, -2.0));
    }

    public void testBoolean() throws IOException {
        assertSameAsTerms("boolean", DataType.BOOLEAN, List.of(true), List.of(true));
    }

    /** Any of the fields holding a key matches. */
    public void testSeveralFields() throws IOException {
        SearchExecutionContext context = context("""
            { "_doc": { "properties": { "a": { "type": "keyword" }, "b": { "type": "keyword" } } } }""");
        Block keys = keys(DataType.KEYWORD, List.of(new BytesRef("x")));
        Query query = new JoinKeysQueryBuilder(List.of("a", "b"), DataType.KEYWORD, keys).toQuery(context);
        BooleanQuery expected = new BooleanQuery.Builder().add(
            QueryBuilders.termsQuery("a", "x").toQuery(context),
            BooleanClause.Occur.SHOULD
        ).add(QueryBuilders.termsQuery("b", "x").toQuery(context), BooleanClause.Occur.SHOULD).build();
        assertThat(query, equalTo(expected));
    }

    /** A shard without the field has no document holding a key. */
    public void testMissingField() throws IOException {
        SearchExecutionContext context = context("""
            { "_doc": { "properties": { "other": { "type": "keyword" } } } }""");
        Query query = new JoinKeysQueryBuilder(List.of("k"), DataType.KEYWORD, keys(DataType.KEYWORD, List.of(new BytesRef("x")))).toQuery(
            context
        );
        assertThat(query, instanceOf(MatchNoDocsQuery.class));
    }

    /** No key, no document. */
    public void testNoKeys() throws IOException {
        SearchExecutionContext context = context("""
            { "_doc": { "properties": { "k": { "type": "keyword" } } } }""");
        Query query = new JoinKeysQueryBuilder(List.of("k"), DataType.KEYWORD, keys(DataType.KEYWORD, List.of())).toQuery(context);
        assertThat(query, instanceOf(MatchNoDocsQuery.class));
    }

    /** A shard that cannot query the field reads every document, which the join then checks. */
    public void testShardThatCannotQueryReadsEveryDocument() throws IOException {
        SearchExecutionContext context = context("""
            { "_doc": { "properties": { "k": { "type": "keyword", "doc_values": false } } } }""");
        Query query = new JoinKeysQueryBuilder(List.of("k"), DataType.KEYWORD, keys(DataType.KEYWORD, List.of(new BytesRef("x")))).toQuery(
            context
        );
        assertThat(query, instanceOf(MatchAllDocsQuery.class));
    }

    private void assertSameAsTerms(String fieldType, DataType type, List<Object> blockValues, List<Object> termsValues) throws IOException {
        SearchExecutionContext context = context(String.format(Locale.ROOT, """
            { "_doc": { "properties": { "k": { "type": "%s" } } } }""", fieldType));
        Query query = new JoinKeysQueryBuilder(List.of("k"), type, keys(type, blockValues)).toQuery(context);
        assertThat(query, equalTo(QueryBuilders.termsQuery("k", termsValues).toQuery(context)));
    }

    private static Block keys(DataType type, List<Object> values) {
        BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();
        ElementType elementType = PlannerUtils.toElementType(type);
        try (Block.Builder builder = elementType.newBlockBuilder(values.size(), blockFactory)) {
            for (Object value : values) {
                BlockUtils.appendValue(builder, value, elementType);
            }
            return builder.build();
        }
    }

    /** The default analyzer, and a {@code lowercase} normalizer for the keywords that normalize their values. */
    @Override
    protected IndexAnalyzers createIndexAnalyzers(IndexSettings indexSettings) {
        return IndexAnalyzers.of(
            Map.of("default", new NamedAnalyzer("default", AnalyzerScope.INDEX, new StandardAnalyzer())),
            Map.of("lowercase", new NamedAnalyzer("lowercase", AnalyzerScope.INDEX, new LowercaseNormalizer()))
        );
    }

    private SearchExecutionContext context(String mapping) throws IOException {
        return createSearchExecutionContext(createMapperService(mapping));
    }
}
