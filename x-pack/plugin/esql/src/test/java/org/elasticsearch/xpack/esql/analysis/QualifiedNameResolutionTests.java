/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerRules.NameIndex;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.NamedExpressions;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * How names resolve against columns that carry a qualifier, like the fields of a {@code MATCH} variable: a column is named by
 * its display name, {@code a.owner}, and {@code [a].[owner]} names it exactly. Each case runs on the scanning resolver and on
 * the name index the analyzer builds for wide outputs, which must agree.
 */
public class QualifiedNameResolutionTests extends ESTestCase {

    private final Attribute owner = attribute(null, "owner");
    private final Attribute aOwner = attribute("a", "owner");
    private final Attribute bOwner = attribute("b", "owner");
    private final Attribute aRisk = attribute("a", "risk");

    public void testDisplayName() {
        assertThat(aOwner.displayName(), equalTo("a.owner"));
        assertThat(owner.displayName(), equalTo("owner"));
        assertThat(aOwner.qualifiedName(), equalTo("[a].[owner]"));
    }

    public void testQualifiedNameIsExact() {
        assertResolves(List.of(owner, aOwner, bOwner), reference("a", "owner"), aOwner);
        assertResolves(List.of(owner, aOwner, bOwner), reference("b", "owner"), bOwner);
    }

    public void testDottedNameIsTheDisplayName() {
        assertResolves(List.of(owner, aOwner, bOwner), reference(null, "a.owner"), aOwner);
    }

    /** A bare name never reaches into a qualifier, so adding a variable does not change what {@code owner} means. */
    public void testBareNameIsOnlyThePlainColumn() {
        assertResolves(List.of(owner, aOwner, bOwner), reference(null, "owner"), owner);
        assertNothing(List.of(aOwner, bOwner), reference(null, "owner"));
    }

    /** A real dotted field wins over a qualified column with the same display name. */
    public void testPlainColumnWinsOverQualified() {
        Attribute dotted = attribute(null, "a.owner");
        assertResolves(List.of(aOwner, dotted), reference(null, "a.owner"), dotted);
        assertResolves(List.of(aOwner, dotted), reference("a", "owner"), aOwner);
    }

    /** A qualifier no column carries adds nothing: {@code [employees].[languages]} is {@code languages}. */
    public void testUnknownQualifierNamesThePlainColumn() {
        assertResolves(List.of(owner, aRisk), reference("employees", "owner"), owner);
    }

    /** A known qualifier with a field it does not have is not found, even if a plain column has that name. */
    public void testKnownQualifierWithoutTheField() {
        assertNothing(List.of(owner, aRisk), reference("a", "owner"));
    }

    public void testAmbiguityShowsDisplayNames() {
        Attribute again = attribute("a", "owner");
        for (Function<List<Attribute>, List<Attribute>> resolver : resolvers(reference("a", "owner"))) {
            VerificationException e = expectThrows(VerificationException.class, () -> resolver.apply(List.of(aOwner, again)));
            assertThat(e.getMessage(), containsString("Found ambiguous reference to [[a].[owner]]"));
            assertThat(e.getMessage(), containsString("[a.owner]"));
        }
    }

    /** Columns with the same name but different qualifiers are two columns; one with the same display name shadows. */
    public void testMergeByDisplayName() {
        assertThat(NamedExpressions.mergeOutputAttributes(List.of(bOwner), List.of(owner, aOwner)), contains(owner, aOwner, bOwner));
        Alias shadow = new Alias(EMPTY, "a.owner", Literal.keyword(EMPTY, "x"));
        List<Attribute> merged = NamedExpressions.mergeOutputAttributes(List.of(shadow.toAttribute()), List.of(owner, aOwner));
        assertThat(Expressions.displayNames(merged), contains("owner", "a.owner"));
        assertThat(merged.get(1).qualifier(), equalTo(null));
    }

    /** {@code RENAME [a].[owner] AS owner} renames the qualified column and replaces the plain one it now shadows. */
    public void testRenameQualified() {
        LocalRelation input = new LocalRelation(EMPTY, List.of(owner, aOwner, bOwner), EmptyLocalSupplier.EMPTY);
        Rename rename = new Rename(EMPTY, input, List.of(new Alias(EMPTY, "owner", reference("a", "owner"))));
        List<NamedExpression> projections = Analyzer.ResolveRefs.projectionsForRename(rename, input.output(), null);
        assertThat(projections.stream().map(Expressions::columnName).toList(), contains("owner", "b.owner"));
        assertThat(as(projections.getFirst(), Alias.class).child(), equalTo(aOwner));
    }

    /** {@code RENAME [q].[owner] AS owner}, with a qualifier no column carries, keeps the plain column as it is. */
    public void testRenameUnknownQualifierToItself() {
        LocalRelation input = new LocalRelation(EMPTY, List.of(owner, aRisk), EmptyLocalSupplier.EMPTY);
        Rename rename = new Rename(EMPTY, input, List.of(new Alias(EMPTY, "owner", reference("employees", "owner"))));
        assertThat(Analyzer.ResolveRefs.projectionsForRename(rename, input.output(), null), contains(owner, aRisk));
    }

    private void assertResolves(List<Attribute> columns, UnresolvedAttribute reference, Attribute expected) {
        for (Function<List<Attribute>, List<Attribute>> resolver : resolvers(reference)) {
            List<Attribute> resolved = resolver.apply(columns);
            assertThat(resolved.size(), equalTo(1));
            assertThat(resolved.getFirst().id(), equalTo(expected.id()));
        }
    }

    private void assertNothing(List<Attribute> columns, UnresolvedAttribute reference) {
        for (Function<List<Attribute>, List<Attribute>> resolver : resolvers(reference)) {
            assertThat(resolver.apply(columns), empty());
        }
    }

    private static List<Function<List<Attribute>, List<Attribute>>> resolvers(UnresolvedAttribute reference) {
        return List.of(
            columns -> AnalyzerRules.maybeResolveAgainstList(reference, columns, a -> a),
            columns -> AnalyzerRules.maybeResolveAgainstList(reference, NameIndex.of(columns), a -> a)
        );
    }

    private static UnresolvedAttribute reference(String qualifier, String name) {
        return new UnresolvedAttribute(EMPTY, qualifier, name, null);
    }

    private static Attribute attribute(String qualifier, String name) {
        return new ReferenceAttribute(EMPTY, qualifier, name, DataType.KEYWORD, Nullability.TRUE, null, false);
    }
}
