/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

public final class AnalyzerRules {

    public abstract static class AnalyzerRule<SubPlan extends LogicalPlan> extends Rule<SubPlan, LogicalPlan> {

        // transformUp (post-order) - that is first children and then the node
        // but with a twist; only if the tree is not resolved or analyzed
        @Override
        public final LogicalPlan apply(LogicalPlan plan) {
            return plan.transformUp(typeToken(), t -> t.analyzed() || skipResolved() && t.resolved() ? t : rule(t));
        }

        protected abstract LogicalPlan rule(SubPlan plan);

        protected boolean skipResolved() {
            return true;
        }
    }

    public abstract static class ParameterizedAnalyzerRule<SubPlan extends LogicalPlan, P> extends ParameterizedRule<
        SubPlan,
        LogicalPlan,
        P> {

        // transformUp (post-order) - that is first children and then the node
        // but with a twist; only if the tree is not resolved or analyzed
        public LogicalPlan apply(LogicalPlan plan, P context) {
            return plan.transformUp(typeToken(), t -> t.analyzed() || skipResolved() && t.resolved() ? t : rule(t, context));
        }

        protected abstract LogicalPlan rule(SubPlan plan, P context);

        protected boolean skipResolved() {
            return true;
        }
    }

    /**
     * The columns that {@code u} names, among {@code attrList}.
     * <ul>
     *     <li>An unqualified name matches a column's {@link Attribute#displayName()}. A plain column wins over a qualified
     *     one with the same display name, so {@code a.owner} is a field named {@code a.owner} when there is one.</li>
     *     <li>A qualified name {@code [q].[n]} matches the columns with that qualifier and name. When no column carries
     *     {@code q}, it names the plain column {@code n}: a qualifier the plan does not know adds nothing.</li>
     * </ul>
     */
    public static List<Attribute> maybeResolveAgainstList(
        UnresolvedAttribute u,
        Collection<Attribute> attrList,
        Function<Attribute, Attribute> fieldInspector
    ) {
        String qualifier = u.qualifier();
        String name = u.name();
        List<Attribute> plain = new ArrayList<>();
        List<Attribute> qualified = new ArrayList<>();
        boolean knownQualifier = false;
        for (Attribute attribute : attrList) {
            if (attribute.synthetic()) {
                continue;
            }
            String attributeQualifier = attribute.qualifier();
            if (attributeQualifier == null) {
                if (attribute.name().equals(name)) {
                    plain.add(attribute);
                }
            } else if (qualifier == null) {
                if (hasDisplayName(attribute, name)) {
                    qualified.add(attribute);
                }
            } else if (attributeQualifier.equals(qualifier)) {
                knownQualifier = true;
                if (attribute.name().equals(name)) {
                    qualified.add(attribute);
                }
            }
        }
        return resolveCollectedMatches(choose(qualifier, knownQualifier, plain, qualified), () -> u, false, fieldInspector);
    }

    public static List<Attribute> maybeResolveAgainstList(
        Predicate<Attribute> matcher,
        Supplier<UnresolvedAttribute> unresolved,
        Collection<Attribute> attrList,
        boolean isPattern,
        Function<Attribute, Attribute> fieldInspector
    ) {
        List<Attribute> matches = new ArrayList<>();

        for (Attribute attribute : attrList) {
            if (attribute.synthetic() == false) {
                boolean match = matcher.test(attribute);
                if (match) {
                    matches.add(attribute);
                }
            }
        }

        return resolveCollectedMatches(matches, unresolved, isPattern, fieldInspector);
    }

    /**
     * Columns by display name, for resolving many references against a wide output in one pass. It gives the same
     * answers as the scanning {@link #maybeResolveAgainstList(UnresolvedAttribute, Collection, Function)}.
     */
    public record NameIndex(Map<String, List<Attribute>> byDisplayName, Set<String> qualifiers) {
        /** Skips synthetic attributes, like the scan; columns with the same display name share a bucket. */
        public static NameIndex of(Collection<Attribute> attributes) {
            Map<String, List<Attribute>> index = new HashMap<>(attributes.size());
            Set<String> qualifiers = new HashSet<>();
            for (Attribute attribute : attributes) {
                if (attribute.synthetic() == false) {
                    index.computeIfAbsent(attribute.displayName(), k -> new ArrayList<>(1)).add(attribute);
                    if (attribute.qualifier() != null) {
                        qualifiers.add(attribute.qualifier());
                    }
                }
            }
            return new NameIndex(index, qualifiers);
        }
    }

    public static List<Attribute> maybeResolveAgainstList(
        UnresolvedAttribute u,
        NameIndex nameIndex,
        Function<Attribute, Attribute> fieldInspector
    ) {
        String qualifier = u.qualifier();
        String name = u.name();
        boolean knownQualifier = qualifier != null && nameIndex.qualifiers().contains(qualifier);
        List<Attribute> plain = new ArrayList<>();
        List<Attribute> qualified = new ArrayList<>();
        if (qualifier == null || knownQualifier == false) {
            for (Attribute attribute : nameIndex.byDisplayName().getOrDefault(name, List.of())) {
                (attribute.qualifier() == null ? plain : qualified).add(attribute);
            }
        } else {
            for (Attribute attribute : nameIndex.byDisplayName().getOrDefault(qualifier + "." + name, List.of())) {
                if (qualifier.equals(attribute.qualifier()) && attribute.name().equals(name)) {
                    qualified.add(attribute);
                }
            }
        }
        return resolveCollectedMatches(choose(qualifier, knownQualifier, plain, qualified), () -> u, false, fieldInspector);
    }

    private static List<Attribute> choose(String qualifier, boolean knownQualifier, List<Attribute> plain, List<Attribute> qualified) {
        if (qualifier == null) {
            return plain.isEmpty() ? qualified : plain;
        }
        return knownQualifier ? qualified : plain;
    }

    /** Whether {@code attribute}'s display name is {@code name}, without building it. */
    private static boolean hasDisplayName(Attribute attribute, String name) {
        String qualifier = attribute.qualifier();
        if (qualifier == null) {
            return attribute.name().equals(name);
        }
        return name.length() == qualifier.length() + 1 + attribute.name().length()
            && name.startsWith(qualifier)
            && name.charAt(qualifier.length()) == '.'
            && name.endsWith(attribute.name());
    }

    private static List<Attribute> resolveCollectedMatches(
        List<Attribute> matches,
        Supplier<UnresolvedAttribute> unresolved,
        boolean isPattern,
        Function<Attribute, Attribute> fieldInspector
    ) {
        if (matches.isEmpty()) {
            return matches;
        }

        UnresolvedAttribute ua = unresolved.get();
        // found exact match or multiple if pattern
        if (matches.size() == 1 || isPattern) {
            // NB: only add the location if the match is univocal; b/c otherwise adding the location will overwrite any preexisting one
            matches.replaceAll(fieldInspector::apply);
            return matches;
        }

        // report ambiguity
        List<String> refs = matches.stream().sorted((a, b) -> {
            int lineDiff = a.sourceLocation().getLineNumber() - b.sourceLocation().getLineNumber();
            int colDiff = a.sourceLocation().getColumnNumber() - b.sourceLocation().getColumnNumber();
            return lineDiff != 0 ? lineDiff : (colDiff != 0 ? colDiff : a.displayName().compareTo(b.displayName()));
        }).map(a -> "line " + a.sourceLocation().toString().substring(1) + " [" + a.displayName() + "]").toList();
        throw new VerificationException("Found ambiguous reference to [" + ua.qualifiedName() + "]; " + "matches any of " + refs);
    }
}
