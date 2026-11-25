/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DocOrigin;
import org.elasticsearch.compute.data.DocOriginTable;
import org.elasticsearch.compute.data.DocOrigins;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.AlwaysReferencedIndexedByShardId;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.Fetchability;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.ColumnKind;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeType;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.OutputColumn;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Reads fields at the end of the walk, for the matches only, rather than with every node and link it goes through.
 * The walk keeps the document of each element, as a number in {@link MatchState#docColumn}, and the fetch phase loads
 * the fields from the snapshot every query of the walk reads.
 * <p>
 * A field is still read with its element when the walk needs its value, for a cost or a condition on the matches, or
 * when the document can't give it: a column the source computes, or any column of a source that groups its rows.
 */
final class LateFields implements Releasable {

    /** The fields of one element read late, as the fetch loads them, and the index expressions its documents were read from. */
    private record Element(List<Attribute> fields, String indexPattern, List<String> indices) {}

    private static final Attribute DOC = new FieldAttribute(
        Source.EMPTY,
        null,
        null,
        EsQueryExec.DOC_ID_FIELD.getName(),
        EsQueryExec.DOC_ID_FIELD
    );

    private final MatchState state;
    private final int positions;
    private boolean enabled;
    /** By position in the pattern, {@code null} for an element without late fields. */
    private final Element[] elements;
    private int next;
    /** The documents of the walk: the origin, the segment and the document of each number. */
    private final Ints origins;
    private final Ints segments;
    private final Ints docs;
    @Nullable
    private DocOriginTable originTable;

    LateFields(MatchState state) {
        this.state = state;
        this.positions = state.match.nodeBindings().size() + state.match.edgeBindings().size();
        this.elements = new Element[positions];
        this.origins = state.ints();
        this.segments = state.ints();
        this.docs = state.ints();
    }

    /** The query reads a snapshot, so its documents can be read again. */
    void enable() {
        // the edges output reads each link once, and returns all of them
        enabled = state.options.edges() == false;
    }

    /** The document column of the element at {@code position}, or {@code null} when all its fields are read by the walk. */
    @Nullable
    Attribute doc(int position) {
        return elements[position] == null ? null : DOC;
    }

    /** Whether {@code field} of the element at {@code position} is read late. */
    boolean contains(int position, String field) {
        Element element = elements[position];
        return element != null && element.fields.stream().anyMatch(a -> a.name().equals(field));
    }

    /** Choose the late fields of the element at {@code position}, before its step reads it and after the pattern's subqueries ran. */
    void prepare(int position) {
        if (enabled) {
            elements[position] = plan(position);
        }
    }

    /** The late fields of an element, whose templates then return the document of each row. */
    @Nullable
    private Element plan(int position) {
        List<Integer> children = new ArrayList<>();
        Set<String> candidates = new LinkedHashSet<>();
        ColumnKind kind;
        if (position % 2 == 0) {
            var node = state.match.nodeBindings().get(position / 2);
            if (node.variable() == null || node.hasSource() == false) {
                return null;
            }
            children.add(node.child());
            kind = ColumnKind.NODE_FIELD;
        } else {
            EdgeBinding edge = state.match.edgeBindings().get(position / 2);
            for (EdgeType type : edge.types()) {
                children.add(type.child());
            }
            kind = ColumnKind.EDGE_FIELD;
        }
        for (int c = 0; c < state.match.columns().size(); c++) {
            OutputColumn column = state.match.columns().get(c);
            if (column.kind() == kind && column.index() == position / 2 && state.needed(c) && readByCondition(c) == false) {
                candidates.add(column.field());
            }
        }
        if (position % 2 != 0) {
            RouteCost cost = RouteCost.of(state.match, position / 2);
            if (cost != null) {
                candidates.remove(cost.field);
            }
        }
        for (int child : children) {
            candidates.retainAll(readable(state.template(child)));
        }
        List<Attribute> fields = GraphPlans.columns(state.template(children.getFirst()), List.copyOf(candidates));
        // one fetch reads the documents of every type, so a field must be the same in all of them
        fields = fields.stream()
            .filter(f -> children.stream().allMatch(child -> sameField(f, GraphPlans.column(state.template(child), f.name()))))
            .toList();
        if (fields.isEmpty()) {
            return null;
        }
        Set<String> patterns = new LinkedHashSet<>();
        Set<String> indices = new LinkedHashSet<>();
        for (int child : children) {
            LogicalPlan template = state.template(child);
            EsRelation relation = (EsRelation) template.collectLeaves().getFirst();
            patterns.add(relation.indexPattern());
            indices.addAll(PlanFetch.localIndices(relation));
            state.setTemplate(child, withDoc(template));
        }
        return new Element(fields, String.join(",", patterns), List.copyOf(indices));
    }

    private static boolean sameField(Attribute a, Attribute b) {
        if (a instanceof FieldAttribute f && b instanceof FieldAttribute g) {
            return f.dataType() == g.dataType() && f.fieldName().equals(g.fieldName()) && f.field().getClass() == g.field().getClass();
        }
        return a.getClass() == b.getClass() && a.dataType() == b.dataType();
    }

    private boolean readByCondition(int c) {
        return state.readByCondition(state.match.matchOutput().get(c));
    }

    /**
     * The columns of {@code template} that the document of a row tells: the fields of the index it reads that no command computes
     * with, when each of its rows is one document. None otherwise.
     */
    private static Set<String> readable(LogicalPlan template) {
        AttributeSet.Builder computedWith = AttributeSet.builder();
        LogicalPlan plan = template;
        while (plan instanceof UnaryPlan unary) {
            if (unary instanceof DocPreserving == false || unary instanceof PipelineBreaker) {
                return Set.of();
            }
            if (unary instanceof Filter == false && unary instanceof Project == false) {
                for (Expression expression : unary.expressions()) {
                    computedWith.addAll(expression.references());
                }
            }
            plan = unary.child();
        }
        if (plan instanceof EsRelation == false) {
            return Set.of();
        }
        EsRelation relation = (EsRelation) plan;
        if ((relation.indexMode() != IndexMode.STANDARD && relation.indexMode() != IndexMode.TIME_SERIES)
            || PlanFetch.isLocal(relation) == false) {
            return Set.of();
        }
        AttributeSet read = computedWith.build();
        Set<String> names = new LinkedHashSet<>();
        for (Attribute attribute : template.output()) {
            if (attribute.name().equals(DOC.name())) {
                return Set.of();
            }
            if (relation.outputSet().contains(attribute) && read.contains(attribute) == false && Fetchability.isFetchable(attribute)) {
                names.add(attribute.name());
            }
        }
        return names;
    }

    private static LogicalPlan withDoc(LogicalPlan template) {
        LogicalPlan plan = template.transformUp(EsRelation.class, relation -> relation.withAttributes(withDoc(relation.output())));
        return plan.transformUp(Project.class, project -> project.withProjections(withDoc(project.projections())));
    }

    @SuppressWarnings("unchecked") // DOC is an Attribute, so a NamedExpression too
    private static <T extends NamedExpression> List<T> withDoc(List<? extends T> columns) {
        List<T> all = new ArrayList<>(columns.size() + 1);
        all.add((T) DOC);
        all.addAll(columns);
        return all;
    }

    /** Number {@code documents}, read by a query of the walk, into {@code into}. */
    void number(DocVector documents, IntBlock.Builder into) {
        if (originTable == null) {
            originTable = new DocOriginTable(state.blockFactory.breaker());
        }
        DocOrigins from = documents.origins();
        int[] ordinals = new int[from.size()];
        for (int o = 0; o < ordinals.length; o++) {
            ordinals[o] = originTable.ordinal(from.get(o));
        }
        for (int p = 0; p < documents.getPositionCount(); p++) {
            into.appendInt(docs.size());
            origins.add(ordinals[documents.shards().getInt(p)]);
            segments.add(documents.segments().getInt(p));
            docs.add(documents.docs().getInt(p));
        }
    }

    /** Plan the query that reads the late fields of the next element, for the matches left. {@code false} when all are read. */
    boolean readNext() {
        while (next < positions) {
            int position = next++;
            Element element = elements[position];
            if (element != null && readFields(position, element)) {
                return true;
            }
        }
        return false;
    }

    private boolean readFields(int position, Element element) {
        Block column = state.bindings().columns[state.docColumn(position)];
        if (column.areAllValuesNull()) {
            // no route has a link
            return false;
        }
        IntBlock numbers = (IntBlock) column;
        // matches share the links their routes have in common
        LongHash rows = new LongHash(16, state.bigArrays);
        state.begin(rows);
        Page page;
        try (Ints originOf = state.ints(); Ints segmentOf = state.ints(); Ints docOf = state.ints()) {
            for (int p = 0; p < numbers.getPositionCount(); p++) {
                int first = numbers.getFirstValueIndex(p);
                for (int v = first; v < first + numbers.getValueCount(p); v++) {
                    int number = numbers.getInt(v);
                    if (rows.add(number) >= 0) {
                        originOf.add(origins.get(number));
                        segmentOf.add(segments.get(number));
                        docOf.add(docs.get(number));
                    }
                }
            }
            page = new Page(documents(originOf, segmentOf, docOf).asBlock());
        }
        LocalRelation documents = new LocalRelation(state.source(), List.of(DOC), state.share(page));
        Fetch fetch = new Fetch(state.source(), documents, DOC, element.fields, element.indexPattern, element.indices);
        state.runOptimized(fetch, element.fields, blocks -> onFields(position, numbers, rows, element.fields, blocks));
        return true;
    }

    private DocVector documents(Ints originOf, Ints segmentOf, Ints docOf) {
        List<DocOrigin> used = new ArrayList<>(originTable.size());
        for (int o = 0; o < originTable.size(); o++) {
            used.add(originTable.get(o));
        }
        IntVector shards = null;
        IntVector segmentVector = null;
        IntVector docVector = null;
        boolean success = false;
        try {
            shards = originOf.toVector();
            segmentVector = segmentOf.toVector();
            docVector = docOf.toVector();
            DocVector documents = new DocVector(
                AlwaysReferencedIndexedByShardId.INSTANCE,
                shards,
                segmentVector,
                docVector,
                // a step reads a document once per direction or type, each time under another number
                DocVector.config().origins(DocOrigins.of(used)).mayContainDuplicates(true)
            );
            success = true;
            return documents;
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(shards, segmentVector, docVector);
            }
        }
    }

    /** Set the columns of the fields, whose row {@code r} is for the document {@code rows} gave the place {@code r}. */
    private void onFields(int position, IntBlock numbers, LongHash rows, List<Attribute> fields, Block[] blocks) {
        boolean perLink = position % 2 != 0 && state.match.edgeBindings().get(position / 2).quantified();
        ColumnKind kind = position % 2 == 0 ? ColumnKind.NODE_FIELD : ColumnKind.EDGE_FIELD;
        Block[] columns = state.bindings().columns;
        assert blocks[0].getPositionCount() == rows.size() : "a row for each document";
        for (int c = 0; c < state.match.columns().size(); c++) {
            OutputColumn column = state.match.columns().get(c);
            if (state.needed(c) == false
                || column.kind() != kind
                || column.index() != position / 2
                || contains(position, column.field()) == false) {
                continue;
            }
            int channel = GraphPlans.channel(fields, column.field());
            Block values = blocks[channel];
            ElementType type = PlannerUtils.toElementType(fields.get(channel).dataType());
            Block filled;
            try (Block.Builder builder = type.newBlockBuilder(numbers.getPositionCount(), state.blockFactory)) {
                for (int p = 0; p < numbers.getPositionCount(); p++) {
                    if (perLink) {
                        appendList(builder, numbers, p, rows, values);
                    } else if (numbers.isNull(p)) {
                        builder.appendNull();
                    } else {
                        int row = (int) rows.find(numbers.getInt(numbers.getFirstValueIndex(p)));
                        builder.copyFrom(values, row, row + 1);
                    }
                }
                filled = builder.build();
            }
            Releasables.closeExpectNoException(columns[c]);
            columns[c] = filled;
        }
        state.end(rows);
    }

    /** The values of the links of a route, in order, or {@code null} when one has none or several, as {@link Routes} lists them. */
    private static void appendList(Block.Builder builder, IntBlock numbers, int position, LongHash rows, Block values) {
        int first = numbers.getFirstValueIndex(position);
        int end = first + numbers.getValueCount(position);
        boolean complete = first < end;
        for (int v = first; v < end && complete; v++) {
            complete = values.getValueCount((int) rows.find(numbers.getInt(v))) == 1;
        }
        if (complete == false) {
            builder.appendNull();
            return;
        }
        if (end - first > 1) {
            builder.beginPositionEntry();
        }
        for (int v = first; v < end; v++) {
            GraphKeys.appendValue(builder, values, values.getFirstValueIndex((int) rows.find(numbers.getInt(v))));
        }
        if (end - first > 1) {
            builder.endPositionEntry();
        }
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(origins, segments, docs, originTable);
        originTable = null;
    }
}
