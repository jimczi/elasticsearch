/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.ColumnKind;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeType;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.NodeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.OutputColumn;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphTemplates;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.SharedLocalSupplier;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.UnaryOperator;

/**
 * What the steps of one walk share: the partial matches, the key dictionaries, the query to run next, the steps that
 * hold memory between queries, and the pages of keys the queries join with. A step plans a query with {@link #run}, and
 * continues in the callback once the driver has run it, so a step spanning several queries is an object registered with
 * {@link #begin} until it ends.
 */
final class MatchState implements Releasable {

    /** A query to run and what to do with its columns, in the order of {@code columns}. */
    record Phase(LogicalPlan plan, List<Attribute> columns, Consumer<Block[]> onColumns) {}

    /** The links a step followed for each new binding, from the last node of the binding it continues. */
    interface Reached {
        int hops(int position);

        /** Add the nodes reached, the last one first. */
        void nodes(int position, Ints into);
    }

    /** A step that stays where the bindings are, or starts them. */
    private static final Reached NOTHING = new Reached() {
        @Override
        public int hops(int position) {
            return 0;
        }

        @Override
        public void nodes(int position, Ints into) {}
    };

    final GraphMatch match;
    final GraphMatchOptions options;
    final BlockFactory blockFactory;
    final BigArrays bigArrays;
    /** The most keys one query joins with: a frontier larger than this is read in batches. The default frontier fits in one. */
    final int keysPerQuery;
    private final UnaryOperator<LogicalPlan> optimizer;
    /** The output columns, then one per element of the pattern for its document, see {@link #docColumn}. */
    private final int width;
    private final int outputWidth;
    /** Whether the main plan reads each output column: the others stay {@code null}, and their fields are not read. */
    private final boolean[] needed;
    /** The element type of each pattern node's key. */
    private final ElementType[] keyTypes;
    private final Map<ElementType, GraphKeys> dictionaries = new EnumMap<>(ElementType.class);
    private final Set<String> limitsHit = new TreeSet<>();
    private final Windows windows;
    private final LateFields lateFields;
    /** The templates, with the subqueries of the pattern replaced by the values they returned once read. */
    private final List<LogicalPlan> templates;
    /** The conditions checked on the matches, one per position of the pattern, see {@link GraphMatch#conditions()}. */
    private final List<Expression> conditions;
    /** The keys to start from when only a {@code WHERE} after the {@code MATCH} gives them, see {@link MatchFilter}. */
    @Nullable
    private List<Object> startKeys;
    /** What the steps spanning several queries hold between them; a walk holds a reader per depth. */
    private final List<Releasable> steps = new ArrayList<>();
    /**
     * The pages of keys the queries joined with, which every branch of a query may read. The drivers of the coordinator's
     * own node read them as they are, so they stay until the {@code MATCH} ends, released with it.
     */
    private final List<SharedLocalSupplier> keyPages = new ArrayList<>();

    /** {@code null} until the first node is read; stays {@code null} for an unconstrained first node. */
    @Nullable
    private Bindings bindings;
    @Nullable
    private Phase pending;

    MatchState(GraphMatch match, UnaryOperator<LogicalPlan> optimizer, BlockFactory blockFactory, int keysPerQuery) {
        this.keysPerQuery = keysPerQuery;
        this.match = match;
        this.options = GraphMatchOptions.of(match.options());
        this.optimizer = optimizer;
        this.blockFactory = blockFactory;
        this.bigArrays = blockFactory.bigArrays();
        this.outputWidth = match.matchOutput().size();
        this.width = outputWidth + match.conditions().size();
        this.needed = new boolean[outputWidth];
        Arrays.fill(needed, true);
        this.keyTypes = keyTypes(match);
        this.templates = new ArrayList<>(match.templates());
        this.conditions = new ArrayList<>(match.conditions());
        List<ElementType> byTypes = new ArrayList<>();
        for (int c = 0; c < outputWidth; c++) {
            if (match.columns().get(c).kind() == ColumnKind.BY) {
                byTypes.add(PlannerUtils.toElementType(match.matchOutput().get(c).dataType()));
            }
        }
        this.lateFields = new LateFields(this);
        this.windows = new Windows(byTypes, bigArrays);
    }

    Source source() {
        return match.source();
    }

    Ints ints() {
        return new Ints(blockFactory);
    }

    /** Plan the next query of the walk: {@code onColumns} receives its {@code columns}, in order. */
    void run(LogicalPlan plan, List<Attribute> columns, Consumer<Block[]> onColumns) {
        assert pending == null : "a query is already pending";
        plan.setPreOptimized();
        pending = new Phase(optimizer.apply(plan), columns, onColumns);
    }

    LogicalPlan optimize(LogicalPlan plan) {
        return optimizer.apply(plan);
    }

    /** Run {@code plan} next as it is, a plan of the coordinator that the optimizer has nothing to do for. */
    void runOptimized(LogicalPlan plan, List<Attribute> columns, Consumer<Block[]> onColumns) {
        assert pending == null : "a query is already pending";
        plan.setOptimized();
        pending = new Phase(plan, columns, onColumns);
    }

    @Nullable
    Phase pending() {
        return pending;
    }

    Phase takePending() {
        Phase phase = pending;
        pending = null;
        return phase;
    }

    /**
     * Hold {@code step} until {@link #end}, so its memory is released if a query or an allocation fails. A step calls
     * this before it allocates.
     */
    void begin(Releasable step) {
        steps.add(step);
    }

    void end(Releasable step) {
        steps.remove(step);
        Releasables.closeExpectNoException(step);
    }

    /**
     * The keys of {@code ids[from..to)}, distinct, as a relation of one column of {@code type}, for a query to join with:
     * the rows the query keeps are those where a key column holds one of them.
     */
    LocalRelation keyRelation(GraphKeys keys, Ints ids, int from, int to, DataType type) {
        Block block;
        try (Block.Builder builder = keys.elementType().newBlockBuilder(to - from, blockFactory)) {
            for (int k = from; k < to; k++) {
                keys.append(builder, ids.get(k));
            }
            block = builder.build();
        }
        SharedLocalSupplier page = new SharedLocalSupplier(new Page(block));
        keyPages.add(page);
        Attribute key = new ReferenceAttribute(source(), null, "$$keys", type, Nullability.FALSE, null, true);
        return new LocalRelation(source(), List.of(key), page);
    }

    /** Hold {@code page}, which a query reads, until the {@code MATCH} ends. */
    SharedLocalSupplier share(Page page) {
        SharedLocalSupplier shared = new SharedLocalSupplier(page);
        keyPages.add(shared);
        return shared;
    }

    void limitHit(String option) {
        limitsHit.add(option);
    }

    Set<String> limitsHit() {
        return limitsHit;
    }

    Windows windows() {
        return windows;
    }

    LateFields lateFields() {
        return lateFields;
    }

    /** The column of the bindings that numbers the document of the element at {@code position}, see {@link LateFields}. */
    int docColumn(int position) {
        return outputWidth + position;
    }

    LogicalPlan template(int child) {
        return templates.get(child);
    }

    List<LogicalPlan> templates() {
        return templates;
    }

    void setTemplate(int child, LogicalPlan template) {
        templates.set(child, template);
    }

    /** Rewrite the templates from {@code from} on. */
    void transformTemplates(int from, UnaryOperator<LogicalPlan> rewrite) {
        for (int t = from; t < templates.size(); t++) {
            templates.set(t, rewrite.apply(templates.get(t)));
        }
    }

    /** The key dictionary of pattern node {@code i}, shared by the nodes whose keys have the same element type. */
    GraphKeys keys(int i) {
        return dictionary(keyTypes[i]);
    }

    GraphKeys dictionary(ElementType type) {
        return dictionaries.computeIfAbsent(type, t -> new GraphKeys(t, bigArrays));
    }

    /** The element type of the key of each pattern node, read from an edge it touches. */
    private static ElementType[] keyTypes(GraphMatch match) {
        List<EdgeBinding> edges = match.edgeBindings();
        ElementType[] types = new ElementType[match.nodeBindings().size()];
        for (int i = 0; i < types.length; i++) {
            int j = i < edges.size() ? i : i - 1;
            EdgeType type = edges.get(j).first();
            String key = GraphMatch.endpointKeys(type.srcKey(), type.dstKeys(), edges.get(j).direction(), j == i).getFirst();
            Attribute column = GraphPlans.column(match.templates().get(type.child()), key);
            types[i] = PlannerUtils.toElementType(column.dataType());
            if (GraphTemplates.canNumber(types[i]) == false) {
                throw new VerificationException(
                    "[{}]: node [{}] key [{}] of type [{}] is not supported",
                    match.source().text(),
                    match.nodeBindings().get(i).label(),
                    key,
                    column.dataType().typeName()
                );
            }
        }
        return types;
    }

    /**
     * Keep at most {@code max} of {@code ids}. When there are more, the smallest keys are kept, so a truncated
     * walk does not depend on the order the rows were read in.
     */
    void bound(Ints ids, GraphKeys keys, int max) {
        if (ids.size() <= max) {
            return;
        }
        limitHit(GraphMatchOptions.MAX_FRONTIER);
        ids.sort(keys::compare);
        ids.truncate(max);
    }

    /** Only compute the output columns whose id is in {@code used}, and those the conditions across elements read. */
    void keepColumns(Set<NameId> used) {
        Set<NameId> read = new HashSet<>(used);
        for (Expression condition : conditions) {
            condition.forEachDown(Attribute.class, a -> read.add(a.id()));
        }
        List<Attribute> all = match.matchOutput();
        for (int c = 0; c < outputWidth; c++) {
            needed[c] = read.contains(all.get(c).id());
        }
    }

    /** Whether the main plan or a condition reads output column {@code c}. */
    boolean needed(int c) {
        return needed[c];
    }

    /** The condition across elements checked once the element at {@code position} of the pattern is read, if any. */
    @Nullable
    Expression condition(int position) {
        Expression condition = conditions.get(position);
        return Literal.TRUE.equals(condition) ? null : condition;
    }

    void addCondition(int position, Expression condition) {
        Expression current = condition(position);
        conditions.set(position, current == null ? condition : Predicates.combineAnd(List.of(current, condition)));
    }

    /** Whether a condition on the matches reads {@code column}. */
    boolean readByCondition(Attribute column) {
        return conditions.stream().anyMatch(condition -> condition.references().contains(column));
    }

    @Nullable
    List<Object> startKeys() {
        return startKeys;
    }

    void startFrom(List<Object> keys) {
        startKeys = keys;
    }

    /** The kind of column {@code c} if it belongs to node {@code i}, else {@code null}. */
    @Nullable
    ColumnKind nodeColumn(int c, int i) {
        if (c >= outputWidth) {
            return null;
        }
        OutputColumn column = match.columns().get(c);
        if (column.index() != i) {
            return null;
        }
        return switch (column.kind()) {
            case NODE_KEY, NODE_FIELD -> column.kind();
            case EDGE_FIELD, EDGE_TYPE, EDGE_TARGET, EDGE_SRC, EDGE_DST, DEGREE, BY, HOPS, PATH, COST, TRUNCATED -> null;
        };
    }

    /**
     * The columns read for node {@code i}: its key, the fields of its columns that the main plan reads, and its document when
     * some of them are read late.
     */
    List<Attribute> nodeColumns(int i, NodeBinding node, LogicalPlan template, Attribute key) {
        if (node.variable() == null || node.hasSource() == false) {
            return List.of(key);
        }
        Set<String> names = new HashSet<>();
        names.add(key.name());
        int position = GraphMatch.nodePosition(i);
        for (int c = 0; c < outputWidth; c++) {
            if (needed[c] && nodeColumn(c, i) == ColumnKind.NODE_FIELD) {
                String field = match.columns().get(c).field();
                if (lateFields.contains(position, field) == false) {
                    names.add(field);
                }
            }
        }
        Attribute doc = lateFields.doc(position);
        if (doc != null) {
            names.add(doc.name());
        }
        return template.output().stream().filter(a -> names.contains(a.name())).toList();
    }

    /** The fields of named edge {@code j} that the main plan reads, which every type of the edge has, but those read late. */
    List<String> edgeFields(int j) {
        List<String> names = new ArrayList<>();
        for (int c = 0; c < outputWidth; c++) {
            OutputColumn column = match.columns().get(c);
            if (needed[c]
                && column.kind() == ColumnKind.EDGE_FIELD
                && column.index() == j
                && lateFields.contains(GraphMatch.edgePosition(j), column.field()) == false) {
                names.add(column.field());
            }
        }
        return names;
    }

    /** Column {@code c} of {@code BY}, from the window each match is in. */
    Block windowColumn(int c) {
        try (Block.Builder builder = windows.elementType(c).newBlockBuilder(bindings.size(), blockFactory)) {
            for (int p = 0; p < bindings.size(); p++) {
                windows.append(builder, c, bindings.window(p));
            }
            return builder.build();
        }
    }

    @Nullable
    Bindings bindings() {
        return bindings;
    }

    /** Replace the bindings, releasing the current ones. */
    void setBindings(@Nullable Bindings next) {
        Releasables.closeExpectNoException(bindings);
        bindings = next;
    }

    /** New bindings of a step that follows no link, see {@link #extend(Ints, int, Ints, Ints, Reached, IntFunction)}. */
    Bindings extend(@Nullable Ints from, int count, Ints keys, IntFunction<Block> step) {
        return extend(from, count, keys, null, NOTHING, step);
    }

    /**
     * New bindings: position {@code p} continues binding {@code from[p]} of the current ones, or starts a match at
     * {@code keys[p]} when {@code from} is {@code null}. It follows the links of {@code reached}, which leaves it at key
     * {@code keys[p]} and in window {@code nextWindows[p]}, or in the window it was in when {@code null}. {@code step} builds the
     * columns the step sets and returns {@code null} for the others, which are carried over.
     */
    Bindings extend(@Nullable Ints from, int count, Ints keys, @Nullable Ints nextWindows, Reached reached, IntFunction<Block> step) {
        Block[] columns = new Block[width];
        IntVector starts = null;
        IntVector windowIds = null;
        boolean success = false;
        try {
            if (match.piped()) {
                try (Ints startIds = ints()) {
                    for (int p = 0; p < count; p++) {
                        startIds.add(from == null ? keys.get(p) : bindings.starts.getInt(from.get(p)));
                    }
                    starts = startIds.toVector();
                }
            }
            if (windows.used()) {
                try (Ints ids = ints()) {
                    for (int p = 0; p < count; p++) {
                        ids.add(
                            nextWindows != null && nextWindows.size() > 0 ? nextWindows.get(p)
                                : from == null ? Windows.NONE
                                : bindings.window(from.get(p))
                        );
                    }
                    windowIds = ids.toVector();
                }
            }
            for (int c = 0; c < width; c++) {
                if (c < outputWidth && needed[c] == false) {
                    columns[c] = blockFactory.newConstantNullBlock(count);
                    continue;
                }
                Block column = step.apply(c);
                if (column == null && c < outputWidth && options.edges() == false) {
                    column = switch (match.columns().get(c).kind()) {
                        case HOPS -> hops(c, from, count, reached);
                        case PATH -> path(c, from, count, keys, reached);
                        default -> null;
                    };
                }
                if (column == null) {
                    column = from == null || bindings == null ? blockFactory.newConstantNullBlock(count) : from.filter(bindings.columns[c]);
                }
                columns[c] = column;
            }
            Bindings next = new Bindings(columns, keys.toVector(), starts, windowIds);
            success = true;
            return next;
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(Releasables.wrap(columns), starts, windowIds);
            }
        }
    }

    /** The links of each route so far. */
    private Block hops(int c, @Nullable Ints from, int count, Reached reached) {
        try (Ints hops = ints()) {
            for (int p = 0; p < count; p++) {
                int before = from == null ? 0 : ((IntBlock) bindings.columns[c]).getInt(from.get(p));
                hops.add(before + reached.hops(p));
            }
            return hops.toVector().asBlock();
        }
    }

    /** The keys of the nodes of each route so far, which all have the type of the first one. */
    private Block path(int c, @Nullable Ints from, int count, Ints ends, Reached reached) {
        GraphKeys keys = keys(0);
        try (Block.Builder builder = keys.elementType().newBlockBuilder(count, blockFactory); Ints nodes = ints()) {
            for (int p = 0; p < count; p++) {
                nodes.clear();
                reached.nodes(p, nodes);
                Block before = from == null ? null : bindings.columns[c];
                int values = before == null ? 0 : before.getValueCount(from.get(p));
                if (before == null && nodes.size() == 0) {
                    nodes.add(ends.get(p));
                }
                if (values + nodes.size() > 1) {
                    builder.beginPositionEntry();
                }
                for (int v = 0; v < values; v++) {
                    GraphKeys.appendValue(builder, before, before.getFirstValueIndex(from.get(p)) + v);
                }
                for (int n = nodes.size() - 1; n >= 0; n--) {
                    keys.append(builder, nodes.get(n));
                }
                if (values + nodes.size() > 1) {
                    builder.endPositionEntry();
                }
            }
            return builder.build();
        }
    }

    /**
     * Column {@code c} of the bindings when node {@code i} is read: its key from {@code ids}, or a field from the
     * node rows at {@code rows}. {@code null} when the column is not the node's.
     */
    @Nullable
    Block nodeStep(int c, int i, GraphKeys keys, Ints ids, Ints rows, Block[] nodeRows, List<Attribute> columns) {
        int position = GraphMatch.nodePosition(i);
        if (c == docColumn(position) && lateFields.doc(position) != null) {
            return rows.filter(nodeRows[GraphPlans.channel(columns, lateFields.doc(position).name())]);
        }
        ColumnKind kind = nodeColumn(c, i);
        if (kind == ColumnKind.NODE_KEY) {
            return keyColumn(keys, ids);
        }
        if (kind == ColumnKind.NODE_FIELD && lateFields.contains(position, match.columns().get(c).field()) == false) {
            return rows.filter(nodeRows[GraphPlans.channel(columns, match.columns().get(c).field())]);
        }
        return null;
    }

    /** A node without a query: its key is the key the bindings reached. */
    void setNodeKey(int i) {
        for (int c = 0; c < outputWidth; c++) {
            if (nodeColumn(c, i) == ColumnKind.NODE_KEY) {
                try (Ints ids = ints()) {
                    for (int p = 0; p < bindings.size(); p++) {
                        ids.add(bindings.key(p));
                    }
                    Block keyColumn = keyColumn(keys(i), ids);
                    bindings.columns[c].close();
                    bindings.columns[c] = keyColumn;
                }
            }
        }
    }

    Block keyColumn(GraphKeys keys, Ints ids) {
        try (Block.Builder builder = keys.elementType().newBlockBuilder(ids.size(), blockFactory)) {
            for (int k = 0; k < ids.size(); k++) {
                keys.append(builder, ids.get(k));
            }
            return builder.build();
        }
    }

    /** The distinct last keys of the bindings, at most {@code max_frontier} of them. */
    Ints distinctKeys(GraphKeys keys) {
        Ints distinct = ints();
        try (BitArray seen = new BitArray(16, bigArrays)) {
            for (int p = 0; p < bindings.size(); p++) {
                int id = bindings.key(p);
                if (seen.getAndSet(id) == false) {
                    distinct.add(id);
                }
            }
            bound(distinct, keys, options.maxFrontier());
            return distinct;
        } catch (RuntimeException e) {
            distinct.close();
            throw e;
        }
    }

    /** Release the steps still open, as when a query of the walk failed, the bindings and the dictionaries. */
    @Override
    public void close() {
        List<Releasable> open = new ArrayList<>(steps);
        steps.clear();
        Releasables.closeExpectNoException(Releasables.wrap(open));
        setBindings(null);
        Releasables.closeExpectNoException(Releasables.wrap(dictionaries.values()));
        dictionaries.clear();
        Releasables.closeExpectNoException(windows, lateFields);
        Releasables.closeExpectNoException(Releasables.wrap(keyPages));
        keyPages.clear();
    }
}
