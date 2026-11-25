/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session.graph;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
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
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.ColumnKind;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.EdgeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatch.NodeBinding;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchOptions;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphMatchResult;
import org.elasticsearch.xpack.esql.plan.logical.graph.GraphSubqueryIn;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanHolder;
import org.elasticsearch.xpack.esql.plan.logical.local.CopyingLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.SharedLocalSupplier;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.session.Result;
import org.elasticsearch.xpack.esql.session.SubPlans;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

import static org.elasticsearch.xpack.esql.session.SessionUtils.checkPagesBelowSize;

/**
 * Walks a {@code MATCH} pattern on the coordinator, one ES|QL query per step:
 * <ul>
 *     <li>{@link PatternSubqueries} reads the {@code IN} subqueries of the pattern;</li>
 *     <li>{@link Seeds} reads the first nodes;</li>
 *     <li>{@link EdgeReader} reads the links out of the nodes just reached, the frontier, for an edge ({@link Hop}),
 *     for an edge with {@code HOPS} ({@link Routes}), or to return the links themselves ({@link Neighbourhood});</li>
 *     <li>{@link NodeCheck} keeps the nodes that pass their {@code WHERE} and reads their fields;</li>
 *     <li>{@link ConditionCheck} checks the conditions that compare several elements;</li>
 *     <li>{@link LateFields} reads the remaining fields, for the matches only.</li>
 * </ul>
 * A step joins its source with the keys of the frontier, so the data nodes only read the documents that hold one of
 * them. A large frontier is read in several queries.
 * <p>
 * The matches so far are blocks, one per output column, see {@link Bindings}. Node keys are numbered by
 * {@link GraphKeys}, so the steps work on {@code int} ids. What a walk holds is charged to the request breaker and bounded
 * by the {@link GraphMatchOptions}. Once it is done, the matches replace the {@link GraphMatchResult} placeholder of
 * the main plan, and are released by {@link #close()}.
 * <p>
 * A piped {@code MATCH g FROM type ON column} starts from the distinct values of {@code column}, and the main plan
 * joins its input to the matches. The input is read twice: if it changes in between, as a {@code LIMIT} without a
 * {@code SORT} may, only the rows whose values were read the first time are joined.
 */
public final class GraphMatchDriver implements Releasable {

    /** The kind of the sub-plans that run the queries of a walk. */
    public static final String SUB_PLAN_KIND = "graph_match";

    /** The main plan with a placeholder per {@code MATCH}, and the drivers that fill them, in the order they walk. */
    public record Extracted(LogicalPlan plan, List<GraphMatchDriver> drivers) {}

    private final GraphMatch match;
    /** The {@link GraphMatchResult#id()} of the placeholder this driver fills. */
    private final int id;
    private final BlockFactory blockFactory;
    private final ByteSizeValue maxResultSize;
    private final TransportVersion minimumVersion;
    private final MatchState state;
    private final PatternSubqueries subqueries;
    /** For a piped {@code MATCH}: the key and the multi-valued row numbers of the seeds, and the row number of a match. */
    private final Attribute seedKey;
    private final Attribute seedRows;
    private final Attribute row;

    /** The position in the pattern of the next element to walk: node {@code i} at {@code 2i}, edge {@code j} at {@code 2j+1}. */
    private int cursor;
    /** The positions whose condition across elements was checked, see {@link ConditionCheck}. */
    private int checked;
    private boolean finished;
    /** The output columns the main plan reads, set by {@link #applyPushdowns}. */
    private List<Attribute> output;
    /** The matched rows, read by the main plan until {@link #close()}. */
    private SharedLocalSupplier matched;
    /** The seeds of a piped {@code MATCH}, read by the main plan until {@link #close()}. */
    private SharedLocalSupplier seeds;
    /** The join whose left side is the input of a piped {@code MATCH}, set once the input can be read. */
    private HashJoin seedJoin;

    private GraphMatchDriver(
        GraphMatch match,
        int id,
        UnaryOperator<LogicalPlan> optimizer,
        BlockFactory blockFactory,
        TransportVersion minimumVersion,
        ByteSizeValue maxResultSize,
        int keysPerQuery
    ) {
        this.match = match;
        this.id = id;
        this.minimumVersion = minimumVersion;
        this.blockFactory = blockFactory;
        this.maxResultSize = maxResultSize;
        this.output = match.matchOutput();
        this.state = new MatchState(match, optimizer, blockFactory, keysPerQuery);
        this.subqueries = new PatternSubqueries(state);
        if (match.piped()) {
            String prefix = "$$match" + id + "$";
            Source source = match.source();
            Attribute seed = (Attribute) match.seed();
            this.seedKey = new ReferenceAttribute(source, null, prefix + "seed", seed.dataType(), Nullability.FALSE, null, true);
            this.seedRows = new ReferenceAttribute(source, null, prefix + "rows", DataType.INTEGER, Nullability.FALSE, null, true);
            this.row = new ReferenceAttribute(source, null, prefix + "row", DataType.INTEGER, Nullability.FALSE, null, true);
        } else {
            this.seedKey = null;
            this.seedRows = null;
            this.row = null;
        }
    }

    /**
     * Replace each {@link GraphMatch} of a pre-optimized plan with a placeholder, and build the
     * driver that computes its rows. Each {@code MATCH} walks on its own, like each branch of a
     * {@code FORK} reads its own source. Nothing is allocated until {@link #nextPlan}.
     *
     * @param minimumVersion the oldest version of the nodes the hops run on, which must run an {@code INNER} join against
     *                       rows the plan holds
     * @param maxResultSize  the largest the matched rows may get, like the result of any other subplan
     * @param keysPerQuery   the most keys one query of a step joins with
     */
    public static Extracted extract(
        LogicalPlan plan,
        UnaryOperator<LogicalPlan> optimizer,
        BlockFactory blockFactory,
        TransportVersion minimumVersion,
        ByteSizeValue maxResultSize,
        int keysPerQuery
    ) {
        List<GraphMatch> matches = plan.collect(GraphMatch.class);
        if (matches.isEmpty()) {
            return new Extracted(plan, List.of());
        }
        if (minimumVersion.supports(Join.ESQL_INNER_JOIN_LOCAL_RELATION) == false) {
            throw new VerificationException(
                "[{}]: MATCH is not supported until every node is upgraded",
                matches.getFirst().source().text()
            );
        }
        List<GraphMatchDriver> drivers = new ArrayList<>(matches.size());
        LogicalPlan replaced = plan.transformUp(GraphMatch.class, gm -> {
            int id = drivers.size();
            GraphMatchDriver driver = new GraphMatchDriver(gm, id, optimizer, blockFactory, minimumVersion, maxResultSize, keysPerQuery);
            drivers.add(driver);
            return gm.piped()
                ? driver.joinInput()
                : new GraphMatchResult(gm.source(), id, GraphMatchResult.Part.MATCHES, gm.output(), MatchFilter.filterable(gm), null);
        });
        replaced.setPreOptimized();
        return new Extracted(replaced, List.copyOf(drivers));
    }

    /**
     * The input of a piped {@code MATCH} joined to its matches, through the seeds, see {@link GraphMatchResult.Part}.
     * Both joins have unique keys: a seed once, then a row number once.
     */
    private LogicalPlan joinInput() {
        Source source = match.source();
        Attribute seed = (Attribute) match.seed();
        Attribute expanded = new ReferenceAttribute(source, null, row.name() + "_of_seed", DataType.INTEGER, Nullability.FALSE, null, true);
        GraphMatchResult seedsPart = new GraphMatchResult(
            source,
            id,
            GraphMatchResult.Part.SEEDS,
            List.of(seedKey, seedRows),
            List.of(),
            null
        );
        List<Attribute> rowsOutput = new ArrayList<>(match.matchOutput().size() + 1);
        rowsOutput.add(row);
        rowsOutput.addAll(match.matchOutput());
        GraphMatchResult rowsPart = new GraphMatchResult(
            source,
            id,
            GraphMatchResult.Part.ROWS,
            rowsOutput,
            MatchFilter.filterable(match),
            null
        );
        LogicalPlan seeded = new HashJoin(
            source,
            match.input(),
            seedsPart,
            List.of(seed),
            List.of(seedKey),
            List.of(seedRows),
            HashJoin.Kind.ESQL_MATCH
        );
        LogicalPlan perMatch = new MvExpand(source, seeded, seedRows, expanded);
        LogicalPlan joined = new HashJoin(
            source,
            perMatch,
            rowsPart,
            List.of(expanded),
            List.of(row),
            match.matchOutput(),
            HashJoin.Kind.ESQL_MATCH
        );
        return new Project(source, joined, new ArrayList<NamedExpression>(match.output()));
    }

    /**
     * The join that seeds a piped {@code MATCH} in one of {@code plans}: its left side is the input, and its left key the
     * seed column. {@code null} when the rewrites of the plans removed it.
     */
    @Nullable
    private HashJoin seedJoin(List<LogicalPlan> plans) {
        for (LogicalPlan plan : plans) {
            List<HashJoin> joins = plan.collect(
                HashJoin.class,
                j -> j.right() instanceof GraphMatchResult p && p.id() == id && p.part() == GraphMatchResult.Part.SEEDS
            );
            if (joins.isEmpty() == false) {
                return joins.getFirst();
            }
        }
        return null;
    }

    /** The oldest version of the nodes the hops run on. */
    public TransportVersion minimumVersion() {
        return minimumVersion;
    }

    /**
     * Take over what the optimizer pushed into the placeholder, before the walk starts: the {@code WHERE} after the
     * {@code MATCH}, and the columns the main plan reads. The fields of the others are not read from their sources.
     */
    public void applyPushdowns(LogicalPlan optimizedMainPlan) {
        GraphMatchResult.Part matches = match.piped() ? GraphMatchResult.Part.ROWS : GraphMatchResult.Part.MATCHES;
        List<GraphMatchResult> placeholders = optimizedMainPlan.collect(GraphMatchResult.class, p -> p.id() == id && p.part() == matches);
        if (placeholders.isEmpty()) {
            // the optimizer dropped the rows, as below a LIMIT 0: there is nothing to walk
            output = List.of();
            finished = true;
            return;
        }
        assert placeholders.size() == 1 : "expected a single placeholder but got " + placeholders.size();
        output = placeholders.getFirst().output();
        if (match.piped()) {
            output = output.stream().filter(a -> a.equals(row) == false).toList();
        }
        if (placeholders.getFirst().filter() != null) {
            MatchFilter.apply(state, placeholders.getFirst().filter());
        }
        Set<NameId> used = new HashSet<>();
        output.forEach(a -> used.add(a.id()));
        state.keepColumns(used);
    }

    /**
     * The {@code MATCH} as it is read, for the snapshot its queries share: its templates once optimized, so their time filters are
     * on the relations and tell the shards to leave out. The queries only filter them further.
     */
    private LogicalPlan reads() {
        List<LogicalPlan> children = new ArrayList<>(match.children().size());
        if (match.piped()) {
            children.add(match.input());
        }
        for (LogicalPlan template : state.templates()) {
            if (hasPatternSubquery(template)) {
                children.add(template);
            } else {
                template.setPreOptimized();
                children.add(state.optimize(template));
            }
        }
        return match.replaceChildren(children);
    }

    private static boolean hasPatternSubquery(LogicalPlan plan) {
        return plan.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(GraphSubqueryIn.class::isInstance)));
    }

    /** {@code optimizedMainPlan} with every {@code MATCH} that still has to walk in place of its rows, see {@link #reads}. */
    public static LogicalPlan reads(LogicalPlan optimizedMainPlan, List<GraphMatchDriver> drivers) {
        if (drivers.isEmpty()) {
            return optimizedMainPlan;
        }
        return optimizedMainPlan.transformUp(
            GraphMatchResult.class,
            p -> p.part() == GraphMatchResult.Part.SEEDS ? p : drivers.get(p.id()).reads()
        );
    }

    /** Read the fields of the matches at the end, from the query's snapshot, see {@link LateFields}. */
    public void readFieldsLate() {
        state.lateFields().enable();
    }

    /**
     * The next query to run, or {@code null} once the walk is done, or while the input of a piped {@code MATCH} waits for
     * sub-plans or other {@code MATCH}es: its seeds are read from the input as the query will read it.
     */
    @Nullable
    public LogicalPlan nextPlan(SubPlans subPlans) {
        if (finished) {
            return null;
        }
        if (match.piped() && seedJoin == null) {
            HashJoin join = seedJoin(subPlans.plans());
            if (join == null) {
                finished = true;
                return null;
            }
            if (join.left().anyMatch(p -> p instanceof GraphMatchResult || p instanceof SubPlanHolder)) {
                return null;
            }
            seedJoin = join;
        }
        if (state.pending() == null) {
            prepareNext();
        }
        return finished ? null : state.pending().plan();
    }

    /**
     * Consume the result of {@link #nextPlan}. Once the walk is done, the matched rows replace the placeholders in the
     * plans that are still to run.
     */
    public void onResult(SubPlans subPlans, Result result) {
        MatchState.Phase phase = state.takePending();
        Block[] columns = columns(result, phase.columns());
        try {
            phase.onColumns().accept(columns);
        } finally {
            Releasables.closeExpectNoException(columns);
        }
        if (state.pending() == null) {
            prepareNext();
        }
        if (finished == false) {
            return;
        }
        if (state.limitsHit().isEmpty() == false) {
            HeaderWarning.addWarning("MATCH stopped at {}, the result is truncated", String.join(", ", state.limitsHit()));
        }
        Map<GraphMatchResult.Part, LocalRelation> parts = toRelations();
        subPlans.rewritePieces(plan -> plan.transformUp(GraphMatchResult.class, p -> p.id() == id ? parts.get(p.part()) : p));
    }

    /** Advance over the pattern elements that need no query, up to the next query or the end. */
    private void prepareNext() {
        if (subqueries.done() == false) {
            subqueries.readNext();
            return;
        }
        List<NodeBinding> nodes = match.nodeBindings();
        List<EdgeBinding> edges = match.edgeBindings();
        while (state.pending() == null) {
            Bindings bindings = state.bindings();
            if (bindings != null && bindings.size() == 0) {
                finished = true;
                return;
            }
            if (checked < cursor) {
                // the element at this position is read: check the conditions that name it and the elements before it
                Expression condition = state.condition(checked++);
                if (condition != null) {
                    ConditionCheck.start(state, condition);
                }
                continue;
            }
            if (cursor > 2 * edges.size()) {
                if (state.lateFields().readNext() == false) {
                    finished = true;
                }
                return;
            }
            int position = cursor++;
            state.lateFields().prepare(position);
            if (position % 2 == 0) {
                int i = position / 2;
                NodeBinding node = nodes.get(i);
                if (i == 0) {
                    if (match.piped()) {
                        readSeeds(node);
                    } else if (node.child() >= 0) {
                        Seeds.read(state, node);
                    } else if (state.startKeys() != null) {
                        Seeds.startFrom(state, state.startKeys());
                    }
                } else if (node.child() >= 0) {
                    new NodeCheck(state, i, node).start();
                } else {
                    state.setNodeKey(i);
                }
            } else {
                int j = position / 2;
                EdgeBinding edge = edges.get(j);
                if (edge.quantified()) {
                    assert bindings != null : "the analyzer rejects a step with HOPS from an unconstrained node";
                    if (state.options.edges()) {
                        new Neighbourhood(state, j, edge).start();
                    } else {
                        new Routes(state, j, edge).start();
                    }
                } else {
                    Hop.read(state, j, edge);
                }
            }
        }
    }

    /** Seed a piped {@code MATCH} from the input of the main plan. */
    private void readSeeds(NodeBinding node) {
        Attribute seed = seedJoin.leftFields().getFirst();
        // the main plan reads the input again, so this read must not release its local relations, as for INLINE STATS
        LogicalPlan input = seedJoin.left().transformUp(LocalRelation.class, lr -> {
            if (lr.supplier().repeatable() == false) {
                return new LocalRelation(lr.source(), lr.output(), new CopyingLocalSupplier(lr.supplier().get()));
            }
            return lr;
        });
        Seeds.readInput(state, input, seed, node);
    }

    /**
     * The matched rows, read by the main plan from a {@link SharedLocalSupplier}: every plan that reads the relation,
     * like the two sides of an {@code INLINE STATS}, releases its own reference, and {@link #close()} releases the
     * driver's once the query is done. The rows stay charged to the breaker until then, and are bounded like the result
     * of any other subplan. A piped {@code MATCH} numbers its rows and adds the seeds that join them to the input.
     */
    private Map<GraphMatchResult.Part, LocalRelation> toRelations() {
        Bindings bindings = state.bindings();
        int positions = bindings == null ? 0 : bindings.size();
        boolean truncated = state.limitsHit().isEmpty() == false;
        boolean piped = match.piped();
        int offset = piped ? 1 : 0;
        Block[] blocks = new Block[output.size() + offset];
        Page seedPage = null;
        try {
            if (piped) {
                blocks[0] = blockFactory.newIntRangeVector(0, positions).asBlock();
                seedPage = seedPage(bindings, positions);
            }
            for (int b = 0; b < output.size(); b++) {
                int c = match.matchOutput().indexOf(output.get(b));
                if (match.columns().get(c).kind() == ColumnKind.TRUNCATED) {
                    blocks[b + offset] = blockFactory.newConstantBooleanBlockWith(truncated, positions);
                } else if (bindings == null) {
                    blocks[b + offset] = blockFactory.newConstantNullBlock(0);
                } else if (match.columns().get(c).kind() == ColumnKind.BY) {
                    blocks[b + offset] = state.windowColumn(match.columns().get(c).index());
                } else {
                    blocks[b + offset] = bindings.columns[c];
                    blocks[b + offset].incRef();
                }
            }
        } catch (RuntimeException e) {
            Releasables.closeExpectNoException(blocks);
            if (seedPage != null) {
                seedPage.releaseBlocks();
            }
            throw e;
        }
        state.setBindings(null);
        Page page = new Page(positions, blocks);
        try {
            List<Page> pages = seedPage == null ? List.of(page) : List.of(page, seedPage);
            checkPagesBelowSize(
                pages,
                maxResultSize,
                actual -> "MATCH results too large [" + ByteSizeValue.ofBytes(actual) + "] > " + maxResultSize
            );
        } catch (RuntimeException e) {
            page.releaseBlocks();
            if (seedPage != null) {
                seedPage.releaseBlocks();
            }
            throw e;
        }
        matched = new SharedLocalSupplier(page);
        Map<GraphMatchResult.Part, LocalRelation> parts = new EnumMap<>(GraphMatchResult.Part.class);
        if (piped == false) {
            parts.put(GraphMatchResult.Part.MATCHES, new LocalRelation(match.source(), output, matched));
            return parts;
        }
        seeds = new SharedLocalSupplier(seedPage);
        List<Attribute> rowsOutput = new ArrayList<>(output.size() + 1);
        rowsOutput.add(row);
        rowsOutput.addAll(output);
        parts.put(GraphMatchResult.Part.ROWS, new LocalRelation(match.source(), rowsOutput, matched));
        parts.put(GraphMatchResult.Part.SEEDS, new LocalRelation(match.source(), List.of(seedKey, seedRows), seeds));
        return parts;
    }

    /**
     * Each seed that starts a match, once, with the numbers of the rows of its matches as a multi-valued column, so the
     * join from the input has unique keys.
     */
    private Page seedPage(Bindings bindings, int positions) {
        GraphKeys keys = state.keys(0);
        try (Ints order = Ints.identity(state.ints(), positions)) {
            if (positions > 0) {
                IntVector starts = bindings.starts;
                order.sort((a, b) -> {
                    int cmp = Integer.compare(starts.getInt(a), starts.getInt(b));
                    return cmp != 0 ? cmp : Integer.compare(a, b);
                });
            }
            Block key = null;
            Block rows = null;
            try (
                Block.Builder keyBuilder = keys.elementType().newBlockBuilder(positions, blockFactory);
                IntBlock.Builder rowsBuilder = blockFactory.newIntBlockBuilder(positions)
            ) {
                int seedCount = 0;
                for (int k = 0; k < positions; k++) {
                    int start = bindings.starts.getInt(order.get(k));
                    if (k == 0 || start != bindings.starts.getInt(order.get(k - 1))) {
                        if (k > 0) {
                            rowsBuilder.endPositionEntry();
                        }
                        keys.append(keyBuilder, start);
                        rowsBuilder.beginPositionEntry();
                        seedCount++;
                    }
                    rowsBuilder.appendInt(order.get(k));
                }
                if (positions > 0) {
                    rowsBuilder.endPositionEntry();
                }
                key = keyBuilder.build();
                rows = rowsBuilder.build();
                Page page = new Page(seedCount, key, rows);
                key = null;
                rows = null;
                return page;
            } finally {
                Releasables.closeExpectNoException(key, rows);
            }
        }
    }

    /** The columns of a step's result, one block each across its pages. Documents are numbered, see {@link LateFields}. */
    private Block[] columns(Result result, List<Attribute> columns) {
        List<Attribute> schema = result.schema();
        List<Page> pages = result.pages();
        int[] channels = columns.stream().mapToInt(c -> GraphPlans.channel(schema, c.name())).toArray();
        Block[] blocks = new Block[channels.length];
        if (pages.size() == 1) {
            boolean success = false;
            try {
                for (int c = 0; c < channels.length; c++) {
                    Block block = pages.getFirst().getBlock(channels[c]);
                    if (block instanceof DocBlock docs) {
                        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(docs.getPositionCount())) {
                            state.lateFields().number(docs.asVector(), builder);
                            blocks[c] = builder.build();
                        }
                    } else {
                        block.incRef();
                        blocks[c] = block;
                    }
                }
                success = true;
                return blocks;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(blocks);
                }
            }
        }
        int positions = pages.stream().mapToInt(Page::getPositionCount).sum();
        Block.Builder[] builders = new Block.Builder[channels.length];
        try {
            for (int c = 0; c < channels.length; c++) {
                ElementType type = PlannerUtils.toElementType(columns.get(c).dataType());
                builders[c] = (type == ElementType.DOC ? ElementType.INT : type).newBlockBuilder(positions, blockFactory);
            }
            for (Page page : pages) {
                for (int c = 0; c < channels.length; c++) {
                    Block block = page.getBlock(channels[c]);
                    if (block instanceof DocBlock docs) {
                        state.lateFields().number(docs.asVector(), (IntBlock.Builder) builders[c]);
                    } else {
                        builders[c].copyFrom(block, 0, page.getPositionCount());
                    }
                }
            }
            return Block.Builder.buildAll(builders);
        } finally {
            Releasables.closeExpectNoException(builders);
        }
    }

    @Override
    public void close() {
        state.close();
        Releasables.closeExpectNoException(matched, seeds);
        matched = null;
        seeds = null;
    }
}
