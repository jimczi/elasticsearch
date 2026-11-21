/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.local;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.plan.PlanWritables;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

public class SharedLocalSupplierTests extends ESTestCase {

    private final BigArrays bigArrays = new MockBigArrays(
        PageCacheRecycler.NON_RECYCLING_INSTANCE,
        newLimitedBreakerService(ByteSizeValue.ofMb(1))
    );
    private final CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
    private final BlockFactory blockFactory = BlockFactory.builder(bigArrays).build();

    private Page randomPage() {
        int positions = between(1, 100);
        try (IntBlock.Builder ints = blockFactory.newIntBlockBuilder(positions)) {
            for (int p = 0; p < positions; p++) {
                ints.appendInt(randomInt());
            }
            return new Page(ints.build());
        }
    }

    /** Every reader and the owner release their own reference, in any order, and the page stays charged until the last one. */
    public void testReadersShareThePage() {
        Page page = randomPage();
        long charged = breaker.getUsed();
        assertThat(charged, greaterThan(0L));
        SharedLocalSupplier supplier = new SharedLocalSupplier(page);
        assertTrue(supplier.repeatable());
        assertThat(supplier.peek(), sameInstance(page));

        List<Runnable> releases = new ArrayList<>();
        for (int r = between(1, 4); r > 0; r--) {
            Page read = supplier.get();
            assertThat(read.getBlock(0), sameInstance(page.getBlock(0)));
            releases.add(read::releaseBlocks);
        }
        releases.add(supplier::close);
        Collections.shuffle(releases, random());
        for (Runnable release : releases) {
            assertThat(breaker.getUsed(), equalTo(charged));
            release.run();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** The receiving node has no owner to release the page, so it reads a copying supplier. */
    public void testSerializesAsCopying() throws IOException {
        SharedLocalSupplier supplier = new SharedLocalSupplier(randomPage());
        try (BytesStreamOutput output = new BytesStreamOutput()) {
            new PlanStreamOutput(output, null).writeNamedWriteable(supplier);
            NamedWriteableRegistry registry = new NamedWriteableRegistry(PlanWritables.others());
            try (StreamInput in = output.bytes().streamInput()) {
                LocalSupplier read = new PlanStreamInput(in, registry, null).readNamedWriteable(LocalSupplier.class);
                assertThat(read, instanceOf(CopyingLocalSupplier.class));
                assertThat(read.peek(), equalTo(supplier.peek()));
                Releasables.closeExpectNoException(read.peek()::releaseBlocks);
            }
        } finally {
            supplier.close();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
