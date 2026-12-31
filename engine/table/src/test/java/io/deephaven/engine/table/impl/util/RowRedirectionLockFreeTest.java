//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.util;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMap;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.updategraph.LogicalClock;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.mutable.MutableInt;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import static io.deephaven.base.ArrayUtil.swap;
import static org.junit.Assert.*;

@Category(OutOfBandTest.class)
public class RowRedirectionLockFreeTest {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    private static final long oneBillion = 1000000000L;
    private static final int testDurationInSeconds = 15;

    /**
     * What the writer does in a generation, as a function of the generation's number, so that readers can work out what
     * to expect: it puts some of the keys [0, numKeys) and removes the rest.
     */
    private interface Generations {
        int numKeys(long generation);

        int numKeysToInsert(long generation, Random rng);
    }

    @Test
    public void testRowRedirection() throws InterruptedException {
        runReadersAndWriter(new RowRedirectionLockFreeFactory().createRowRedirection(10), new Generations() {
            @Override
            public int numKeys(final long generation) {
                return (int) (generation * 1000 + 1000);
            }

            @Override
            public int numKeysToInsert(final long generation, final Random rng) {
                return rng.nextInt(numKeys(generation));
            }
        });
    }

    /**
     * An occasional large generation among small ones, so that the baseline map repeatedly grows and then gives its
     * capacity back under the readers.
     */
    @Test
    public void testRowRedirectionGrowsAndShrinks() throws InterruptedException {
        final int numKeys = 10_000;
        final NullableLongLongMap baseline = WritableRowRedirectionLockFree.createMapWithCapacity(10);
        final AtomicInteger shrinks = new AtomicInteger();
        final MutableInt lastCapacity = new MutableInt();
        runReadersAndWriter(new RowRedirectionLockFreeFactory().createRowRedirection(baseline), new Generations() {
            @Override
            public int numKeys(final long generation) {
                return numKeys;
            }

            @Override
            public int numKeysToInsert(final long generation, final Random rng) {
                return generation % 40 == 0 ? numKeys : rng.nextInt(20);
            }
        }, () -> {
            final int capacity = baseline.capacity();
            if (capacity < lastCapacity.get()) {
                shrinks.incrementAndGet();
            }
            lastCapacity.set(capacity);
        });
        System.out.printf("The baseline shrank %d times%n", shrinks.get());
        assertTrue(shrinks.get() > 1);
    }

    private static void runReadersAndWriter(final WritableRowRedirectionLockFree index, final Generations generations)
            throws InterruptedException {
        runReadersAndWriter(index, generations, () -> {
        });
    }

    /**
     * @param afterGeneration run by the writer after each generation is committed
     */
    private static void runReadersAndWriter(final WritableRowRedirectionLockFree index, final Generations generations,
            final Runnable afterGeneration) throws InterruptedException {
        index.startTrackingPrevValues();
        final long initialStep = ExecutionContext.getContext().getUpdateGraph().clock().currentStep();
        Writer writer = new Writer("writer", initialStep, index, generations, afterGeneration);
        Reader r0 = new Reader("reader0", initialStep, index, generations);
        Reader r1 = new Reader("reader1", initialStep, index, generations);

        // Run one iteration of the writer so the prev values exist.
        writer.doOneIteration();

        RWBase[] participants = {writer, r0, r1};
        Thread[] threads = Arrays.stream(participants).map(Thread::new).toArray(Thread[]::new);
        for (Thread thread : threads) {
            thread.start();
        }
        System.out.printf("Test will run for %d seconds%n", testDurationInSeconds);
        Thread.sleep(testDurationInSeconds * 1000);

        for (RWBase rwb : participants) {
            rwb.cancel();
        }
        for (int ii = 0; ii < threads.length; ++ii) {
            threads[ii].join();
            if (participants[ii].caughtException != null) {
                throw participants[ii].caughtException;
            }
        }
        boolean failed = false;
        for (RWBase rwb : participants) {
            System.out.println(rwb);
            failed |= rwb.hasFailed();
        }
        if (failed) {
            fail("WritableRowRedirection had some corrupt values");
        }
    }

    private interface Cancellable {
        void cancel();
    }

    private static abstract class RWBase implements Runnable, Cancellable {
        protected final String name;
        protected final long initialStep;
        protected final WritableRowRedirectionLockFree index;
        protected final Generations generations;
        protected int numIterations;
        protected volatile boolean cancelled;
        protected volatile RuntimeException caughtException;

        protected RWBase(String name, long initialStep, WritableRowRedirectionLockFree index, Generations generations) {
            this.name = name;
            this.initialStep = initialStep;
            this.index = index;
            this.generations = generations;
            this.numIterations = 0;
            this.cancelled = false;
        }

        public final void run() {
            try {
                while (!cancelled) {
                    doOneIteration();
                    ++numIterations;
                }
            } catch (RuntimeException e) {
                caughtException = e;
            }
        }

        public final void cancel() {
            this.cancelled = true;
        }

        protected abstract void doOneIteration();

        public abstract boolean hasFailed();

    }

    private static class Reader extends RWBase {
        private int goodIdleCycles;
        private int goodUpdateCycles;
        private int badIdleCycles;
        private int badUpdateCycles;
        private int incoherentCycles;

        protected final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        Reader(String name, long initialStep, WritableRowRedirectionLockFree index, Generations generations) {
            super(name, initialStep, index, generations);
            goodIdleCycles = 0;
            goodUpdateCycles = 0;
            badIdleCycles = 0;
            badUpdateCycles = 0;
            incoherentCycles = 0;
        }

        @Override
        protected final void doOneIteration() {
            // Figure out what step we're in and what step to read from (current or prev).
            final long logicalClockStartValue = updateGraph.clock().currentValue();
            final long stepFromCycle = LogicalClock.getStep(logicalClockStartValue);
            final LogicalClock.State state = LogicalClock.getState(logicalClockStartValue);
            final long step = state == LogicalClock.State.Updating ? stepFromCycle - 1 : stepFromCycle;

            final int keysInThisGeneration = generations.numKeys(step - initialStep);
            final Random rng = new Random(step);
            final int numKeysToInsert = generations.numKeysToInsert(step - initialStep, rng);
            long[] keys = fillAndShuffle(rng, keysInThisGeneration);
            final WritableRowRedirectionLockFree ix = index;

            // Record the mismatches
            final LongArrayList mmKeys = new LongArrayList();
            final LongArrayList mmExpect = new LongArrayList();
            final LongArrayList mmActual = new LongArrayList();

            // Look at the map in the reverse order of the writer, just to avoid any unintended synchronization.
            // These keys are expected to not exist.
            for (int ii = keys.length - 1; ii >= numKeysToInsert; --ii) {
                final long key = keys[ii];
                final long actualValue = state == LogicalClock.State.Updating ? ix.getPrev(key) : ix.get(key);
                if (actualValue != -1) {
                    mmKeys.add(key);
                    mmExpect.add(-1);
                    mmActual.add(actualValue);
                }
            }

            // These keys are expected to exist
            for (int ii = numKeysToInsert - 1; ii >= 0; --ii) {
                final long key = keys[ii];
                final long expectedValue = step * oneBillion + ii;
                final long actualValue = state == LogicalClock.State.Updating ? ix.getPrev(key) : ix.get(key);
                if (expectedValue != actualValue) {
                    mmKeys.add(key);
                    mmExpect.add(expectedValue);
                    mmActual.add(actualValue);
                }
            }


            final long logicalClockEndValue = updateGraph.clock().currentValue();
            if (logicalClockStartValue != logicalClockEndValue) {
                ++incoherentCycles;
                return;
            }
            if (mmKeys.isEmpty()) {
                if (state == LogicalClock.State.Updating) {
                    ++goodUpdateCycles;
                } else {
                    ++goodIdleCycles;
                }
                return;
            }
            if (state == LogicalClock.State.Updating) {
                ++badUpdateCycles;
            } else {
                ++badIdleCycles;
            }
        }

        @Override
        public boolean hasFailed() {
            return badIdleCycles != 0 || badUpdateCycles != 0;
        }

        @Override
        public String toString() {
            return String.format(
                    "--- %s: iterations: %d, good update: %d, good idle: %d, bad update: %d, bad idle: %d, incoherent (no judgment): %d ---",
                    name, numIterations, goodUpdateCycles, goodIdleCycles, badUpdateCycles, badIdleCycles,
                    incoherentCycles);
        }
    }

    private static class Writer extends RWBase {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        private final Runnable afterGeneration;

        Writer(String name, long initialStep, WritableRowRedirectionLockFree index, Generations generations,
                Runnable afterGeneration) {
            super(name, initialStep, index, generations);
            this.afterGeneration = afterGeneration;
        }

        @Override
        protected final void doOneIteration() {
            final MutableInt keysInThisGeneration = new MutableInt();
            // A bit of a waste because we only look at the first 'numKeysToInsert' keys, but that's ok.
            updateGraph.runWithinUnitTestCycle(() -> {
                final long step = updateGraph.clock().currentStep();
                keysInThisGeneration.set(generations.numKeys(step - initialStep));
                final Random rng = new Random(step);
                final int numKeysToInsert = generations.numKeysToInsert(step - initialStep, rng);
                // A bit of a waste because we only look at the first 'numKeysToInsert' keys, but that's ok.
                long[] keys = fillAndShuffle(rng, keysInThisGeneration.get());
                final WritableRowRedirectionLockFree ix = index;
                for (int ii1 = 0; ii1 < numKeysToInsert; ++ii1) {
                    final long key = keys[ii1];
                    final long value = step * oneBillion + ii1;
                    ix.put(key, value);
                }
                for (int ii1 = numKeysToInsert; ii1 < keys.length; ++ii1) {
                    final long key = keys[ii1];
                    ix.remove(key);
                }
            });

            afterGeneration.run();

            // waste some time doing something else
            final WritableRowRedirectionLockFree privateIndex =
                    new RowRedirectionLockFreeFactory().createRowRedirection(10);
            for (long ii = 0; ii < keysInThisGeneration.get() * 4L; ++ii) {
                privateIndex.put(ii, ii);
            }
        }

        @Override
        public String toString() {
            return String.format("+++ %s: iterations: %d +++", name, numIterations);
        }

        public boolean hasFailed() {
            return false;
        }
    }

    private static long[] fillAndShuffle(Random rng, int length) {
        long[] result = new long[length];
        for (int ii = 0; ii < result.length; ++ii) {
            result[ii] = ii;
        }
        for (int size = length; size > 1; --size) {
            int target = rng.nextInt(size);
            swap(result, target, size - 1);
        }
        return result;
    }
}
