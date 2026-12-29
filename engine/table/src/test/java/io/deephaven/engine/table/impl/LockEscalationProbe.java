//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.util.SafeCloseable;
import org.junit.Assert;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Called from formulas and filters to observe whether hierarchical table construction keeps the update graph lock once
 * one of its operations acquires it. Each call site passes an id. Until the lock is acquired, a lock-free call with the
 * armed id runs an update cycle, which fails the snapshot attempt it is part of, so the operation making it must
 * acquire the lock. Once it has, every call is recorded with whether the lock was held.
 */
public class LockEscalationProbe {
    private final ExecutionContext executionContext;
    private final UpdateGraph updateGraph;
    private Thread armedThread;
    private boolean armed;
    private int triggerId;
    private boolean escalated;
    private final List<Integer> observedIds = new ArrayList<>();
    private final List<Boolean> observedLocked = new ArrayList<>();

    public LockEscalationProbe() {
        executionContext = ExecutionContext.getContext();
        updateGraph = executionContext.getUpdateGraph();
    }

    /**
     * Force the lock for the operation that makes calls with {@code triggerId}, and record the calls after it.
     */
    public void arm(final int triggerId) {
        armedThread = Thread.currentThread();
        armed = true;
        this.triggerId = triggerId;
        escalated = false;
        observedIds.clear();
        observedLocked.clear();
    }

    public long call(final int id, final long value) {
        if (!armed) {
            return value;
        }
        final boolean lockHeld = lockHeld();
        escalated |= lockHeld;
        if (escalated) {
            observedIds.add(id);
            observedLocked.add(lockHeld);
        } else if (id == triggerId) {
            runCycle();
        }
        return value;
    }

    public boolean filter(final int id, final Object ignored) {
        call(id, 0);
        return true;
    }

    private boolean lockHeld() {
        // Whether the lock is held is only meaningful on the thread constructing the table. Fail rather than deadlock
        // when an operation calls us from another thread while the constructing thread holds the lock.
        Assert.assertSame("probe called from another thread", armedThread, Thread.currentThread());
        return updateGraph.sharedLock().isHeldByCurrentThread()
                || updateGraph.exclusiveLock().isHeldByCurrentThread();
    }

    private void runCycle() {
        // An update cycle that completes during a lock-free snapshot attempt makes the attempt inconsistent. It must
        // run on another thread: this one is inside the attempt.
        final Thread cycle = new Thread(() -> {
            try (final SafeCloseable ignored = executionContext.open()) {
                updateGraph.<ControlledUpdateGraph>cast().runWithinUnitTestCycle(() -> {
                });
            }
        });
        cycle.start();
        try {
            cycle.join();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Assert that the armed operation acquired the lock, that calls with each of {@code expectedIds} followed, and that
     * the lock was held for all of them and released afterward.
     */
    public void assertLockKept(final int... expectedIds) {
        Assert.assertTrue("escalated", escalated);
        armed = false;
        final Set<Integer> observed = new TreeSet<>(observedIds);
        for (final int id : expectedIds) {
            Assert.assertTrue("no calls with id " + id + " after escalation: " + observed, observed.contains(id));
        }
        Assert.assertFalse("observed without the lock: " + observedIds + " " + observedLocked,
                observedLocked.contains(false));
        Assert.assertFalse("lock held after construction", lockHeld());
    }
}
