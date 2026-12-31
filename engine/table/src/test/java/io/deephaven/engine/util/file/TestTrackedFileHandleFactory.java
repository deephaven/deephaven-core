//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.util.file;

import io.deephaven.base.testing.JMockRule.Expectations;
import io.deephaven.base.testing.JMockRule;
import io.deephaven.base.verify.RequirementFailure;
import io.deephaven.configuration.Configuration;
import org.jmock.api.Invocation;
import org.jmock.lib.action.CustomAction;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static io.deephaven.base.testing.Asserts.assertEquals;
import static org.junit.Assert.*;

public class TestTrackedFileHandleFactory {

    @Rule
    public final JMockRule jmock = new JMockRule();

    private File FILE;
    private static final int CAPACITY = 100;
    private static final double TARGET_USAGE_RATIO = 0.9;
    private static final int TARGET_USAGE_THRESHOLD = 90;

    private ScheduledExecutorService scheduler;

    private TrackedFileHandleFactory FHCUT;

    @Before
    public void setUp() throws Exception {

        FILE = Files.createTempFile(TestTrackedFileHandleFactory.class.getName(), ".dat").toFile();

        scheduler = jmock.mock(ScheduledExecutorService.class);

        jmock.checking(new Expectations() {
            {
                one(scheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)),
                        with(equal(60000L)),
                        with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });

        FHCUT = new TrackedFileHandleFactory(scheduler, CAPACITY, TARGET_USAGE_RATIO, 60000);
        assertEquals(scheduler, FHCUT.getScheduler());
        assertEquals(CAPACITY, FHCUT.getCapacity());
        assertEquals(TARGET_USAGE_RATIO, FHCUT.getTargetUsageRatio(), 0.0);
        assertEquals(TARGET_USAGE_THRESHOLD, FHCUT.getTargetUsageThreshold());
        assertEquals(0, FHCUT.getSize());
    }

    @After
    public void tearDown() throws Exception {
        TestFileHandle.tryToDelete(FILE);
    }

    @Test
    public void testConstructors() {
        try {
            new TrackedFileHandleFactory(scheduler, 0);
            fail();
        } catch (RequirementFailure expected) {
        }
        try {
            new TrackedFileHandleFactory(scheduler, 10, -0.01, 60000L);
            fail();
        } catch (RequirementFailure expected) {
        }
        try {
            new TrackedFileHandleFactory(scheduler, 10, 1.01, 60000L);
            fail();
        } catch (RequirementFailure expected) {
        }
        try {
            new TrackedFileHandleFactory(scheduler, 10, 0.09, 60000L);
            fail();
        } catch (RequirementFailure expected) {
        }

        // Valid inclusive boundary values should succeed.
        final ScheduledExecutorService lowRatioBoundaryScheduler =
                jmock.mock(ScheduledExecutorService.class, "lowRatioBoundaryScheduler");
        jmock.checking(new Expectations() {
            {
                one(lowRatioBoundaryScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory lowRatioBoundary =
                new TrackedFileHandleFactory(lowRatioBoundaryScheduler, 10, 0.1, 60000L);
        assertEquals(0.1, lowRatioBoundary.getTargetUsageRatio(), 0.0);

        final ScheduledExecutorService highRatioBoundaryScheduler =
                jmock.mock(ScheduledExecutorService.class, "highRatioBoundaryScheduler");
        jmock.checking(new Expectations() {
            {
                one(highRatioBoundaryScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory highRatioBoundary =
                new TrackedFileHandleFactory(highRatioBoundaryScheduler, 10, 0.9, 60000L);
        assertEquals(0.9, highRatioBoundary.getTargetUsageRatio(), 0.0);
    }

    @Test
    public void testConstructorAllowsSmallCapacities() {
        // Validate that very low capacities that round to 0 get clamped to 1, instead of failing the
        // targetUsageThreshold Require check the way they used to.
        final ScheduledExecutorService capacityOneScheduler =
                jmock.mock(ScheduledExecutorService.class, "capacityOneScheduler");
        jmock.checking(new Expectations() {
            {
                one(capacityOneScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory capacityOne = new TrackedFileHandleFactory(capacityOneScheduler, 1, 0.9, 60000L);
        assertEquals(1, capacityOne.getTargetUsageThreshold());

        final ScheduledExecutorService smallRatioScheduler =
                jmock.mock(ScheduledExecutorService.class, "smallRatioScheduler");
        jmock.checking(new Expectations() {
            {
                one(smallRatioScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory smallRatio = new TrackedFileHandleFactory(smallRatioScheduler, 6, 0.1, 60000L);
        assertEquals(1, smallRatio.getTargetUsageThreshold());
    }

    @Test
    public void testConstructorThresholdJustAboveCapacityOneClamp() {
        // Boundary condition test just beyond the minimum-1 clamp.
        final ScheduledExecutorService capacityTwoScheduler =
                jmock.mock(ScheduledExecutorService.class, "capacityTwoScheduler");
        jmock.checking(new Expectations() {
            {
                one(capacityTwoScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory capacityTwo = new TrackedFileHandleFactory(capacityTwoScheduler, 2, 0.9, 60000L);
        assertEquals(1, capacityTwo.getTargetUsageThreshold());
        assertTrue(capacityTwo.getTargetUsageThreshold() < capacityTwo.getCapacity());
    }

    @Test
    public void testConstructorThresholdJustAboveCapacityTwoClamp() {
        // The next boundary past testConstructorThresholdJustAboveCapacityOneClamp, yielding an expected threshold
        // of 2.
        final ScheduledExecutorService capacityThreeScheduler =
                jmock.mock(ScheduledExecutorService.class, "capacityThreeScheduler");
        jmock.checking(new Expectations() {
            {
                one(capacityThreeScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory capacityThree =
                new TrackedFileHandleFactory(capacityThreeScheduler, 3, 0.9, 60000L);
        assertEquals(2, capacityThree.getTargetUsageThreshold());
        assertTrue(capacityThree.getTargetUsageThreshold() < capacityThree.getCapacity());
    }

    @Test
    public void testCapacityOneTransientlyExceedsCapacityDuringCleanup() throws IOException {
        // Known, accepted consequence of capacity == 1: threshold == capacity == 1 here, so cleanup() can't reclaim
        // anything until size already exceeds capacity. Opening a second strongly-referenced handle therefore
        // transiently holds two open handles rather than enforcing a hard ceiling of one.
        final ScheduledExecutorService capacityOneFactoryScheduler =
                jmock.mock(ScheduledExecutorService.class, "capacityOneFactoryScheduler");
        jmock.checking(new Expectations() {
            {
                one(capacityOneFactoryScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory capacityOneFactory =
                new TrackedFileHandleFactory(capacityOneFactoryScheduler, 1, 0.9, 60000L);

        final FileHandle first = capacityOneFactory.readOnlyHandleCreator.invoke(FILE);
        assertEquals(1, capacityOneFactory.getSize());

        final FileHandle second = capacityOneFactory.readOnlyHandleCreator.invoke(FILE);
        assertEquals(2, capacityOneFactory.getSize());
        assertTrue(first.isOpen());
        assertTrue(second.isOpen());

        // The next handle creation is what actually triggers reclamation, matching the general
        // "threshold + 1" steady state already demonstrated in testFull.
        final FileHandle third = capacityOneFactory.readOnlyHandleCreator.invoke(FILE);
        assertFalse(first.isOpen());
        assertTrue(second.isOpen());
        assertTrue(third.isOpen());
        assertEquals(2, capacityOneFactory.getSize());
    }

    @Test
    public void testUlimitAwareConstructorFallsBackToConfiguredMaxOpenFilesWhenNotFromUlimit() {
        // A null ulimitPercentSpec must fall back to whatever TrackedFileHandleFactory.maxOpenFiles is
        // configured to (mandatory -- this property is set in the test config), matching resolveMaxOpenFiles's
        // contract, without depending on this machine's real ulimit.
        final int expectedCapacity = Configuration.getInstance().getInteger("TrackedFileHandleFactory.maxOpenFiles");
        final ScheduledExecutorService ulimitFallbackScheduler =
                jmock.mock(ScheduledExecutorService.class, "ulimitFallbackScheduler");
        jmock.checking(new Expectations() {
            {
                one(ulimitFallbackScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory factory =
                new TrackedFileHandleFactory(ulimitFallbackScheduler, null, 0.8, 60000L);
        assertEquals(expectedCapacity, factory.getCapacity());
        assertEquals(0.8, factory.getTargetUsageRatio(), 0.0);
    }

    @Test
    public void testUlimitAwareConvenienceConstructorUsesDefaults() {
        final int expectedCapacity = Configuration.getInstance().getInteger("TrackedFileHandleFactory.maxOpenFiles");
        final ScheduledExecutorService ulimitDefaultsScheduler =
                jmock.mock(ScheduledExecutorService.class, "ulimitDefaultsScheduler");
        jmock.checking(new Expectations() {
            {
                one(ulimitDefaultsScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });
        final TrackedFileHandleFactory factory = new TrackedFileHandleFactory(ulimitDefaultsScheduler, null);
        assertEquals(expectedCapacity, factory.getCapacity());
        assertEquals(TARGET_USAGE_RATIO, factory.getTargetUsageRatio(), 0.0);
    }

    @Test
    public void testCreate() throws IOException {
        assertEquals(0, FHCUT.getSize());
        FileHandle handle = FHCUT.readOnlyHandleCreator.invoke(FILE);
        assertEquals(1, FHCUT.getSize());

        handle.close();
        assertFalse(handle.isOpen());
        assertEquals(0, FHCUT.getSize());
    }

    @Test
    public void testFull() throws IOException {
        FileHandle handles[] = new FileHandle[CAPACITY + 1];
        for (int fhi = 0; fhi < CAPACITY + 1; ++fhi) {
            assertEquals(fhi, FHCUT.getSize());
            handles[fhi] = FHCUT.readOnlyHandleCreator.invoke(FILE);
            jmock.assertIsSatisfied();
        }
        // Synchronous cleanup brings us down to threshold, but the handle that triggered the cleanup is recorded
        // afterwards.
        assertEquals(TARGET_USAGE_THRESHOLD + 1, FHCUT.getSize());

        for (int fhi = 0; fhi < handles.length; ++fhi) {
            FileHandle fh = handles[fhi];
            if (fhi < handles.length - TARGET_USAGE_THRESHOLD - 1) {
                assertFalse(fh.isOpen());
            } else {
                assertTrue(fh.isOpen());
            }
        }
    }

    @Test
    public void testCloseAll() throws IOException {
        final int initialFileHandleCount = 10;
        final FileHandle[] handles = new FileHandle[initialFileHandleCount];
        for (int fhi = 0; fhi < initialFileHandleCount; ++fhi) {
            handles[fhi] = FHCUT.readOnlyHandleCreator.invoke(FILE);
        }
        assertEquals(initialFileHandleCount, FHCUT.getSize());

        FHCUT.closeAll();

        for (final FileHandle fh : handles) {
            assertFalse(fh.isOpen());
        }
        assertEquals(0, FHCUT.getSize());

        // Draining an already-empty queue must be a no-op, not an error.
        FHCUT.closeAll();
    }

    @Test
    public void testAsyncCleanup() throws IOException {
        // The shared @Rule scheduler mock never actually invokes the scheduled job, so exercise the periodic
        // CleanupJob path by capturing the Runnable passed to scheduleAtFixedRate and invoking it directly,
        // simulating the executor firing it on its own schedule.
        final ScheduledExecutorService asyncCleanupScheduler =
                jmock.mock(ScheduledExecutorService.class, "asyncCleanupScheduler");
        final Runnable[] capturedJob = new Runnable[1];
        jmock.checking(new Expectations() {
            {
                one(asyncCleanupScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
                will(new CustomAction("capture cleanup job") {
                    @Override
                    public Object invoke(final Invocation invocation) {
                        capturedJob[0] = (Runnable) invocation.getParameter(0);
                        return null;
                    }
                });
            }
        });
        final TrackedFileHandleFactory localFactory =
                new TrackedFileHandleFactory(asyncCleanupScheduler, CAPACITY, TARGET_USAGE_RATIO, 60000L);

        final int firstBatch = TARGET_USAGE_THRESHOLD + 5;
        final FileHandle[] handles = new FileHandle[firstBatch + 5];
        for (int fhi = 0; fhi < firstBatch; ++fhi) {
            handles[fhi] = localFactory.readOnlyHandleCreator.invoke(FILE);
        }
        // Stays under capacity, so the synchronous at-capacity path never fires here -- only the
        // periodic job can be responsible for any reclamation below.
        assertEquals(firstBatch, localFactory.getSize());

        capturedJob[0].run();

        assertEquals(TARGET_USAGE_THRESHOLD, localFactory.getSize());
        for (int fhi = 0; fhi < firstBatch; ++fhi) {
            if (fhi < firstBatch - TARGET_USAGE_THRESHOLD) {
                assertFalse(handles[fhi].isOpen());
            } else {
                assertTrue(handles[fhi].isOpen());
            }
        }

        // Prove a second firing of the same job reclaims a second batch too.
        for (int fhi = firstBatch; fhi < firstBatch + 5; ++fhi) {
            handles[fhi] = localFactory.readOnlyHandleCreator.invoke(FILE);
        }
        assertEquals(TARGET_USAGE_THRESHOLD + 5, localFactory.getSize());

        capturedJob[0].run();

        assertEquals(TARGET_USAGE_THRESHOLD, localFactory.getSize());
        for (int fhi = 0; fhi < firstBatch + 5; ++fhi) {
            if (fhi < firstBatch - TARGET_USAGE_THRESHOLD + 5) {
                assertFalse(handles[fhi].isOpen());
            } else {
                assertTrue(handles[fhi].isOpen());
            }
        }

        localFactory.closeAll();
    }

    /**
     * Ensure that gc-triggered reclamation works.
     *
     * @throws IOException from handle creator operations
     */
    @Test
    public void testWeakReferenceReclamation() throws IOException {
        final ScheduledExecutorService weakRefScheduler =
                jmock.mock(ScheduledExecutorService.class, "weakRefScheduler");
        jmock.checking(new Expectations() {
            {
                one(weakRefScheduler).scheduleAtFixedRate(
                        with(any(Runnable.class)), with(equal(60000L)), with(equal(60000L)),
                        with(equal(TimeUnit.MILLISECONDS)));
            }
        });

        final int SHIELD_COUNT = 9;
        final int MAX_ATTEMPTS = 8;
        final TrackedFileHandleFactory gcFactory =
                new TrackedFileHandleFactory(weakRefScheduler, SHIELD_COUNT + 1, 0.9, 60000L);

        // Create shields that will be kept strongly reachable
        final FileHandle[] shields = new FileHandle[SHIELD_COUNT];
        for (int si = 0; si < SHIELD_COUNT; ++si) {
            shields[si] = gcFactory.readOnlyHandleCreator.invoke(FILE);
        }

        // Create a handle and don't keep a reference to it, so it can get garbage-collected
        gcFactory.readOnlyHandleCreator.invoke(FILE);
        assertEquals(SHIELD_COUNT + 1, gcFactory.getSize());

        final List<FileHandle> keepOpen = new ArrayList<>(Arrays.asList(shields));
        boolean reclaimedViaGc = false;

        // System.gc() is only a hint, not a guarantee so we'll try several times. MAX_ATTEMPTS is kept below
        // SHIELD_COUNT so ordinary LRU eviction (cleanup()'s second pass) can never reach the
        // dropped handle's slot within the loop. An attempt that reclaims a handle without sacrificing a shield
        // can only be explained by the null-handle check, proving gc-based cleanup works.
        for (int attempt = 0; attempt < MAX_ATTEMPTS && !reclaimedViaGc; ++attempt) {
            final long openShieldsBefore = Arrays.stream(shields).filter(FileHandle::isOpen).count();

            // Trigger GC, which should reclaim the non-referenced handle.
            System.gc();

            // Triggers the synchronous at-capacity cleanup() call.
            final FileHandle trigger = gcFactory.readOnlyHandleCreator.invoke(FILE);

            keepOpen.add(trigger);
            final long openShieldsAfter = Arrays.stream(shields).filter(FileHandle::isOpen).count();
            if (openShieldsAfter == openShieldsBefore) {
                reclaimedViaGc = true;
            }
        }
        assertTrue("Weakly-referenced FileHandle was not reclaimed via GC within " + MAX_ATTEMPTS + " attempts",
                reclaimedViaGc);

        for (final FileHandle fh : keepOpen) {
            if (fh.isOpen()) {
                fh.close();
            }
        }
        assertEquals(0, gcFactory.getSize());
    }

    // An arbitrary, clearly-unrelated capacity used where resolveMaxOpenFiles must ignore configuredMaxOpenFiles
    // (because ulimitPercentSpec opts into ulimit-based sizing and the ulimit is readable) -- a regression that
    // started reading it would produce an obviously-wrong result instead of silently passing.
    private static final int UNUSED_CONFIGURED_MAX_OPEN_FILES = -1;

    @Test
    public void testResolveMaxOpenFilesDefaultBehaviorUnchanged() {
        // A null ulimitPercentSpec must use configuredMaxOpenFiles directly and ignore the ulimit value.
        final int result = TrackedFileHandleFactory.resolveMaxOpenFiles(null, 512, 999_999L);

        assertEquals(512, result);
    }

    @Test
    public void testResolveMaxOpenFilesFromUlimit() {
        // Opting into ulimit-based sizing must never use configuredMaxOpenFiles, as long as the ulimit is
        // actually readable. "70" means 70%, not 0.7 -- see testResolveMaxOpenFilesRejectsOutOfRangePercent
        // for the regression this guards against.
        final int result =
                TrackedFileHandleFactory.resolveMaxOpenFiles("70", UNUSED_CONFIGURED_MAX_OPEN_FILES, 10_000L);

        assertEquals(7000, result);
    }

    @Test
    public void testResolveMaxOpenFilesRejectsFractionalPercent() {
        // Percentages are integer-only -- fractional values like "75.3" are rejected rather than silently
        // truncated, and "0.7" (a plausible fraction/percent scale mix-up) must fail the same way.
        try {
            TrackedFileHandleFactory.resolveMaxOpenFiles("75.3", UNUSED_CONFIGURED_MAX_OPEN_FILES, 10_000L);
            fail();
        } catch (IllegalArgumentException expected) {
        }
        try {
            TrackedFileHandleFactory.resolveMaxOpenFiles("0.7", UNUSED_CONFIGURED_MAX_OPEN_FILES, 10_000L);
            fail();
        } catch (IllegalArgumentException expected) {
        }
    }

    @Test
    public void testResolveMaxOpenFilesFallBack() {
        // An unreadable ulimit is an acceptable, non-fatal condition -- capacity falls back to
        // configuredMaxOpenFiles, which is always mandatory (see TrackedFileHandleFactory.configuredMaxOpenFiles()).
        final int result = TrackedFileHandleFactory.resolveMaxOpenFiles("70", 2500, -1L);

        assertEquals(2500, result);
    }

    @Test
    public void testResolveMaxOpenFilesClampsToAtLeastOne() {
        final int result =
                TrackedFileHandleFactory.resolveMaxOpenFiles("10", UNUSED_CONFIGURED_MAX_OPEN_FILES, 1L);

        assertEquals(1, result);
    }

    @Test
    public void testResolveMaxOpenFilesAcceptsBoundaryPercents() {
        // The valid range [10, 100] is inclusive at both ends.
        assertEquals(1000,
                TrackedFileHandleFactory.resolveMaxOpenFiles("10", UNUSED_CONFIGURED_MAX_OPEN_FILES, 10_000L));
        assertEquals(10_000,
                TrackedFileHandleFactory.resolveMaxOpenFiles("100", UNUSED_CONFIGURED_MAX_OPEN_FILES, 10_000L));
    }

    @Test
    public void testResolveMaxOpenFilesRejectsUnparseablePercent() {
        // An unparseable value must fail with a clear error naming the property and the bad value, not a bare
        // NumberFormatException.
        try {
            TrackedFileHandleFactory.resolveMaxOpenFiles("not-a-number", UNUSED_CONFIGURED_MAX_OPEN_FILES, 10_000L);
            fail();
        } catch (IllegalArgumentException thrown) {
            assertTrue(thrown.getMessage().contains("TrackedFileHandleFactory.maxOpenFilesUlimitPercent"));
            assertTrue(thrown.getMessage().contains("not-a-number"));
            assertTrue(thrown.getCause() instanceof NumberFormatException);
        }
    }

    @Test
    public void testResolveMaxOpenFilesRejectsOutOfRangePercent() {
        for (final String badPercent : new String[] {"5", "0", "-5", "101"}) {
            try {
                TrackedFileHandleFactory.resolveMaxOpenFiles(badPercent, UNUSED_CONFIGURED_MAX_OPEN_FILES, 10_000L);
                fail("Expected IllegalArgumentException for \"" + badPercent + "\"");
            } catch (IllegalArgumentException expected) {
            }
        }
    }

    @Test
    public void testResolveMaxOpenFilesClampsToIntegerMaxValueOnOverflow() {
        // maxFileDescriptorsPerProcess * (ulimitPercent / 100.0) can exceed Integer.MAX_VALUE for a very large
        // reported ulimit; narrowing that to int must clamp rather than silently wrap to a negative capacity.
        final int result =
                TrackedFileHandleFactory.resolveMaxOpenFiles("70", UNUSED_CONFIGURED_MAX_OPEN_FILES, 4_000_000_000L);

        assertEquals(Integer.MAX_VALUE, result);
    }
}
