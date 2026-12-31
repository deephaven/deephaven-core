//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.util.file;

import com.sun.management.UnixOperatingSystemMXBean;
import io.deephaven.UncheckedDeephavenException;
import io.deephaven.base.verify.Require;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.util.string.StringUtils;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.util.thread.NamingThreadFactory;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.VisibleForTesting;

import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.lang.ref.WeakReference;
import java.nio.channels.FileChannel;
import java.nio.file.OpenOption;

import java.util.Iterator;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Simple least-recently-opened "cache" for FileHandles, to avoid running up against ulimits. Will probably not achieve
 * satisfactory results if the number of file handles concurrently in active use exceeds capacity. Note that returned
 * FileHandles may be closed asynchronously by the factory.
 * <p>
 * TODO: Consider adding a lookup to enable handle sharing. Not necessary for current usage.
 */
public class TrackedFileHandleFactory implements FileHandleFactory {

    private static volatile TrackedFileHandleFactory instance;
    private static final Logger LOG = LoggerFactory.getLogger(TrackedFileHandleFactory.class);

    private static final String MAX_OPEN_FILES_PROPERTY = "TrackedFileHandleFactory.maxOpenFiles";

    /**
     * Selects how capacity is determined:
     * <ul>
     * <li>unset or empty -- use {@link #MAX_OPEN_FILES_PROPERTY} directly</li>
     * <li>a percentage within [{@value #MAX_OPEN_FILES_ULIMIT_PERCENT_MIN},
     * {@value #MAX_OPEN_FILES_ULIMIT_PERCENT_MAX}] (e.g. {@code "70"} for 70%) -- compute capacity as that percentage
     * of this process's file descriptor ulimit</li>
     * </ul>
     */
    private static final String MAX_OPEN_FILES_ULIMIT_PERCENT_PROPERTY =
            "TrackedFileHandleFactory.maxOpenFilesUlimitPercent";
    private static final int MAX_OPEN_FILES_ULIMIT_PERCENT_MIN = 10;
    private static final int MAX_OPEN_FILES_ULIMIT_PERCENT_MAX = 100;

    public static TrackedFileHandleFactory getInstance() {
        if (instance == null) {
            synchronized (TrackedFileHandleFactory.class) {
                if (instance == null) {
                    final Configuration config = Configuration.getInstance();
                    final String ulimitPercentSpec =
                            config.getStringWithDefault(MAX_OPEN_FILES_ULIMIT_PERCENT_PROPERTY, null);
                    // Resolve (and validate) capacity before creating the cleanup scheduler's thread, so a bad
                    // config value doesn't leak a started-but-never-stopped scheduler thread.
                    final int maxOpenFiles = resolveMaxOpenFiles(ulimitPercentSpec, configuredMaxOpenFiles(),
                            currentProcessMaxFileDescriptors());
                    instance = new TrackedFileHandleFactory(
                            Executors.newSingleThreadScheduledExecutor(
                                    new NamingThreadFactory(TrackedFileHandleFactory.class, "cleanupScheduler", true)),
                            maxOpenFiles) {

                        @Override
                        public void shutdown() {
                            super.shutdown();
                            getScheduler().shutdown();
                        }
                    };
                }
            }
        }
        return instance;
    }

    /**
     * Resolves the capacity to use for a ulimit-aware constructor. Logs whichever calculation was used. Although
     * {@code configuredMaxOpenFiles} and {@code maxFileDescriptorsPerProcess} are always calculated the same way by its
     * callers, they're separated as parameters for testability.
     *
     * @param ulimitPercentSpec Selects how capacity is computed:
     *        <ul>
     *        <li>{@code null} or empty -- use {@code configuredMaxOpenFiles} as the capacity directly.</li>
     *        <li>a percentage within [{@value #MAX_OPEN_FILES_ULIMIT_PERCENT_MIN},
     *        {@value #MAX_OPEN_FILES_ULIMIT_PERCENT_MAX}] (e.g. {@code "70"} for 70%) -- compute capacity as that
     *        percentage of {@code maxFileDescriptorsPerProcess}</li>
     *        </ul>
     *        In the percentage case, if {@code maxFileDescriptorsPerProcess} is non-positive, capacity falls back to
     *        {@code configuredMaxOpenFiles}.
     * @param configuredMaxOpenFiles The capacity to use when {@code ulimitPercentSpec} is null/empty, or as the
     *        fallback when the ulimit can't be determined -- see {@link #configuredMaxOpenFiles()}.
     * @param maxFileDescriptorsPerProcess This process's file descriptor ulimit or -1 if the ulimit couldn't be
     *        determined, used when {@code ulimitPercentSpec} is set
     * @throws IllegalArgumentException if {@code ulimitPercentSpec} isn't parseable as an integer, or resolves to a
     *         value outside [{@value #MAX_OPEN_FILES_ULIMIT_PERCENT_MIN}, {@value #MAX_OPEN_FILES_ULIMIT_PERCENT_MAX}]
     */
    @VisibleForTesting
    static int resolveMaxOpenFiles(@Nullable final String ulimitPercentSpec,
            final int configuredMaxOpenFiles, final long maxFileDescriptorsPerProcess) {

        final String trimmedUlimitSpec = ulimitPercentSpec == null ? null : ulimitPercentSpec.trim();

        // ulimits not being used, go to the directly-specified value
        if (StringUtils.isNullOrEmpty(trimmedUlimitSpec)) {
            LOG.info().append("TrackedFileHandleFactory: using configured maxOpenFiles=").append(configuredMaxOpenFiles)
                    .endl();
            return configuredMaxOpenFiles;
        }

        final int ulimitPercent = parseAndValidateUlimitPercent(trimmedUlimitSpec);

        if (maxFileDescriptorsPerProcess <= 0) {
            LOG.warn().append(
                    "TrackedFileHandleFactory: could not determine the process file descriptor ulimit, falling back to maxOpenFiles=")
                    .append(configuredMaxOpenFiles).endl();
            return configuredMaxOpenFiles;
        }

        final long roundedCapacity = Math.round(maxFileDescriptorsPerProcess * (ulimitPercent / 100.0));
        final int capacity = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, roundedCapacity));
        LOG.info().append("TrackedFileHandleFactory: computed maxOpenFiles=").append(capacity)
                .append(" from process file descriptor ulimit=").append(maxFileDescriptorsPerProcess)
                .append(" and maxOpenFilesUlimitPercent=").append(ulimitPercent).endl();
        return capacity;
    }

    /**
     * Parses and validates a non-blank, already-trimmed {@value #MAX_OPEN_FILES_ULIMIT_PERCENT_PROPERTY} value.
     *
     * @throws IllegalArgumentException if {@code trimmedUlimitSpec} isn't parseable as an integer, or resolves to a
     *         value outside [{@value #MAX_OPEN_FILES_ULIMIT_PERCENT_MIN}, {@value #MAX_OPEN_FILES_ULIMIT_PERCENT_MAX}]
     */
    private static int parseAndValidateUlimitPercent(@NotNull final String trimmedUlimitSpec) {
        final int ulimitPercent;
        try {
            ulimitPercent = Integer.parseInt(trimmedUlimitSpec);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(
                    MAX_OPEN_FILES_ULIMIT_PERCENT_PROPERTY + "=\"" + trimmedUlimitSpec
                            + "\" is not a valid value: expected a percentage such as \"70\"",
                    e);
        }
        if (ulimitPercent < MAX_OPEN_FILES_ULIMIT_PERCENT_MIN || ulimitPercent > MAX_OPEN_FILES_ULIMIT_PERCENT_MAX) {
            throw new IllegalArgumentException(
                    MAX_OPEN_FILES_ULIMIT_PERCENT_PROPERTY + "=\"" + trimmedUlimitSpec + "\" is not a valid value: "
                            + "must be between " + MAX_OPEN_FILES_ULIMIT_PERCENT_MIN + " and "
                            + MAX_OPEN_FILES_ULIMIT_PERCENT_MAX + " (inclusive)");
        }
        return ulimitPercent;
    }

    /**
     * Resolves {@link #MAX_OPEN_FILES_PROPERTY}. This property is mandatory because it's used either directly, or as a
     * fallback if ulimit is used but can't be determined.
     *
     * @throws IllegalArgumentException if the configured value isn't parseable as an integer
     */
    private static int configuredMaxOpenFiles() {
        final String rawValue = Configuration.getInstance().getProperty(MAX_OPEN_FILES_PROPERTY);
        try {
            return Integer.parseInt(rawValue.trim());
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(
                    MAX_OPEN_FILES_PROPERTY + "=\"" + rawValue + "\" is not a valid value: expected an integer",
                    e);
        }
    }

    /**
     * Returns this process's file descriptor ulimit (soft {@code RLIMIT_NOFILE}), or {@code -1} if it can't be
     * determined (e.g. on a non-Unix JVM).
     */
    private static long currentProcessMaxFileDescriptors() {
        final OperatingSystemMXBean osBean = ManagementFactory.getOperatingSystemMXBean();
        if (osBean instanceof final UnixOperatingSystemMXBean unixOsBean) {
            return (unixOsBean.getMaxFileDescriptorCount());
        }
        return -1L;
    }

    private final static double DEFAULT_TARGET_USAGE_RATIO = 0.9;
    private final static long DEFAULT_CLEANUP_INTERVAL_MILLIS = 60_000;

    private final ScheduledExecutorService scheduler;
    private final int capacity;
    private final double targetUsageRatio;

    private final int targetUsageThreshold;
    private final ScheduledFuture<?> cleanupJobFuture;

    private final AtomicInteger size = new AtomicInteger(0);
    private final Queue<HandleReference> handleReferences = new ConcurrentLinkedQueue<>();

    public final FileToHandleFunction readOnlyHandleCreator = FileHandleFactory.toReadOnlyHandleCreator(this);
    public final FileToHandleFunction readWriteCreateHandleCreator =
            FileHandleFactory.toReadWriteCreateHandleCreator(this);
    public final FileToHandleFunction writeAppendCreateHandleCreator =
            FileHandleFactory.toWriteAppendCreateHandleCreator(this);
    public final FileToHandleFunction writeTruncateCreateHandleCreator =
            FileHandleFactory.toWriteTruncateCreateHandleCreator(this);

    /**
     * Non ulimit-aware constructor.
     *
     * @param scheduler The {@link ScheduledExecutorService} to use for cleanup
     * @param capacity The total number of file handles to allow outstanding
     * @param targetUsageRatio The target usage threshold as a ratio of capacity, in [0.1, 0.9]
     * @param cleanupIntervalMillis The interval for asynchronous cleanup attempts
     */
    @VisibleForTesting
    TrackedFileHandleFactory(
            @NotNull final ScheduledExecutorService scheduler,
            final int capacity,
            final double targetUsageRatio,
            final long cleanupIntervalMillis) {
        this.scheduler = scheduler;
        this.capacity = Require.gtZero(capacity, "capacity");
        this.targetUsageRatio = Require.inRange(targetUsageRatio, 0.1, 0.9, "targetUsageRatio");
        // Small capacities can round (int)(capacity * targetUsageRatio) down to 0 -- clamp to at least 1.
        targetUsageThreshold = Math.max(1, (int) (capacity * targetUsageRatio));

        cleanupJobFuture = scheduler.scheduleAtFixedRate(
                new CleanupJob(), cleanupIntervalMillis, cleanupIntervalMillis, TimeUnit.MILLISECONDS);
    }

    /**
     * Non ulimit-aware constructor with default target usage ratio of 0.9 (90%) and cleanup attempts every 60 seconds.
     *
     * @param scheduler The {@link ScheduledExecutorService} to use for cleanup
     * @param capacity The total number of file handles to allow outstanding
     */
    @VisibleForTesting
    TrackedFileHandleFactory(@NotNull final ScheduledExecutorService scheduler, final int capacity) {
        this(scheduler, capacity, DEFAULT_TARGET_USAGE_RATIO, DEFAULT_CLEANUP_INTERVAL_MILLIS);
    }

    /**
     * Full ulimit-aware constructor. Resolves capacity via {@link #resolveMaxOpenFiles}.
     *
     * @param scheduler The {@link ScheduledExecutorService} to use for cleanup
     * @param ulimitPercentSpec Selects how capacity is determined:
     *        <ul>
     *        <li>{@code null} or empty -- use the configured {@value #MAX_OPEN_FILES_PROPERTY} property</li>
     *        <li>a percentage (e.g. {@code "70"} for 70%) -- compute capacity as that percentage of the ulimit</li>
     *        </ul>
     * @param targetUsageRatio The target usage threshold as a ratio of capacity, in [0.1, 0.9]
     * @param cleanupIntervalMillis The interval for asynchronous cleanup attempts
     */
    @VisibleForTesting
    TrackedFileHandleFactory(@NotNull final ScheduledExecutorService scheduler,
            @Nullable final String ulimitPercentSpec,
            final double targetUsageRatio, final long cleanupIntervalMillis) {
        this(scheduler,
                resolveMaxOpenFiles(ulimitPercentSpec, configuredMaxOpenFiles(), currentProcessMaxFileDescriptors()),
                targetUsageRatio, cleanupIntervalMillis);
    }

    /**
     * Ulimit-aware constructor with default target usage ratio of 0.9 (90%) and cleanup attempts every 60 seconds.
     *
     * @param scheduler The {@link ScheduledExecutorService} to use for cleanup
     * @param ulimitPercentSpec Selects how capacity is determined:
     *        <ul>
     *        <li>{@code null} or empty -- use the configured {@value #MAX_OPEN_FILES_PROPERTY} property directly</li>
     *        <li>a percentage (e.g. {@code "70"} for 70%) -- compute capacity as that percentage of the ulimit</li>
     *        </ul>
     *        {@value #MAX_OPEN_FILES_PROPERTY} must always be set in case it's needed because the ulimit can't be
     *        determined
     */
    @VisibleForTesting
    TrackedFileHandleFactory(@NotNull final ScheduledExecutorService scheduler,
            @Nullable final String ulimitPercentSpec) {
        this(scheduler, ulimitPercentSpec, DEFAULT_TARGET_USAGE_RATIO, DEFAULT_CLEANUP_INTERVAL_MILLIS);
    }

    @VisibleForTesting
    ScheduledExecutorService getScheduler() {
        return scheduler;
    }

    public int getCapacity() {
        return capacity;
    }

    public double getTargetUsageRatio() {
        return targetUsageRatio;
    }

    public int getTargetUsageThreshold() {
        return targetUsageThreshold;
    }

    public int getSize() {
        return size.get();
    }

    @Override
    @NotNull
    public final FileHandle makeHandle(@NotNull final File file, @NotNull final OpenOption[] openOptions)
            throws IOException {
        if (size.get() >= capacity) {
            // Synchronous cleanup at full capacity.
            cleanup();
        }
        final FileHandle handle = FileHandle.open(file.toPath(), CloseRecorder::new, openOptions);
        handleReferences.add(new HandleReference(handle));
        return handle;
    }

    private void cleanup() {
        for (final Iterator<HandleReference> handleReferenceIterator =
                handleReferences.iterator(); handleReferenceIterator.hasNext();) {
            final HandleReference handleReference = handleReferenceIterator.next();
            final FileHandle handle = handleReference.get();
            if (handle == null) {
                handleReference.reclaim();
                handleReferenceIterator.remove();
            } else if (!handle.isOpen()) {
                // NB: handle.isOpen() will invoke the close recorder as a side effect, if necessary.
                handleReferenceIterator.remove();
            }
        }

        HandleReference handleReference;
        while (size.get() > targetUsageThreshold && (handleReference = handleReferences.poll()) != null) {
            // NB: poll() might return null if targetUsageThreshold is very low and some thread has incremented size but
            // not added its handle.
            handleReference.reclaim();
        }
    }

    @SuppressWarnings("unused")
    public void closeAll() {
        HandleReference handleReference;
        while ((handleReference = handleReferences.poll()) != null) {
            handleReference.reclaim();
        }
    }

    public void shutdown() {
        cleanupJobFuture.cancel(true);
    }

    private class CleanupJob implements Runnable {

        public void run() {
            try {
                cleanup();
            } catch (Exception e) {
                throw new UncheckedDeephavenException("TrackedFileHandleFactory.CleanupJob: Unexpected exception", e);
            }
        }
    }

    private class CloseRecorder extends AtomicBoolean implements Runnable {
        private CloseRecorder() {
            size.incrementAndGet();
        }

        @Override
        public void run() {
            if (compareAndSet(false, true)) {
                size.decrementAndGet();
            }
        }
    }

    private static class HandleReference extends WeakReference<FileHandle> {

        private final FileChannel fileChannel;
        private final Runnable closeRecorder;

        private HandleReference(@NotNull final FileHandle referent) {
            super(referent);
            this.fileChannel = referent.fileChannel();
            this.closeRecorder = referent.postCloseProcedure();
        }

        private void reclaim() {
            if (fileChannel.isOpen()) {
                try {
                    fileChannel.close();
                } catch (IOException ignored) {
                    // If close fails, there's really nothing to be done about it.
                }
            }
            closeRecorder.run();
        }
    }
}
