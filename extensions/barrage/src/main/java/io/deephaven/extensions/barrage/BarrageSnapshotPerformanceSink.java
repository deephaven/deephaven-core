//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage;

import java.io.IOException;

/**
 * Receives barrage snapshot performance statistics so that an integrator may record them, for example into binary logs.
 * Deephaven Community Core only publishes these statistics to the in-memory table exposed by
 * {@link BarragePerformanceLog#getSnapshotTable()}; install a {@link BarrageTableLoggers.Factory} to additionally
 * record them elsewhere.
 * <p>
 * Entries are logged for each snapshot request, such as an Arrow Flight {@code DoGet}, as the server writes the
 * response. A snapshot of a refreshing table is written as one message and produces one entry. A snapshot of a static
 * table is written in parts and produces one entry per part, each with the same {@code tableId} and
 * {@code requestTimeEpochNanos}; a request for all of an empty static table, with no viewport, produces no entry.
 * <p>
 * All durations are nanoseconds and {@code bytesWritten} is a count of bytes, matching {@code UpdatePerformanceLog} and
 * the rest of the engine's performance streams. The in-memory table publishes these same values unscaled, so it and
 * this sink report identical numbers.
 *
 * @implNote implementations need not be thread safe; all calls to a given instance are serialized.
 */
public interface BarrageSnapshotPerformanceSink {
    /**
     * @return the default name of the table that these entries describe
     */
    static String getDefaultTableName() {
        return BarrageSnapshotPerformanceLogger.getDefaultTableName();
    }

    /**
     * Record the cost of serving a snapshot request, or one part of a static table's snapshot.
     *
     * @param tableId the identity of the snapshotted table
     * @param tableKey the barrage performance key of the snapshotted table
     * @param requestTimeEpochNanos the time at which the request was received, as nanoseconds since the epoch
     * @param queueNanos the time the request spent queued before being serviced
     * @param snapshotNanos the time spent constructing the snapshot; for a static table, the total for the parts
     *        written so far, including this one
     * @param writeNanos the time spent writing this entry's message
     * @param bytesWritten the number of bytes in this entry's message
     */
    void log(String tableId, String tableKey, long requestTimeEpochNanos, long queueNanos, long snapshotNanos,
            long writeNanos, long bytesWritten) throws IOException;

    enum Noop implements BarrageSnapshotPerformanceSink {
        INSTANCE;

        @Override
        public void log(String tableId, String tableKey, long requestTimeEpochNanos, long queueNanos,
                long snapshotNanos, long writeNanos, long bytesWritten) {

        }
    }
}
