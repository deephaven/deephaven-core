//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.sources;

import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.impl.DefaultChunkSource;
import io.deephaven.engine.table.impl.MutableColumnSourceGetDefaults;
import io.deephaven.time.DateTimeUtils;
import org.jetbrains.annotations.NotNull;

import java.time.Instant;

/**
 * Sparse Array-backed ColumnSource for {@link Instant}s. Allows reinterpret as long.
 */
public class InstantAdaptiveSparseSource extends NanosBasedTimeAdaptiveSparseSource<Instant>
        implements MutableColumnSourceGetDefaults.ForLongAsInstant, DefaultChunkSource<Values>, ConvertibleTimeSource {
    public InstantAdaptiveSparseSource() {
        super(Instant.class);
    }

    public InstantAdaptiveSparseSource(@NotNull final LongAdaptiveSparseSource nanoSource) {
        super(Instant.class, nanoSource);
    }

    @Override
    public ColumnSource<Instant> toInstant() {
        return this;
    }

    @Override
    protected Instant makeValue(long nanos) {
        return DateTimeUtils.epochNanosToInstant(nanos);
    }

    @Override
    protected long toNanos(Instant value) {
        return DateTimeUtils.epochNanos(value);
    }
}
