//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.rowset.TrackingRowSet;
import io.deephaven.engine.table.ColumnSource;
import org.jetbrains.annotations.NotNull;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A {@link SelectColumn} that counts how many times it is bound to a table with
 * {@link #initInputs(TrackingRowSet, Map)}. A {@link #copy() copy} counts separately.
 */
public class InitInputsCountingSelectColumn extends WrappedSelectColumn {

    private final AtomicInteger initInputsCount = new AtomicInteger();

    public InitInputsCountingSelectColumn(@NotNull final SelectColumn inner) {
        super(inner);
    }

    /**
     * @return the number of times this instance was bound to a table
     */
    public int getInitInputsCount() {
        return initInputsCount.get();
    }

    @Override
    public List<String> initInputs(
            @NotNull final TrackingRowSet rowSet,
            @NotNull final Map<String, ? extends ColumnSource<?>> columnsOfInterest) {
        initInputsCount.incrementAndGet();
        return super.initInputs(rowSet, columnsOfInterest);
    }

    @Override
    public SelectColumn copy() {
        return new InitInputsCountingSelectColumn(inner.copy());
    }
}
