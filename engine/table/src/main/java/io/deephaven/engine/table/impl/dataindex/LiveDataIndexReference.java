//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.dataindex;

import io.deephaven.base.reference.SimpleReference;
import io.deephaven.engine.table.DataIndex;
import org.jetbrains.annotations.Nullable;

/**
 * A strong reference to an {@link AbstractDataIndex} that the index clears when it is destroyed. It references nothing
 * but its index, so holding it retains only the index, and only until the index is destroyed.
 */
public final class LiveDataIndexReference implements SimpleReference<DataIndex> {

    private volatile DataIndex dataIndex;

    LiveDataIndexReference(@Nullable final AbstractDataIndex dataIndex) {
        this.dataIndex = dataIndex;
    }

    @Override
    public DataIndex get() {
        return dataIndex;
    }

    @Override
    public void clear() {
        dataIndex = null;
    }
}
