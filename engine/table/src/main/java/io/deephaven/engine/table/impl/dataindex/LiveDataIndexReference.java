//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.dataindex;

import io.deephaven.base.reference.SimpleReference;
import io.deephaven.engine.table.DataIndex;
import org.jetbrains.annotations.Nullable;

import java.lang.ref.WeakReference;

/**
 * A reference to an {@link AbstractDataIndex} that is strong until the index is destroyed, and weak afterward. It
 * references nothing but its index, so holding it retains only the index.
 */
public final class LiveDataIndexReference implements SimpleReference<DataIndex> {

    private final WeakReference<DataIndex> weakReference;

    private volatile DataIndex strongReference;

    LiveDataIndexReference(@Nullable final AbstractDataIndex dataIndex) {
        weakReference = new WeakReference<>(dataIndex);
        strongReference = dataIndex;
    }

    @Override
    public DataIndex get() {
        final DataIndex localStrongReference = strongReference;
        return localStrongReference != null ? localStrongReference : weakReference.get();
    }

    @Override
    public void clear() {
        strongReference = null;
        weakReference.clear();
    }

    /**
     * Drop the strong reference, leaving the index reachable only through its other references.
     */
    void release() {
        strongReference = null;
    }
}
