//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.sort;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.Indices;
import io.deephaven.engine.table.WritableColumnSource;
import io.deephaven.engine.table.impl.sources.LongArraySource;

/**
 * The MultiColumnMegaMergeKernel merges a sorted chunk of rows into a sorted run of rows held in one array source per
 * sort column, with a parallel LongArraySource of row keys. Rows are ordered by their first column, then by each later
 * column in turn.
 */
public interface MultiColumnMegaMergeKernel<ATTR extends Any, KEY_INDICES extends Indices> {
    /**
     * Merge the sorted rows of the chunks into the sorted rows at positions [destinationOffset, destinationOffset +
     * destinationSize) of the destination sources, which then hold the merged rows at positions [destinationOffset,
     * destinationOffset + destinationSize + keysToMerge.size()). A chunk row that ties a destination row on every
     * column is placed after it.
     *
     * @param destinationKeys the row keys of the sorted rows
     * @param destinationValues one array source per sort column, of the column's chunk type, holding the values of the
     *        sorted rows
     * @param destinationOffset the position of the first sorted row
     * @param destinationSize the number of sorted rows
     * @param keysToMerge the row keys of the rows to merge
     * @param valuesToMerge one chunk per sort column, holding the values of the rows to merge
     */
    void merge(LongArraySource destinationKeys, WritableColumnSource<?>[] destinationValues, long destinationOffset,
            long destinationSize, LongChunk<KEY_INDICES> keysToMerge, Chunk<ATTR>[] valuesToMerge);
}
