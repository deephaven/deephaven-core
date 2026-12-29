//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.table;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.updategraph.UpdateSourceCombiner;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static io.deephaven.engine.util.TableTools.longCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static org.junit.Assert.assertEquals;

/**
 * A full subscription completes on the update cycle that applies the server's acknowledgement, while that cycle is
 * still running. An operation that a caller starts as soon as the subscription completes, without the update graph
 * lock, must see the acknowledged rows.
 */
public class BarrageTableAcknowledgementTest extends RefreshingTableTestCase {

    private static final TableDefinition DEFINITION = TableDefinition.of(ColumnDefinition.ofLong("A"));

    private UpdateSourceCombiner updateSourceCombiner;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        updateSourceCombiner = new UpdateSourceCombiner(ExecutionContext.getContext().getUpdateGraph());
    }

    @Override
    public void tearDown() throws Exception {
        updateSourceCombiner = null;
        super.tearDown();
    }

    /** A snapshot taken on the acknowledging cycle holds the acknowledged rows. */
    @Test
    public void testSnapshotOnAcknowledgingCycle() {
        final AtomicInteger completions = new AtomicInteger();
        final BarrageTable table = makeTable(completions);

        final Table snapshot = acknowledgeAndRunOnSameCycle(table, completions, table::snapshot);

        TstUtils.assertTableEquals(newTable(longCol("A", 10, 11, 12, 13)), snapshot);
    }

    /**
     * A filter initialized on the acknowledging cycle holds the acknowledged rows, and goes on to apply later updates
     * on top of them.
     */
    @Test
    public void testWhereOnAcknowledgingCycle() {
        final AtomicInteger completions = new AtomicInteger();
        final BarrageTable table = makeTable(completions);

        final Table filtered = acknowledgeAndRunOnSameCycle(table, completions, () -> table.where("A % 2 == 0"));
        TstUtils.assertTableEquals(newTable(longCol("A", 10, 12)), filtered);

        final BarrageMessage update = message(false, 1, RowSetFactory.fromKeys(4), longs(14));
        table.handleBarrageMessage(update);
        update.close();
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);

        TstUtils.assertTableEquals(newTable(longCol("A", 10, 12, 14)), filtered);
    }

    private BarrageTable makeTable(final AtomicInteger completions) {
        final BarrageUtil.ConvertedArrowSchema schema = BarrageUtil.convertArrowSchema(BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, DEFINITION, Map.of(), false));
        final BarrageTable table = BarrageTable.make(null, updateSourceCombiner,
                ExecutionContext.getContext().getUpdateGraph(), null, schema, true,
                new BarrageTable.ViewportChangedCallback() {
                    @Override
                    public boolean viewportChanged(
                            @Nullable final RowSet rowSet, @Nullable final BitSet columns, final boolean reverse) {
                        // a full subscription is complete once the server acknowledges it with no viewport
                        if (rowSet == null) {
                            completions.incrementAndGet();
                            return false;
                        }
                        return true;
                    }

                    @Override
                    public void onError(@NotNull final Throwable t) {
                        throw new AssertionError("unexpected error", t);
                    }
                });
        table.addSourceToRegistrar();
        return table;
    }

    /**
     * Applies the snapshot that acknowledges the subscription on the update graph's run thread, and then, before the
     * cycle's sources are satisfied, runs {@code operation} on this thread, which holds no lock.
     */
    private <T> T acknowledgeAndRunOnSameCycle(
            final BarrageTable table, final AtomicInteger completions, final Supplier<T> operation) {
        final BarrageMessage snapshot = message(true, 0, RowSetFactory.flat(4), longs(10, 11, 12, 13));
        table.handleBarrageMessage(snapshot);
        snapshot.close();

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.startCycleForUnitTests(false);
        try {
            updateGraph.refreshUpdateSourceForUnitTests(updateSourceCombiner::run);
            assertEquals("completions", 1, completions.get());
            return operation.get();
        } finally {
            updateGraph.markSourcesRefreshedForUnitTests();
            updateGraph.completeCycleForUnitTests();
        }
    }

    /** A message adding {@code rows}; a snapshot carries no viewport, and so acknowledges a full subscription. */
    private static BarrageMessage message(
            final boolean isSnapshot, final long seq, final RowSet rows, final Chunk<Values> data) {
        final BarrageMessage message = new BarrageMessage();
        message.isSnapshot = isSnapshot;
        message.firstSeq = message.lastSeq = seq;
        message.tableSize = rows.size();
        message.rowsAdded = rows;
        message.rowsIncluded = rows.copy();
        message.rowsRemoved = RowSetFactory.empty();
        message.shifted = RowSetShiftData.EMPTY;

        final BarrageMessage.AddColumnData addColumn = new BarrageMessage.AddColumnData();
        addColumn.type = long.class;
        addColumn.chunkType = ChunkType.Long;
        addColumn.data = new ArrayList<>();
        addColumn.data.add(data);
        message.addColumnData = new BarrageMessage.AddColumnData[] {addColumn};

        final BarrageMessage.ModColumnData modColumn = new BarrageMessage.ModColumnData();
        modColumn.type = long.class;
        modColumn.chunkType = ChunkType.Long;
        modColumn.rowsModified = RowSetFactory.empty();
        modColumn.data = new ArrayList<>();
        message.modColumnData = new BarrageMessage.ModColumnData[] {modColumn};
        return message;
    }

    private static Chunk<Values> longs(final long... values) {
        final WritableLongChunk<Values> chunk = WritableLongChunk.makeWritableChunk(values.length);
        chunk.copyFromTypedArray(values, 0, 0, values.length);
        return chunk;
    }
}
