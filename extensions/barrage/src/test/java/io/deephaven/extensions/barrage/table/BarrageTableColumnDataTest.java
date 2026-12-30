//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.table;

import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.ModifiedColumnSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.TableUpdateListener;
import io.deephaven.engine.table.impl.InstrumentedTableUpdateListenerAdapter;
import io.deephaven.engine.table.impl.sources.NullValueColumnSource;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.updategraph.UpdateSourceCombiner;
import io.deephaven.extensions.barrage.chunk.InvalidWireDataException;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Test;

import java.lang.ref.Reference;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.deephaven.engine.util.TableTools.longCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A {@link BarrageTable} rejects an update whose subscribed column carries a different number of values than the rows
 * the update adds or modifies, and rejects the update before changing the table.
 */
public class BarrageTableColumnDataTest extends RefreshingTableTestCase {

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

    @Test
    public void testRedirectedTableRejectsTooFewAddedValuesBeforeChangingTheTable() {
        assertRejectedUnchanged(Map.of(), addRows(true, 4, 10, 11, 12), "carries 3 values for 4 added rows");
    }

    @Test
    public void testRedirectedTableRejectsTooManyAddedValuesBeforeChangingTheTable() {
        assertRejectedUnchanged(Map.of(), addRows(true, 2, 10, 11, 12), "carries 3 values for 2 added rows");
    }

    @Test
    public void testRedirectedTableRejectsTooFewModifiedValuesBeforeChangingTheTable() {
        final BarrageTable table = makeTable(Map.of());
        deliver(table, addRows(true, 2, 10, 11));
        final BarrageMessage modify = new BarrageMessage();
        modify.firstSeq = modify.lastSeq = 1;
        modify.rowsAdded = RowSetFactory.empty();
        modify.rowsIncluded = RowSetFactory.empty();
        modify.rowsRemoved = RowSetFactory.empty();
        modify.shifted = RowSetShiftData.EMPTY;
        modify.addColumnData = new BarrageMessage.AddColumnData[] {addColumn()};
        final BarrageMessage.ModColumnData column = new BarrageMessage.ModColumnData();
        column.type = long.class;
        column.chunkType = ChunkType.Long;
        column.rowsModified = RowSetFactory.fromKeys(0, 1);
        column.data = new ArrayList<>(List.of(longs(20)));
        modify.modColumnData = new BarrageMessage.ModColumnData[] {column};

        assertRejected(table, modify, "carries 1 values for 2 modified rows");
        TstUtils.assertTableEquals(newTable(longCol("A", 10, 11)), table);
    }

    @Test
    public void testBlinkTableRejectsTooFewAddedValues() {
        final BarrageTable table = makeTable(Map.of(Table.BLINK_TABLE_ATTRIBUTE, true));
        // a blink table's subscription is acknowledged with an empty snapshot
        deliver(table, addRows(true, 0));
        assertRejected(table, addRows(false, 4, 10, 11, 12), "carries 3 values for 4 added rows");
        assertEquals("the rejected update must not add rows", 0, table.getRowSet().size());
    }

    @Test
    public void testNullColumnStoresNothingAndReadsNull() {
        // a column of the Arrow Null type stores nothing, so an update may carry no values for it
        final BarrageUtil.ConvertedArrowSchema schema = BarrageUtil.convertArrowSchema(new Schema(List.of(
                Field.nullable("N", ArrowType.Null.INSTANCE),
                Field.nullable("A", new ArrowType.Int(64, true)))));
        final BarrageTable table = BarrageTable.make(null, updateSourceCombiner,
                ExecutionContext.getContext().getUpdateGraph(), null, schema, true, null);
        table.addSourceToRegistrar();
        assertTrue(table.getColumnSource("N") instanceof NullValueColumnSource);

        final BarrageMessage message = addRows(true, 3, 10, 11, 12);
        message.snapshotColumns.set(1);
        message.addColumnData = new BarrageMessage.AddColumnData[] {nullAddColumn(), message.addColumnData[0]};
        message.modColumnData = new BarrageMessage.ModColumnData[] {
                nullModColumn(RowSetFactory.empty()), message.modColumnData[0]};
        deliver(table, message);

        assertEquals(0, delayedErrors.size());
        assertEquals(3, table.size());
        table.getRowSet().forAllRowKeys(rowKey -> assertNull(table.getColumnSource("N").get(rowKey)));
        assertEquals(10L, table.getColumnSource("A").getLong(table.getRowSet().firstRowKey()));

        // a modification of the Null column carries no values either: the table copies nothing, and still tells
        // listeners which rows and which column the modification names
        final WritableRowSet modifiedRows = RowSetFactory.empty();
        final AtomicBoolean nullColumnModified = new AtomicBoolean();
        final ModifiedColumnSet nullColumnSet = table.newModifiedColumnSet("N");
        final TableUpdateListener listener = new InstrumentedTableUpdateListenerAdapter("modified rows", table, false) {
            @Override
            public void onUpdate(final TableUpdate upstream) {
                modifiedRows.insert(upstream.modified());
                nullColumnModified.set(upstream.modifiedColumnSet().containsAny(nullColumnSet));
            }
        };
        table.addUpdateListener(listener);

        final BarrageMessage modify = new BarrageMessage();
        modify.firstSeq = modify.lastSeq = 1;
        modify.rowsAdded = RowSetFactory.empty();
        modify.rowsIncluded = RowSetFactory.empty();
        modify.rowsRemoved = RowSetFactory.empty();
        modify.shifted = RowSetShiftData.EMPTY;
        modify.addColumnData = new BarrageMessage.AddColumnData[] {nullAddColumn(), addColumn()};
        final BarrageMessage.ModColumnData unmodifiedLongs = new BarrageMessage.ModColumnData();
        unmodifiedLongs.type = long.class;
        unmodifiedLongs.chunkType = ChunkType.Long;
        unmodifiedLongs.rowsModified = RowSetFactory.empty();
        unmodifiedLongs.data = new ArrayList<>();
        modify.modColumnData = new BarrageMessage.ModColumnData[] {
                nullModColumn(RowSetFactory.fromKeys(0, 2)), unmodifiedLongs};
        deliver(table, modify);

        assertEquals(0, delayedErrors.size());
        assertEquals(RowSetFactory.fromKeys(0, 2), modifiedRows);
        assertTrue(nullColumnModified.get());
        table.getRowSet().forAllRowKeys(rowKey -> assertNull(table.getColumnSource("N").get(rowKey)));
        for (int rowKey = 0; rowKey < 3; ++rowKey) {
            assertEquals(10L + rowKey, table.getColumnSource("A").getLong(rowKey));
        }
        // the table refers to the listener only weakly
        Reference.reachabilityFence(listener);
    }

    /** The added values of a column of the Arrow Null type, which an update does not carry. */
    private static BarrageMessage.AddColumnData nullAddColumn() {
        final BarrageMessage.AddColumnData column = new BarrageMessage.AddColumnData();
        column.type = Object.class;
        column.chunkType = ChunkType.Object;
        column.data = new ArrayList<>();
        return column;
    }

    /** A modification of {@code rowsModified} in a column of the Arrow Null type, which carries no values. */
    private static BarrageMessage.ModColumnData nullModColumn(final RowSet rowsModified) {
        final BarrageMessage.ModColumnData column = new BarrageMessage.ModColumnData();
        column.type = Object.class;
        column.chunkType = ChunkType.Object;
        column.rowsModified = rowsModified;
        column.data = new ArrayList<>();
        return column;
    }

    private void assertRejectedUnchanged(
            final Map<String, Object> attributes,
            final BarrageMessage update,
            final String messagePart) {
        final BarrageTable table = makeTable(attributes);
        assertRejected(table, update, messagePart);
        assertEquals("the rejected update must not add rows", 0, table.getRowSet().size());
    }

    private void assertRejected(final BarrageTable table, final BarrageMessage update, final String messagePart) {
        deliver(table, update);
        // the table's update source reports a failed refresh as a delayed error notification
        assertEquals(1, delayedErrors.size());
        final Throwable error = delayedErrors.get(0).getError();
        assertTrue(error.toString(), error instanceof InvalidWireDataException);
        assertTrue(error.getMessage(), error.getMessage().contains(messagePart));
        delayedErrors.clear();
    }

    private BarrageTable makeTable(final Map<String, Object> attributes) {
        final BarrageUtil.ConvertedArrowSchema schema = BarrageUtil.convertArrowSchema(BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, DEFINITION, attributes, false));
        final BarrageTable table = BarrageTable.make(null, updateSourceCombiner,
                ExecutionContext.getContext().getUpdateGraph(), null, schema, true, null);
        table.addSourceToRegistrar();
        return table;
    }

    private void deliver(final BarrageTable table, final BarrageMessage message) {
        // the table retains the message until it applies it
        table.handleBarrageMessage(message);
        message.close();
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
    }

    /** An update that adds {@code numRows} rows, as a snapshot if {@code isSnapshot}, carrying {@code values}. */
    private static BarrageMessage addRows(final boolean isSnapshot, final int numRows, final long... values) {
        final BarrageMessage message = new BarrageMessage();
        message.isSnapshot = isSnapshot;
        if (isSnapshot) {
            message.snapshotColumns = new BitSet();
            message.snapshotColumns.set(0);
        }
        message.firstSeq = message.lastSeq = 0;
        message.tableSize = numRows;
        message.rowsAdded = RowSetFactory.flat(numRows);
        message.rowsIncluded = RowSetFactory.flat(numRows);
        message.rowsRemoved = RowSetFactory.empty();
        message.shifted = RowSetShiftData.EMPTY;
        final BarrageMessage.AddColumnData column = addColumn();
        if (values.length > 0) {
            column.data.add(longs(values));
        }
        message.addColumnData = new BarrageMessage.AddColumnData[] {column};
        final BarrageMessage.ModColumnData mods = new BarrageMessage.ModColumnData();
        mods.type = long.class;
        mods.chunkType = ChunkType.Long;
        mods.rowsModified = RowSetFactory.empty();
        mods.data = new ArrayList<>();
        message.modColumnData = new BarrageMessage.ModColumnData[] {mods};
        return message;
    }

    private static BarrageMessage.AddColumnData addColumn() {
        final BarrageMessage.AddColumnData column = new BarrageMessage.AddColumnData();
        column.type = long.class;
        column.chunkType = ChunkType.Long;
        column.data = new ArrayList<>();
        return column;
    }

    private static WritableLongChunk<Values> longs(final long... values) {
        final WritableLongChunk<Values> chunk = WritableLongChunk.makeWritableChunk(values.length);
        chunk.copyFromTypedArray(values, 0, 0, values.length);
        return chunk;
    }
}
