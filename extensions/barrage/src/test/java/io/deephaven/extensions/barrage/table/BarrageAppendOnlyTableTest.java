//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.table;

import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.sources.RedirectedColumnSource;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.extensions.barrage.chunk.InvalidWireDataException;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import org.junit.Rule;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.deephaven.engine.util.TableTools.longCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@link BarrageAppendOnlyTable} stores each appended row at the row's own row key, without row redirection, and
 * rejects an update that does anything other than append rows before the update changes the table.
 */
public class BarrageAppendOnlyTableTest {

    private static final TableDefinition DEFINITION = TableDefinition.of(ColumnDefinition.ofLong("A"));

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    @Test
    public void appendsTheRowsOfEachUpdate() {
        final BarrageTable table = makeTable(DEFINITION, Map.of());
        deliver(table, append(0, 10, 11, 12));
        deliver(table, append(3));
        deliver(table, append(3, 13, 14));

        assertThat(table).isInstanceOf(BarrageAppendOnlyTable.class);
        assertThat(table.isRefreshing()).isFalse();
        assertThat(table.isFlat()).isTrue();
        assertThat(table.getColumnSource("A")).isNotInstanceOf(RedirectedColumnSource.class);
        TstUtils.assertTableEquals(newTable(longCol("A", 10, 11, 12, 13, 14)), table);
    }

    @Test
    public void appendsMoreRowsThanOneBatchOfValuesHolds() {
        // more rows than the table copies at once, split over chunks that do not line up with the copies
        final int numRows = 3 * BarrageTable.BATCH_SIZE + 7;
        final long[] values = new long[numRows];
        for (int ii = 0; ii < numRows; ++ii) {
            values[ii] = 3L * ii;
        }
        final BarrageMessage update = rows(RowSetFactory.flat(numRows));
        final int firstChunkSize = BarrageTable.BATCH_SIZE + 5;
        update.addColumnData[0].data.add(longs(values, 0, firstChunkSize));
        update.addColumnData[0].data.add(longs(values, firstChunkSize, numRows - firstChunkSize));

        final BarrageTable table = makeTable(DEFINITION, Map.of());
        deliver(table, update);
        TstUtils.assertTableEquals(newTable(longCol("A", values)), table);
    }

    @Test
    public void schemaAttributesDoNotSelectARowRedirection() {
        // the sender of an upload's schema controls the attributes, and each of these selects a row redirection for a
        // table that mirrors an upstream table
        for (final String attribute : List.of(Table.APPEND_ONLY_TABLE_ATTRIBUTE, BarrageUtil.TABLE_ATTRIBUTE_IS_FLAT)) {
            final BarrageTable table = makeTable(DEFINITION, Map.of(attribute, true));
            deliver(table, append(0, 10, 11));

            assertThat(table).as(attribute).isInstanceOf(BarrageAppendOnlyTable.class);
            assertThat(table.getColumnSource("A")).as(attribute).isNotInstanceOf(RedirectedColumnSource.class);
            TstUtils.assertTableEquals(newTable(longCol("A", 10, 11)), table);
        }
    }

    @Test
    public void blinkSchemaStillMakesABlinkTable() {
        assertThat(makeTable(DEFINITION, Map.of(Table.BLINK_TABLE_ATTRIBUTE, true)))
                .isInstanceOf(BarrageBlinkTable.class);
    }

    /**
     * Four billion rows without columns: at the 8 bytes for each row of the cheapest row redirection, the test JVM's
     * heap could not hold the rows, and the timeout rules out work for each row.
     */
    @Test(timeout = 30_000)
    public void holdsNothingForRowsWithoutColumns() {
        final BarrageTable table = makeTable(TableDefinition.of(), Map.of());
        for (int ii = 0; ii < 2; ++ii) {
            final long firstRow = (long) ii * Integer.MAX_VALUE;
            final BarrageMessage update = rows(RowSetFactory.fromRange(firstRow, firstRow + Integer.MAX_VALUE - 1));
            update.addColumnData = new BarrageMessage.AddColumnData[0];
            deliver(table, update);
        }
        assertThat(table.size()).isEqualTo(2L * Integer.MAX_VALUE);
        assertThat(table.isFlat()).isTrue();
    }

    @Test
    public void rejectsRowsThatDoNotStartAtTheEndOfTheTable() {
        final BarrageTable table = makeTable(DEFINITION, Map.of());
        deliver(table, append(0, 10, 11));

        // a gap after the table's rows, and rows the table already holds
        assertRejectedUnchanged(table, append(3, 12), IllegalStateException.class,
                "table of 2 rows can only add rows from row key 2 on");
        assertRejectedUnchanged(table, append(1, 12), IllegalStateException.class,
                "table of 2 rows can only add rows from row key 2 on");
    }

    @Test
    public void rejectsAddedRowsThatCarryNoValues() {
        // a viewport update adds rows whose values the update does not include
        final BarrageTable table = makeTable(DEFINITION, Map.of());
        deliver(table, append(0, 10, 11));

        final BarrageMessage update = append(2, 12);
        update.rowsAdded.close();
        update.rowsAdded = RowSetFactory.fromRange(2, 3);
        assertRejectedUnchanged(table, update, IllegalStateException.class,
                "table of 2 rows can only add rows from row key 2 on");
    }

    @Test
    public void rejectsRemovedShiftedAndModifiedRows() {
        final BarrageTable table = makeTable(DEFINITION, Map.of());
        deliver(table, append(0, 10, 11));

        final BarrageMessage remove = append(2);
        remove.rowsRemoved.close();
        remove.rowsRemoved = RowSetFactory.fromKeys(0);
        assertRejectedUnchanged(table, remove, IllegalStateException.class, "cannot remove rows");

        final BarrageMessage shift = append(2);
        final RowSetShiftData.Builder shifted = new RowSetShiftData.Builder();
        shifted.shiftRange(0, 1, 1);
        shift.shifted = shifted.build();
        assertRejectedUnchanged(table, shift, IllegalStateException.class, "cannot shift rows");

        final BarrageMessage modify = append(2);
        final BarrageMessage.ModColumnData column = new BarrageMessage.ModColumnData();
        column.type = long.class;
        column.chunkType = ChunkType.Long;
        column.rowsModified = RowSetFactory.fromKeys(0);
        column.data = new ArrayList<>(List.of(longs(20)));
        modify.modColumnData = new BarrageMessage.ModColumnData[] {column};
        assertRejectedUnchanged(table, modify, IllegalStateException.class, "cannot modify rows");
    }

    @Test
    public void rejectsTheWrongNumberOfValuesBeforeAddingRows() {
        final BarrageTable table = makeTable(DEFINITION, Map.of());
        deliver(table, append(0, 10, 11));

        final BarrageMessage update = rows(RowSetFactory.fromRange(2, 5));
        update.addColumnData[0].data.add(longs(12, 13, 14));
        assertRejectedUnchanged(table, update, InvalidWireDataException.class, "carries 3 values for 4 added rows");

        // the table still accepts the rows that follow the rows the table holds
        deliver(table, append(2, 12));
        TstUtils.assertTableEquals(newTable(longCol("A", 10, 11, 12)), table);
    }

    private static void assertRejectedUnchanged(
            final BarrageTable table,
            final BarrageMessage update,
            final Class<? extends Throwable> errorType,
            final String messagePart) {
        // a static table applies an update as the update arrives, so the failure reaches the caller
        assertThatThrownBy(() -> deliver(table, update))
                .isInstanceOf(errorType)
                .hasMessageContaining(messagePart);
        TstUtils.assertTableEquals(newTable(longCol("A", 10, 11)), table);
    }

    private static BarrageTable makeTable(final TableDefinition definition, final Map<String, Object> attributes) {
        return BarrageTable.makeAppendOnly(null, BarrageUtil.convertArrowSchema(BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, definition, attributes, false)));
    }

    private static void deliver(final BarrageTable table, final BarrageMessage update) {
        // the table holds a reference of the table's own until the table has applied or rejected the update
        try (update) {
            table.handleBarrageMessage(update);
        }
    }

    /** An update that appends {@code values} to column A, in the rows from {@code firstRow} on. */
    private static BarrageMessage append(final long firstRow, final long... values) {
        final BarrageMessage update = rows(values.length == 0
                ? RowSetFactory.empty()
                : RowSetFactory.fromRange(firstRow, firstRow + values.length - 1));
        if (values.length > 0) {
            update.addColumnData[0].data.add(longs(values));
        }
        return update;
    }

    /** An update that adds {@code rowsAdded}, with a column A that carries no values yet. */
    private static BarrageMessage rows(final RowSet rowsAdded) {
        final BarrageMessage update = new BarrageMessage();
        update.rowsAdded = rowsAdded;
        update.rowsIncluded = rowsAdded.copy();
        update.rowsRemoved = RowSetFactory.empty();
        update.shifted = RowSetShiftData.EMPTY;
        final BarrageMessage.AddColumnData column = new BarrageMessage.AddColumnData();
        column.type = long.class;
        column.chunkType = ChunkType.Long;
        column.data = new ArrayList<>();
        update.addColumnData = new BarrageMessage.AddColumnData[] {column};
        update.modColumnData = BarrageMessage.ZERO_MOD_COLUMNS;
        return update;
    }

    private static WritableLongChunk<Values> longs(final long... values) {
        return longs(values, 0, values.length);
    }

    private static WritableLongChunk<Values> longs(final long[] values, final int offset, final int length) {
        final WritableLongChunk<Values> chunk = WritableLongChunk.makeWritableChunk(length);
        chunk.copyFromTypedArray(values, offset, 0, length);
        return chunk;
    }
}
