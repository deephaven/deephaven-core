//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.parquet.table;

import io.deephaven.base.FileUtils;
import io.deephaven.base.verify.Assert;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.*;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.table.impl.SourceTable;
import io.deephaven.engine.table.impl.UncoalescedTable;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import static io.deephaven.engine.testutil.TstUtils.assertTableEquals;
import static org.junit.Assert.*;

public class TestParquetIndexing extends RefreshingTableTestCase {

    @Test
    public void testOverflow() throws IOException {
        // TODO: Figure out why this is called testOverflow
        final File directory = Files.createTempDirectory("testOverflow").toFile();

        try {
            directory.mkdirs();

            final int[] data = new int[80_000 * 4];
            for (int i = 0; i < data.length; i++) {
                data[i] = i / 4;
            }

            final Table table = TableTools.newTable(TableTools.intCol("v", data));
            DataIndexer.getOrCreateDataIndex(table, "v");

            final ParquetInstructions instructions = ParquetInstructions.builder()
                    .addColumnNameMapping("V", "v")
                    .build();
            final File dest = new File(directory, "testOverflow.parquet");
            ParquetTools.writeTable(table, dest.getPath(), instructions);

            final Table tableR = ParquetTools.readTable(dest.getPath());
            assertEquals(data.length, tableR.size());
            final DataIndex dataIndex = DataIndexer.getDataIndex(tableR, "V");
            Assert.neqNull(dataIndex, "dataIndex");
            final Table allGroupingTable = dataIndex.table();

            assertNotNull(allGroupingTable);
            assertEquals(80_000 * 4, tableR.getRowSet().size());
            assertEquals(80_000, allGroupingTable.size());

            final DataIndex.RowKeyLookup rowKeyLookup = dataIndex.rowKeyLookup();

            final ColumnSource<RowSet> rowSetColumnSource = dataIndex.rowSetColumn();

            for (int i = 0; i < data.length / 4; i++) {
                final long key = rowKeyLookup.apply(i, false);
                assertEquals(rowSetColumnSource.get(key), RowSetFactory.fromRange(i * 4, i * 4 + 3));
            }

            // Clamp the index rowset and assert it is still correct.
            Table clampedTable = dataIndex.transform(DataIndexTransformer.builder()
                    .intersectRowSet(tableR.getRowSet())
                    .build()).table();
            assertEquals(80_000, clampedTable.size());

            clampedTable = dataIndex.transform(DataIndexTransformer.builder()
                    .intersectRowSet(tableR.getRowSet().subSetByPositionRange(0, tableR.size()))
                    .build()).table();
            assertEquals(80_000, clampedTable.size());
        } finally {
            FileUtils.deleteRecursively(directory);
        }
    }

    /**
     * getOrCreateDataIndex returns the index of an indexed parquet column without creating its table, which is left for
     * the first operation that needs it, as for a lookup. removeDataIndex refuses to remove it.
     */
    @Test
    public void testGetOrCreateLeavesParquetIndexTableUncreated() throws IOException {
        final File directory = Files.createTempDirectory("testGetOrCreateLeavesParquetIndexTableUncreated").toFile();
        try {
            final Table table = TableTools.newTable(TableTools.intCol("v", 0, 1, 0, 2));
            DataIndexer.getOrCreateDataIndex(table, "v");
            final File dest = new File(directory, "indexed.parquet");
            ParquetTools.writeTable(table, dest.getPath());

            final Table tableR = ParquetTools.readTable(dest.getPath());
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(tableR, "v");
            assertSame(dataIndex, DataIndexer.getDataIndex(tableR, "v"));
            assertFalse(dataIndex.tableIsCached());
            assertEquals(3, dataIndex.table().size());

            assertThrows(IllegalArgumentException.class, () -> DataIndexer.removeDataIndex(tableR, "v"));
            assertSame(dataIndex, DataIndexer.getDataIndex(tableR, "v"));
        } finally {
            FileUtils.deleteRecursively(directory);
        }
    }

    /**
     * removeDataIndex does not coalesce an uncoalesced table, which has no DataIndexer until it is coalesced.
     */
    @Test
    public void testRemoveDoesNotCoalesce() throws IOException {
        final File directory = Files.createTempDirectory("testRemoveDoesNotCoalesce").toFile();
        try {
            final Table table = TableTools.newTable(TableTools.intCol("v", 0, 1, 0, 2));
            final File dest = new File(directory, "plain.parquet");
            ParquetTools.writeTable(table, dest.getPath());

            final Table tableR = ParquetTools.readTable(dest.getPath());
            assertTrue(tableR instanceof UncoalescedTable);
            assertFalse(DataIndexer.removeDataIndex(tableR, "v"));
            assertTrue(((UncoalescedTable<?>) tableR).coalescedIfAvailable().isEmpty());
        } finally {
            FileUtils.deleteRecursively(directory);
        }
    }

    /**
     * A where on a refreshing table of files that carry a data index on the filtered column reads the indexes, as it
     * does for a static table, both of the files present when it is created and of a file discovered later.
     */
    @Test
    public void testRefreshingTableFiltersWithDataIndex() throws IOException {
        final File directory = Files.createTempDirectory("testRefreshingTableFiltersWithDataIndex").toFile();
        try {
            final ParquetInstructions withIndex = ParquetInstructions.builder().addIndexColumns("I").build();
            final Table first = TableTools.emptyTable(100).update("I = (int) (ii % 5)", "V = ii");
            final Table second = TableTools.emptyTable(100).update("I = (int) (ii % 7)", "V = ii + 100");
            ParquetTools.writeTable(first, new File(directory, "00.parquet").getPath(), withIndex);

            final Table disk = ParquetTools.readTable(directory.getPath(), ParquetInstructions.builder()
                    .setIsRefreshing(true)
                    .setFileLayout(ParquetInstructions.ParquetFileLayout.FLAT_PARTITIONED)
                    .setTableDefinition(first.getDefinition())
                    .build());
            final Table filtered = disk.where("I == 1");
            assertTableEquals(first.where("I == 1"), filtered);

            ParquetTools.writeTable(second, new File(directory, "01.parquet").getPath(), withIndex);
            ExecutionContext.getContext().getUpdateGraph().<ControlledUpdateGraph>cast().runWithinUnitTestCycle(() -> {
                ((SourceTable<?>) disk).tableLocationProvider().refresh();
                ((SourceTable<?>) disk).refresh();
            });
            assertTableEquals(TableTools.merge(first, second).where("I == 1"), filtered);
        } finally {
            FileUtils.deleteRecursively(directory);
        }
    }
}
