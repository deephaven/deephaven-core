//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.parquet.table;

import io.deephaven.base.FileUtils;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.PartitionedTable;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.util.TableTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.SafeCloseable;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.io.File;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.*;

/**
 * Writing a table with index columns creates the indexes it writes without leaving them held for the written table,
 * while an index that the caller created remains held.
 * <p>
 * The test fixture's liveness scope strongly references every index created within it, so each index is created within
 * a released weak scope.
 */
@Category(OutOfBandTest.class)
public class ParquetWriteDataIndexRetentionTest extends RefreshingTableTestCase {

    private static final ParquetInstructions INDEX_V = ParquetInstructions.builder().addIndexColumns("v").build();

    @Test
    public void testWriteDoesNotHoldIndex() throws IOException, InterruptedException {
        final File directory = Files.createTempDirectory("testWriteDoesNotHoldIndex").toFile();
        try {
            final Table table = TableTools.newTable(TableTools.intCol("v", 0, 1, 0, 2));
            final File dest = new File(directory, "indexed.parquet");
            try (final SafeCloseable ignored = LivenessScopeStack.open()) {
                ParquetTools.writeTable(table, dest.getPath(), INDEX_V);
            }

            final WeakReference<DataIndex> dataIndex = lookUpIndex(table);
            collectGarbageUntil(() -> dataIndex.get() == null);
            assertNull(dataIndex.get());
            assertNull(DataIndexer.getDataIndex(table, "v"));

            final Table tableR = ParquetTools.readTable(dest.getPath());
            final DataIndex writtenIndex = DataIndexer.getDataIndex(tableR, "v");
            assertNotNull(writtenIndex);
            assertEquals(3, writtenIndex.table().size());
        } finally {
            FileUtils.deleteRecursively(directory);
        }
    }

    @Test
    public void testWriteKeepsCallerIndex() throws IOException, InterruptedException {
        final File directory = Files.createTempDirectory("testWriteKeepsCallerIndex").toFile();
        try {
            final Table table = TableTools.newTable(TableTools.intCol("v", 0, 1, 0, 2));
            final WeakReference<DataIndex> dataIndex;
            try (final SafeCloseable ignored = LivenessScopeStack.open()) {
                dataIndex = new WeakReference<>(DataIndexer.getOrCreateDataIndex(table, "v"));
                ParquetTools.writeTable(table, new File(directory, "indexed.parquet").getPath(), INDEX_V);
            }

            // The table is static, and getOrCreateDataIndex holds a static index for as long as its table is reachable,
            // whatever happens to the scope that created it. The write must leave that hold in place.
            collectGarbageUntil(() -> dataIndex.get() == null);
            assertNotNull(dataIndex.get());
            assertSame(dataIndex.get(), DataIndexer.getDataIndex(table, "v"));
        } finally {
            FileUtils.deleteRecursively(directory);
        }
    }

    @Test
    public void testPartitionedWriteDoesNotHoldIndexes() throws IOException, InterruptedException {
        final File directory = Files.createTempDirectory("testPartitionedWriteDoesNotHoldIndexes").toFile();
        try {
            final Table source = TableTools.newTable(
                    TableTools.intCol("Part", 0, 0, 1, 1, 1),
                    TableTools.intCol("v", 0, 1, 0, 2, 0));
            final PartitionedTable partitioned = source.partitionBy("Part");
            final Table[] constituents = partitioned.constituents();
            assertEquals(2, constituents.length);
            try (final SafeCloseable ignored = LivenessScopeStack.open()) {
                ParquetTools.writeKeyValuePartitionedTable(partitioned, directory.getPath(), INDEX_V);
            }

            final List<WeakReference<DataIndex>> dataIndexes = new ArrayList<>();
            for (final Table constituent : constituents) {
                dataIndexes.add(lookUpIndex(constituent));
            }
            collectGarbageUntil(() -> dataIndexes.stream().allMatch(dataIndex -> dataIndex.get() == null));
            for (final Table constituent : constituents) {
                assertNull(DataIndexer.getDataIndex(constituent, "v"));
            }
        } finally {
            FileUtils.deleteRecursively(directory);
        }
    }

    private static WeakReference<DataIndex> lookUpIndex(final Table table) {
        try (final SafeCloseable ignored = LivenessScopeStack.open()) {
            return new WeakReference<>(DataIndexer.getDataIndex(table, "v"));
        }
    }

    private static void collectGarbageUntil(final BooleanSupplier done) throws InterruptedException {
        for (int ii = 0; ii < 20 && !done.getAsBoolean(); ++ii) {
            System.gc();
            Thread.sleep(10);
        }
    }
}
