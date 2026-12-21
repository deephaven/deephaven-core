//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.parquet.table;

import com.google.common.collect.Lists;
import io.deephaven.api.ColumnName;
import io.deephaven.api.RawString;
import io.deephaven.api.filter.Filter;
import io.deephaven.api.filter.FilterPattern;
import io.deephaven.base.FileUtils;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.exceptions.CancellationException;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.AbstractColumnSource;
import io.deephaven.engine.table.impl.PushdownFilterContext;
import io.deephaven.engine.table.impl.PushdownPredicateManager;
import io.deephaven.engine.table.impl.PushdownResult;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.SortedColumnsAttribute;
import io.deephaven.engine.table.impl.SortingOrder;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.locations.TableDataException;
import io.deephaven.engine.table.impl.locations.impl.StandaloneTableKey;
import io.deephaven.engine.table.impl.select.*;
import io.deephaven.engine.table.impl.util.ColumnHolder;
import io.deephaven.engine.table.impl.util.ImmediateJobScheduler;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.filters.ParallelizedRowSetCapturingFilter;
import io.deephaven.engine.testutil.filters.RowSetCapturingFilter;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.parquet.table.location.ParquetColumnResolverMap;
import io.deephaven.parquet.table.location.ParquetTableLocation;
import io.deephaven.parquet.table.location.ParquetTableLocationKey;
import io.deephaven.parquet.table.metadata.RowGroupInfo;
import io.deephaven.stringset.ArrayStringSet;
import io.deephaven.stringset.StringSet;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.time.DateTimeUtils;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.jetbrains.annotations.NotNull;
import org.junit.*;
import org.junit.experimental.categories.Category;

import java.io.File;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.deephaven.engine.table.impl.select.WhereFilterFactory.getExpression;
import static io.deephaven.engine.testutil.TstUtils.assertTableEquals;
import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.floatCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static io.deephaven.engine.util.TableTools.stringCol;
import static io.deephaven.parquet.table.ParquetTools.*;
import static io.deephaven.time.DateTimeUtils.parseInstant;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;

@Category(OutOfBandTest.class)
public final class ParquetTableFilterTest {

    private static final String ROOT_FILENAME = ParquetTableFilterTest.class.getName() + "_root";
    private static final ParquetInstructions EMPTY = ParquetInstructions.EMPTY;

    private static File rootFile;
    private boolean whereDataIndexEnabled;
    private double configuredDictionaryThreshold;

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    @Before
    public void setUp() {
        rootFile = new File(ROOT_FILENAME);
        if (rootFile.exists()) {
            FileUtils.deleteRecursively(rootFile);
        }
        // noinspection ResultOfMethodCallIgnored
        rootFile.mkdirs();
        whereDataIndexEnabled = QueryTable.USE_DATA_INDEX_FOR_WHERE;

        configuredDictionaryThreshold = QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD;
        QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD = Double.MAX_VALUE;
    }

    @After
    public void tearDown() {
        FileUtils.deleteRecursively(rootFile);
        QueryTable.USE_DATA_INDEX_FOR_WHERE = whereDataIndexEnabled;
        QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD = configuredDictionaryThreshold;
    }

    private Table[] splitTable(final Table source, int numSplits, boolean randomSizes) {
        final Table[] result = new Table[numSplits];
        final long splitSize = source.size() / numSplits;

        if (randomSizes) {
            // Random sized splits
            final Random random = new Random(1234567890L);
            final long maxSplitSize = splitSize * 2;
            long startPos = 0;
            for (int i = 0; i < numSplits / 2; i++) {
                // Create in pairs, where the two sum to the maxSplitSize
                final long localSplitSize = Math.abs(random.nextLong()) % maxSplitSize;
                result[2 * i] = source.slice(startPos, startPos + localSplitSize);
                result[2 * i + 1] = source.slice(startPos + localSplitSize, startPos + maxSplitSize);
                startPos += maxSplitSize;
            }
            if (numSplits % 2 == 1) {
                // If odd, add the last split
                result[numSplits - 1] = source.slice(startPos, source.size());
            }
            return result;
        }

        // Even sized splits
        for (int i = 0; i < numSplits - 1; i++) {
            result[i] = source.slice(i * splitSize, (i + 1) * splitSize);
        }
        result[numSplits - 1] = source.slice((numSplits - 1) * splitSize, source.size());
        return result;
    }

    private void writeTables(final String destPath, final Table[] tables, final ParquetInstructions instructions) {
        for (int i = 0; i < tables.length; i++) {
            final Table table = tables[i];
            final String tableName = "table_" + String.format("%05d", i) + ".parquet";
            // System.out.println("Writing table " + tableName + " to " + destPath);
            ParquetTools.writeTable(table, Path.of(destPath, tableName).toString(), instructions);
        }
    }

    private static void verifyResults(Table filteredDiskTable, Table filteredMemTable) {
        Assert.assertFalse("filteredMemTable.isEmpty()", filteredMemTable.isEmpty());
        Assert.assertFalse("filteredDiskTable.isEmpty()", filteredDiskTable.isEmpty());
        verifyResultsAllowEmpty(filteredDiskTable, filteredMemTable);
    }

    private static void filterAndVerifyResults(Table diskTable, Table memTable, String... filters) {
        verifyResults(diskTable.where(filters).coalesce(), memTable.where(filters).coalesce());
    }

    private static void filterAndVerifyResults(Table diskTable, Table memTable, Filter filter) {
        verifyResults(diskTable.where(filter).coalesce(), memTable.where(filter).coalesce());
    }

    private static void filterAndVerifyResults(Table diskTable, Table memTable, WhereFilter filter) {
        // the filter may already be initialized and must be copied before reuse.
        verifyResults(diskTable.where(filter.copy()).coalesce(), memTable.where(filter.copy()).coalesce());
    }

    private static void filterAndVerifyResultsAllowEmpty(Table diskTable, Table memTable, String... filters) {
        verifyResultsAllowEmpty(diskTable.where(filters).coalesce(), memTable.where(filters).coalesce());
    }

    private static void filterAndVerifyResultsAllowEmpty(Table diskTable, Table memTable, WhereFilter filter) {
        // the filter may already be initialized and must be copied before reuse.
        verifyResultsAllowEmpty(diskTable.where(filter.copy()).coalesce(), memTable.where(filter.copy()).coalesce());
    }

    private static void verifyResultsAllowEmpty(Table filteredDiskTable, Table filteredMemTable) {
        assertTableEquals(filteredDiskTable, filteredMemTable);
    }

    private static void filterAndVerifyThrowsSame(Table diskTable, Table memTable, String... filters) {
        final Class<? extends Throwable> memEx =
                Assert.assertThrows("memTable should throw", Throwable.class,
                        () -> memTable.where(filters).coalesce()).getClass();
        final Class<? extends Throwable> diskEx =
                Assert.assertThrows("diskTable should throw", memEx,
                        () -> diskTable.where(filters).coalesce()).getClass();
        Assert.assertSame("Exception types not matching", memEx, diskEx);
    }

    @Test
    public void filterDatatypeMismatchTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "sequential_val = i % 117 == 0 ? null : i", // with nulls
                "price = randomInt(0,100000) * 0.01f");
        final int partitionCount = 5;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);
        writeTables(destPath, randomPartitions, EMPTY);

        // Re-write the schema to have only long and double datatypes
        final TableDefinition readDef = TableDefinition.of(
                ColumnDefinition.ofLong("sequential_val"), // int to long
                ColumnDefinition.ofDouble("price") // float to double
        );

        final ParquetInstructions instructions = ParquetInstructions.builder()
                .setTableDefinition(readDef)
                .build();

        final Table fromDisk = ParquetTools.readTable(destPath, instructions);

        // Assert that we have identical row set sizes when we filter on upcast columns
        Assert.assertEquals("Row set sizes do not match",
                fromDisk.where("sequential_val = null").size(),
                largeTable.where("sequential_val = null").size());

        Assert.assertEquals("Row set sizes do not match",
                fromDisk.where("sequential_val != null").size(),
                largeTable.where("sequential_val != null").size());

        Assert.assertEquals("Row set sizes do not match",
                fromDisk.where("sequential_val < 1000").size(),
                largeTable.where("sequential_val < 1000").size());

        Assert.assertEquals("Row set sizes do not match",
                fromDisk.where("sequential_val = 1000").size(),
                largeTable.where("sequential_val = 1000").size());

        Assert.assertEquals("Row set sizes do not match",
                fromDisk.where("price < 500.0").size(),
                largeTable.where("price < 500.0").size());

        Assert.assertEquals("Row set sizes do not match",
                fromDisk.where("price = 500.0").size(),
                largeTable.where("price = 500.0").size());
    }

    /**
     * This test fails because of the mismatch between the data index and the upcast parquet column types. This test
     * will continue to fail until the data index is also upcast to match the parquet column types (DH-19443).
     * <p>
     * When the data index is fixed, this test should be re-enabled.
     */
    @Ignore
    @Test
    public void filterDatatypeMismatchDataIndexTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "symbol = String.format(`%04d`, randomInt(0,10000))",
                "exchange = randomInt(0,100)",
                "price = randomInt(0,10000) * 0.01f");
        final int partitionCount = 5;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);

        final ParquetInstructions writeInstructions = ParquetInstructions.builder()
                .addIndexColumns("symbol")
                .addIndexColumns("exchange")
                .build();

        writeTables(destPath, randomPartitions, writeInstructions);

        // Re-write the schema to have only long and double datatypes
        final TableDefinition readDef = TableDefinition.of(
                ColumnDefinition.ofString("symbol"),
                ColumnDefinition.ofLong("exchange"), // int to long
                ColumnDefinition.ofDouble("price") // float to double
        );

        final ParquetInstructions readInstructions = ParquetInstructions.builder()
                .setTableDefinition(readDef)
                .build();

        final Table diskTable = ParquetTools.readTable(destPath, readInstructions);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // Assert that we have identical row set sizes when we filter on upcast columns
        Assert.assertEquals("Row set sizes do not match",
                diskTable.where("symbol < `0050`").size(),
                largeTable.where("symbol < `0050`").size());

        Assert.assertEquals("Row set sizes do not match",
                diskTable.where("symbol < `0050`", "symbol >= `0049`").size(),
                largeTable.where("symbol < `0050`", "symbol >= `0049`").size());

        Assert.assertEquals("Row set sizes do not match",
                diskTable.where("exchange <= 10").size(),
                largeTable.where("exchange <= 10").size());

        Assert.assertEquals("Row set sizes do not match",
                diskTable.where("exchange = 10").size(),
                largeTable.where("exchange = 10").size());

        // string range and match filters
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "symbol >= `0049`");
        filterAndVerifyResults(diskTable, memTable, "symbol = `0050`");
        filterAndVerifyResults(diskTable, memTable, "symbol.startsWith(`002`)");

        // int range and match filters
        filterAndVerifyResults(diskTable, memTable, "exchange <= 10");
        filterAndVerifyResults(diskTable, memTable, "exchange <= 10", "exchange >= 9");
        filterAndVerifyResults(diskTable, memTable, "exchange = 10");
        filterAndVerifyResults(diskTable, memTable, "exchange % 10 == 0");

        // combined filters
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange <= 10");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange <= 10", "exchange >= 9");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange = 10");
        filterAndVerifyResults(diskTable, memTable, "symbol.startsWith(`002`)", "exchange % 10 == 0");

        // mixed type with complex filters
        Filter complexFilter = Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`", "exchange = 10"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        complexFilter = Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));
    }

    @Test
    public void flatPartitionsNoDataIndexTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "Timestamp = baseTime + i * 1_000_000_000L",
                "boolean_col = ii % 3 == 0 ? null : ii % 2 == 0? true : false", // with nulls
                "sequential_val = ii % 117 == 0 ? null : ii", // with nulls
                "symbol = ii % 119 == 0 ? null : String.format(`%04d`, randomInt(0,10_000))",
                "sequential_bd = java.math.BigDecimal.valueOf(ii * 0.1)",
                "sequential_bi = java.math.BigInteger.valueOf(ii)");
        final int partitionCount = 11;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);
        writeTables(destPath, randomPartitions, EMPTY);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // string range and match filters
        filterAndVerifyResults(diskTable, memTable, "symbol = null");
        filterAndVerifyResults(diskTable, memTable, "symbol != null");
        filterAndVerifyResults(diskTable, memTable, "symbol = `1000`");
        filterAndVerifyResults(diskTable, memTable, "symbol < `1000`");
        filterAndVerifyResults(diskTable, memTable, "symbol = `5000`");

        // Timestamp range and match filters
        filterAndVerifyResults(diskTable, memTable, "Timestamp < '2023-01-02T00:00:00 NY'");
        filterAndVerifyResults(diskTable, memTable, "Timestamp = '2023-01-02T00:00:00 NY'");

        // Boolean column filters
        filterAndVerifyResults(diskTable, memTable, "boolean_col = null");
        filterAndVerifyResults(diskTable, memTable, "boolean_col != null");
        filterAndVerifyResults(diskTable, memTable, "boolean_col = true");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "boolean_col = false");

        // BigDecimal range filters (match is complicated with BD, given precision)
        ExecutionContext.getContext().getQueryScope().putParam("bd_500", BigDecimal.valueOf(500.0));
        ExecutionContext.getContext().getQueryScope().putParam("bd_1000", BigDecimal.valueOf(1000.00));

        filterAndVerifyResults(diskTable, memTable, "sequential_bd < bd_500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd >= bd_500", "sequential_bd < bd_1000");
        // test integer and double values in the filter strings
        filterAndVerifyResults(diskTable, memTable, "sequential_bd < 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd >= 500.0", "sequential_bd < 1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd < 1000", "sequential_bd >= 500.0");

        // BigInteger range and match filters
        ExecutionContext.getContext().getQueryScope().putParam("bi_500", BigInteger.valueOf(500));
        ExecutionContext.getContext().getQueryScope().putParam("bi_1000", BigInteger.valueOf(1000));

        filterAndVerifyResults(diskTable, memTable, "sequential_bi < bi_500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi >= bi_500", "sequential_bi < bi_1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi = bi_500");
        // test integer and double values in the filter strings
        filterAndVerifyResults(diskTable, memTable, "sequential_bi < 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi >= 500.0", "sequential_bi < 1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi = 500");

        // long range and match filters
        filterAndVerifyResults(diskTable, memTable, "sequential_val = null");
        filterAndVerifyResults(diskTable, memTable, "sequential_val != null");
        filterAndVerifyResults(diskTable, memTable, "sequential_val <= 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_val <= 5000", "sequential_val > 3000");
        filterAndVerifyResults(diskTable, memTable, "sequential_val = 500");

        // mixed type with complex filters
        Filter complexFilter =
                Filter.or(Filter.from("sequential_val <= 500", "sequential_val = 555", "symbol > `1000`"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        complexFilter = Filter.or(Filter.from("sequential_val <= 500", "sequential_val = 555"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));
    }

    @Test
    public void flatPartitionsNoDataIndexAllNullTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "Timestamp = baseTime + i * 1_000_000_000L",
                "boolean_col = (Boolean)null", // all nulls
                "sequential_val = (Long)null", // all nulls
                "symbol = (String)null"); // all nulls
        final int partitionCount = 11;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);
        writeTables(destPath, randomPartitions, EMPTY);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // string range and match filters
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "symbol = null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "symbol != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "symbol = `1000`");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "symbol < `1000`");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "symbol = `5000`");


        // long range and match filters
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "sequential_val = null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "sequential_val != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "sequential_val <= 500");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "sequential_val <= 5000", "sequential_val > 3000");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "sequential_val = 500");

        // mixed type with complex filters
        final Filter complexFilter =
                Filter.or(Filter.from("sequential_val = null", "symbol = null"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        // boolean column filters
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "boolean_col = null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "boolean_col != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "boolean_col = true");
    }

    // New test with custom function counting invocations
    @Test
    public void partitionedDataSerialFilterTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_kvPartitionsSerialTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "symbol = ii % 100",
                "sequential_val = ii");

        final PartitionedTable partitionedTable = largeTable.partitionBy("symbol");
        ParquetTools.writeKeyValuePartitionedTable(partitionedTable, destPath, EMPTY);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        final AtomicLong invocationCount = new AtomicLong();
        QueryScope.addParam("invocationCount", invocationCount);

        final Filter partitionFilter = RawString.of("symbol >= 0 && invocationCount.incrementAndGet() >= 0");
        final Filter serialPartitionFilter = partitionFilter.withSerial();

        final Filter nonPartitionFilter =
                RawString.of("sequential_val >= 0 && invocationCount.incrementAndGet() >= 0");
        final Filter serialNonPartitionFilter = nonPartitionFilter.withSerial();

        Table result;

        // Test non-serial partition filter
        assertEquals(0L, invocationCount.get());
        result = diskTable.where(partitionFilter).coalesce();
        assertEquals(100L, invocationCount.get()); // one per partition
        // Verify the table contents are equivalent
        assertTableEquals(result, diskTable.coalesce().where(partitionFilter));

        // Test serial partition filter
        invocationCount.set(0);
        assertEquals(0L, invocationCount.get());
        result = diskTable.where(serialPartitionFilter).coalesce();
        assertEquals(1_000_000L, invocationCount.get()); // one per row
        // Verify the table contents are equivalent
        assertTableEquals(result, diskTable.coalesce().where(serialPartitionFilter));

        // Test non-serial non-partition filter
        invocationCount.set(0);
        assertEquals(0L, invocationCount.get());
        result = diskTable.where(nonPartitionFilter).coalesce();
        assertEquals(1_000_000L, invocationCount.get()); // one per row
        // Verify the table contents are equivalent
        assertTableEquals(result, diskTable.coalesce().where(nonPartitionFilter));

        // Test serial non-partition filter
        invocationCount.set(0);
        assertEquals(0L, invocationCount.get());
        result = diskTable.where(serialNonPartitionFilter).coalesce();
        assertEquals(1_000_000L, invocationCount.get()); // one per row
        // Verify the table contents are equivalent
        assertTableEquals(result, diskTable.coalesce().where(serialNonPartitionFilter));

        // Test stateless partition filter
        final RowSetCapturingFilter statelessPartitionFilter =
                new ParallelizedRowSetCapturingFilter(RawString.of("symbol >= 0"));
        result = diskTable.where(statelessPartitionFilter).coalesce();
        assertEquals(100, statelessPartitionFilter.numRowsProcessed()); // one per partition

        // Test stateless non-partition filter
        final RowSetCapturingFilter statelessNonPartitionFilter =
                new ParallelizedRowSetCapturingFilter(RawString.of("sequential_val >= 0"));
        result = diskTable.where(statelessNonPartitionFilter).coalesce();
        assertEquals(1_000_000, statelessNonPartitionFilter.numRowsProcessed()); // one per row
    }

    @Test
    public void partitionedNoDataIndexTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_kvPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "Timestamp = baseTime + i * 1_000_000_000L",
                "sequential_val = ii % 117 == 0 ? null : ii", // with nulls
                "symbol = ii % 119 == 0 ? null : String.format(`s%03d`, randomInt(0,1_000))",
                "sequential_bd = java.math.BigDecimal.valueOf(ii * 0.1)",
                "sequential_bi = java.math.BigInteger.valueOf(ii)");

        final PartitionedTable partitionedTable = largeTable.partitionBy("symbol");
        ParquetTools.writeKeyValuePartitionedTable(partitionedTable, destPath, EMPTY);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // string range and match filters
        filterAndVerifyResults(diskTable, memTable, "symbol = null");
        filterAndVerifyResults(diskTable, memTable, "symbol != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "symbol = `s100`");
        filterAndVerifyResults(diskTable, memTable, "symbol < `s100`");
        filterAndVerifyResults(diskTable, memTable, "symbol = `s500`");

        // Conditional on partition column
        filterAndVerifyResults(diskTable, memTable, "symbol = `s` + `500`");
        // Serial conditional on partition column
        filterAndVerifyResults(diskTable, memTable,
                Filter.serial(Filter.and(Filter.from("symbol = `s` + `500`"))));

        // Conditional on non-partition column
        filterAndVerifyResults(diskTable, memTable, "sequential_val >= 50 + 1");
        // Serial conditional on non-partition column
        filterAndVerifyResults(diskTable, memTable,
                Filter.serial(Filter.and(Filter.from("sequential_val >= 50 + 1"))));

        // Timestamp range and match filters
        filterAndVerifyResults(diskTable, memTable, "Timestamp < '2023-01-02T00:00:00 NY'");
        filterAndVerifyResults(diskTable, memTable, "Timestamp = '2023-01-02T00:00:00 NY'");

        // BigDecimal range filters (match is complicated with BD, given
        ExecutionContext.getContext().getQueryScope().putParam("bd_500", BigDecimal.valueOf(500.0));
        ExecutionContext.getContext().getQueryScope().putParam("bd_1000", BigDecimal.valueOf(1000.00));

        filterAndVerifyResults(diskTable, memTable, "sequential_bd < bd_500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd >= bd_500", "sequential_bd < bd_1000");
        // test integer and double values in the filter strings
        filterAndVerifyResults(diskTable, memTable, "sequential_bd < 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd >= 500.0", "sequential_bd < 1000");

        // BigInteger range and match filters
        ExecutionContext.getContext().getQueryScope().putParam("bi_500", BigInteger.valueOf(500));
        ExecutionContext.getContext().getQueryScope().putParam("bi_1000", BigInteger.valueOf(1000));

        filterAndVerifyResults(diskTable, memTable, "sequential_bi < bi_500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi >= bi_500", "sequential_bi < bi_1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi = bi_500");
        // test integer and double values in the filter strings
        filterAndVerifyResults(diskTable, memTable, "sequential_bi < 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi >= 500.0", "sequential_bi < 1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi = 500");

        // long range and match filters
        filterAndVerifyResults(diskTable, memTable, "sequential_val = null");
        filterAndVerifyResults(diskTable, memTable, "sequential_val != null");
        filterAndVerifyResults(diskTable, memTable, "sequential_val <= 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_val <= 5000", "sequential_val > 3000");
        filterAndVerifyResults(diskTable, memTable, "sequential_val = 500");

        // mixed type with complex filters
        Filter complexFilter =
                Filter.or(Filter.from("sequential_val <= 500", "sequential_val = 555", "symbol > `1000`"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        complexFilter = Filter.or(Filter.from("sequential_val <= 500", "sequential_val = 555"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));
    }

    @Test
    public void partitionedColumnSwapTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_partitionedColumnSwapTest").toString();
        final Table source = TableTools.emptyTable(10_000).update(
                "Part = `p` + (ii % 5)",
                "Data = `d` + (ii % 7)",
                "Value = ii");
        ParquetTools.writeKeyValuePartitionedTable(source.partitionBy("Part"), destPath, EMPTY);

        // swap the partitioning column with a data column of the same type; rename the materialized table for the
        // expected result, since select() on the renamed disk table would coalesce the rename under test
        final Table diskTable = ParquetTools.readTable(destPath).renameColumns("Part = Data", "Data = Part");
        final Table memTable = ParquetTools.readTable(destPath).select().renameColumns("Part = Data", "Data = Part");

        assertTableEquals(memTable, diskTable);

        filterAndVerifyResults(diskTable, memTable, "Part = `d3`");
        filterAndVerifyResults(diskTable, memTable, "Data = `p2`");
        filterAndVerifyResults(diskTable, memTable, "Data = `p2`", "Part = `d3`");
        filterAndVerifyResults(diskTable, memTable, "Data.startsWith(`p`) && Part == `d1`");
        filterAndVerifyResults(diskTable, memTable, Filter.or(Filter.from("Data = `p2`", "Part = `d3`")));
    }

    @Test
    public void partitionedSelectDistinctKeepsQueryScopeVariableTest() {
        final String destPath =
                Path.of(rootFile.getPath(), "ParquetTest_partitionedSelectDistinctKeepsQueryScopeVariableTest")
                        .toString();
        final Table source = TableTools.emptyTable(10_000).update(
                "Part = `p` + (ii % 3)",
                "Other = `o` + (ii % 2)",
                "Value = ii");
        ParquetTools.writeKeyValuePartitionedTable(source.partitionBy("Part", "Other"), destPath, EMPTY);

        // after each operation, Part names the query-scope variable; before the operation, Part names the partitioning
        // column that the operation hides
        ExecutionContext.getContext().getQueryScope().putParam("Part", "x");
        final List<Function<Table, Table>> hidingPart = List.of(
                t -> t.renameColumns("Renamed = Part"),
                t -> t.dropColumns("Part"));
        for (final Function<Table, Table> hidePart : hidingPart) {
            // select() materializes the table before the operation, so the expected result coalesces no operation
            final Table memTable = hidePart.apply(ParquetTools.readTable(destPath).select());
            for (final String column : new String[] {"Z = Part", "Z = Other + Part"}) {
                // a new disk table for each column, since a coalesced table answers every later selectDistinct
                final Table diskTable = hidePart.apply(ParquetTools.readTable(destPath));
                assertTableEquals(memTable.selectDistinct(column), diskTable.selectDistinct(column));
            }
        }
    }

    @Test
    public void partitionedFilterWithCrossRowDependenciesTest() {
        final String destPath =
                Path.of(rootFile.getPath(), "ParquetTest_partitionedFilterWithCrossRowDependenciesTest").toString();
        // the partitions hold consecutive rows: p0 holds Value 0 to 3, p1 holds 4 to 7, and p2 holds 8 to 11
        final Table source = TableTools.emptyTable(12).update("Part = `p` + (int) (ii / 4)", "Value = ii");
        ParquetTools.writeKeyValuePartitionedTable(source.partitionBy("Part"), destPath, EMPTY);

        // A filter that depends on other rows sees every row that the filter's where receives, as on a memory table, so
        // a partition filter in the same where, or in a later where, must not prune ahead of the filter: Value 4, the
        // first row of p1, has the previous row Value 3, from p0. A partition filter in an earlier where still prunes.
        final List<Function<Table, Table>> operations = List.of(
                t -> t.where("Value_[i - 1] == 3").where("Part == `p1`"),
                t -> t.where("Part == `p1`", "Value_[i - 1] == 3"),
                t -> t.where("Value_[i - 1] == 3", "Part == `p1`"),
                t -> t.where("i == 4").where("Part == `p1`"),
                t -> t.where("Value_[0] == Value - 4").where("Part == `p1`"),
                t -> t.renameColumns("V = Value").where("V_[i - 1] == 3").where("Part == `p1`"),
                t -> t.where(new IncrementalReleaseFilter(6, 1)).where("Part == `p1`"),
                t -> t.where(new RollingReleaseFilter(6, 1)).where("Part == `p1`"),
                t -> t.where("Part == `p1`").where("Value_[i - 1] == 4"));
        final Table memTable = ParquetTools.readTable(destPath).select();
        for (final Function<Table, Table> operation : operations) {
            assertTableEquals(operation.apply(memTable), operation.apply(ParquetTools.readTable(destPath)));
        }
    }

    @Test
    public void partitionedSelectDistinctWithCrossRowDependenciesTest() {
        final String destPath = Path.of(rootFile.getPath(),
                "ParquetTest_partitionedSelectDistinctWithCrossRowDependenciesTest").toString();
        final Table source = TableTools.emptyTable(12).update("Part = `p` + (int) (ii / 4)", "Value = ii");
        ParquetTools.writeKeyValuePartitionedTable(source.partitionBy("Part"), destPath, EMPTY);

        // A partitioned table answers a selectDistinct that reads only partitioning columns from the location table,
        // which has one row per location, so a column with cross-row dependencies must read the rows of the table
        // instead: i is a row position, not a location position.
        final Table memTable = ParquetTools.readTable(destPath).select();
        for (final String column : new String[] {"Z = i", "Z = ii % 5", "Z = Part + `-` + i"}) {
            assertTableEquals(memTable.selectDistinct(column), ParquetTools.readTable(destPath).selectDistinct(column));
            // a deferred view asks the partitioned table to select distinct values
            assertTableEquals(memTable.renameColumns("V = Value").selectDistinct(column),
                    ParquetTools.readTable(destPath).renameColumns("V = Value").selectDistinct(column));
        }
    }

    @Test
    public void flatPartitionsColumnRenameTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "Timestamp = baseTime + i * 1_000_000_000L",
                "sequential_val = ii % 117 == 0 ? null : ii", // with nulls
                "symbol = ii % 119 == 0 ? null : String.format(`%04d`, randomInt(0,10_000))",
                "sequential_bd = java.math.BigDecimal.valueOf(ii * 0.1)",
                "sequential_bi = java.math.BigInteger.valueOf(ii)");
        final int partitionCount = 11;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);
        writeTables(destPath, randomPartitions, EMPTY);

        // Rename the columns after loading from the disk.
        final Table diskTable = ParquetTools.readTable(destPath).renameColumns(
                "Timestamp_renamed=Timestamp",
                "sequential_val_renamed=sequential_val",
                "symbol_renamed=symbol",
                "sequential_bd_renamed=sequential_bd",
                "sequential_bi_renamed=sequential_bi");
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // string range and match filters
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed = null");
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed != null");
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed = `1000`");
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed < `1000`");
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed = `5000`");

        // Timestamp range and match filters
        filterAndVerifyResults(diskTable, memTable, "Timestamp_renamed < '2023-01-02T00:00:00 NY'");
        filterAndVerifyResults(diskTable, memTable, "Timestamp_renamed = '2023-01-02T00:00:00 NY'");

        // BigDecimal range filters (match is complicated with BD, given
        ExecutionContext.getContext().getQueryScope().putParam("bd_500", BigDecimal.valueOf(500.0));
        ExecutionContext.getContext().getQueryScope().putParam("bd_1000", BigDecimal.valueOf(1000.00));

        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed < bd_500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed >= bd_500",
                "sequential_bd_renamed < bd_1000");
        // test integer and double values in the filter strings
        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed < 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed >= 500.0", "sequential_bd_renamed < 1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed < 1000", "sequential_bd_renamed >= 500.0");

        // BigInteger range and match filters
        ExecutionContext.getContext().getQueryScope().putParam("bi_500", BigInteger.valueOf(500));
        ExecutionContext.getContext().getQueryScope().putParam("bi_1000", BigInteger.valueOf(1000));

        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed < bi_500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed >= bi_500",
                "sequential_bi_renamed < bi_1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed = bi_500");
        // test integer and double values in the filter strings
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed < 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed >= 500.0", "sequential_bi_renamed < 1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed = 500");

        // long range and match filters
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed = null");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed != null");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed <= 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed <= 5000", "sequential_val_renamed > 3000");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed = 500");

        // mixed type with complex filters
        Filter complexFilter = Filter.or(Filter.from("sequential_val_renamed <= 500", "sequential_val_renamed = 555",
                "symbol_renamed > `1000`"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        complexFilter = Filter.or(Filter.from("sequential_val_renamed <= 500", "sequential_val_renamed = 555"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        // Rename again and do some more tests.
        final Table renamedDiskTable = diskTable.renameColumns(
                "Timestamp_renamed_again=Timestamp_renamed",
                "symbol_renamed_again=symbol_renamed");

        final Table renamedMemTable = renamedDiskTable.select();

        // string range and match filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed_again < `1000`");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed_again = `5000`");

        // Timestamp range and match filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "Timestamp_renamed_again < '2023-01-02T00:00:00 NY'");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "Timestamp_renamed_again = '2023-01-02T00:00:00 NY'");
    }

    @Test
    public void flatPartitionsInstructionColumnRenameTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "Timestamp = baseTime + i * 1_000_000_000L",
                "sequential_val = ii % 117 == 0 ? null : ii", // with nulls
                "symbol = ii % 119 == 0 ? null : String.format(`%04d`, randomInt(0,10_000))",
                "sequential_bd = java.math.BigDecimal.valueOf(ii * 0.1)",
                "sequential_bi = java.math.BigInteger.valueOf(ii)");
        final int partitionCount = 11;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);
        writeTables(destPath, randomPartitions, EMPTY);

        // Rename the columns using parquet instructions.
        final ParquetInstructions instructions = ParquetInstructions.builder()
                .addColumnNameMapping("Timestamp", "Timestamp_renamed")
                .addColumnNameMapping("sequential_val", "sequential_val_renamed")
                .addColumnNameMapping("symbol", "symbol_renamed")
                .addColumnNameMapping("sequential_bd", "sequential_bd_renamed")
                .addColumnNameMapping("sequential_bi", "sequential_bi_renamed")
                .build();

        final Table diskTable = ParquetTools.readTable(destPath, instructions);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // string range and match filters
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed = null");
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed != null");
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed = `1000`");
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed < `1000`");
        filterAndVerifyResults(diskTable, memTable, "symbol_renamed = `5000`");

        // Timestamp range and match filters
        filterAndVerifyResults(diskTable, memTable, "Timestamp_renamed < '2023-01-02T00:00:00 NY'");
        filterAndVerifyResults(diskTable, memTable, "Timestamp_renamed = '2023-01-02T00:00:00 NY'");

        // BigDecimal range filters (match is complicated with BD, given
        ExecutionContext.getContext().getQueryScope().putParam("bd_500", BigDecimal.valueOf(500.0));
        ExecutionContext.getContext().getQueryScope().putParam("bd_1000", BigDecimal.valueOf(1000.00));

        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed < bd_500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed >= bd_500",
                "sequential_bd_renamed < bd_1000");
        // test integer and double values in the filter strings
        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed < 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed >= 500.0", "sequential_bd_renamed < 1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bd_renamed < 1000", "sequential_bd_renamed >= 500.0");

        // BigInteger range and match filters
        ExecutionContext.getContext().getQueryScope().putParam("bi_500", BigInteger.valueOf(500));
        ExecutionContext.getContext().getQueryScope().putParam("bi_1000", BigInteger.valueOf(1000));

        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed < bi_500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed >= bi_500",
                "sequential_bi_renamed < bi_1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed = bi_500");
        // test integer and double values in the filter strings
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed < 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed >= 500.0", "sequential_bi_renamed < 1000");
        filterAndVerifyResults(diskTable, memTable, "sequential_bi_renamed = 500");

        // long range and match filters
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed = null");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed != null");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed = 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed <= 500");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed <= 5000", "sequential_val_renamed > 3000");
        filterAndVerifyResults(diskTable, memTable, "sequential_val_renamed = 500");

        // mixed type with complex filters
        Filter complexFilter = Filter.or(Filter.from("sequential_val_renamed <= 500", "sequential_val_renamed = 555",
                "symbol_renamed > `1000`"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        complexFilter = Filter.or(Filter.from("sequential_val_renamed <= 500", "sequential_val_renamed = 555"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        // Rename again and do some more tests.
        final Table renamedDiskTable = diskTable.renameColumns(
                "Timestamp_renamed_again=Timestamp_renamed",
                "symbol_renamed_again=symbol_renamed");

        final Table renamedMemTable = renamedDiskTable.select();

        // string range and match filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed_again < `1000`");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed_again = `5000`");

        // Timestamp range and match filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "Timestamp_renamed_again < '2023-01-02T00:00:00 NY'");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "Timestamp_renamed_again = '2023-01-02T00:00:00 NY'");
    }

    @Test
    public void flatPartitionsDataIndexRandomTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "symbol = ii % 119 == 0 ? null : String.format(`%04d`, randomInt(0,10_000))",
                "exchange = randomInt(0,100)",
                "price = randomInt(0,10000) * 0.01");
        final int partitionCount = 11;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);

        final ParquetInstructions instructions = ParquetInstructions.builder()
                .addIndexColumns("symbol")
                .addIndexColumns("exchange")
                .build();

        writeTables(destPath, randomPartitions, instructions);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // string range and match filters
        filterAndVerifyResults(diskTable, memTable, "symbol = null");
        filterAndVerifyResults(diskTable, memTable, "symbol != null");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "symbol >= `0049`");
        filterAndVerifyResults(diskTable, memTable, "symbol = `0050`");
        filterAndVerifyResults(diskTable, memTable, "symbol != null && symbol.startsWith(`002`)");

        // int range and match filters
        filterAndVerifyResults(diskTable, memTable, "exchange <= 10");
        filterAndVerifyResults(diskTable, memTable, "exchange <= 10", "exchange >= 9");
        filterAndVerifyResults(diskTable, memTable, "exchange = 10");
        filterAndVerifyResults(diskTable, memTable, "exchange % 10 == 0");

        // combined filters
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange <= 10");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange <= 10", "exchange >= 9");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange = 10");
        filterAndVerifyResults(diskTable, memTable, "symbol != null && symbol.startsWith(`002`)", "exchange % 10 == 0");

        // mixed type with complex filters
        Filter complexFilter = Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`", "exchange = 10"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        complexFilter = Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));
    }

    @Test
    public void flatPartitionsLoadedDataIndexTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "symbol = ii % 119 == 0 ? null : String.format(`%04d`, randomInt(0,97))",
                "exchange = randomInt(0,11)",
                "price = randomInt(0,10000) * 0.01");
        final int partitionCount = 11;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);

        final ParquetInstructions instructions = ParquetInstructions.builder()
                .addIndexColumns("symbol", "exchange")
                .addIndexColumns("symbol")
                .addIndexColumns("exchange")
                .build();

        writeTables(destPath, randomPartitions, instructions);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // Turn off memoization on the tables to we get accurate results.
        QueryTable.setMemoizeResults(false);

        final List<RowSetCapturingFilter> filters = Lists.newArrayList(
                new ParallelizedRowSetCapturingFilter(RawString.of("symbol = null")),
                new ParallelizedRowSetCapturingFilter(RawString.of("symbol < `0050`")),
                new ParallelizedRowSetCapturingFilter(Filter.and(RawString.of("symbol < `0050`"),
                        RawString.of("symbol >= `0049`"))),
                new ParallelizedRowSetCapturingFilter(RawString.of("symbol = `0050`")),
                new ParallelizedRowSetCapturingFilter(RawString.of("symbol != null && symbol.startsWith(`002`)")),

                new ParallelizedRowSetCapturingFilter(RawString.of("exchange <= 10")),
                new ParallelizedRowSetCapturingFilter(Filter.and(RawString.of("exchange <= 10"),
                        RawString.of("exchange >= 9"))),
                new ParallelizedRowSetCapturingFilter(RawString.of("exchange = 10")),
                new ParallelizedRowSetCapturingFilter(RawString.of("exchange % 10 == 0")),

                new ParallelizedRowSetCapturingFilter(
                        Filter.and(RawString.of("symbol < `0050`"), RawString.of("exchange <= 10"))),
                new ParallelizedRowSetCapturingFilter(Filter.and(RawString.of("symbol < `0050`"),
                        RawString.of("exchange <= 10"), RawString.of("exchange >= 9"))),

                new ParallelizedRowSetCapturingFilter(
                        Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`", "exchange = 10"))),
                new ParallelizedRowSetCapturingFilter(Filter.or(RawString.of("symbol < `1000`"),
                        RawString.of("exchange <= 10"), RawString.of("exchange >= 9"))));

        // Collect the mem table baseline results.
        final List<Long> memRowsProcessed = new ArrayList<>(filters.size());
        for (final RowSetCapturingFilter filter : filters) {
            filter.reset();
            memTable.where(filter).coalesce();
            memRowsProcessed.add(filter.numRowsProcessed());
        }

        // Collect the disk table baseline results.
        final List<Long> diskRowsProcessedLocationIndexes = new ArrayList<>(filters.size());
        for (final RowSetCapturingFilter filter : filters) {
            filter.reset();
            diskTable.where(filter).coalesce();
            diskRowsProcessedLocationIndexes.add(filter.numRowsProcessed());
        }

        // Verify that the disk table with location indexes processed strictly fewer rows than the mem table.
        for (int i = 0; i < filters.size(); i++) {
            Assert.assertTrue(
                    "Disk table with location indexes did not process fewer rows than the mem table for filter: "
                            + i + ", Disk rows processed: " + diskRowsProcessedLocationIndexes.get(i)
                            + ", Mem rows processed: " + memRowsProcessed.get(i),
                    diskRowsProcessedLocationIndexes.get(i) < memRowsProcessed.get(i));
        }

        // Create the merged in-memory index tables.
        final Table symbolIndexTable = DataIndexer.getDataIndex(diskTable, "symbol").table();
        final Table exchangeIndexTable = DataIndexer.getDataIndex(diskTable, "exchange").table();
        final Table symbolExchangeIndexTable = DataIndexer.getDataIndex(diskTable, "symbol", "exchange").table();

        // Collect the disk table baseline results.
        final List<Long> diskRowsProcessedMergedIndex = new ArrayList<>(filters.size());
        for (final RowSetCapturingFilter filter : filters) {
            filter.reset();
            diskTable.where(filter).coalesce();
            diskRowsProcessedMergedIndex.add(filter.numRowsProcessed());
        }

        // Verify that the merged indexes processed strictly fewer rows than the mem table.
        for (int i = 0; i < filters.size(); i++) {
            Assert.assertTrue(
                    "Merged indexes did not process fewer rows than Location indexes: "
                            + i + ", Merged index rows processed: " + diskRowsProcessedMergedIndex.get(i)
                            + ", Mem rows processed: " + memRowsProcessed.get(i),
                    diskRowsProcessedMergedIndex.get(i) < memRowsProcessed.get(i));
        }
    }

    @Test
    public void flatPartitionsDataIndexSequentialTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        // large consecutive blocks of sequential data
        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "symbol = ii % 119 == 0 ? null : String.format(`%04d`, (long)(ii / 1000))", // produces 0000 to 0999
                // given 1M rows
                "exchange = (int)(i / 100)", // produces 0 to 9999 given 1M rows
                "price = randomInt(0,10000) * 0.01");

        final int partitionCount = 11;
        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);

        final ParquetInstructions instructions = ParquetInstructions.builder()
                .addIndexColumns("symbol")
                .addIndexColumns("exchange")
                .build();

        writeTables(destPath, randomPartitions, instructions);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // string range and match filters
        filterAndVerifyResults(diskTable, memTable, "symbol = null");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "symbol >= `0049`");
        filterAndVerifyResults(diskTable, memTable, "symbol = `0050`");
        filterAndVerifyResults(diskTable, memTable, "symbol != null && symbol.startsWith(`002`)");

        // int range and match filters
        filterAndVerifyResults(diskTable, memTable, "exchange <= 10");
        filterAndVerifyResults(diskTable, memTable, "exchange <= 10", "exchange >= 9");
        filterAndVerifyResults(diskTable, memTable, "exchange = 10");
        filterAndVerifyResults(diskTable, memTable, "exchange % 10 == 0");

        // combined filters
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange <= 10");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange <= 10", "exchange >= 9");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange = 10");
        filterAndVerifyResults(diskTable, memTable, "symbol != null && symbol.startsWith(`002`)", "exchange % 10 == 0");

        // mixed type with complex filters
        Filter complexFilter = Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`", "exchange = 10"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        complexFilter = Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        // Rename columns and do some more tests.
        final Table renamedDiskTable = diskTable.renameColumns(
                "symbol_renamed=symbol",
                "exchange_renamed=exchange");

        final Table renamedMemTable = renamedDiskTable.select();

        // string range and match filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`",
                "symbol_renamed >= `0049`");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed = `0050`");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable,
                "symbol_renamed != null && symbol_renamed.startsWith(`002`)");

        // int range and match filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "exchange_renamed <= 10");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "exchange_renamed <= 10", "exchange_renamed >= 9");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "exchange_renamed = 10");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "exchange_renamed % 10 == 0");

        // combined filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`", "exchange_renamed <= 10");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`", "exchange_renamed <= 10",
                "exchange_renamed >= 9");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`", "exchange_renamed = 10");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable,
                "symbol_renamed != null && symbol_renamed.startsWith(`002`)",
                "exchange_renamed % 10 == 0");

    }

    @Test
    public void flatPartitionsCachedDataIndexRandomTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_flatPartitionsTest").toString();
        final int tableSize = 1_000_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "symbol = String.format(`%04d`, randomInt(0,10000))",
                "exchange = randomInt(0,100)",
                "price = randomInt(0,10000) * 0.01");
        final int partitionCount = 11;

        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);

        final ParquetInstructions instructions = ParquetInstructions.builder()
                .addIndexColumns("symbol")
                .addIndexColumns("exchange")
                .build();

        writeTables(destPath, randomPartitions, instructions);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // Read the top-level index tables, causing the location indexes to be cached as well.
        final Table symbolIndexTable = DataIndexer.getDataIndex(diskTable, "symbol").table();
        final Table exchangeIndex = DataIndexer.getDataIndex(diskTable, "exchange").table();

        // string range and match filters
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "symbol >= `0049`");
        filterAndVerifyResults(diskTable, memTable, "symbol = `0050`");
        filterAndVerifyResults(diskTable, memTable, "symbol.startsWith(`002`)");

        // int range and match filters
        filterAndVerifyResults(diskTable, memTable, "exchange <= 10");
        filterAndVerifyResults(diskTable, memTable, "exchange <= 10", "exchange >= 9");
        filterAndVerifyResults(diskTable, memTable, "exchange = 10");
        filterAndVerifyResults(diskTable, memTable, "exchange % 10 == 0");

        // combined filters
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange <= 10");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange <= 10", "exchange >= 9");
        filterAndVerifyResults(diskTable, memTable, "symbol < `0050`", "exchange = 10");
        filterAndVerifyResults(diskTable, memTable, "symbol.startsWith(`002`)", "exchange % 10 == 0");

        // mixed type with complex filters
        Filter complexFilter = Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`", "exchange = 10"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        complexFilter = Filter.or(Filter.from("symbol < `1000`", "symbol > `0900`"));
        verifyResults(diskTable.where(complexFilter), memTable.where(complexFilter));

        // Rename columns and do some more tests.
        final Table renamedDiskTable = diskTable.renameColumns(
                "symbol_renamed=symbol",
                "exchange_renamed=exchange");

        final Table renamedMemTable = renamedDiskTable.select();

        // string range and match filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`",
                "symbol_renamed >= `0049`");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed = `0050`");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed.startsWith(`002`)");

        // int range and match filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "exchange_renamed <= 10");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "exchange_renamed <= 10", "exchange_renamed >= 9");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "exchange_renamed = 10");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "exchange_renamed % 10 == 0");

        // combined filters
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`", "exchange_renamed <= 10");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`", "exchange_renamed <= 10",
                "exchange_renamed >= 9");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed < `0050`", "exchange_renamed = 10");
        filterAndVerifyResults(renamedDiskTable, renamedMemTable, "symbol_renamed.startsWith(`002`)",
                "exchange_renamed % 10 == 0");
    }

    @Test
    public void flatPartitionsWithMissingRowGroupMetadata() {
        // This dataset has two files, 0000 and 0005 that have missing row group metadata. Make sure to do some
        // tests which include row groups from these files.

        final String dirPath = ParquetTableFilterTest.class.getResource("/parquet_no_stat").getFile();

        final Table diskTable = ParquetTools.readTable(dirPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        // NOTE: first file has 10k rows and `id` column is sequential, so id 0-9999 are in a file without
        // row group stats.

        filterAndVerifyResults(diskTable, memTable, "random_string = `xgsah`");
        filterAndVerifyResults(diskTable, memTable, "random_string < `zzzzz`", "random_string = `fiaai`");

        // int range and match filters
        filterAndVerifyResults(diskTable, memTable, "id <= 3000"); // entirely inside file with no metadata
        filterAndVerifyResults(diskTable, memTable, "id <= 1000", "id >= 900"); // inside
        filterAndVerifyResults(diskTable, memTable, "id <= 100000", "id >= 1900"); // all
        filterAndVerifyResults(diskTable, memTable, "id = 3000"); // inside
        filterAndVerifyResults(diskTable, memTable, "id = 50000"); // outside
        filterAndVerifyResults(diskTable, memTable, "id % 10 == 0"); // all

        // combined filters
        filterAndVerifyResults(diskTable, memTable, "random_int < 50", "id <= 3000");
        filterAndVerifyResults(diskTable, memTable, "random_int < 50", "id <= 100000", "id >= 1900");
        filterAndVerifyResults(diskTable, memTable, "random_int < 900", "id = 3000");
        filterAndVerifyResults(diskTable, memTable, "random_int < 900", "id = 50000");
    }

    /**
     * @see ParquetTableReadWriteTest#testReadingParquetDataWithEmptyRowGroups()
     */
    @Test
    public void parquetFilesWithEmptyRowGroup() {
        {
            // Single parquet file with empty row group
            final String path =
                    ParquetTableFilterTest.class.getResource("/ReferenceParquetWithEmptyRowGroup1.parquet")
                            .getFile();
            final Table diskTable = readTable(path);
            final Table memTable = diskTable.select();

            filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Foo <= 3000");
            filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Foo == null");
        }

        {
            // Single parquet file with three row groups, first and third row group are non-empty, and second row group
            // is empty.
            final String path =
                    ParquetTableFilterTest.class.getResource("/ReferenceParquetWithEmptyRowGroup2.parquet")
                            .getFile();
            final Table diskTable = readTable(path);
            final Table memTable = diskTable.select();

            filterAndVerifyResultsAllowEmpty(diskTable, memTable, "integers <= -1");
            filterAndVerifyResultsAllowEmpty(diskTable, memTable, "integers == null");
            filterAndVerifyResultsAllowEmpty(diskTable, memTable, "integers <= 1");
            filterAndVerifyResultsAllowEmpty(diskTable, memTable, "integers <= 3");
        }
    }

    /**
     * Single parquet file with three row groups, first and third row group are non-empty, and second row group is
     * empty. To generate this file, the following branch was used:
     * https://github.com/malhotrashivam/deephaven-core/tree/sm-empty-rowgroup-dict
     */
    @Test
    public void parquetFilesWithDictionaryAndEmptyRowGroups() {
        final String path =
                ParquetTableFilterTest.class.getResource("/ReferenceParquetWithDictionaryAndEmptyRowGroups.parquet")
                        .getFile();
        final Table diskTable = readTable(path);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable, "animal == `Dog`");
        filterAndVerifyResults(diskTable, memTable, "animal == `Cat`");
        filterAndVerifyResults(diskTable, memTable, "animal == `Horse`");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "animal == `Fish`");

        final Table expected = TableTools.newTable(TableTools.col("animal", "Dog", "Cat", "Horse", "Horse"));
        assertTableEquals(memTable, expected);
    }

    /**
     * Parquet {@code min}/{@code max} statistics summarize non-null values only, so null rows are invisible to every
     * statistics handler. An inverted match matches nulls engine-side, so it must never exclude a row group on the
     * strength of those statistics alone, or the null rows are silently dropped.
     */
    @Test
    public void nullRowsSurviveInvertedMatchStatisticsPushdown() {
        {
            // Engine-side {@code NULL_INT != 5} is true, but the row group statistics are {min=5, max=5} and leave the
            // handler no room for a non-matching value.
            final String destPath = Path.of(rootFile.getPath(), "invertedMatchWithNullInt.parquet").toString();
            writeTable(newTable(intCol("X", 5, NULL_INT)), destPath);
            final Table diskTable = readTable(destPath);
            final Table memTable = diskTable.select();

            filterAndVerifyResults(diskTable, memTable, "X != 5");
        }

        {
            // The same shape on a String column, where the values also reach the dictionary path.
            final String destPath = Path.of(rootFile.getPath(), "invertedMatchWithNullString.parquet").toString();
            writeTable(newTable(stringCol("Status", "OK", "OK", null)), destPath);
            final Table diskTable = readTable(destPath);
            final Table memTable = diskTable.select();

            filterAndVerifyResults(diskTable, memTable, "Status != `OK`");
        }
    }

    /**
     * A null-matching range filter must also preserve null rows. {@code X < 5} is encoded as {@code [NULL_INT, 5)} and
     * Deephaven orders null below every value, so it matches the null row, while statistics of {@code {min=10, max=10}}
     * carry no evidence that the row exists.
     * <p>
     * Unlike the inverted match above, this was already correct before the null guard, for a reason that has since gone
     * away: each range handler declined outright when either bound was the null sentinel. They no longer decline -- a
     * sentinel lower bound is now rewritten to the bottom of the domain and the interval test runs -- so the guard in
     * {@code pushdownRowGroupMetadata} is the only thing keeping the null row. This test pins the behaviour at the
     * level a user observes it, independent of which layer is responsible for it.
     */
    @Test
    public void nullRowsSurviveRangeFilterStatisticsPushdown() {
        final String destPath = Path.of(rootFile.getPath(), "rangeWithNullInt.parquet").toString();
        writeTable(newTable(intCol("X", 10, NULL_INT)), destPath);
        final Table diskTable = readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable, "X < 5");
        filterAndVerifyResults(diskTable, memTable, "X <= 5");
    }

    /**
     * The converse of the two tests above: filters that cannot match null are unaffected by the null guard and still
     * produce correct results against a row group that contains nulls. Note that this asserts results, not pruning --
     * the guard's cost, if it were ever over-applied, would show up as lost pruning rather than wrong rows.
     */
    @Test
    public void nullExcludingFiltersOverNullableColumn() {
        final String destPath = Path.of(rootFile.getPath(), "nullExcludingFilters.parquet").toString();
        writeTable(newTable(intCol("X", 10, NULL_INT)), destPath);
        final Table diskTable = readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable, "X > 5");
        filterAndVerifyResults(diskTable, memTable, "X == 10");
    }

    /**
     * A spec-conforming writer omits NaN when computing min/max, so a row group holding a NaN is indistinguishable from
     * one that does not. Deephaven orders NaN above every other float and an inverted match accepts it
     * ({@code NaN != 1.0} is true), so excluding such a row group on the strength of its statistics drops the NaN row.
     * <p>
     * Deephaven's own writer is immune: it writes NaN <i>into</i> min/max, which the read-side statistics builder then
     * rejects, disabling statistics pushdown for the column (see {@code MinMaxFromStatisticsTest.testStatisticsWithNaN}
     * and {@code TODO (DH-10771)}). An external writer is therefore required to reach this, which is why the fixture is
     * checked in rather than written by the test. It was produced once with pyarrow 25.0.1 (recorded in the file as
     * {@code parquet-cpp-arrow version 25.0.1}):
     *
     * <pre>
     * import pyarrow as pa, pyarrow.parquet as pq
     * table = pa.table({"F": pa.array([1.0, float("nan")], type=pa.float32())})
     * pq.write_table(table, "ReferenceParquetExternalNaNStats.parquet", version="2.6", compression="none")
     * # statistics read back as: has_min_max=True min=1.0 max=1.0 null_count=0
     * </pre>
     */
    @Test
    public void nanRowsSurviveInvertedMatchStatisticsPushdown() {
        final String path =
                ParquetTableFilterTest.class.getResource("/ReferenceParquetExternalNaNStats.parquet").getFile();
        final Table diskTable = readTable(path);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);
        assertEquals("fixture holds one NaN row", 1, memTable.where("isNaN(F)").size());

        // The NaN row matches, and the statistics {min=1.0, max=1.0} give no hint that it exists.
        filterAndVerifyResults(diskTable, memTable, "F != 1.0");
        filterAndVerifyResults(diskTable, memTable, "F not in 1.0, 3.0");

        // Shapes that NaN cannot match are unaffected. A regular match never matches NaN, and every range filter
        // Deephaven builds is bounded by MAX_FLOAT, which NaN sorts above.
        filterAndVerifyResults(diskTable, memTable, "F == 1.0");
        filterAndVerifyResults(diskTable, memTable, "F > 0.5");
        filterAndVerifyResults(diskTable, memTable, "F < 2.0");
    }

    /**
     * Parquet BINARY/STRING statistics are extremes under <b>unsigned-byte (UTF-8)</b> order, but Java
     * {@code String.compareTo} is <b>UTF-16 code-unit</b> order. The two disagree whenever a supplementary-plane
     * character is compared against one in U+E000..U+FFFF: UTF-8 puts {@code F0 ...} above {@code EF ...}, while UTF-16
     * puts the surrogates D800..DFFF below E000.
     * <p>
     * Here the row group is {@code {"\uD83D\uDE00", "\uFF41"}} (grinning face U+1F600, fullwidth a U+FF41). Parquet
     * records min=fullwidth-a, max=emoji; in Java order the emoji is the smaller of the two, so a "max >= value" test
     * against fullwidth-a fails for a value that is the row group's own minimum.
     */
    @Test
    public void supplementaryPlaneStringsSurviveStatisticsPushdown() {
        final String fullwidthA = "\uFF41";
        final String emoji = "\uD83D\uDE00";

        final String destPath = Path.of(rootFile.getPath(), "supplementaryPlaneStrings.parquet").toString();
        writeTable(newTable(stringCol("X", emoji, fullwidthA)), destPath);
        final Table diskTable = readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        filterAndVerifyResults(diskTable, memTable, "X = `" + fullwidthA + "`");
        filterAndVerifyResults(diskTable, memTable, "X = `" + emoji + "`");
        filterAndVerifyResults(diskTable, memTable, "X in `" + fullwidthA + "`, `zzz`");
        filterAndVerifyResults(diskTable, memTable, "X != `" + emoji + "`");

        // Range filters over the same data.
        filterAndVerifyResults(diskTable, memTable, "X >= `" + fullwidthA + "`");
        filterAndVerifyResults(diskTable, memTable, "X < `" + fullwidthA + "`");
    }

    /**
     * Every parsed comparison becomes a single-sided filter with a sentinel planted on the open end -- {@code X < 5} is
     * {@code [NULL_INT, 5)}, {@code X > 5} is {@code (5, MAX_INT]} -- and for floating point {@code gt}/{@code geq}
     * plant {@code NaN} as the upper bound. Handlers used to bail the moment they saw either, so the sentinel was never
     * read as the bound it already is, and pruning was lost for whole classes of filter.
     * <p>
     * The bail-out existed because such filters match null rows that statistics cannot see. That is now handled once,
     * centrally, by the null guard in {@code pushdownRowGroupMetadata}, so the handlers can read the bound.
     */
    @Test
    public void sentinelBoundedRangeFiltersStillPrune() {
        final String destPath = Path.of(rootFile.getPath(), "sentinelBoundedRanges").toString();
        final int tableSize = 100_000;
        final Table source = TableTools.emptyTable(tableSize).update(
                "val = (int) ii", "lval = (long) ii", "dval = (double) ii", "cval = (char) (ii % 60000)");
        writeTables(destPath, splitTable(source, 10, false), EMPTY);
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        // Correctness first: every one of these must agree with the in-memory oracle.
        for (final String expr : new String[] {
                "val < 10000", "val <= 10000", "val > 90000", "val >= 90000",
                "lval < 10000", "lval <= 10000", "lval > 90000",
                "dval < 10000.0", "dval <= 10000.0", "dval > 90000.0", "dval >= 90000.0"}) {
            filterAndVerifyResults(diskTable, memTable, expr);
        }

        // Then pruning: a selective filter must not scan the whole table. Row groups are 10k rows, so a filter
        // selecting the first or last tenth should touch far fewer than all 100k rows.
        assertPrunes("val < 10000", diskTable, tableSize);
        assertPrunes("val > 90000", diskTable, tableSize);
        assertPrunes("lval < 10000", diskTable, tableSize);
        assertPrunes("dval < 10000.0", diskTable, tableSize);
        assertPrunes("dval > 90000.0", diskTable, tableSize);
    }

    /**
     * An {@link Instant} column is served by a region that wraps the native long region, and that wrapper must still
     * expose its column location; otherwise a single-column filter on it never reaches the location's statistics and
     * scans every row group.
     */
    @Test
    public void instantFiltersPrune() {
        final String destPath = Path.of(rootFile.getPath(), "instantPruning").toString();
        final int tableSize = 100_000;
        final long baseNanos = 1_700_000_000_000_000_000L;
        final Table source = TableTools.emptyTable(tableSize).update(
                "tval = epochNanosToInstant(" + baseNanos + "L + ii * 1_000_000L)");
        writeTables(destPath, splitTable(source, 10, false), EMPTY);
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        final Function<Integer, String> instantAtRow =
                row -> "'" + DateTimeUtils.epochNanosToInstant(baseNanos + row * 1_000_000L) + "'";
        final String[] exprs = {
                "tval < " + instantAtRow.apply(10_000),
                "tval >= " + instantAtRow.apply(90_000),
                "tval == " + instantAtRow.apply(55_555),
                "tval in " + instantAtRow.apply(5) + ", " + instantAtRow.apply(99_990)};

        // Correctness first: every one of these must agree with the in-memory oracle.
        for (final String expr : exprs) {
            filterAndVerifyResults(diskTable, memTable, expr);
        }

        // Then pruning: each filter can only match rows in one or two of the ten files.
        for (final String expr : exprs) {
            assertPrunes(expr, diskTable, tableSize);
        }
    }

    /**
     * An inverted filter ({@link WhereFilterInvertedImpl}) pushes the filter inside the inversion down to the row group
     * metadata and the dictionaries, and agrees with the in-memory table, null rows included.
     */
    @Test
    public void invertedFiltersPushDown() {
        final String destPath = Path.of(rootFile.getPath(), "invertedPushdown").toString();
        final int tableSize = 100_000;
        final Table source = TableTools.emptyTable(tableSize).update(
                "I = (int) ii",
                "S = ii % 11 == 0 ? null : `v` + (ii % 5)");
        writeTables(destPath, splitTable(source, 10, false), EMPTY);
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        // Row group metadata prunes the nine files of rows at or above 10,000 for the plain filter, which proves those
        // rows match the inversion. The statistics only prune, so the first file's rows still need a scan (DH-19666).
        final WhereFilter notBelow = WhereFilterInvertedImpl.of(getExpression("I < 10000"));
        filterAndVerifyResults(diskTable, memTable, notBelow);
        assertInvertedPrunes(notBelow, diskTable, tableSize);

        // Dictionary, through the match filter: a null row does not match the values, so the inverted match keeps the
        // null row.
        final WhereFilter notV1 = WhereFilterInvertedImpl.of(getExpression("S in `v1`, `v3`"));
        filterAndVerifyResults(diskTable, memTable, notV1);
        assertInvertedPrunes(notV1, diskTable, tableSize);
        Assert.assertFalse(diskTable.where(notV1.copy()).where("isNull(S)").isEmpty());

        // Dictionary, through the chunk filter a pattern filter exposes: a null row does not match the pattern, so the
        // inverted pattern keeps the null row.
        final WhereFilter notPattern = WhereFilterInvertedImpl.of(WhereFilter.of(FilterPattern.of(
                ColumnName.of("S"), Pattern.compile("v1"), FilterPattern.Mode.MATCHES, false)));
        filterAndVerifyResults(diskTable, memTable, notPattern);
        assertInvertedPrunes(notPattern, diskTable, tableSize);
        Assert.assertFalse(diskTable.where(notPattern.copy()).where("isNull(S)").isEmpty());
    }

    /**
     * A where on {@code diskTable} with the inverted {@code filter} scans fewer than half of the rows.
     */
    private static void assertInvertedPrunes(final WhereFilter filter, final Table diskTable, final int tableSize) {
        final RowSetCapturingFilter capturing = new RowSetCapturingFilter(filter.copy());
        diskTable.where(capturing).coalesce();
        Assert.assertTrue(filter + " should be pushed down, but scanned " + capturing.numRowsProcessed()
                + " of " + tableSize + " rows",
                capturing.numRowsProcessed() < tableSize / 2);
    }

    private static void assertPrunes(final String expr, final Table diskTable, final int tableSize) {
        final RowSetCapturingFilter capturing = new RowSetCapturingFilter(getExpression(expr));
        diskTable.where(capturing).coalesce();
        Assert.assertTrue(expr + " should prune row groups, but scanned " + capturing.numRowsProcessed()
                + " of " + tableSize + " rows",
                capturing.numRowsProcessed() < tableSize / 2);
    }

    /**
     * The same sentinel story for object-typed columns. {@code X < v} on a String or date column arrives as a
     * single-sided filter with {@code isGreaterThan == false}, which the handlers used to decline outright because such
     * a filter matches null rows. The null guard in {@code pushdownRowGroupMetadata} accounts for those rows centrally
     * now, so the comparison is evaluated.
     * <p>
     * Dictionary pushdown is disabled here on purpose: it would answer these filters on its own and mask whether the
     * statistics path did anything.
     */
    @Test
    public void objectTypedLessThanFiltersPrune() {
        final String destPath = Path.of(rootFile.getPath(), "objectLessThan").toString();
        final int tableSize = 100_000;
        final Table source = TableTools.emptyTable(tableSize)
                .update("sval = `k` + String.format(`%06d`, ii)");
        writeTables(destPath, splitTable(source, 10, false), EMPTY);
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        final double savedThreshold = QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD;
        QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD = 0.0;
        try {
            filterAndVerifyResults(diskTable, memTable, "sval < `k010000`");
            filterAndVerifyResults(diskTable, memTable, "sval > `k090000`");

            assertPrunes("sval < `k010000`", diskTable, tableSize);
            assertPrunes("sval > `k090000`", diskTable, tableSize);
        } finally {
            QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD = savedThreshold;
        }
    }

    /**
     * {@code X == null} can now exclude a row group outright, where the handlers previously declined any match filter
     * with a null among its values. It is sound only where the statistics rule out both of Deephaven's null sources: a
     * Parquet null, which {@code min}/{@code max} never describe and {@code num_nulls} does, and -- for the primitive
     * types, whose null is a sentinel value -- a stored value equal to that sentinel. {@link #testForExtremes} covers
     * the second source, with a file that stores every sentinel as a real value.
     * <p>
     * Dictionary pushdown is disabled here on purpose: it would answer these filters on its own and mask whether the
     * statistics path did anything.
     */
    @Test
    public void isNullPrunesRowGroupsProvenFreeOfNulls() {
        final String destPath = Path.of(rootFile.getPath(), "isNullPruning").toString();
        final int tableSize = 100_000;
        // A single null row, in the sixth of ten row groups. The other nine hold no nulls at all.
        final Table source = TableTools.emptyTable(tableSize).update(
                "ival = ii == 55_000 ? null : (int) ii",
                "sval = ii == 55_000 ? null : `k` + String.format(`%06d`, ii)");
        writeTables(destPath, splitTable(source, 10, false), EMPTY);
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        final double savedThreshold = QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD;
        QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD = 0.0;
        try {
            // Correctness first: the null row must survive, and no other row may.
            filterAndVerifyResults(diskTable, memTable, "ival == null");
            filterAndVerifyResults(diskTable, memTable, "sval == null");
            filterAndVerifyResults(diskTable, memTable, "ival != null");
            filterAndVerifyResults(diskTable, memTable, "sval != null");
            filterAndVerifyResults(diskTable, memTable, "ival in 42, null");

            // Then pruning: only the row groups that can hold a match need to be read.
            assertPrunes("ival == null", diskTable, tableSize);
            assertPrunes("sval == null", diskTable, tableSize);
            assertPrunes("ival in 42, null", diskTable, tableSize);
        } finally {
            QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD = savedThreshold;
        }
    }

    @Test
    public void filterArrayColumnsTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_filterArrayColumnsTest.parquet").toString();
        final int tableSize = 1_000_000;

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "array_col = ii%2 == 0 ? null : new long[] {ii + 1}");

        writeTable(largeTable, destPath);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        filterAndVerifyResults(diskTable, memTable, "array_col == null");
        filterAndVerifyResults(diskTable, memTable, "array_col != null");
        filterAndVerifyResults(diskTable, memTable, "array_col != null && array_col[0] > 1");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "array_col != null && array_col[0] < 1");
    }

    /**
     * <pre>
     * import pyarrow as pa
     * import pyarrow.parquet as pq
     *
     * schema = pa.schema([
     *     pa.field("Foo",
     *              pa.struct([pa.field("Field1", pa.int32(), nullable=False),
     *                         pa.field("Field2", pa.int32(), nullable=False)])),
     *     pa.field("Bar",
     *              pa.struct([pa.field("Field1", pa.int32(), nullable=False),
     *                         pa.field("Field2", pa.int32(), nullable=False)])),
     *     pa.field("Baz",   pa.int32()),
     *     pa.field("Longs", pa.list_(pa.int64()))
     * ])
     *
     * N = 10
     * table = pa.Table.from_pydict(
     *     {
     *         "Foo":   [{"Field1": i,      "Field2": -i}      for i in range(N)],
     *         "Bar":   [{"Field1": i * 10, "Field2": -i * 10} for i in range(N)],
     *         "Baz":   list(range(N)),
     *         "Longs": [[i * 1_000 + j for j in range(3)]     for i in range(N)],
     *     },
     *     schema=schema,
     * )
     *
     * pq.write_table(table, "NestedStruct3.parquet")
     * </pre>
     */
    @Test
    public void nestedStructsFilterTest() {
        // If we use an explicit definition, we can skip over struct columns and just read the Baz column.
        final ParquetInstructions instructions = ParquetInstructions.builder()
                .setTableDefinition(TableDefinition.of(
                        ColumnDefinition.ofInt("Baz"),
                        ColumnDefinition.of("Longs", io.deephaven.qst.type.Type.longType().arrayType())))
                .build();
        nestedStructsFilterImpl(instructions);
    }

    /**
     * @see #nestedStructsFilterTest
     */
    @Test
    public void nestedStructsFilterWithResolverTest() {
        final ParquetInstructions instructions = ParquetInstructions.builder()
                .setTableDefinition(TableDefinition.of(
                        ColumnDefinition.ofInt("Baz"),
                        ColumnDefinition.of("Longs", io.deephaven.qst.type.Type.longType().arrayType())))
                .setColumnResolverFactory((tk, tlk) -> ParquetColumnResolverMap.builder()
                        .putMap("Baz", List.of("Baz"))
                        .putMap("Longs", List.of("Longs", "list", "element"))
                        .build())
                .build();
        nestedStructsFilterImpl(instructions);
    }

    private static void nestedStructsFilterImpl(@NotNull final ParquetInstructions readInstructions) {
        final String path = ParquetTableFilterTest.class.getResource("/NestedStruct3.parquet").getFile();
        final Table diskTable = ParquetTools.readTable(path, readInstructions);
        final Table memTable = diskTable.select();
        assertTableEquals(diskTable, memTable);

        filterAndVerifyResults(diskTable, memTable, "Baz != null");
        filterAndVerifyResults(diskTable, memTable, "Baz < 5");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Baz == null");

        filterAndVerifyResults(diskTable, memTable, "Longs != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Longs == null");
    }

    @Test
    public void unsupportedColumnTypesPushdownTest() {
        final String dest = Path.of(rootFile.getPath(), "unsupportedColumnTypesPushdown.parquet").toString();

        // Array column
        {
            final Table source = TableTools.emptyTable(1_000).update(
                    "ArrayCol = ii % 2 == 0 ? null : new long[] {ii + 1}");
            assertUnsupportedPushdown(source, "ArrayCol != null", dest, EMPTY);
        }

        // StringSet column
        {
            ExecutionContext.getContext().getQueryLibrary().importClass(ArrayStringSet.class);
            ExecutionContext.getContext().getQueryLibrary().importClass(StringSet.class);
            final Table source = TableTools.emptyTable(1_000).update(
                    "StringSetCol = (StringSet) new ArrayStringSet(\"Hello\")");
            assertUnsupportedPushdown(source, "StringSetCol != null", dest, EMPTY);
        }

        // Custom codec
        {
            final Table source = TableTools.newTable(
                    new ColumnHolder<>("Decimals", BigDecimal.class, null, false,
                            BigDecimal.valueOf(123_423_367_532L), null, BigDecimal.valueOf(422_123_132_234L)));
            final ParquetInstructions writeInstructions = ParquetInstructions.builder()
                    .addColumnCodec("Decimals",
                            "io.deephaven.util.codec.BigDecimalCodec",
                            "20,1,allowrounding")
                    .build();
            assertUnsupportedPushdown(source, "Decimals != null", dest, writeInstructions);
        }
    }

    private static void assertUnsupportedPushdown(
            final Table source,
            final String filterExpr,
            final String destPath,
            final ParquetInstructions writeInstructions) {
        // Cycle to disk to get the proper column sources
        writeTable(source, destPath, writeInstructions);
        final Table disk_table = ParquetTools.readTable(destPath);

        final WhereFilter filter = getExpression(filterExpr);
        filter.init(disk_table.getDefinition());
        Assert.assertEquals("Expected a single column in the filter: " + filterExpr, 1, filter.getColumns().size());

        final AbstractColumnSource<?> diskColumnSource =
                (AbstractColumnSource<?>) disk_table.getColumnSource(filter.getColumns().get(0));

        final PushdownFilterContext context =
                diskColumnSource.makePushdownFilterContext(filter, List.of(diskColumnSource));

        final CompletableFuture<Long> costFuture = new CompletableFuture<>();
        diskColumnSource.estimatePushdownFilterCost(
                filter,
                source.getRowSet(),
                false,
                context,
                new ImmediateJobScheduler(),
                costFuture::complete,
                costFuture::completeExceptionally);
        Assert.assertTrue(costFuture.isDone());
        Assert.assertEquals(PushdownResult.UNSUPPORTED_ACTION_COST, (long) costFuture.join());
    }

    /**
     * <pre>
     * import pandas as pd
     * import numpy as np
     * import pyarrow as pa
     * import pyarrow.parquet as pq
     *
     * float_max = np.float32(float.fromhex('0x1.fffffep+127'))  # DH NULL_FLOAT
     * double_max = float.fromhex('0x1.fffffffffffffp+1023') # DH NULL_DOUBLE
     *
     * byte_vals  = np.array([-128, -42, -1, 0, 1, 42, 127],  dtype=np.int8)
     * short_vals = np.array([-32768, -12345, -1, 0, 1, 12345, 32767], dtype=np.int16)
     * char_vals  = np.array([0, 10000, 30000, 40000, 50000, 60000, 65535], dtype=np.uint16)
     * int_vals   = np.array([-2147483648, -123456, -1, 0, 1, 123456, 2147483647], dtype=np.int32)
     * long_vals  = np.array([-9223372036854775808, -1234567890123456789, -1, 0, 1, 1234567890123456789,  9223372036854775807], dtype=np.int64)
     * float_vals  = np.array([-float_max, -1.2345e5, -1.0, 0.0, 1.0, 1.2345e5, float_max], dtype=np.float32)
     * double_vals = np.array([-double_max, -1.23456789012345e12, -1.0, 0.0, 1.0, 1.23456789012345e12, double_max], dtype=np.float64)
     *
     * df = pd.DataFrame({
     *     "Bytes"  : byte_vals,
     *     "Shorts" : short_vals,
     *     "Chars"  : char_vals,
     *     "Ints"   : int_vals,
     *     "Longs"  : long_vals,
     *     "Floats" : float_vals,
     *     "Doubles": double_vals
     * })
     *
     * table = pa.Table.from_pandas(df)
     * pq.write_table(table, "ReferenceExtremeValues.parquet")
     * </pre>
     */
    @Test
    public void testForExtremes() {
        final String path = ParquetTableFilterTest.class.getResource("/ReferenceExtremeValues.parquet").getFile();
        final Table diskTable = readTable(path);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Bytes == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Bytes != null");

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Shorts == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Shorts != null");

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Chars == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Chars != null");

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Ints == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Ints != null");

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Longs == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Longs != null");

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Floats == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Floats != null");

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Doubles == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Doubles != null");
    }

    @Test
    public void testInt96Timestamps() {
        // Int96 timestamps do not have column-order as TYPE_DEFINED, so we cannot use the statistics to filter
        final String path = ParquetTableFilterTest.class.getResource("/ReferenceInt96Timestamps.parquet").getFile();
        {
            final ParquetMetadata metadata = new ParquetTableLocationKey(
                    new File(path).toURI(), 0, null, ParquetInstructions.EMPTY).getMetadata();
            final MessageType schema = metadata.getFileMetaData().getSchema();
            final Type type = schema.getType("event_time");
            assertTrue(type.isPrimitive());
            assertEquals(ColumnOrder.undefined(), type.asPrimitiveType().columnOrder());
        }
        final Table diskTable = ParquetTools.readTable(path);
        final Table memTable = diskTable.select();
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "event_time == null");
        filterAndVerifyResults(diskTable, memTable, "event_time != null");
        filterAndVerifyResults(diskTable, memTable, "event_time <= java.time.Instant.parse(\"2025-01-01T00:00:00Z\")");
    }

    /**
     * <pre>
     * import pyarrow as pa
     * import pyarrow.parquet as pq
     * import numpy as np
     *
     * floats   = pa.array([1.23, np.nan, -4.56],  type=pa.float32())
     * doubles  = pa.array([1.23, np.nan, -4.56],  type=pa.float64())
     * table = pa.Table.from_arrays(
     *     [floats, doubles],
     *     names=["Floats", "Doubles"]
     * )
     * pq.write_table(table, "example.parquet")
     * </pre>
     */
    @Test
    public void testFilteringNaN() {
        // Read the reference parquet file with NaN values generated using PyArrow.
        final String path = ParquetTableFilterTest.class.getResource("/ReferenceFloatingPointNan.parquet").getFile();

        // Pyarrow's parquet writing code does (/did) not write NaN values to statistics
        {
            final Statistics<?> floatStats = getColumnStatistics(new File(path), "Floats");
            assertTrue(floatStats.hasNonNullValue());
            assertFalse(floatStats.isNanCountSet());
            assertEquals(-4.56f, floatStats.genericGetMin());
            assertEquals(1.23f, floatStats.genericGetMax());
        }
        {
            final Statistics<?> doubleStats = getColumnStatistics(new File(path), "Doubles");
            assertTrue(doubleStats.hasNonNullValue());
            assertFalse(doubleStats.isNanCountSet());
            assertEquals(-4.56, doubleStats.genericGetMin());
            assertEquals(1.23, doubleStats.genericGetMax());
        }

        testFilteringNanImpl(ParquetTools.readTable(path));

        // Write a new parquet file with NaN values using DH and test the filtering.
        final String dest = Path.of(rootFile.getPath(), "filteringNan.parquet").toString();
        final Table source = newTable(
                floatCol("Floats", 1.23f, Float.NaN, -4.56f),
                doubleCol("Doubles", 1.23, Double.NaN, -4.56));
        writeTable(source, dest);

        // Deephaven's parquet writing code writes NaN values to statistics
        {
            final Statistics<?> floatStats = getColumnStatistics(new File(dest), "Floats");
            assertTrue(floatStats.hasNonNullValue());
            assertTrue(floatStats.isNanCountSet());
            assertEquals(1, floatStats.getNanCount());
            assertEquals(-4.56f, floatStats.genericGetMin());
            assertEquals(1.23f, floatStats.genericGetMax());
        }
        {
            final Statistics<?> doubleStats = getColumnStatistics(new File(dest), "Doubles");
            assertTrue(doubleStats.hasNonNullValue());
            assertTrue(doubleStats.isNanCountSet());
            assertEquals(1, doubleStats.getNanCount());
            assertEquals(-4.56, doubleStats.genericGetMin());
            assertEquals(1.23, doubleStats.genericGetMax());
        }

        testFilteringNanImpl(readTable(dest));
    }

    /**
     * A sorted region answers a match filter with a binary search whose equality holds NaN equal to itself, while
     * {@code ==} and {@code !=} follow IEEE 754, where NaN equals nothing at all. A NaN among the search values of such
     * a filter can therefore never match a row, so {@link MatchFilter} drops it, and a filter left with no values is
     * answered as the empty set -- or, inverted, the whole selection -- without a search. An {@code in} filter opts
     * into NaN matching itself, which is what the search already does, so it keeps its NaN and is answered by the
     * search.
     *
     * <p>
     * Every file here is written sorted and tagged, so the filters reach the per-region sorted action rather than the
     * table-level one; the oracle is the same query with sorted pushdown switched off.
     */
    @Test
    public void sortedFlatPartitionsNaNTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_sortedFlatPartitionsNaN").toString();
        final int tableSize = 100_000;

        // Deephaven ordering puts nulls first, then +Inf, then NaN, so a sorted file carries all three at its edges.
        final Table sorted = TableTools.emptyTable(tableSize)
                .update("sorted_double = ii % 997 == 0 ? NULL_DOUBLE : (ii % 991 == 0 ? Double.NaN"
                        + " : (ii % 983 == 0 ? Double.POSITIVE_INFINITY : (double) ii))")
                .sort("sorted_double");
        writeSortedPartitions(destPath, sorted, "sorted_double");

        // IEEE 754: nothing equals NaN, and NaN differs from itself.
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double == NaN");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double != NaN");
        // "in" opts into NaN matching itself, which the binary search can answer.
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double in NaN");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double not in NaN");
        // Ordinary comparisons keep their pushdown and must be unaffected.
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double == 500.0");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double != 500.0");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double == null");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double != null");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_double >= 500.0");
    }

    /**
     * Asserts that the table at {@code destPath} answers {@code filters} identically with sorted-column pushdown
     * enabled and disabled. The table is re-read for each side so that neither result is served from the other's
     * memoized {@code where}.
     */
    private static void verifyAgainstDisabledSortedPushdown(final String destPath, final String... filters) {
        final Table expected;
        final boolean originalSetting = QueryTable.DISABLE_WHERE_PUSHDOWN_SORTED_COLUMN_LOCATION;
        QueryTable.DISABLE_WHERE_PUSHDOWN_SORTED_COLUMN_LOCATION = true;
        try {
            expected = ParquetTools.readTable(destPath).where(filters).coalesce();
        } finally {
            QueryTable.DISABLE_WHERE_PUSHDOWN_SORTED_COLUMN_LOCATION = originalSetting;
        }
        assertTableEquals(expected, ParquetTools.readTable(destPath).where(filters).coalesce());
    }

    /**
     * Asserts that the table at {@code destPath} answers {@code filter} identically with sorted-column pushdown enabled
     * and disabled.
     */
    private static void verifyAgainstDisabledSortedPushdown(final String destPath, final WhereFilter filter) {
        final Table expected;
        final boolean originalSetting = QueryTable.DISABLE_WHERE_PUSHDOWN_SORTED_COLUMN_LOCATION;
        QueryTable.DISABLE_WHERE_PUSHDOWN_SORTED_COLUMN_LOCATION = true;
        try {
            expected = ParquetTools.readTable(destPath).where(filter.copy()).coalesce();
        } finally {
            QueryTable.DISABLE_WHERE_PUSHDOWN_SORTED_COLUMN_LOCATION = originalSetting;
        }
        assertTableEquals(expected, ParquetTools.readTable(destPath).where(filter.copy()).coalesce());
    }

    /** Splits {@code sorted} into flat partitions, tags each as sorted by {@code columnName}, and writes them. */
    private void writeSortedPartitions(
            final String destPath, final Table sorted, final String columnName) {
        final Table[] partitions = splitTable(sorted, 7, false);
        for (int ii = 0; ii < partitions.length; ii++) {
            partitions[ii] = SortedColumnsAttribute.withOrderForColumn(
                    partitions[ii], columnName, SortingOrder.Ascending);
        }
        writeTables(destPath, partitions, EMPTY);
    }

    /**
     * Deephaven ordering sorts NaN above positive infinity, so a sorted region's range search cannot treat an inclusive
     * {@code +Inf} upper bound as unbounded -- it has to locate and exclude the trailing NaN block. An inclusive NaN
     * upper bound is the genuinely unbounded case, where the upper-bound search can be skipped. Neither shape is
     * produced by {@code geq()}, whose NaN upper bound is exclusive, so both are built directly. The oracle is the same
     * filter with sorted pushdown switched off.
     */
    @Test
    public void sortedFlatPartitionsInfiniteBoundsTest() {
        final int tableSize = 100_000;

        final String doublePath =
                Path.of(rootFile.getPath(), "ParquetTest_sortedFlatPartitionsInfiniteBoundsDouble").toString();
        writeSortedPartitions(doublePath, TableTools.emptyTable(tableSize)
                .update("sorted_double = ii % 997 == 0 ? NULL_DOUBLE : (ii % 991 == 0 ? Double.NaN"
                        + " : (ii % 983 == 0 ? Double.POSITIVE_INFINITY : (double) ii))")
                .sort("sorted_double"), "sorted_double");

        verifyAgainstDisabledSortedPushdown(doublePath,
                new DoubleRangeFilter("sorted_double", 500.0, Double.POSITIVE_INFINITY, true, true));
        verifyAgainstDisabledSortedPushdown(doublePath,
                new DoubleRangeFilter("sorted_double", 500.0, Double.NaN, true, true));
        verifyAgainstDisabledSortedPushdown(doublePath, DoubleRangeFilter.geq("sorted_double", 500.0));

        final String floatPath =
                Path.of(rootFile.getPath(), "ParquetTest_sortedFlatPartitionsInfiniteBoundsFloat").toString();
        writeSortedPartitions(floatPath, TableTools.emptyTable(tableSize)
                .update("sorted_float = ii % 997 == 0 ? NULL_FLOAT : (ii % 991 == 0 ? Float.NaN"
                        + " : (ii % 983 == 0 ? Float.POSITIVE_INFINITY : (float) ii))")
                .sort("sorted_float"), "sorted_float");

        verifyAgainstDisabledSortedPushdown(floatPath,
                new FloatRangeFilter("sorted_float", 500.0f, Float.POSITIVE_INFINITY, true, true));
        verifyAgainstDisabledSortedPushdown(floatPath,
                new FloatRangeFilter("sorted_float", 500.0f, Float.NaN, true, true));
        verifyAgainstDisabledSortedPushdown(floatPath, FloatRangeFilter.geq("sorted_float", 500.0f));
    }

    /**
     * The sorted region tests otherwise reach only the floating-point and {@link BigDecimal} kernels, leaving the five
     * integral region kernels with no sorted range coverage at all. Each is exercised here with a two-sided range --
     * both bounds carried by one filter, which is the shape that reaches {@code binarySearchMinMax} rather than one of
     * the single-ended shortcuts -- over all four inclusivity combinations, with the two shortcuts alongside for
     * contrast.
     *
     * <p>
     * No query string produces a two-sided filter, since {@code WhereFilterFactory} builds one operator and one value
     * per {@code RangeFilter}, so these are constructed directly. Runs of ten equal values put the bounds inside a run
     * rather than on a clean boundary, and nulls sit at the sorted edge so a range has to exclude them. The oracle is
     * the same filter with sorted pushdown switched off.
     */
    @Test
    public void sortedFlatPartitionsIntegralRangeTest() {
        final int tableSize = 100_000;

        final String charPath = Path.of(rootFile.getPath(),
                "ParquetTest_sortedFlatPartitionsIntegralRangeChar").toString();
        writeSortedPartitions(charPath, TableTools.emptyTable(tableSize)
                .update("sorted_char = ii % 997 == 0 ? NULL_CHAR : (char) (ii / 10)")
                .sort("sorted_char"), "sorted_char");
        for (final boolean lower : new boolean[] {false, true}) {
            for (final boolean upper : new boolean[] {false, true}) {
                verifyAgainstDisabledSortedPushdown(charPath,
                        new CharRangeFilter("sorted_char", (char) 200, (char) 800, lower, upper));
            }
        }
        verifyAgainstDisabledSortedPushdown(charPath, CharRangeFilter.geq("sorted_char", (char) 200));
        verifyAgainstDisabledSortedPushdown(charPath, CharRangeFilter.leq("sorted_char", (char) 800));

        final String bytePath = Path.of(rootFile.getPath(),
                "ParquetTest_sortedFlatPartitionsIntegralRangeByte").toString();
        writeSortedPartitions(bytePath, TableTools.emptyTable(tableSize)
                .update("sorted_byte = ii % 997 == 0 ? NULL_BYTE : (byte) (ii % 100)")
                .sort("sorted_byte"), "sorted_byte");
        for (final boolean lower : new boolean[] {false, true}) {
            for (final boolean upper : new boolean[] {false, true}) {
                verifyAgainstDisabledSortedPushdown(bytePath,
                        new ByteRangeFilter("sorted_byte", (byte) 20, (byte) 80, lower, upper));
            }
        }
        verifyAgainstDisabledSortedPushdown(bytePath, ByteRangeFilter.geq("sorted_byte", (byte) 20));
        verifyAgainstDisabledSortedPushdown(bytePath, ByteRangeFilter.leq("sorted_byte", (byte) 80));

        final String shortPath = Path.of(rootFile.getPath(),
                "ParquetTest_sortedFlatPartitionsIntegralRangeShort").toString();
        writeSortedPartitions(shortPath, TableTools.emptyTable(tableSize)
                .update("sorted_short = ii % 997 == 0 ? NULL_SHORT : (short) (ii / 10)")
                .sort("sorted_short"), "sorted_short");
        for (final boolean lower : new boolean[] {false, true}) {
            for (final boolean upper : new boolean[] {false, true}) {
                verifyAgainstDisabledSortedPushdown(shortPath,
                        new ShortRangeFilter("sorted_short", (short) 200, (short) 800, lower, upper));
            }
        }
        verifyAgainstDisabledSortedPushdown(shortPath, ShortRangeFilter.geq("sorted_short", (short) 200));
        verifyAgainstDisabledSortedPushdown(shortPath, ShortRangeFilter.leq("sorted_short", (short) 800));

        final String intPath = Path.of(rootFile.getPath(),
                "ParquetTest_sortedFlatPartitionsIntegralRangeInt").toString();
        writeSortedPartitions(intPath, TableTools.emptyTable(tableSize)
                .update("sorted_int = ii % 997 == 0 ? NULL_INT : (int) (ii / 10)")
                .sort("sorted_int"), "sorted_int");
        for (final boolean lower : new boolean[] {false, true}) {
            for (final boolean upper : new boolean[] {false, true}) {
                verifyAgainstDisabledSortedPushdown(intPath,
                        new IntRangeFilter("sorted_int", 200, 800, lower, upper));
            }
        }
        verifyAgainstDisabledSortedPushdown(intPath, IntRangeFilter.geq("sorted_int", 200));
        verifyAgainstDisabledSortedPushdown(intPath, IntRangeFilter.leq("sorted_int", 800));

        final String longPath = Path.of(rootFile.getPath(),
                "ParquetTest_sortedFlatPartitionsIntegralRangeLong").toString();
        writeSortedPartitions(longPath, TableTools.emptyTable(tableSize)
                .update("sorted_long = ii % 997 == 0 ? NULL_LONG : (long) (ii / 10)")
                .sort("sorted_long"), "sorted_long");
        for (final boolean lower : new boolean[] {false, true}) {
            for (final boolean upper : new boolean[] {false, true}) {
                verifyAgainstDisabledSortedPushdown(longPath,
                        new LongRangeFilter("sorted_long", 200L, 800L, lower, upper));
            }
        }
        verifyAgainstDisabledSortedPushdown(longPath, LongRangeFilter.geq("sorted_long", 200L));
        verifyAgainstDisabledSortedPushdown(longPath, LongRangeFilter.leq("sorted_long", 800L));
    }

    /**
     * A {@link BigDecimal} column orders inconsistently with equals -- {@code 500} and {@code 500.00} compare equal
     * while {@code equals} separates them -- but its match filter matches by ordering, as the query language's
     * {@code ==} does, so {@code ObjectRegionBinarySearchKernel.binsearchMatchFilter} answers its match filters with
     * {@code binarySearchMatchWithConsistentEquality}, which lets ordering alone decide a match, rather than with
     * {@code binarySearchMatchWithGeneralEquality}, which tests each row that compares equal for equality. This
     * exercises that choice through the Parquet region, which is its only production caller.
     *
     * <p>
     * What this cannot pin down is the choice the dispatch makes: Parquet's DECIMAL logical type stores a single scale
     * for a whole column, so every value read back carries that one scale and an ordering-equal run is always an equal
     * run, which both searches answer alike. A run that separates them has to be built directly against a region, as
     * {@code ObjectRegionBinarySearchKernelBigDecimalTest} does. What is checked here is that a sorted BigDecimal
     * column filters correctly end to end, including for a search value whose scale no stored value shares.
     */
    @Test
    public void sortedFlatPartitionsBigDecimalTest() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_sortedFlatPartitionsBigDecimal").toString();
        final int tableSize = 100_000;

        // Runs of ten equal values, so a match has to claim a whole run, plus nulls at the sorted edge.
        final Table sorted = TableTools.emptyTable(tableSize)
                .update("sorted_bd = ii % 997 == 0 ? (java.math.BigDecimal) null"
                        + " : java.math.BigDecimal.valueOf((long) (ii / 10))")
                .sort("sorted_bd");
        writeSortedPartitions(destPath, sorted, "sorted_bd");

        final QueryScope queryScope = ExecutionContext.getContext().getQueryScope();
        // Written at scale 0, so this value is equal to the rows of its run.
        queryScope.putParam("sortedBd500", new BigDecimal("500"));
        // Ordering-equal to that same run, at another scale; a BigDecimal match is decided by ordering, as the query
        // language's == decides it, so this value matches the run too.
        queryScope.putParam("sortedBd500Scaled", new BigDecimal("500.00"));
        // Ordering-equal to no run at all.
        queryScope.putParam("sortedBdAbsent", new BigDecimal("500.5"));

        // Stated outright, so the oracle comparisons below cannot pass by both sides being wrong alike: the run is
        // ten rows, and the ordering-equal value at another scale matches all of them.
        assertEquals(10, ParquetTools.readTable(destPath).where("sorted_bd == sortedBd500").size());
        assertEquals(10, ParquetTools.readTable(destPath).where("sorted_bd == sortedBd500Scaled").size());

        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd == sortedBd500");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd != sortedBd500");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd == sortedBd500Scaled");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd != sortedBd500Scaled");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd == sortedBdAbsent");
        // Several search values sharing one ordering-equal run, so the run answers for all of them at once.
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd in sortedBd500, sortedBd500Scaled");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd not in sortedBd500, sortedBd500Scaled");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd in sortedBd500Scaled, sortedBdAbsent");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd == null");
        verifyAgainstDisabledSortedPushdown(destPath, "sorted_bd != null");
    }

    @Test
    public void testEmptyMatchFilter() {
        final Table source = newTable(
                stringCol("strings", "a", "b", "c"),
                intCol("ints", 1, 2, 3));
        final String dest = Path.of(rootFile.getPath(), "testEmptyMatchFilter.parquet").toString();
        writeTable(source, dest);
        final Table diskTable = ParquetTools.readTable(dest);
        final Table memTable = diskTable.select();

        // Empty match filter should return no rows
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.REGULAR, "ints"));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.REGULAR, "strings"));

        // Inverted empty match filter should return all rows
        filterAndVerifyResults(diskTable, memTable,
                new MatchFilter(MatchOptions.INVERTED, "ints"));
        filterAndVerifyResults(diskTable, memTable,
                new MatchFilter(MatchOptions.INVERTED, "strings"));
    }

    @Test
    public void testInstantMatchFilter() {
        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);
        final Table source = TableTools.emptyTable(100).update("Timestamp = baseTime");

        final String dest = Path.of(rootFile.getPath(), "ParquetTest_InstantMatchFilter.parquet").toString();
        writeTable(source, dest);
        final Table diskTable = ParquetTools.readTable(dest);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable,
                new MatchFilter(MatchOptions.REGULAR, "Timestamp", baseTime));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.INVERTED, "Timestamp", baseTime));
    }

    @Test
    public void testFilteringFloatInfinity() {
        final Table source = newTable(
                floatCol("floats", Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, 1.0f, -1.0f));
        final String dest = Path.of(rootFile.getPath(), "testFilteringFloatInfinity.parquet").toString();
        writeTable(source, dest);
        {
            final Statistics<?> floatStats = getColumnStatistics(new File(dest), "floats");
            assertEquals(Float.NEGATIVE_INFINITY, floatStats.genericGetMin());
            assertEquals(Float.POSITIVE_INFINITY, floatStats.genericGetMax());
        }

        final Table diskTable = ParquetTools.readTable(dest);
        final Table memTable = diskTable.select();
        assertTableEquals(diskTable, memTable);

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "floats != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "floats == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "floats > 0");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "floats <= 0");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new FloatRangeFilter("floats", Float.NEGATIVE_INFINITY, 5.0f));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new FloatRangeFilter("floats", Float.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new FloatRangeFilter("floats", -2.0f, Float.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new FloatRangeFilter("floats", Float.POSITIVE_INFINITY, Float.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.INVERTED, "floats", Float.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.INVERTED, "floats", Float.NEGATIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.REGULAR, "floats", Float.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.REGULAR, "floats", Float.NEGATIVE_INFINITY));
    }

    @Test
    public void testFilteringDoubleInfinity() {
        final Table source = newTable(
                doubleCol("doubles", Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 1.0f, -1.0f));
        final String dest = Path.of(rootFile.getPath(), "testFilteringDoubleInfinity.parquet").toString();
        writeTable(source, dest);
        {
            final Statistics<?> doubleStats = getColumnStatistics(new File(dest), "doubles");
            assertEquals(Double.NEGATIVE_INFINITY, doubleStats.genericGetMin());
            assertEquals(Double.POSITIVE_INFINITY, doubleStats.genericGetMax());
        }
        final Table diskTable = ParquetTools.readTable(dest);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "doubles != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "doubles == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "doubles > 0");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "doubles <= 0");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new DoubleRangeFilter("doubles", Double.NEGATIVE_INFINITY, 5.0));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new DoubleRangeFilter("doubles", Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new DoubleRangeFilter("doubles", -2.0, Double.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new DoubleRangeFilter("doubles", Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.INVERTED, "doubles", Double.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.INVERTED, "doubles", Double.NEGATIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.REGULAR, "doubles", Double.POSITIVE_INFINITY));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                new MatchFilter(MatchOptions.REGULAR, "doubles", Double.NEGATIVE_INFINITY));
    }

    /**
     * Helper method to get the column statistics for the specified column name.
     */
    private static Statistics<?> getColumnStatistics(final File dest, final String columnName) {
        final ParquetMetadata metadata = new ParquetTableLocationKey(
                dest.toURI(), 0, null, ParquetInstructions.EMPTY).getMetadata();
        final MessageType schema = metadata.getFileMetaData().getSchema();
        final int colIdx = schema.getFieldIndex(columnName);
        final ColumnChunkMetaData columnChunkMetaData = metadata.getBlocks().get(0).getColumns().get(colIdx);
        return columnChunkMetaData.getStatistics();
    }

    private static void testFilteringNanImpl(final Table diskTable) {
        final Table memTable = diskTable.select();
        assertTableEquals(diskTable, memTable);

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Floats != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Floats == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Floats > 1");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Floats <= 1");

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Doubles != null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Doubles == null");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Doubles > 1");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "Doubles <= 1");
    }

    @Test
    public void testFilteringVirtualRowVariables() {
        final BiFunction<Long, Long, Boolean> function = (i, j) -> i > j;
        QueryScope.addParam("testFunction", function);

        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_virtualRowVariables") + ".parquet";
        final int tableSize = 100_000;

        final Table largeTable = TableTools.emptyTable(tableSize).update("val = ii % 50000");

        ParquetTools.writeTable(largeTable, destPath);

        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        assertTableEquals(diskTable, memTable);

        filterAndVerifyResults(diskTable, memTable, "(boolean)testFunction.apply(ii, val)");
    }

    @Test
    public void testMergedTableWithParquet() {
        final String destPath = Path.of(rootFile.getPath(), "ParquetTest_testMergedTableWithParquet").toString();
        final int tableSize = 100_000;

        final Instant baseTime = parseInstant("2023-01-01T00:00:00 NY");
        QueryScope.addParam("baseTime", baseTime);

        final Table largeTable = TableTools.emptyTable(tableSize).update(
                "Timestamp = baseTime + i * 1_000_000_000L",
                "sequential_val = ii % 117 == 0 ? null : ii", // with nulls
                "symbol = ii % 119 == 0 ? null : String.format(`s%03d`, randomInt(0,1_000))");

        final int partitionCount = 5;
        final Table[] randomPartitions = splitTable(largeTable, partitionCount, true);
        writeTables(destPath, randomPartitions, EMPTY);

        final Table diskTable = ParquetTools.readTable(destPath);

        // Create another in-memory table to merge with the parquet table.
        final Instant baseTime2 = parseInstant("2015-01-02T00:00:00 NY");
        QueryScope.addParam("baseTime2", baseTime2);

        final Table largeTable2 = TableTools.emptyTable(tableSize).update(
                "Timestamp = baseTime2 + i * 1_000_000_000L",
                "sequential_val = ii % 117 == 0 ? null : ii", // with nulls
                "symbol = ii % 119 == 0 ? null : String.format(`s%03d`, randomInt(0,1_000))");

        final Instant baseTime3 = parseInstant("2015-01-03T00:00:00 NY");
        QueryScope.addParam("baseTime3", baseTime3);
        final Table largeTable3 = TableTools.emptyTable(tableSize).update(
                "Timestamp = baseTime3 + i * 1_000_000_000L",
                "sequential_val = 999999L", // with nulls
                "symbol = `sZZZZ`");

        Table mergedTable = TableTools.merge(diskTable, largeTable2, largeTable3);
        Table memTable = mergedTable.select();

        assertTableEquals(mergedTable, memTable);

        // Timestamp range and match filters
        filterAndVerifyResults(mergedTable, memTable, "Timestamp < '2023-01-01T01:00:00 NY'");
        filterAndVerifyResults(mergedTable, memTable, "Timestamp > '2023-01-01T01:00:00 NY'");
        filterAndVerifyResults(mergedTable, memTable, "Timestamp = '2023-01-01T01:00:00 NY'");

        // string range and match filters
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol = null");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol != null");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol = `1000`");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol < `1000`");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol = `5000`");

        // long range and match filters
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val = null");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val != null");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val <= 500");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val <= 5000", "sequential_val > 3000");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val = 500");

        // Reverse the table order and run the filters again
        mergedTable = TableTools.merge(largeTable3, largeTable2, diskTable);
        memTable = mergedTable.select();

        assertTableEquals(mergedTable, memTable);

        // Timestamp range and match filters
        filterAndVerifyResults(mergedTable, memTable, "Timestamp < '2023-01-01T01:00:00 NY'");
        filterAndVerifyResults(mergedTable, memTable, "Timestamp > '2023-01-01T01:00:00 NY'");
        filterAndVerifyResults(mergedTable, memTable, "Timestamp = '2023-01-01T01:00:00 NY'");

        // string range and match filters
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol = null");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol != null");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol = `1000`");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol < `1000`");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "symbol = `5000`");

        // long range and match filters
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val = null");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val != null");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val <= 500");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val <= 5000", "sequential_val > 3000");
        filterAndVerifyResultsAllowEmpty(mergedTable, memTable, "sequential_val = 500");
    }

    @Test
    public void dictionaryWithNoStatisticsPartitionedTest() {
        final Table source1 = TableTools.newTable(
                stringCol("animal", "Dog", "Horse", "Zebra"));
        final Table source2 = TableTools.newTable(
                stringCol("animal", "Centipede", "Lion", "Cat", "Elephant", "Whale"));
        final Table source3 = TableTools.newTable(
                stringCol("animal", "Ant", "Horse"));

        final File destDir = new File(rootFile.getPath(), "dictionaryWithNoStatisticsPartitioned");
        assertTrue(destDir.mkdirs());

        // Disable writing row group statistics to verify filtering using dictionary
        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setRowGroupInfo(RowGroupInfo.maxRows(2))
                .setWriteRowGroupStatistics(false)
                .build();

        // Write three tables to the same directory with multiple row groups
        writeTable(source1, new File(destDir, "part1.parquet").getAbsolutePath(), writeInstructions);
        writeTable(source2, new File(destDir, "part2.parquet").getAbsolutePath(), writeInstructions);
        writeTable(source3, new File(destDir, "part3.parquet").getAbsolutePath(), writeInstructions);

        // Read back as a flat partitioned table
        final Table diskTable = ParquetTools.readTable(destDir.getAbsolutePath(),
                EMPTY.withLayout(ParquetInstructions.ParquetFileLayout.FLAT_PARTITIONED));

        // Filter for values that are only in one of the source tables
        final Table memTable = diskTable.select();
        filterAndVerifyResults(diskTable, memTable, "animal == `Dog`");
        filterAndVerifyResults(diskTable, memTable, "animal == `Horse`");
        filterAndVerifyResults(diskTable, memTable, "animal == `Zebra`");
        filterAndVerifyResults(diskTable, memTable, "animal == `Cat`");
        filterAndVerifyResults(diskTable, memTable, "animal == `Whale`");
        filterAndVerifyResults(diskTable, memTable, "animal == `Ant`");
        filterAndVerifyResults(diskTable, memTable, "animal == `Elephant` || animal == `Dog`");
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, "animal == `Parrot`");
    }

    @Test
    public void dictionaryConditionalFilterTest() {
        final Table source = TableTools.newTable(
                stringCol("animal", "Centipede", "Lion", "Elephant", "Cat", "Whale"));

        // Disable writing row group statistics to verify filtering using dictionary
        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setRowGroupInfo(RowGroupInfo.maxRows(2))
                .setWriteRowGroupStatistics(false)
                .build();

        final String destPath = Path.of(rootFile.getPath(), "dictionaryConditionalFilter") + ".parquet";
        writeTable(source, destPath, writeInstructions);

        // Read back and test filtering
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal = `Centipede`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal != `Centipede`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal = `Lion`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal = `Cat`"));

        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal = `Elephant`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal != `Elephant`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal < `Elephant`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal <= `Elephant`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal > `Elephant`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal >= `Elephant`"));

        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal = `Whale`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal != `Whale`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal <= `Whale`"));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                ConditionFilter.createConditionFilter("animal > `Whale`"));

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, ConditionFilter.createConditionFilter("animal = `Dog`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal < `Dog`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal > `Dog`"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal != `Dog`"));

        filterAndVerifyResultsAllowEmpty(diskTable, memTable, ConditionFilter.createConditionFilter("animal == null"));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable, ConditionFilter.createConditionFilter("animal != null"));

        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal.startsWith(`C`)"));
    }

    @Test
    public void dictionaryNullEntryFilterTest() {
        final Table source = TableTools.newTable(
                stringCol("animal", "Centipede", null, "Elephant", "Cat", "Cat"));

        // Disable writing row group statistics to verify filtering using dictionary
        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setRowGroupInfo(RowGroupInfo.maxRows(2))
                .setWriteRowGroupStatistics(false)
                .build();

        final String destPath = Path.of(rootFile.getPath(), "dictionaryConditionalFilter") + ".parquet";
        writeTable(source, destPath, writeInstructions);

        // Read back and test filtering
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyThrowsSame(diskTable, memTable, "animal.startsWith(`C`)");
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal = null"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal != null"));
        filterAndVerifyResults(diskTable, memTable, ConditionFilter.createConditionFilter("animal == `Cat`"));
    }

    /** The value the threshold tests filter for; {@link #writeAndReadDictionaryTable} always includes it. */
    private static final String THRESHOLD_MATCH_VALUE = "animal_0";

    /** Rows in the threshold fixtures. The dictionary sizes below are derived from it, not hard-coded. */
    private static final int THRESHOLD_ROW_COUNT = 100;

    /**
     * The fraction the boundary tests run at, in place of the configured one. The configured value cannot be relied on
     * to express this boundary: {@code 0} is a documented setting that disables the optimization, and any fraction
     * outside {@code [0.02, 1.0]} asks for a dictionary that {@link #THRESHOLD_ROW_COUNT} rows cannot hold -- too few
     * distinct entries to build a fixture at one end, more than one per row at the other. {@link #setUp} and
     * {@link #tearDown} still save and restore whatever is configured.
     */
    private static final double THRESHOLD_TEST_FRACTION = 0.25;

    /**
     * The smallest dictionary {@link #THRESHOLD_TEST_FRACTION} declines to read for {@link #THRESHOLD_ROW_COUNT} rows.
     * Pushdown is skipped once a dictionary holds at least {@code rows * fraction} entries, so this is 25 -- meaning 25
     * entries decline and 24 proceed.
     */
    private static int smallestDecliningDictionarySize() {
        return (int) (THRESHOLD_ROW_COUNT * THRESHOLD_TEST_FRACTION);
    }

    /**
     * Write {@code rowCount} rows drawn from a dictionary of {@code distinctValues} animals as a single
     * dictionary-encoded row group without row group statistics, and read it back. Cycling keeps the column unsorted,
     * and omitting the statistics keeps the cheaper metadata action from resolving anything, so the dictionary action
     * decides the outcome.
     */
    private static Table writeAndReadDictionaryTable(
            final String name,
            final int rowCount,
            final int distinctValues) {
        final String[] animals = new String[rowCount];
        for (int ii = 0; ii < rowCount; ii++) {
            animals[ii] = "animal_" + (ii % distinctValues);
        }
        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setWriteRowGroupStatistics(false)
                .build();
        final String destPath = Path.of(rootFile.getPath(), name) + ".parquet";
        writeTable(TableTools.newTable(stringCol("animal", animals)), destPath, writeInstructions);
        return ParquetTools.readTable(destPath).coalesce();
    }

    /**
     * Run the pushdown actions available at or below the dictionary action's cost against {@code diskTable} and return
     * what they resolved.
     */
    private static PushdownResult runPushdownThroughDictionary(final Table diskTable, final String filterExpr) {
        final WhereFilter filter = getExpression(filterExpr);
        filter.init(diskTable.getDefinition());
        Assert.assertEquals("Expected a single column in the filter: " + filterExpr, 1, filter.getColumns().size());

        final ColumnSource<?> columnSource = diskTable.getColumnSource(filter.getColumns().get(0));
        final PushdownPredicateManager ppm = PushdownPredicateManager.getSharedPPM(List.of(columnSource));
        Assert.assertNotNull("pushdown predicate manager", ppm);

        try (final PushdownFilterContext context = ppm.makePushdownFilterContext(filter, List.of(columnSource))) {
            final CompletableFuture<PushdownResult> resultFuture = new CompletableFuture<>();
            ppm.pushdownFilter(
                    filter,
                    diskTable.getRowSet(),
                    false,
                    context,
                    PushdownResult.REGION_DICTIONARY_DATA_COST,
                    new ImmediateJobScheduler(),
                    resultFuture::complete,
                    resultFuture::completeExceptionally);
            return resultFuture.join();
        }
    }

    /**
     * Reading and filtering a whole dictionary costs O(dictionary), so it only pays off when enough rows remain that
     * filtering them directly would cost more. This test and {@link #dictionaryPushdownThresholdProceedsTest()} sit on
     * the two dictionary sizes either side of that boundary -- the smallest that declines and the largest that proceeds
     * -- at {@link #THRESHOLD_TEST_FRACTION}, the heuristic that the other dictionary tests here deliberately disable.
     */
    @Test
    public void dictionaryPushdownThresholdDeclinesTest() {
        // The smallest dictionary that declines: 100 * 0.25 = 25, and 25 >= 25, so reading the dictionary does not pay
        // for itself and every row must be left for the filter to evaluate directly.
        final Table diskTable = writeAndReadDictionaryTable(
                "dictionaryThresholdDeclines", THRESHOLD_ROW_COUNT, smallestDecliningDictionarySize());
        final String filterExpr = "animal == `" + THRESHOLD_MATCH_VALUE + "`";
        final long expectedMatches = diskTable.where(filterExpr).size();
        assertTrue(expectedMatches > 0);

        // First with the heuristic still disabled, so that the assertions below pin the threshold rather than some
        // other reason this fixture's dictionary could not be used.
        try (final PushdownResult pinnedOpen = runPushdownThroughDictionary(diskTable, filterExpr)) {
            assertEquals(expectedMatches, pinnedOpen.match().size());
            assertTrue("maybeMatch should be empty", pinnedOpen.maybeMatch().isEmpty());
        }

        QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD = THRESHOLD_TEST_FRACTION;
        try (final PushdownResult result = runPushdownThroughDictionary(diskTable, filterExpr)) {
            assertTrue("match should be empty", result.match().isEmpty());
            assertEquals(diskTable.size(), result.maybeMatch().size());
        }
    }

    @Test
    public void dictionaryPushdownThresholdProceedsTest() {
        QueryTable.DICTIONARY_FOR_WHERE_THRESHOLD = THRESHOLD_TEST_FRACTION;

        // One entry fewer over the same hundred rows -- the largest dictionary that still proceeds: 100 * 0.25 = 25,
        // and 24 < 25, so the dictionary is worth reading and resolves every row exactly.
        final Table diskTable = writeAndReadDictionaryTable(
                "dictionaryThresholdProceeds", THRESHOLD_ROW_COUNT, smallestDecliningDictionarySize() - 1);
        final String filterExpr = "animal == `" + THRESHOLD_MATCH_VALUE + "`";
        final long expectedMatches = diskTable.where(filterExpr).size();
        assertTrue(expectedMatches > 0);
        try (final PushdownResult result = runPushdownThroughDictionary(diskTable, filterExpr)) {
            assertEquals(expectedMatches, result.match().size());
            assertTrue("maybeMatch should be empty", result.maybeMatch().isEmpty());
        }
    }

    @Test
    public void multiColumnConditionalFilters() {
        final Table source = TableTools.newTable(
                stringCol("animal", "Centipede", "Lion", "Elephant", "Cat", "Whale"),
                intCol("legs", 100, 4, 4, 4, 0),
                intCol("weight", 1, 420, 6000, 10, 150000));

        // Disable writing row group statistics to verify filtering using dictionary
        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setRowGroupInfo(RowGroupInfo.maxRows(2))
                .setWriteRowGroupStatistics(false)
                .build();

        final String destPath = Path.of(rootFile.getPath(), "multiColumnConditionalFilters") + ".parquet";
        writeTable(source, destPath, writeInstructions);

        // Read back and test filtering
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("animal = `Centipede` && legs >= 100"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("animal != `Centipede` && legs < 4"));

        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("weight > 1000 || legs <= 4"));
        filterAndVerifyResultsAllowEmpty(diskTable, memTable,
                ConditionFilter.createStateless("weight > 1000 || legs < 4"));
    }

    @Test
    public void singleColumnConditionalFilters() {
        final Table source = TableTools.newTable(
                stringCol("animal", "Centipede", "Lion", "Elephant", "Cat", "Whale"),
                intCol("legs", 100, 4, 4, 4, 0),
                intCol("weight", 1, 420, 6000, 10, 150000));

        // Disable writing row group statistics to verify filtering using dictionary
        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setRowGroupInfo(RowGroupInfo.maxRows(2))
                .setWriteRowGroupStatistics(false)
                .build();

        final String destPath = Path.of(rootFile.getPath(), "singleColumnConditionalFilters") + ".parquet";
        writeTable(source, destPath, writeInstructions);

        // Read back and test filtering
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("legs >= 4 && legs <= 100"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("weight > 1000"));
    }

    @Test
    public void singleColumnSortedMultipleRowGroupFilters() {
        final int targetRows = 50000;
        final Table source = TableTools.emptyTable(targetRows)
                .update("ID = ii", "Value = Math.random()")
                .sort("ID");

        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setRowGroupInfo(RowGroupInfo.maxRows(1_000))
                .build();

        final String destPath = Path.of(rootFile.getPath(), "singleColumnSortedMultipleRowGroupFilters") + ".parquet";
        writeTable(source, destPath, writeInstructions);

        // Read back and test filtering
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("ID < 25000"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("ID = 22000"));
    }

    @Test
    public void duplicatedColumnsConditionalFilter() {
        final Table source = TableTools.emptyTable(10).update("X = `` + ii");
        final String destPath = Path.of(rootFile.getPath(), "multiColumnConditionalFilters") + ".parquet";
        writeTable(source, destPath);
        final Table diskTable = ParquetTools.readTable(destPath);

        {
            final Function<Table, Table> transform =
                    t -> t.updateView("A = X", "B = X")
                            .where(ConditionFilter.createStateless("(A + B).length() > 2"));
            assertTableEquals(transform.apply(source), transform.apply(diskTable));
        }

        {
            final Function<Table, Table> transform =
                    t -> t.updateView("A = X", "B = X")
                            .where(ConditionFilter.createStateless("A.length() > 1 && B.length() > 1"));
            assertTableEquals(transform.apply(source), transform.apply(diskTable));
        }
    }

    public static class TestHelperClass {
        public TestHelperClass() {}

        public boolean compare(long p1, long p2) {
            return p1 > p2;
        }
    }

    @Test
    public void testWithStaticMethodReferenceFilter() {
        final Table source = TableTools.emptyTable(10).update("X = (ii % 2 == 0) ? ii : ii + 1");
        final String destPath = Path.of(rootFile.getPath(), "withStaticMethodReferenceFilter") + ".parquet";
        writeTable(source, destPath);
        final Table diskTable = ParquetTools.readTable(destPath);

        ExecutionContext.getContext().getQueryLibrary().importClass(TestHelperClass.class);

        filterAndVerifyResults(diskTable, diskTable.select(),
                ConditionFilter.createStateless("new TestHelperClass().compare(X, ii)"));
    }

    @Test
    public void testMixedDictionaryEncodingRowGroups() {
        final Table source = TableTools.newTable(
                stringCol("StringCol",
                        "This", "is", "okay", // Row group 1
                        "This is too long for dictionary", "but we keep going", null, // Row group 2
                        "Something", null)); // Row group 3

        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setRowGroupInfo(RowGroupInfo.maxRows(3))
                .setMaximumDictionarySize(15) // Force second row group to use non-dictionary encoding
                .setWriteRowGroupStatistics(false)
                .build();

        final String destPath = Path.of(rootFile.getPath(), "mixedDictionaryEncodingRowGroups") + ".parquet";
        writeTable(source, destPath, writeInstructions);

        // Verify the first and third row group are properly dictionary encoded, while the second is not
        {
            final ParquetMetadata metadata =
                    new ParquetTableLocationKey(new File(destPath).toURI(), 0, null, ParquetInstructions.EMPTY)
                            .getMetadata();
            final String firstRowGroupMetadata = metadata.getBlocks().get(0).getColumns().get(0).toString();
            assertTrue(firstRowGroupMetadata.contains("StringCol") && firstRowGroupMetadata.contains("RLE_DICTIONARY"));

            final String secondRowGroupMetadata = metadata.getBlocks().get(1).getColumns().get(0).toString();
            assertTrue(
                    secondRowGroupMetadata.contains("StringCol") && !secondRowGroupMetadata.contains("RLE_DICTIONARY"));

            final String thirdRowGroupMetadata = metadata.getBlocks().get(2).getColumns().get(0).toString();
            assertTrue(thirdRowGroupMetadata.contains("StringCol") && thirdRowGroupMetadata.contains("RLE_DICTIONARY"));
        }

        // Read back and test filtering
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("StringCol = `This`"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("StringCol = `but we keep going`"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("StringCol = null"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("StringCol = null || StringCol = `This`"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("StringCol = null || StringCol != null"));
    }

    @Test
    public void testNonDictionaryEncodingStrings() {
        final Table source = TableTools.newTable(
                stringCol("StringCol",
                        "This is too long for dictionary", "but we keep going", null, "anyways", null));

        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .setMaximumDictionarySize(15) // Force row group to use non-dictionary encoding
                .setWriteRowGroupStatistics(false)
                .build();

        final String destPath = Path.of(rootFile.getPath(), "nonDictionaryEncodingStrings") + ".parquet";
        writeTable(source, destPath, writeInstructions);

        // Verify tht the row group is not dictionary encoded
        {
            final ParquetMetadata metadata =
                    new ParquetTableLocationKey(new File(destPath).toURI(), 0, null, ParquetInstructions.EMPTY)
                            .getMetadata();
            final String rowGroupMetadata = metadata.getBlocks().get(0).getColumns().get(0).toString();
            assertTrue(rowGroupMetadata.contains("StringCol") && !rowGroupMetadata.contains("RLE_DICTIONARY"));
        }

        // Read back and test filtering
        final Table diskTable = ParquetTools.readTable(destPath);
        final Table memTable = diskTable.select();

        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("StringCol = `anyways`"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("StringCol = null"));
        filterAndVerifyResults(diskTable, memTable,
                ConditionFilter.createStateless("StringCol = null || StringCol != null"));
    }

    @Test
    public void testLocationDataIndexWithFilterBarriers() {
        final Table memTable = TableTools.emptyTable(100_000).update("A = ii % 97", "B = ii % 11", "C = ii");
        final String destPath = Path.of(rootFile.getPath(), "locationDataIndexWithFilterBarriers") + ".parquet";
        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .addIndexColumns("A")
                .build();
        writeTable(memTable, destPath, writeInstructions);

        final Table diskTable = ParquetTools.readTable(destPath);
        assertTableEquals(memTable, diskTable);

        // Create some capturing filters to verify the row sets being passed through the filter chain.
        final RowSetCapturingFilter filterA = new ParallelizedRowSetCapturingFilter(RawString.of("A < 50"));
        final RowSetCapturingFilter filterB = new ParallelizedRowSetCapturingFilter(RawString.of("B < 5"));

        final List<RowSetCapturingFilter> allFilters = List.of(filterA, filterB);

        Table result;
        Filter f;

        // Test with no barrier, expect A then B
        f = Filter.and(filterA, filterB);
        result = diskTable.where(f).coalesce();
        // A has an index, stored as sorted data. Applying to the index results in bin search, bypassing filter
        // row set capture.
        assertEquals(0, filterA.numRowsProcessed());
        assertEquals(51550, filterB.numRowsProcessed());

        assertEquals(23435, result.size());
        assertTableEquals(memTable.where(f).coalesce(), result);
        allFilters.forEach(RowSetCapturingFilter::reset);

        // Test with no barrier, expect A then B despite user ordering
        f = Filter.and(filterB, filterA);
        result = diskTable.where(f).coalesce();
        assertEquals(0, filterA.numRowsProcessed());
        assertEquals(51550, filterB.numRowsProcessed());

        assertEquals(23435, result.size());
        assertTableEquals(memTable.where(f).coalesce(), result);
        allFilters.forEach(RowSetCapturingFilter::reset);

        // Barrier to force B then A
        f = Filter.and(filterB.withDeclaredBarriers("b1"), filterA.withRespectedBarriers("b1"));
        result = diskTable.where(f).coalesce();
        assertEquals(0, filterA.numRowsProcessed());
        assertEquals(100_000, filterB.numRowsProcessed());

        assertEquals(23435, result.size());
        assertTableEquals(memTable.where(f).coalesce(), result);
        allFilters.forEach(RowSetCapturingFilter::reset);

        // Barrier to force B then A
        f = Filter.and(filterB.withSerial(), filterA);
        result = diskTable.where(f).coalesce();
        assertEquals(0, filterA.numRowsProcessed());
        assertEquals(100_000, filterB.numRowsProcessed());

        assertEquals(23435, result.size());
        assertTableEquals(memTable.where(f).coalesce(), result);
        allFilters.forEach(RowSetCapturingFilter::reset);

        // Inverted - Barrier to force B then A
        f = Filter.and(
                WhereFilterInvertedImpl.of(filterB.withDeclaredBarriers("b1")),
                WhereFilterInvertedImpl.of(filterA.withRespectedBarriers("b1")));
        result = diskTable.where(f).coalesce();
        // The filter inside filterA's inversion is a range filter, answered by binary search on the index, as above.
        assertEquals(0, filterA.numRowsProcessed());
        assertEquals(100_000, filterB.numRowsProcessed());

        assertEquals(26430, result.size());
        assertTableEquals(memTable.where(f).coalesce(), result);
        allFilters.forEach(RowSetCapturingFilter::reset);
    }

    /** A filter on {@code A} that fails with {@code failure} whenever it is applied. */
    private static final class FailingFilter extends RowSetCapturingFilter {
        private final RuntimeException failure;

        private FailingFilter(final RuntimeException failure) {
            super(RawString.of("A == 5"));
            this.failure = failure;
        }

        @Override
        public @NotNull WritableRowSet filter(
                @NotNull final RowSet selection,
                @NotNull final RowSet fullSet,
                @NotNull final Table table,
                final boolean usePrev) {
            throw failure;
        }

        @Override
        public WhereFilter maybeUnwrapFilter() {
            // it throws rather than accept the inner filter's rows, so a pushdown must not answer for it
            return this;
        }

        @Override
        public WhereFilter copy() {
            return this;
        }
    }

    private PushdownResult pushdownDataIndexFailingWith(final RuntimeException failure) {
        final Table table = TableTools.emptyTable(1000).update("A = ii % 10");
        // The index is the engine's, so the location is only the receiver: any location will do.
        final File file = new File(rootFile, "pushdownDataIndexFailingWith.parquet");
        writeTable(table, file.getPath());
        final ParquetTableLocation location = new ParquetTableLocation(StandaloneTableKey.getInstance(),
                new ParquetTableLocationKey(file.toURI(), 0, null, ParquetInstructions.EMPTY),
                ParquetInstructions.EMPTY);
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(table, "A");
        final WhereFilter filter = new FailingFilter(failure);
        filter.init(table.getDefinition());
        try (final RowSet selection = table.getRowSet().copy();
                final PushdownResult input = PushdownResult.allMaybeMatch(selection)) {
            return location.pushdownDataIndex(selection, filter, false, Map.of(), dataIndex, input);
        }
    }

    /**
     * A filter that reads an indexed column under two names, as when the filter reads the column and an alias of the
     * column, reaches the location's index with both names mapped to the one index column.
     */
    @Test
    public void testLocationDataIndexFilterOnAliasedColumn() {
        final Table table = TableTools.emptyTable(1000).update("A = ii % 10");
        // The index is the engine's, so the location is only the receiver: any location will do.
        final File file = new File(rootFile, "locationDataIndexFilterOnAliasedColumn.parquet");
        writeTable(table, file.getPath());
        final ParquetTableLocation location = new ParquetTableLocation(StandaloneTableKey.getInstance(),
                new ParquetTableLocationKey(file.toURI(), 0, null, ParquetInstructions.EMPTY),
                ParquetInstructions.EMPTY);
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(table, "A");

        // The indexed column's own name and an alias of the column.
        checkLocationDataIndexFilter(location, dataIndex, table.updateView("A2 = A"),
                "A == 5 && A2 == A", Map.of("A2", "A"));
        // Two aliases, neither of which is the indexed column's name.
        checkLocationDataIndexFilter(location, dataIndex, table.updateView("Col1 = A", "dup0_Col1 = A"),
                "Col1 == 5 && dup0_Col1 == Col1", Map.of("Col1", "A", "dup0_Col1", "A"));
    }

    private static void checkLocationDataIndexFilter(
            final ParquetTableLocation location,
            final DataIndex dataIndex,
            final Table aliased,
            final String expression,
            final Map<String, String> renameMap) {
        final WhereFilter filter = getExpression(expression);
        filter.init(aliased.getDefinition());
        try (final RowSet selection = aliased.getRowSet().copy();
                final PushdownResult input = PushdownResult.allMaybeMatch(selection);
                final PushdownResult result =
                        location.pushdownDataIndex(selection, filter, false, renameMap, dataIndex, input);
                // Apply the filter itself, since aliased.where could push down to the same index.
                final RowSet expected = filter.filter(selection, selection, aliased, false)) {
            assertEquals(0, result.maybeMatch().size());
            assertFalse(expected.isEmpty());
            assertEquals(expected, result.match());
        }
    }

    /**
     * Applying a filter to a location's data index can fail on an index whose types do not match the table (see
     * DH-19443), and the pushdown then leaves every row to the filter itself. A cancelled query is not such a failure.
     */
    @Test
    public void testLocationDataIndexPropagatesCancellation() {
        assertPushdownDataIndexPropagates(new CancellationException("cancelled while filtering the index"));
    }

    /**
     * As {@link #testLocationDataIndexPropagatesCancellation()}, for an interrupted read of the index's row sets.
     */
    @Test
    public void testLocationDataIndexPropagatesInterruptedRead() {
        assertPushdownDataIndexPropagates(
                new TableDataException("reading the index", new ClosedByInterruptException()));
    }

    private void assertPushdownDataIndexPropagates(final RuntimeException failure) {
        final Exception thrown = Assert.assertThrows(Exception.class,
                () -> pushdownDataIndexFailingWith(failure).close());
        Throwable cause = thrown;
        while (cause != null && cause != failure) {
            cause = cause.getCause();
        }
        assertSame(failure, cause);
    }

    /**
     * A failure other than cancellation while filtering a location's data index leaves every row as a maybe match.
     */
    @Test
    public void testLocationDataIndexFailureLeavesRowsToFilter() {
        try (final PushdownResult result =
                pushdownDataIndexFailingWith(new IllegalStateException("index does not match the table"))) {
            assertEquals(0, result.match().size());
            assertEquals(1000, result.maybeMatch().size());
        }
    }

    /**
     * A location applies whatever data index the caller passes, and a refreshing index updates the index table's row
     * sets in place. During an update cycle, after the index has updated, a pushdown that uses previous values still
     * finds the previous matches.
     */
    @Test
    public void testLocationDataIndexUsesPreviousValues() {
        final QueryTable table = TstUtils.testRefreshingTable(RowSetFactory.flat(100).toTracking(),
                intCol("A", IntStream.range(0, 100).map(ii -> ii % 2 == 0 ? 1 : 2).toArray()));
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(table, "A");
        final Table indexTable = dataIndex.table();
        // The index is the engine's, so the location is only the receiver: any location will do.
        final File file = new File(rootFile, "locationDataIndexUsesPreviousValues.parquet");
        writeTable(TableTools.emptyTable(1).update("A = 1"), file.getPath());
        final ParquetTableLocation location = new ParquetTableLocation(StandaloneTableKey.getInstance(),
                new ParquetTableLocationKey(file.toURI(), 0, null, ParquetInstructions.EMPTY),
                ParquetInstructions.EMPTY);
        final WhereFilter filter = new MatchFilter(MatchOptions.REGULAR, "A", 1);
        filter.init(table.getDefinition());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            // Row 0 leaves A = 1, and row 1 joins A = 1.
            TstUtils.addToTable(table, TstUtils.i(0, 1), intCol("A", 2, 1));
            table.notifyListeners(TstUtils.i(), TstUtils.i(), TstUtils.i(0, 1));
            updateGraph.flushAllNormalNotificationsForUnitTests();
            assertTrue(indexTable.satisfied(updateGraph.clock().currentStep()));

            try (final RowSet previousMatches = RowSetFactory.fromKeys(
                    LongStream.range(0, 100).filter(k -> k % 2 == 0).toArray());
                    final RowSet selection = table.getRowSet().copyPrev();
                    final PushdownResult input = PushdownResult.allMaybeMatch(selection);
                    final PushdownResult result =
                            location.pushdownDataIndex(selection, filter, true, Map.of(), dataIndex, input)) {
                assertEquals(previousMatches, result.match());
                assertEquals(0, result.maybeMatch().size());
            }
        });
    }

    /**
     * A location trusts a data index only when its own file declares it, so a sidecar left behind by an earlier write
     * of the same path is never paired with a rewritten file that did not write one.
     */
    @Test
    public void testLeftoverIndexSidecarIgnored() {
        final String fileName = "leftoverIndexSidecar.parquet";
        final String destPath = Path.of(rootFile.getPath(), fileName).toString();
        final ParquetInstructions indexA = ParquetInstructions.builder().addIndexColumns("A").build();
        writeTable(TableTools.emptyTable(10_000).update("A = ii % 97", "B = ii"), destPath, indexA);
        final File sidecar = new File(rootFile, ParquetTools.getRelativeIndexFilePath(fileName, "A"));
        assertTrue(sidecar.exists());

        final Table rewritten = TableTools.emptyTable(20_000).update("A = ii % 89", "B = ii");
        writeTable(rewritten, destPath, EMPTY);
        assertTrue("the earlier write's sidecar is still on disk", sidecar.exists());

        final Table diskTable = ParquetTools.readTable(destPath);
        assertFalse(DataIndexer.hasDataIndex(diskTable, "A"));
        assertTableEquals(rewritten.where("A == 5"), diskTable.where("A == 5"));
    }

    @Test
    public void testPartitioningTableColumnRegions() {
        // Partitioning columns are automatically added to a data index. We have to disable use of the data index
        // in order to test constant and null column region pushdown features.
        QueryTable.USE_DATA_INDEX_FOR_WHERE = false;

        QueryScope.addParam("symList", List.of("alpha", "bravo", "charlie", "delta", "echo", "foxtrot"));
        final Table tmpTable = TableTools.emptyTable(100_000).update(
                "Sym = i % 7 == 6 ? (String)null : (String)symList.get(i % 7)",
                "A = i % 97 == 0 ? null : i % 97",
                "B = i % 11 == 0 ? null : i % 11",
                "C = i");
        final PartitionedTable partitionedTable = tmpTable.partitionBy("Sym", "A");

        final String destPath = Path.of(rootFile.getPath(), "partitioningTableColumnRegions").toString();
        final ParquetInstructions writeInstructions = new ParquetInstructions.Builder()
                .build();
        writeKeyValuePartitionedTable(partitionedTable, destPath, writeInstructions);

        // Coalesce the table to prevent PAST optimizations.
        final Table diskTable = ParquetTools.readTable(destPath).coalesce();
        final Table memTable = diskTable.select();

        final Filter filterSym = RawString.of("Sym in `alpha`, `bravo`");
        final Filter filterSymConditional = RawString.of("true && (Sym == `alpha` || Sym == `bravo`)");
        final Filter filterA = RawString.of("A < 50");
        final Filter filterAConditional = RawString.of("true && A < 50");
        final Filter filterB = RawString.of("B < 5");


        // Create some capturing filters to verify the row sets being passed through the filter chain.
        try (final RowSetCapturingFilter capturingFilterSym = new ParallelizedRowSetCapturingFilter(filterSym);
                final RowSetCapturingFilter capturingFilterSymConditional =
                        new ParallelizedRowSetCapturingFilter(filterSymConditional);
                final RowSetCapturingFilter capturingFilterA = new ParallelizedRowSetCapturingFilter(filterA);
                final RowSetCapturingFilter capturingFilterAConditional =
                        new ParallelizedRowSetCapturingFilter(filterAConditional);
                final RowSetCapturingFilter capturingFilterB = new ParallelizedRowSetCapturingFilter(filterB)) {

            final List<RowSetCapturingFilter> allFilters = List.of(capturingFilterSym, capturingFilterSymConditional,
                    capturingFilterA, capturingFilterAConditional, capturingFilterB);

            Table result;

            result = diskTable.where(capturingFilterSym).coalesce();

            // This filter is executed as a chunk filter over the constant regions, no rows are logged.
            assertEquals(0, capturingFilterSym.numRowsProcessed());
            assertEquals(28572, result.size());

            // Use the unwrapped filter to test other optimization paths (i.e. chunk filtering) and assert equality.
            assertTableEquals(result, memTable.where(filterSym));
            assertTableEquals(result, diskTable.where(filterSym));

            allFilters.forEach(RowSetCapturingFilter::reset);

            //////////////////////////////////////////////////////

            // This filter is executed as a chunk filter over the constant regions, no rows are logged.
            result = diskTable.where(capturingFilterSymConditional).coalesce();

            assertEquals(0, capturingFilterSymConditional.numRowsProcessed());
            assertEquals(28572, result.size());

            // Use the unwrapped filter to test other optimization paths (i.e. chunk filtering) and assert equality.
            assertTableEquals(result, memTable.where(filterSymConditional));
            assertTableEquals(result, diskTable.where(filterSymConditional));

            allFilters.forEach(RowSetCapturingFilter::reset);

            //////////////////////////////////////////////////////

            result = diskTable.where(capturingFilterA).coalesce();

            // This filter is executed as a chunk filter over the constant regions, no rows are logged.
            assertEquals(0, capturingFilterA.numRowsProcessed());
            assertEquals(51550, result.size());

            // Use the unwrapped filter to test other optimization paths (i.e. chunk filtering) and assert equality.
            assertTableEquals(result, memTable.where(filterA));
            assertTableEquals(result, diskTable.where(filterA));

            allFilters.forEach(RowSetCapturingFilter::reset);

            //////////////////////////////////////////////////////

            // This filter is executed as a chunk filter over the constant regions, no rows are logged.
            result = diskTable.where(capturingFilterAConditional).coalesce();

            assertEquals(0, capturingFilterAConditional.numRowsProcessed());
            assertEquals(51550, result.size());

            // Use the unwrapped filter to test other optimization paths (i.e. chunk filtering) and assert equality.
            assertTableEquals(result, memTable.where(filterAConditional));
            assertTableEquals(result, diskTable.where(filterAConditional));

            allFilters.forEach(RowSetCapturingFilter::reset);

            //////////////////////////////////////////////////////

            result = diskTable.where(capturingFilterB).coalesce();

            // All rows to be tested.
            assertEquals(100000, capturingFilterB.numRowsProcessed());
            assertEquals(45455, result.size());

            // Use the unwrapped filter to test other optimization paths (i.e. chunk filtering) and assert equality.
            assertTableEquals(result, memTable.where(filterB));
            assertTableEquals(result, diskTable.where(filterB));

            allFilters.forEach(RowSetCapturingFilter::reset);

            //////////////////////////////////////////////////////

            // This filter is executed as a chunk filter over the constant regions, no rows are logged.
            result = diskTable.where(Filter.and(capturingFilterSym, capturingFilterA)).coalesce();

            assertEquals(0, capturingFilterSym.numRowsProcessed());
            // A subset of regions tested for A match
            assertEquals(0, capturingFilterA.numRowsProcessed());
            assertEquals(14729, result.size());

            // Use the unwrapped filter to test other optimization paths (i.e. chunk filtering) and assert equality.
            assertTableEquals(result, memTable.where(Filter.and(filterSym, filterA)));
            assertTableEquals(result, diskTable.where(Filter.and(filterSym, filterA)));

            allFilters.forEach(RowSetCapturingFilter::reset);
        }
    }
}
