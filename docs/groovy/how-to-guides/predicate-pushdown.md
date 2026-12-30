---
title: Predicate Pushdown Filtering
---

Predicate pushdown is a powerful feature in Deephaven that allows you to filter data closer to the data sources, improving query performance by reducing the amount of data that needs to be processed. This guide explains how to use predicate pushdown filtering effectively.

## Overview

Predicate pushdown lets a data source rule out data before Deephaven reads it. A filter no longer has to read every row to decide whether the row passes, so queries on large datasets finish sooner and load less data.

Storage systems divide a table into regions. A [Parquet](./data-import-export/parquet-import.md) dataset, for example, is usually many files, and each file is divided into row groups. A region is one such file or row group. Each region can carry information about its contents, such as the minimum and maximum value of a column, that a filter can check without reading the data.

For example, a [match](./use-filters.md#match-filters) or [range](./use-filters.md#range-filters) filter can use a row group's min/max statistics to skip the whole row group, or a whole file, when no value in it can pass. The engine never loads that data from storage, which is a major advantage for large datasets in formats such as [Parquet](./data-import-export/parquet-import.md) and [Iceberg](./data-import-export/iceberg.md).

Pushdown can also change the order in which filters run. Without pushdown, the engine runs user-supplied filters one after another in the order you specify. The first filter to run decides which rows of the full table pass, and the engine hands only those rows to the next filter. This continues until only rows that satisfy every filter remain.

With pushdown, the engine can run a filter that a data source can answer cheaply before a filter listed earlier, so the argument order of pushed-down filters is not guaranteed. Parallelism also happens inside a single filter, which can split its rows across threads, so a filter that Deephaven treats as stateless has no guaranteed order in which it sees rows. [Filter evaluation order](../reference/table-operations/filter/where.md#control-filter-evaluation-order) describes the guarantees that do hold, and [Barriers and serial execution](../conceptual/query-engine/parallelization.md#controlling-execution-order) shows how to enforce an order.

Pushdown works on ticking data too. Each time a refreshing table updates, the engine filters the rows added in that update cycle and the modified rows whose filtered columns changed, and it still pushes those filters down to the table's data sources. Table-level [data indexes](#deephaven-data-indexes) are the exception: the engine uses them only when [`where`](../reference/table-operations/filter/where.md) first filters the table, not on later updates.

## Filter priority

Filters are prioritized for pushdown in the following order (from highest to lowest):

- Filtering [single value columns](#single-value-columns-and-regions).
- [Range](./use-filters.md#range-filters) and [match](./use-filters.md#match-filters) filtering of a sorted column using [sorted data binary search](#sorted-data-binary-search).
- Filtering columns with a materialized Deephaven [data index](#deephaven-data-indexes).
- Filtering [single value regions](#single-value-columns-and-regions).
- Filtering regions with a materialized Deephaven [data index](#deephaven-data-indexes).
- [Range](./use-filters.md#range-filters) and [match](./use-filters.md#match-filters) filtering of [Parquet](./data-import-export/parquet-import.md) data regions using [row group metadata](#parquet-row-group-metadata).
- Filtering regions with an un-cached Deephaven [data index](#deephaven-data-indexes).
- [Range](./use-filters.md#range-filters) and [match](./use-filters.md#match-filters) filtering of a sorted region using [sorted data binary search](#sorted-data-binary-search).
- Filtering regions with [dictionary encoding](#dictionary-encoding).

> [!IMPORTANT]
> Where multiple filters have the same pushdown priority, the user-supplied order will generally be maintained. Serial filters and filter [Barriers](../conceptual/query-engine/parallelization.md#barriers) are always respected. [Filter on partitioning columns](#filter-on-partitioning-columns) describes when a stateful filter that is not serial can run early.

## Single value columns and regions

Internally, Deephaven often creates single-value column sources to represent constant values in a table. In the following example, the `Value` column of `source` is created as a single-value column source containing `42` for all rows in the table. When filtering on `Value`, such as `Value = 42`, the engine performs a single comparison against the value and then includes or excludes all rows in the source table based on the result. This is a very efficient operation as it does not require scanning the entire table.

```groovy order=source,result
source = emptyTable(1_000).updateView("X = i", "Value = 42")
result = source.where("Value = 42")
```

The result is the same as filtering without pushdown. Pushdown changes only how many rows the engine reads and tests, which you see as a faster query on large tables.

When working with [partitioned data](./partitioned-tables.md), such as [Parquet](./data-import-export/parquet-import.md) files, regions of the overall table will have a constant value. The engine will also filter these regions efficiently with a single comparison of the constant value.

## Sorted data binary search

Columns or regions with data stored in sorted order (ascending or descending) can efficiently evaluate [range](./use-filters.md#range-filters) and [match](./use-filters.md#match-filters) filters. Rather than scanning every row to evaluate the filter, the engine performs binary search, drastically reducing the number of values to be examined.

Deephaven detects sorted order for a column or region using table metadata. When the Deephaven engine sorts a table, it sets the metadata automatically. When it loads a Parquet file or Iceberg table that Deephaven wrote from sorted data, it sets the metadata for the leading sort column, which Deephaven records in each file. Deephaven ignores sort orders that other writers declare in Parquet or Iceberg metadata, because their ordering can differ from Deephaven's.

```groovy order=source,sorted_source,result_range,result_match
// create a table with random integer and double data
source = emptyTable(100).update("X = randomInt(0, 100)", "Y = randomDouble(0, 100)")

// sort the table by the integer column
sorted_source = source.sort("X")

// match and range filters will use binary search on the sorted column
result_range = sorted_source.where("X > 50", "X < 75")
result_match = sorted_source.where("X in 50, 51, 52, 53, 54, 55, 56, 57, 58, 59")
```

### Asserting sorted column metadata

When sorted-column metadata is missing, you can explicitly annotate the table using [`TableAssertions.assertSorted`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/verify/TableAssertions.html) or [`SortedColumnsAttribute.withOrderForColumn`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/SortedColumnsAttribute.html#withOrderForColumn(io.deephaven.engine.table.Table,java.lang.String,io.deephaven.engine.table.impl.SortingOrder)). Both return a new table with the sorted-column attribute set, telling the engine that binary search is safe to use for that column.

> [!NOTE]
> These methods only annotate the table — they do not sort the data. If the column is not actually sorted in the declared order, filters may return incorrect results.

**Prefer [`assertSorted`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/verify/TableAssertions.html)**: unlike [`withOrderForColumn`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/SortedColumnsAttribute.html#withOrderForColumn(io.deephaven.engine.table.Table,java.lang.String,io.deephaven.engine.table.impl.SortingOrder)), it validates the sort order at call time for static tables and installs a listener that re-validates every subsequent update for refreshing tables. This catches data errors before they cause silent query bugs.

```groovy order=source,asserted,result_range,result_match
import io.deephaven.engine.table.impl.verify.TableAssertions
import io.deephaven.engine.table.impl.SortingOrder

// create a table with sorted integer, random double columns
source = emptyTable(100).update("X = i", "Y = randomDouble(0, 100)")

// assert that X is sorted ascending — validates the order and enables binary search
asserted = TableAssertions.assertSorted(source, "X", SortingOrder.Ascending)

// match and range filters will use binary search on the sorted column
result_range = asserted.where("X > 50", "X < 75")
result_match = asserted.where("X in 50, 51, 52, 53, 54, 55, 56, 57, 58, 59")
```

If you are certain the data is sorted and want to skip validation entirely, use [`withOrderForColumn`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/SortedColumnsAttribute.html#withOrderForColumn(io.deephaven.engine.table.Table,java.lang.String,io.deephaven.engine.table.impl.SortingOrder)) instead:

> [!WARNING]
> [`withOrderForColumn`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/SortedColumnsAttribute.html#withOrderForColumn(io.deephaven.engine.table.Table,java.lang.String,io.deephaven.engine.table.impl.SortingOrder)) performs **no validation**. If the column is not actually sorted in the declared order, [range](./use-filters.md#range-filters) and [match](./use-filters.md#match-filters) filters will silently return **incorrect (missing or wrong) results** with no error or warning. Only use this method when you have an external guarantee that the data is sorted and the validation cost of [`assertSorted`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/verify/TableAssertions.html) is unacceptable.

```groovy order=source,annotated,result_range,result_match
import io.deephaven.engine.table.impl.SortedColumnsAttribute
import io.deephaven.engine.table.impl.SortingOrder

source = emptyTable(100).update("X = i", "Y = randomDouble(0, 100)")

annotated = SortedColumnsAttribute.withOrderForColumn(source, "X", SortingOrder.Ascending)

result_range = annotated.where("X > 50", "X < 75")
result_match = annotated.where("X in 50, 51, 52, 53, 54, 55, 56, 57, 58, 59")
```

If desired, you can [disable](#disabling-predicate-pushdown-features) the use of sorted column binary search during pushdown operations.

## Deephaven data indexes

Deephaven allows users to create [data indexes](./data-indexes.md) for any table. These indexes can be retained in memory or written to storage and can speed up filtering operations significantly by applying the filter to the index instead of the larger table.

When a materialized (in-memory) [data index](./data-indexes.md) for a table exists, the engine can leverage it during [`where`](../reference/table-operations/filter/where.md) operations. To avoid unexpected memory usage, filter operations do not automatically materialize table-level [data indexes](./data-indexes.md). However, if an individual file-level [data index](./data-indexes.md) is available on disk, the engine will use it to filter data without loading the entire index into memory.

This technique is effective even if only a subset of the data files are indexed. The engine will filter non-indexed files using the standard method.

```groovy order=source,disk_table,filtered_1,filtered_2
import io.deephaven.parquet.table.ParquetTools
import io.deephaven.parquet.table.ParquetInstructions

// create a table with random data
source = emptyTable(1000).update("X = randomInt(0, 10)", "Y = randomInt(0, 20)")

// write the table to a Parquet file with index on the 'X' column and a multi-column index on 'X' & 'Y'
instructions = ParquetInstructions.builder()
        .addIndexColumns("X")
        .addIndexColumns("X", "Y")
        .build()
ParquetTools.writeTable(source, "/data/indexed.parquet", instructions)

// load the table and the indexes from disk
disk_table = ParquetTools.readTable("/data/indexed.parquet")

// these filters will use the data index to quickly filter the rows at the file level
filtered_1 = disk_table.where("X = 5")
filtered_2 = disk_table.where("X <= 3 && Y > 10")
```

> [!NOTE]
> Predicate pushdown can use [data indexes](./data-indexes.md) with most filter types, not only exact matches. File-level [data indexes](./data-indexes.md) support this starting in Deephaven 0.40.0, and table-level [data indexes](./data-indexes.md) starting in Deephaven 41.0.

If desired, you can [disable](#disabling-predicate-pushdown-features) the use of these file-level [data indexes](./data-indexes.md) during pushdown operations.

## Parquet row group metadata

When processing [range](./use-filters.md#range-filters) or [match](./use-filters.md#match-filters) filters and the source data is loaded from [Parquet](./data-import-export/parquet-import.md) files, Deephaven can use the [Parquet](./data-import-export/parquet-import.md) metadata to eliminate entire row groups or files. This is done by checking the minimum and maximum values of the columns in each row group against the filter criteria. If a row group does not contain any rows that match the filter, it is skipped entirely.

This is especially efficient for ordered data, such as sequential timestamps.

```groovy order=source,result
import io.deephaven.parquet.table.ParquetTools

source = ParquetTools.readTable("/data/examples/ParquetExamples/grades/grades.parquet")
result = source.where("Test1 > 90")
```

[Parquet](./data-import-export/parquet-import.md) metadata is optional, and not all [Parquet](./data-import-export/parquet-import.md) files will have it. If the metadata is not available, Deephaven will fall back to scanning the data in the row groups to apply the filter. If [Parquet](./data-import-export/parquet-import.md) metadata is malformed or incorrect, it may lead to incorrect filtering results. In such cases, you can [disable](#disabling-predicate-pushdown-features) this optimization.

## Dictionary encoding

When storing `string` data, Deephaven and other engines may create a dictionary encoding for the column where a dictionary of unique values is stored separately from the column data. The column data contains references (e.g., integer indices) to the dictionary entries instead of the actual string values. This can significantly reduce storage space and improve performance for columns with many repeated values. This additionally allows for efficient filtering on these columns, as the engine can check the unique dictionary values against the filter to determine matches without scanning the entire column. If matches are found, the engine will note which integer indices in the column data correspond to the matching dictionary values and filter the data much more efficiently than loading each string value and applying the filter. Additionally, if no matches are found, the engine can skip the entire column without scanning any of the row data.

Nearly all single-column filters can be optimized using the dictionary encoding.

```groovy order=source,result
import io.deephaven.parquet.table.ParquetTools

source = ParquetTools.readTable("/data/examples/ParquetExamples/grades/grades.parquet")
result = source.where("Class = `Math`")
```

Filtering the dictionary costs time proportional to the number of unique dictionary entries, so it only pays off when the dictionary is small relative to the amount of data it can eliminate. Before filtering a region's dictionary, the engine compares the dictionary size to the number of rows still to be filtered in that region. The dictionary is used only when it holds fewer entries than [`QueryTable.dictionaryForWhereThreshold`](#tuning-predicate-pushdown-features) times the remaining row count. Otherwise, the engine skips the dictionary and leaves those rows to be filtered directly. The threshold defaults to `0.25`, so the dictionary must hold fewer entries than 25% of the remaining rows for the engine to use it.

If desired, you can [disable](#disabling-predicate-pushdown-features) the use of dictionary encoding during pushdown operations:

## Filter on partitioning columns

Partition filtering is separate from the priorities above: it happens before pushdown.

A partitioned source, such as a directory of [Parquet](./data-import-export/parquet-import.md) files or an [Iceberg](./data-import-export/iceberg.md) table, has partitioning columns whose values identify each partition. Deephaven can apply a filter that uses only partitioning columns to whole partitions before it reads any data. It evaluates the filter once per data file instead of once per row, and runs it ahead of the other filters, so whole partitions are skipped.

Deephaven applies such a filter this way even when [stateless by default](../conceptual/query-table-configuration.md#stateless-by-default) is turned off. For example, with stateless by default turned off, `Date = today()` is [stateful](../reference/table-operations/filter/where.md#control-filter-evaluation-order), but Deephaven still evaluates it early, before it reads any data.

Deephaven does not apply a filter on partitioning columns this way in these cases:

- The filter is marked serial with [`withSerial`](../reference/query-language/types/Filter.md#withserial), or any filter before it in the argument list is. From the first serial filter on, Deephaven evaluates that filter and every later one on the table's rows instead of on whole partitions.
- The filter respects a [Barrier](../reference/query-language/types/Barrier.md) declared by a filter that is not applied this way.
- The filter comes from [`whereIn`](../reference/table-operations/filter/where-in.md) or [`whereNotIn`](../reference/table-operations/filter/where-not-in.md), whether or not the set table is ticking. To skip partitions, filter on the partitioning columns with [`where`](../reference/table-operations/filter/where.md) first.
- The filter is a refreshing filter, whose results can change after the first evaluation. A formula that calls a time function, such as `Date = today()`, isn't a refreshing filter.

In these cases Deephaven does not use that filter to skip partitions. It evaluates the filter on the rows of the partitions that other filters on partitioning columns leave in. On a large partitioned source, that can be much slower. Mark a filter on partitioning columns serial only when the order in which it is evaluated matters.

Row variables and column arrays have a wider effect. If any filter in a [`where`](../reference/table-operations/filter/where.md) call uses [row variables](../reference/query-language/variables/special-variables.md) such as `i`, `ii`, or `k`, or [column arrays](../conceptual/arrays-vs-vectors.md), Deephaven applies every filter in that call to the table's rows, so none of them skips partitions. To keep skipping partitions, filter on the partitioning columns in an earlier `where` call. The row variables then number only the rows that remain.

## Disabling predicate pushdown features

Under certain circumstances, you may want to disable specific predicate pushdown features. These settings are global and will affect all pushdown operations across the Deephaven engine. The following properties affect pushdown:

- [`QueryTable.useDataIndexForWhere`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/QueryTable.html#USE_DATA_INDEX_FOR_WHERE) — enables the use of Deephaven table-level [data indexes](./data-indexes.md) when filtering.
- [`QueryTable.disableWherePushdownParquetRowGroupMetadata`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/QueryTable.html#DISABLE_WHERE_PUSHDOWN_PARQUET_ROW_GROUP_METADATA) — disables consideration of [Parquet](./data-import-export/parquet-import.md) row group metadata when filtering.
- [`QueryTable.disableWherePushdownDataIndex`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/QueryTable.html#DISABLE_WHERE_PUSHDOWN_DATA_INDEX) — disables the use of file-level Deephaven [data indexes](./data-indexes.md) when filtering.
- [`QueryTable.disableWherePushdownDictionary`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/QueryTable.html#DISABLE_WHERE_PUSHDOWN_DICTIONARY) — disables the use of [dictionary encoding](#dictionary-encoding) when filtering.
- [`QueryTable.disableWherePushdownSortedColumn`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/QueryTable.html#DISABLE_WHERE_PUSHDOWN_SORTED_COLUMN_LOCATION) — disables the use of [sorted column binary search](#sorted-data-binary-search) when filtering.

## Tuning predicate pushdown features

Some pushdown techniques must build or scan an auxiliary structure (such as a [data index](./data-indexes.md) table or a dictionary) before they can eliminate rows. That work is only worthwhile when the structure is small relative to the data it filters, so the engine applies a size-ratio test before using it. Both properties below are doubles that bound the size of the auxiliary structure as a fraction of the remaining rows to be filtered; when the structure is too large for its threshold, the engine skips the optimization and filters the rows directly.

- [`QueryTable.dataIndexForWhereThreshold`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/QueryTable.html#DATA_INDEX_FOR_WHERE_THRESHOLD) (default `0.0625`) — the maximum ratio of [data index](./data-indexes.md) table size to remaining row count for the engine to use a [data index](#deephaven-data-indexes) when filtering.
- [`QueryTable.dictionaryForWhereThreshold`](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/impl/QueryTable.html#DICTIONARY_FOR_WHERE_THRESHOLD) (default `0.25`) — the ratio of dictionary size to remaining row count that the dictionary must fall below for the engine to use [dictionary encoding](#dictionary-encoding) when filtering.

Raising a threshold toward `1.0` makes the engine more willing to use the optimization on columns with many distinct values; lowering it restricts the optimization to highly repetitive data. Setting a threshold to `0` effectively disables that pushdown technique.

For more information, see the [Query table configuration](../conceptual/query-table-configuration.md) documentation.

## Related documentation

- [`whereIn`](../reference/table-operations/filter/where-in.md)
- [`whereNotIn`](../reference/table-operations/filter/where-not-in.md)
- [Arrays versus vectors](../conceptual/arrays-vs-vectors.md)
- [Special variables](../reference/query-language/variables/special-variables.md)
- [Barrier](../reference/query-language/types/Barrier.md)
- [`where`](../reference/table-operations/filter/where.md)
- [Filter table data](./use-filters.md)
- [Export to Parquet](./data-import-export/parquet-export.md)
- [Import to Parquet](./data-import-export/parquet-import.md)
- [`getDataIndex`](../reference/engine/getDataIndex.md)
- [`getOrCreateDataIndex`](../reference/engine/getOrCreateDataIndex.md)
- [`hasDataIndex`](../reference/engine/hasDataIndex.md)
- [`DataIndex` Javadoc](https://docs.deephaven.io/core/javadoc/io/deephaven/engine/table/DataIndex.html)
