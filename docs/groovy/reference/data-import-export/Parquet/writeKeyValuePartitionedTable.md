---
title: writeKeyValuePartitionedTable
---

The `writeKeyValuePartitionedTable` method writes a table to disk in Parquet format with partitioning columns written as `key=value` directories. For example, for a partitioning column `Date`, this creates a directory structure like `Date=2021-01-01/<uuid>.parquet`, `Date=2021-01-02/<uuid>.parquet`, etc.

## Syntax

```groovy syntax
ParquetTools.writeKeyValuePartitionedTable(sourceTable, destinationDir, writeInstructions)
ParquetTools.writeKeyValuePartitionedTable(partitionedTable, destinationDir, writeInstructions)
```

## Parameters

<ParamTable>
<Param name="sourceTable" type="Table">

The table to partition and write. The method calls [`partitionBy`](../../table-operations/group-and-aggregate/partitionBy.md) on the table's partitioning columns to create the nested directory structure.

- The method reads the partitioning columns from the definition passed to [`ParquetInstructions.Builder.setTableDefinition`](../../../how-to-guides/data-import-export/parquet-instructions.md#reading-and-writing-options), if any. Otherwise, it reads them from the table's own definition.
- To mark a column as a partitioning column, use [`ColumnDefinition.withPartitioning`](/core/javadoc/io/deephaven/engine/table/ColumnDefinition.html#withPartitioning()).
- If the definition has no partitioning columns, the method throws an `IllegalArgumentException`.
- If the definition has no columns other than the partitioning columns, the method throws an `IllegalArgumentException`.

</Param>
<Param name="partitionedTable" type="PartitionedTable">

A [partitioned table](../../table-operations/group-and-aggregate/partitionBy.md) to write. The method uses the partitioned table's key columns to create the nested directory structure. If the partitioned table has no columns other than its key columns, the method throws an `IllegalArgumentException`.

</Param>
<Param name="destinationDir" type="String">

The path or URI to the destination root directory where the method writes the partitioned Parquet data. The method creates any directories in the path that do not exist. If `sourceTable` has no rows, or the partitioned table has no constituents, there is nothing to write, so the method creates no directories or files. To read a local destination back after an empty write, first create the destination directory, then [pass a table definition](../../../how-to-guides/data-import-export/parquet-instructions.md#reading-and-writing-options) to the read.

</Param>
<Param name="writeInstructions" type="ParquetInstructions">

Instructions that customize the write. Create them with the [`ParquetInstructions.builder`](../../../how-to-guides/data-import-export/parquet-instructions.md#parquetinstructionsbuilder-methods) method, which provides options including:

- [`setTableDefinition(TableDefinition)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setTableDefinition(io.deephaven.engine.table.TableDefinition)) — Sets the table definition to use for writing, instead of the source's own definition. The definition can omit some columns or add columns with null values. With the `Table` overload, the partitioning columns come from this definition when it is set. With the `PartitionedTable` overload, the key columns stay the partitioning columns.
- [`setBaseNameForPartitionedParquetData(String)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setBaseNameForPartitionedParquetData(java.lang.String)) — Sets the base name for individual partitioned files. Defaults to `{uuid}`. Supports tokens:
  - `{uuid}` — Replaced with a random UUID. For example, `table-{uuid}` produces `table-8e8ab6b2-62f2-40d1-8191-1c5b70c5f330.parquet`.
  - `{partitions}` — Replaced with the partition's `key=value` strings joined by underscores (for example, `X=A`, or `PC1=a_PC2=b` for two partitioning columns).
  - `{i}` — Replaced with an integer that starts at 0 and increments for each file that one `writeKeyValuePartitionedTable` call writes to the same partition directory. The count does not continue from files already in the directory. For example, `table-{i}` produces `PC=partition1/table-0.parquet`, `PC=partition1/table-1.parquet`, etc.

  If the partitioned table can have more than one constituent table for a key, the base name must include `{i}` or `{uuid}`, or `writeKeyValuePartitionedTable` throws an `IllegalArgumentException`. A constituent table is one of the tables that make up a partitioned table. A partitioned table created with [`partitionBy`](../../table-operations/group-and-aggregate/partitionBy.md) has one constituent per key.

- [`setGenerateMetadataFiles(boolean)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setGenerateMetadataFiles(boolean)) — Whether to generate `_metadata` and `_common_metadata` files in the root directory. These files hold the schema and row-group metadata for the entire dataset, which can speed up reading it back. Defaults to `false`.
- [`addIndexColumns(String...)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addIndexColumns(java.lang.String...)) and [`addAllIndexColumns(Iterable<List<String>>)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addAllIndexColumns(java.lang.Iterable)) — Columns to persist together as a [Data Index](../../../how-to-guides/data-indexes.md). Each index is a sidecar table, a separate Parquet file in a `.dh_metadata/indexes` subdirectory of the data file's directory. [`addIndexColumns`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addIndexColumns(java.lang.String...)) adds one index per call, and [`addAllIndexColumns`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addAllIndexColumns(java.lang.Iterable)) adds one index per list. `writeKeyValuePartitionedTable` rejects a single-column index on a partitioning column.

  Without either method, the `Table` overload writes the source table's existing indexes, except single-column indexes on partitioning columns, and the `PartitionedTable` overload writes no indexes. To write no index files, pass an empty list to [`addAllIndexColumns`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addAllIndexColumns(java.lang.Iterable)).

- [`setCompressionCodecName(String)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setCompressionCodecName(java.lang.String)) — The name of the compression codec to use, such as `"SNAPPY"`, `"ZSTD"`, or `"LZ4_RAW"`. Defaults to `"SNAPPY"`. See [`writeTable`](./writeTable.md) for a description of each codec.
- [`setSpecialInstructions(Object)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setSpecialInstructions(java.lang.Object)) — Special instructions for writing to S3, an S3-compatible store, or Google Cloud Storage. Pass an [`S3Instructions`](../../../how-to-guides/data-import-export/parquet-instructions.md#s3instructions) instance.
- [`setMaximumDictionaryKeys(int)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setMaximumDictionaryKeys(int)) — The maximum number of unique dictionary keys the writer adds to a dictionary page before it switches to non-dictionary encoding. [Dictionary encoding](https://en.wikipedia.org/wiki/Dictionary_coder) stores each distinct value once and replaces each value in the column with a reference to it. The limit applies only to `String` columns and to columns of `String` arrays or vectors. The writer ignores it for a column for which [`useDictionary`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#useDictionary(java.lang.String,boolean)) is set to `true`. Defaults to 2^20 (1,048,576).
- [`setMaximumDictionarySize(int)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setMaximumDictionarySize(int)) — The maximum number of bytes the writer adds to the dictionary before it switches to non-dictionary encoding. The limit applies only to `String` columns and to columns of `String` arrays or vectors. The writer ignores it for a column for which [`useDictionary`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#useDictionary(java.lang.String,boolean)) is set to `true`. Defaults to 2^20 (1,048,576).
- [`setTargetPageSize(int)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setTargetPageSize(int)) — The target page size in bytes. Defaults to 2^16 bytes (64 KiB), or to the value of the `Parquet.defaultTargetPageSize` configuration property if it is set. Values smaller than the `Parquet.minTargetPageSize` configuration property throw an `IllegalArgumentException`. That property defaults to 2^11 bytes (2 KiB).
- [`setRowGroupInfo(RowGroupInfo)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setRowGroupInfo(io.deephaven.parquet.table.metadata.RowGroupInfo)) — How the writer splits each file's rows into Parquet row groups, which are the horizontal slices of rows that make up a Parquet file. Pass a [`RowGroupInfo`](/core/javadoc/io/deephaven/parquet/table/metadata/RowGroupInfo.html). Defaults to a single row group per file. See [Writing options](../../../how-to-guides/data-import-export/parquet-instructions.md#writing-options) for a description of each option.

Use [`ParquetInstructions.EMPTY`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html#EMPTY) for default settings. See the [Parquet instructions](../../../how-to-guides/data-import-export/parquet-instructions.md) guide for all options.

</Param>
</ParamTable>

## Returns

None. Writes partitioned Parquet files to the specified directory.

## Examples

> [!NOTE]
> All examples in this document write data to the `/data` directory in Deephaven. For more information on this directory and how it relates to the host file system, see [Docker bind mounts](../../../conceptual/docker-data-volumes.md).

### Write a partitioned table

In this example, `writeKeyValuePartitionedTable` writes a partitioned table with the `X` column as the partitioning key:

```groovy test-set=1
import io.deephaven.parquet.table.ParquetTools
import io.deephaven.parquet.table.ParquetInstructions

source = newTable(
    stringCol("X", "A", "B", "B", "C", "B", "A", "B", "B", "C"),
    intCol("Y", 2, 4, 2, 1, 2, 3, 4, 2, 3),
    intCol("Z", 55, 76, 20, 4, 230, 50, 73, 137, 214),
)

partitionedSource = source.partitionBy("X")

ParquetTools.writeKeyValuePartitionedTable(partitionedSource, "/data/partitioned_output", ParquetInstructions.EMPTY)
```

This creates:

```text
/data/partitioned_output/
├── X=A/
│   └── <uuid>.parquet
├── X=B/
│   └── <uuid>.parquet
└── X=C/
    └── <uuid>.parquet
```

### Write a table with partitioning columns

In this example, `writeKeyValuePartitionedTable` writes the regular `source` table from the previous example. The table definition set with [`setTableDefinition`](../../../how-to-guides/data-import-export/parquet-instructions.md#reading-and-writing-options) marks `X` as a partitioning column, so the method partitions `source` on `X` and creates the same `X=A`, `X=B`, and `X=C` directories:

```groovy test-set=1 order=null
import io.deephaven.engine.table.TableDefinition
import io.deephaven.engine.table.ColumnDefinition

sourceDef = TableDefinition.of(
    ColumnDefinition.ofString("X").withPartitioning(),
    ColumnDefinition.ofInt("Y"),
    ColumnDefinition.ofInt("Z")
)

writeInstructions = ParquetInstructions.builder()
    .setTableDefinition(sourceDef)
    .build()

ParquetTools.writeKeyValuePartitionedTable(source, "/data/partitioned_from_table", writeInstructions)
```

### Write with a custom base name

In this example, `writeKeyValuePartitionedTable` writes the `partitionedSource` table from the first example with a custom base name that includes the `{i}` counter. [`partitionBy`](../../table-operations/group-and-aggregate/partitionBy.md) creates one constituent per key, so each directory gets one file, numbered 0:

```groovy test-set=1 order=null
writeInstructions = ParquetInstructions.builder()
    .setBaseNameForPartitionedParquetData("data-{i}")
    .build()

ParquetTools.writeKeyValuePartitionedTable(partitionedSource, "/data/partitioned_custom_name", writeInstructions)
```

This creates files like `X=A/data-0.parquet`, `X=B/data-0.parquet`, etc.

### Write with metadata files

In this example, `writeKeyValuePartitionedTable` also writes `_metadata` and `_common_metadata` files, which can speed up reading the partitioned data:

```groovy test-set=1 order=null
writeInstructions = ParquetInstructions.builder()
    .setGenerateMetadataFiles(true)
    .build()

ParquetTools.writeKeyValuePartitionedTable(partitionedSource, "/data/partitioned_with_metadata", writeInstructions)
```

This creates the partitioned files plus `_metadata` and `_common_metadata` files in the root directory.

## Related documentation

- [Docker bind mounts](../../../conceptual/docker-data-volumes.md)
- [Read Parquet files](../../../how-to-guides/data-import-export/parquet-import.md)
- [Export Parquet files](../../../how-to-guides/data-import-export/parquet-export.md)
- [Parquet instructions](../../../how-to-guides/data-import-export/parquet-instructions.md)
- [Data Indexes](../../../how-to-guides/data-indexes.md)
- [`writeTable`](./writeTable.md)
- [`readTable`](./readTable.md)
- [`partitionBy`](../../table-operations/group-and-aggregate/partitionBy.md)
- [`ParquetTools.writeKeyValuePartitionedTable` Javadoc (`Table` overload)](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html#writeKeyValuePartitionedTable(io.deephaven.engine.table.Table,java.lang.String,io.deephaven.parquet.table.ParquetInstructions))
- [`ParquetTools.writeKeyValuePartitionedTable` Javadoc (`PartitionedTable` overload)](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html#writeKeyValuePartitionedTable(io.deephaven.engine.table.PartitionedTable,java.lang.String,io.deephaven.parquet.table.ParquetInstructions))
- [`ParquetInstructions` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html)
- [`ParquetInstructions.Builder` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html)
- [`RowGroupInfo` Javadoc](/core/javadoc/io/deephaven/parquet/table/metadata/RowGroupInfo.html)
- [`ColumnDefinition` Javadoc](/core/javadoc/io/deephaven/engine/table/ColumnDefinition.html)
