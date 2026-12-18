---
title: writeTable
---

The `writeTable` method writes a table to a single Parquet file. It is a static method of the [`io.deephaven.parquet.table.ParquetTools`](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html) class. Import that class before calling `writeTable`.

## Syntax

```groovy syntax
ParquetTools.writeTable(sourceTable, destPath)
ParquetTools.writeTable(sourceTable, destPath, writeInstructions)
```

> [!NOTE]
> To write multiple tables at once, use [`writeTables`](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html#writeTables(io.deephaven.engine.table.Table%5B%5D,java.lang.String%5B%5D,io.deephaven.parquet.table.ParquetInstructions)).

## Parameters

<ParamTable>
<Param name="sourceTable" type="Table">

The table to write to file.

</Param>
<Param name="destPath" type="String">

Path name or URI of the file to write the table to. The file name must end with the `.parquet` extension; otherwise, the method throws an `IllegalArgumentException`. If the path includes directories that do not exist, the method creates them. If there is an error, the method removes any intermediate directories it created. Because of this cleanup, the method is unsafe for concurrent use.

</Param>
<Param name="writeInstructions" type="ParquetInstructions" optional>

Instructions that customize how the table is written. For simple compression, use predefined constants for the supported [compression codecs](https://www.javadoc.io/doc/org.apache.parquet/parquet-common/1.18.2/org/apache/parquet/hadoop/metadata/CompressionCodecName.html):

- `ParquetTools.SNAPPY`: Aims for high speed and a reasonable amount of compression. Based on Google's [Snappy compression format](https://github.com/google/snappy/blob/main/format_description.txt).
- `ParquetTools.UNCOMPRESSED`: The output is not compressed.
- `ParquetTools.LZ4_RAW`: A codec based on the [LZ4 block format](https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md).
- `ParquetTools.LZ4`: **Deprecated.** Use `ParquetTools.LZ4_RAW` instead.
- `ParquetTools.LZO`: Compression codec based on or interoperable with the [LZO compression library](https://www.oberhumer.com/opensource/lzo/).
- `ParquetTools.GZIP`: Compression codec based on the GZIP format defined by [RFC 1952](https://tools.ietf.org/html/rfc1952). It is not the closely related zlib or deflate format.
- `ParquetTools.ZSTD`: Compression codec with a high compression ratio based on the Zstandard format defined by [RFC 8478](https://tools.ietf.org/html/rfc8478).
- `ParquetTools.BROTLI`: Compression codec based on [Brotli](https://github.com/google/brotli), offering high compression ratios. Deephaven does not include a Brotli codec by default. To use `ParquetTools.BROTLI`, add a Brotli codec library that provides `org.apache.hadoop.io.compress.BrotliCodec` to the server classpath; otherwise, the write fails with a `Failed to find CompressionCodec` error.

If not specified, the method uses `SNAPPY` compression.

For other options, build a [`ParquetInstructions`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html) object with [`ParquetInstructions.builder`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html#builder()). The builder sets options such as:

- Row groups, the horizontal slices of a Parquet file that each store a subset of the rows for every column. See [Supported Parquet formats](../../../how-to-guides/data-import-export/parquet-formats.md).
- Metadata file generation.
- [Data Index](../../../how-to-guides/data-indexes.md) columns.
- S3 and Google Cloud Storage access.

By default, `writeTable` persists the Data Indexes present on the source table. To persist only specific indexes, list their key columns with [`addIndexColumns`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addIndexColumns(java.lang.String...)) or [`addAllIndexColumns`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addAllIndexColumns(java.lang.Iterable)). Deephaven computes any listed index that the source table lacks. To write no index files, pass an empty list to [`addAllIndexColumns`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addAllIndexColumns(java.lang.Iterable)).

See the [Parquet instructions](../../../how-to-guides/data-import-export/parquet-instructions.md) guide for every option.

</Param>
</ParamTable>

## Returns

None. Writes a Parquet file to the specified path.

## Examples

> [!NOTE]
> All examples in this document write data to the `/data` directory in Deephaven. For more information on this directory and how it relates to the host file system, see [Docker bind mounts](../../../conceptual/docker-data-volumes.md).

### Single Parquet file

In this example, `writeTable` writes the source table to `/data/output.parquet`.

```groovy
import io.deephaven.parquet.table.ParquetTools

source = newTable(
    stringCol("X", "A", "B", "B", "C", "B", "A", "B", "B", "C"),
    intCol("Y", 2, 4, 2, 1, 2, 3, 4, 2, 3),
    intCol("Z", 55, 76, 20, 4, 230, 50, 73, 137, 214),
)

ParquetTools.writeTable(source, "/data/output.parquet")
```

### Compression codec

In this example, `writeTable` writes the source table to `/data/output_GZIP.parquet` with `GZIP` compression.

```groovy
import io.deephaven.parquet.table.ParquetTools

source = newTable(
    stringCol("X", "A", "B", "B", "C", "B", "A", "B", "B", "C"),
    intCol("Y", 2, 4, 2, 1, 2, 3, 4, 2, 3),
    intCol("Z", 55, 76, 20, 4, 230, 50, 73, 137, 214),
)

ParquetTools.writeTable(source, "/data/output_GZIP.parquet", ParquetTools.GZIP)
```

### Row groups

In this example, `writeTable` writes the source table to `/data/output_row_groups.parquet`. A [`RowGroupInfo`](/core/javadoc/io/deephaven/parquet/table/metadata/RowGroupInfo.html) passed to [`setRowGroupInfo`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setRowGroupInfo(io.deephaven.parquet.table.metadata.RowGroupInfo)) splits the nine rows into row groups of at most three rows each.

```groovy
import io.deephaven.parquet.table.ParquetInstructions
import io.deephaven.parquet.table.ParquetTools
import io.deephaven.parquet.table.metadata.RowGroupInfo

source = newTable(
    stringCol("X", "A", "B", "B", "C", "B", "A", "B", "B", "C"),
    intCol("Y", 2, 4, 2, 1, 2, 3, 4, 2, 3),
    intCol("Z", 55, 76, 20, 4, 230, 50, 73, 137, 214),
)

writeInstructions = ParquetInstructions.builder()
    .setRowGroupInfo(RowGroupInfo.maxRows(3))
    .build()

ParquetTools.writeTable(source, "/data/output_row_groups.parquet", writeInstructions)
```

## Related documentation

- [Docker bind mounts](../../../conceptual/docker-data-volumes.md)
- [Read Parquet files](../../../how-to-guides/data-import-export/parquet-import.md)
- [Export Parquet files](../../../how-to-guides/data-import-export/parquet-export.md)
- [Parquet instructions](../../../how-to-guides/data-import-export/parquet-instructions.md)
- [Supported Parquet formats](../../../how-to-guides/data-import-export/parquet-formats.md)
- [Data Indexes](../../../how-to-guides/data-indexes.md)
- [`readTable`](./readTable.md)
- [`writeKeyValuePartitionedTable`](./writeKeyValuePartitionedTable.md)
- [`ParquetTools.writeTable` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html#writeTable(io.deephaven.engine.table.Table,java.lang.String))
- [`ParquetTools.writeTables` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html#writeTables(io.deephaven.engine.table.Table%5B%5D,java.lang.String%5B%5D,io.deephaven.parquet.table.ParquetInstructions))
- [`ParquetInstructions` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html)
- [`ParquetInstructions.Builder` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html)
- [`RowGroupInfo` Javadoc](/core/javadoc/io/deephaven/parquet/table/metadata/RowGroupInfo.html)
