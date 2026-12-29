---
title: write
---

The `write` function writes a table to a single Parquet file.

## Syntax

```python syntax
write(
    table: Table,
    path: str,
    table_definition: TableDefinitionLike | None = None,
    col_instructions: list[ColumnInstruction] | None = None,
    compression_codec_name: str | None = None,
    max_dictionary_keys: int | None = None,
    max_dictionary_size: int | None = None,
    target_page_size: int | None = None,
    generate_metadata_files: bool | None = None,
    index_columns: Sequence[Sequence[str]] | None = None,
    row_group_info: RowGroupInfo | None = None,
    special_instructions: s3.S3Instructions | None = None,
)
```

> [!NOTE]
> To write multiple tables at once, use [`batch_write`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.batch_write).

## Parameters

<ParamTable>
<Param name="table" type="Table">

The table to write to file.

</Param>
<Param name="path" type="str">

Path name or URI of the file to write the table to. The file name must end with the `.parquet` extension; otherwise, the function raises an error. If the path includes directories that do not exist, the function creates them. If there is an error, the function removes any intermediate directories it created. Because of this cleanup, the function is unsafe for concurrent use.

</Param>
<Param name="table_definition" type="TableDefinitionLike | None" optional>

The table definition to use for writing, as a [`TableDefinitionLike`](../../table-operations/create/TableDefinitionLike.md), instead of the definition implied by the table. Use it to skip some columns or to add columns with null values. The default is `None`, which uses the table's own definition.

</Param>
<Param name="col_instructions" type="list[ColumnInstruction] | None" optional>

One or more optional [`ColumnInstruction`](./ColumnInstruction.md) objects that contain instructions for how to write particular columns in the table.

</Param>
<Param name="compression_codec_name" type="str | None" optional>

The [compression codec](https://www.javadoc.io/doc/org.apache.parquet/parquet-common/1.18.2/org/apache/parquet/hadoop/metadata/CompressionCodecName.html) to use.

Options are:

- `SNAPPY`: Aims for high speed and a reasonable amount of compression. Based on Google's [Snappy compression format](https://github.com/google/snappy/blob/main/format_description.txt).
- `UNCOMPRESSED`: The output is not compressed.
- `LZ4_RAW`: A codec based on the [LZ4 block format](https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md).
- `LZ4`: **Deprecated.** Use `LZ4_RAW` instead.
- `LZO`: Compression codec based on or interoperable with the [LZO compression library](https://www.oberhumer.com/opensource/lzo/).
- `GZIP`: Compression codec based on the GZIP format defined by [RFC 1952](https://tools.ietf.org/html/rfc1952). It is not the closely related zlib or deflate format.
- `ZSTD`: Compression codec with a high compression ratio based on the Zstandard format defined by [RFC 8478](https://tools.ietf.org/html/rfc8478).
- `BROTLI`: Compression codec based on [Brotli](https://github.com/google/brotli), offering high compression ratios. Deephaven does not include a Brotli codec by default. To use `BROTLI`, add a Brotli codec library that provides `org.apache.hadoop.io.compress.BrotliCodec` to the server classpath; otherwise, the write fails with a `Failed to find CompressionCodec` error.

If not specified, defaults to `SNAPPY`.

</Param>
<Param name="max_dictionary_keys" type="int | None" optional>

The maximum number of unique dictionary keys the writer adds to a dictionary page before it switches to non-dictionary encoding. [Dictionary encoding](https://en.wikipedia.org/wiki/Dictionary_coder) stores each distinct value once and replaces each value in the column with a reference to it. The limit applies only to `String` columns and to columns of `String` arrays or vectors. The writer ignores it for a column whose [`ColumnInstruction`](./ColumnInstruction.md) sets `use_dictionary=True`. The default is 2^20 (1,048,576).

</Param>
<Param name="max_dictionary_size" type="int | None" optional>

The maximum number of bytes the writer adds to the dictionary before it switches to non-dictionary encoding. The limit applies only to `String` columns and to columns of `String` arrays or vectors. The writer ignores it for a column whose [`ColumnInstruction`](./ColumnInstruction.md) sets `use_dictionary=True`. The default is 2^20 (1,048,576).

</Param>
<Param name="target_page_size" type="int | None" optional>

The target page size in bytes. If not specified, defaults to 2^16 bytes (64 KiB), or to the value of the `Parquet.defaultTargetPageSize` configuration property if it is set. Values smaller than the `Parquet.minTargetPageSize` configuration property raise an error. That property defaults to 2^11 bytes (2 KiB).

</Param>
<Param name="generate_metadata_files" type="bool | None" optional>

Whether to generate Parquet `_metadata` and `_common_metadata` files. These files can help speed up reading of partitioned Parquet data. Defaults to `False`.

</Param>
<Param name="index_columns" type="Sequence[Sequence[str]] | None" optional>

Sequence of sequences containing the column names for indexes to persist. The write operation stores the index info for the provided columns as separate index files in a `.dh_metadata/indexes` subdirectory of the Parquet file's directory. For example, if the input is `[["Col1"], ["Col1", "Col2"]]`, the write operation stores the index info for `["Col1"]` and for `["Col1", "Col2"]`.

By default, the write operation persists the [Data Indexes](../../../how-to-guides/data-indexes.md) present on the source table. If `index_columns` lists one or more indexes, the write operation persists only those indexes, and Deephaven computes any that the source table lacks. An empty sequence writes no indexes.

</Param>
<Param name="row_group_info" type="RowGroupInfo | None" optional>

How the writer divides rows into row groups. A row group is a horizontal slice of the Parquet file that stores a subset of the rows for every column (see [Supported Parquet formats](../../../how-to-guides/data-import-export/parquet-formats.md)). Pass a [`RowGroupInfo`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.RowGroupInfo) object, imported with `from deephaven.parquet import RowGroupInfo`. The options are:

- `RowGroupInfo.single_group`: All data is within a single row group. This is the default.
- `RowGroupInfo.max_rows(max_rows)`: Splits into a number of row groups, each of which has no more than the requested number of rows.
- `RowGroupInfo.max_groups(num_row_groups)`: Splits evenly into the requested number of row groups.
- `RowGroupInfo.by_groups(groups, max_rows)`: Splits each unique group into a row group. Each group's rows must be contiguous in the table (for example, sort by the grouping columns first); otherwise, the write raises an error. If `max_rows` is set, the writer splits any row group that exceeds that size.

</Param>
<Param name="special_instructions" type="s3.S3Instructions | None" optional>

Special instructions, as an [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) object, for writing Parquet files to S3, an S3-compatible store, or Google Cloud Storage. The default is `None`.

</Param>
</ParamTable>

## Returns

None. Writes a Parquet file to the specified path.

## Examples

> [!NOTE]
> All examples in this document write data to the `/data` directory in Deephaven. For more information on this directory and how it relates to the host file system, see [Docker bind mounts](../../../conceptual/docker-data-volumes.md).

### Single Parquet file

In this example, `write` writes the source table to `/data/output.parquet`.

```python
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.parquet import write

source = new_table(
    [
        string_col("X", ["A", "B", "B", "C", "B", "A", "B", "B", "C"]),
        int_col("Y", [2, 4, 2, 1, 2, 3, 4, 2, 3]),
        int_col("Z", [55, 76, 20, 4, 230, 50, 73, 137, 214]),
    ]
)

write(source, "/data/output.parquet")
```

### Compression codec

In this example, `write` writes the source table to `/data/output_GZIP.parquet` with `GZIP` compression.

```python
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.parquet import write

source = new_table(
    [
        string_col("X", ["A", "B", "B", "C", "B", "A", "B", "B", "C"]),
        int_col("Y", [2, 4, 2, 1, 2, 3, 4, 2, 3]),
        int_col("Z", [55, 76, 20, 4, 230, 50, 73, 137, 214]),
    ]
)

write(source, "/data/output_GZIP.parquet", compression_codec_name="GZIP")
```

### Row groups

In this example, `write` writes the source table to `/data/output_row_groups.parquet`, splitting the nine rows into row groups of at most three rows each.

```python
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.parquet import write, RowGroupInfo

source = new_table(
    [
        string_col("X", ["A", "B", "B", "C", "B", "A", "B", "B", "C"]),
        int_col("Y", [2, 4, 2, 1, 2, 3, 4, 2, 3]),
        int_col("Z", [55, 76, 20, 4, 230, 50, 73, 137, 214]),
    ]
)

write(
    source,
    "/data/output_row_groups.parquet",
    row_group_info=RowGroupInfo.max_rows(3),
)
```

## Related documentation

- [Docker bind mounts](../../../conceptual/docker-data-volumes.md)
- [Read Parquet files](../../../how-to-guides/data-import-export/parquet-import.md)
- [Export Parquet files](../../../how-to-guides/data-import-export/parquet-export.md)
- [Supported Parquet formats](../../../how-to-guides/data-import-export/parquet-formats.md)
- [Data Indexes](../../../how-to-guides/data-indexes.md)
- [`ColumnInstruction`](./ColumnInstruction.md)
- [`read`](./readTable.md)
- [`write_partitioned`](./writePartitioned.md)
- [`TableDefinitionLike`](../../table-operations/create/TableDefinitionLike.md)
- [`batch_write` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.batch_write)
- [`RowGroupInfo` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.RowGroupInfo)
- [`S3Instructions` Pydoc](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [`write` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.write)
