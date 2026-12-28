---
title: write_partitioned
---

The `write_partitioned` method writes a table to disk in Parquet format with partitioning columns written as `key=value` directories. For example, for a partitioning column `Date`, this creates a directory structure like `Date=2021-01-01/<uuid>.parquet`, `Date=2021-01-02/<uuid>.parquet`, etc.

## Syntax

```python syntax
write_partitioned(
    table: Table | PartitionedTable,
    destination_dir: str,
    table_definition: TableDefinitionLike | None = None,
    col_instructions: list[ColumnInstruction] | None = None,
    compression_codec_name: str | None = None,
    max_dictionary_keys: int | None = None,
    max_dictionary_size: int | None = None,
    target_page_size: int | None = None,
    base_name: str | None = None,
    generate_metadata_files: bool | None = None,
    index_columns: Sequence[Sequence[str]] | None = None,
    row_group_info: RowGroupInfo | None = None,
    special_instructions: s3.S3Instructions | None = None,
)
```

## Parameters

<ParamTable>
<Param name="table" type="Table | PartitionedTable">

The source table or [partitioned table](../../table-operations/group-and-aggregate/partitionBy.md) to write.

- For a `PartitionedTable`, `write_partitioned` uses the key columns as the partitioning columns.
- For a `Table`, `write_partitioned` partitions the table on the partitioning columns of its definition:
  - `write_partitioned` reads the partitioning columns from `table_definition` when it is specified. Otherwise, it reads them from the table's own definition.
  - To mark a column as a partitioning column, create it with [`col_def`](/core/pydoc/code/deephaven.column.html#deephaven.column.col_def) and set `column_type=ColumnType.PARTITIONING`.
  - If the definition has no partitioning columns, `write_partitioned` raises an error.

For either input type, `write_partitioned` also raises an error if the table has no columns other than the partitioning columns.

</Param>
<Param name="destination_dir" type="str">

The path or URI to the destination root directory where `write_partitioned` writes the partitioned Parquet data. `write_partitioned` creates any directories in the path that do not exist. If `table` has no rows, or the partitioned table has no constituents, there is nothing to write, so `write_partitioned` creates no directories or files. To read a local destination back after an empty write, first create the destination directory, then pass a table definition to [`read`](./readTable.md).

</Param>
<Param name="table_definition" type="TableDefinitionLike | None" optional>

The table definition to use for writing, as a [`TableDefinitionLike`](../../table-operations/create/TableDefinitionLike.md), instead of the table's own definition. Default is `None`, which uses the column definitions implied by the table. This definition can omit some columns or add columns with null values. When `table` is a `Table`, `write_partitioned` takes the partitioning columns from this definition. See the `table` parameter.

</Param>
<Param name="col_instructions" type="list[ColumnInstruction] | None" optional>

A list of [`ColumnInstruction`](./ColumnInstruction.md) objects that contain instructions for writing particular columns in the table. Default is `None`, which writes every column with default settings.

</Param>
<Param name="compression_codec_name" type="str | None" optional>

The compression codec to use. See the [`write`](./writeTable.md) parameters for available options. If not specified, defaults to `"SNAPPY"`.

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
<Param name="base_name" type="str | None" optional>

The base name for the individual partitioned files. If not specified, defaults to `{uuid}`, so files have names of the format `<uuid>.parquet`. The following tokens are available:

- `{uuid}` — Replaced with a random UUID. For example, `table-{uuid}` results in `table-8e8ab6b2-62f2-40d1-8191-1c5b70c5f330.parquet`.
- `{partitions}` — Replaced with the partition's `key=value` strings joined by underscores. For example, for `{partitions}-table` with columns `PC1` and `PC2`, the result is `PC1=pc1_PC2=pc2-table.parquet`.
- `{i}` — Replaced with an integer that starts at 0 and increments for each file that one `write_partitioned` call writes to the same partition directory. The count does not continue from files already in the directory. For example, `table-{i}` results in `PC=partition1/table-0.parquet`, `PC=partition1/table-1.parquet`, etc.

If the partitioned table can have more than one constituent table for a key, `base_name` must include `{i}` or `{uuid}`, or `write_partitioned` raises an error. A constituent table is one of the tables that make up a partitioned table. A partitioned table created with [`partition_by`](../../table-operations/group-and-aggregate/partitionBy.md) has one constituent per key.

</Param>
<Param name="generate_metadata_files" type="bool | None" optional>

Whether to generate Parquet `_metadata` and `_common_metadata` files. Defaults to `False`. Generating these files can speed up reading partitioned data, because they hold the schema and row-group metadata for the entire dataset, so a reader does not need to open every file to discover it.

</Param>
<Param name="index_columns" type="Sequence[Sequence[str]] | None" optional>

Sequence of sequences containing the column names of [Data Indexes](../../../how-to-guides/data-indexes.md) to persist. The write operation stores each index as a sidecar table, which is a separate Parquet file in a `.dh_metadata/indexes` subdirectory of the data file's directory. For example, `[["Col1"], ["Col1", "Col2"]]` stores indexes for `["Col1"]` and `["Col1", "Col2"]`.

If `index_columns` is `None`:

- For a `Table`, `write_partitioned` writes the indexes present on the source table, except single-column indexes on partitioning columns.
- For a `PartitionedTable`, it writes no indexes.

If `index_columns` lists indexes, `write_partitioned` computes any that the source does not have, and raises an error for a single-column index on a partitioning column.

If `index_columns` is an empty sequence, `write_partitioned` writes no indexes.

</Param>
<Param name="row_group_info" type="RowGroupInfo | None" optional>

How the writer splits each file's rows into Parquet row groups, which are the horizontal slices of rows that make up a Parquet file. Pass a [`RowGroupInfo`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.RowGroupInfo) returned by [`RowGroupInfo.single_group`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.RowGroupInfo.single_group), [`RowGroupInfo.max_groups`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.RowGroupInfo.max_groups), [`RowGroupInfo.max_rows`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.RowGroupInfo.max_rows), or [`RowGroupInfo.by_groups`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.RowGroupInfo.by_groups). Default is `None`, which writes each file as a single row group. See the [optional arguments section of the Parquet export guide](../../../how-to-guides/data-import-export/parquet-export.md#optional-arguments) for a description of each option.

</Param>
<Param name="special_instructions" type="s3.S3Instructions | None" optional>

Special instructions, as an [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) object, for writing Parquet files to S3, an S3-compatible store, or Google Cloud Storage. Default is `None`.

</Param>
</ParamTable>

## Returns

None. Writes partitioned Parquet files to the specified directory.

## Examples

> [!NOTE]
> All examples in this document write data to the `/data` directory in Deephaven. For more information on this directory and how it relates to the host file system, see [Docker bind mounts](../../../conceptual/docker-data-volumes.md).

### Write a partitioned table

In this example, `write_partitioned` writes a partitioned table with the `X` column as the partitioning key:

```python test-set=1
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.parquet import write_partitioned

source = new_table(
    [
        string_col("X", ["A", "B", "B", "C", "B", "A", "B", "B", "C"]),
        int_col("Y", [2, 4, 2, 1, 2, 3, 4, 2, 3]),
        int_col("Z", [55, 76, 20, 4, 230, 50, 73, 137, 214]),
    ]
)

partitioned_source = source.partition_by("X")

write_partitioned(partitioned_source, "/data/partitioned_output")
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

In this example, `write_partitioned` writes the regular `source` table from the previous example. The `table_definition` argument marks `X` as a partitioning column, so `write_partitioned` partitions `source` on `X` and creates the same `X=A`, `X=B`, and `X=C` directories:

```python test-set=1 order=null
from deephaven import dtypes
from deephaven.column import col_def, ColumnType

source_def = [
    col_def("X", dtypes.string, column_type=ColumnType.PARTITIONING),
    col_def("Y", dtypes.int32),
    col_def("Z", dtypes.int32),
]

write_partitioned(source, "/data/partitioned_from_table", table_definition=source_def)
```

### Write with a custom base name

In this example, `write_partitioned` writes the `partitioned_source` table from the first example with a custom base name that includes the `{i}` counter. [`partition_by`](../../table-operations/group-and-aggregate/partitionBy.md) creates one constituent per key, so each directory gets one file, numbered 0:

```python test-set=1 order=null
write_partitioned(
    partitioned_source, "/data/partitioned_custom_name", base_name="data-{i}"
)
```

This creates files like `X=A/data-0.parquet`, `X=B/data-0.parquet`, etc.

### Write with metadata files

In this example, `write_partitioned` also generates `_metadata` and `_common_metadata` files, which can speed up reading the partitioned data:

```python test-set=1 order=null
write_partitioned(
    partitioned_source, "/data/partitioned_with_metadata", generate_metadata_files=True
)
```

This creates the partitioned files plus `_metadata` and `_common_metadata` files in the root directory.

## Related documentation

- [Docker bind mounts](../../../conceptual/docker-data-volumes.md)
- [Read Parquet files](../../../how-to-guides/data-import-export/parquet-import.md)
- [Export Parquet files](../../../how-to-guides/data-import-export/parquet-export.md)
- [Data Indexes](../../../how-to-guides/data-indexes.md)
- [`write`](./writeTable.md)
- [`read`](./readTable.md)
- [`ColumnInstruction`](./ColumnInstruction.md)
- [`partition_by`](../../table-operations/group-and-aggregate/partitionBy.md)
- [`TableDefinitionLike`](../../table-operations/create/TableDefinitionLike.md)
- [`col_def` Pydoc](/core/pydoc/code/deephaven.column.html#deephaven.column.col_def)
- [`RowGroupInfo` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.RowGroupInfo)
- [`S3Instructions` Pydoc](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [`write_partitioned` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.write_partitioned)
