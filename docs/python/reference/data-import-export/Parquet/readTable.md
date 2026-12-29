---
title: read
---

The `read` method reads a single Parquet file, a [metadata file](../../../how-to-guides/data-import-export/parquet-formats.md#metadata-partitioned-directories), or a directory in one of the [supported file layouts](../../../how-to-guides/data-import-export/parquet-formats.md#file-layouts) into a table.

## Syntax

```python syntax
read(
    path: str,
    col_instructions: list[ColumnInstruction] | None = None,
    is_legacy_parquet: bool = False,
    is_refreshing: bool = False,
    file_layout: ParquetFileLayout | None = None,
    table_definition: TableDefinitionLike | None = None,
    special_instructions: s3.S3Instructions | None = None
) -> Table
```

## Parameters

<ParamTable>
<Param name="path" type="str">

The Parquet file, metadata file, or directory to read, as a local path or URI (such as `s3://...`).

</Param>
<Param name="col_instructions" type="list[ColumnInstruction] | None" optional>

One or more [`ColumnInstruction`](./ColumnInstruction.md) objects that say how to read particular columns. To choose how Deephaven reads an unsigned 64-bit integer (`UINT_64`) column, set `unsigned_long_target` on a [`ColumnInstruction`](./ColumnInstruction.md). See [Reading `UINT_64` as a `long`](../../../how-to-guides/data-import-export/parquet-formats.md#reading-uint_64-as-a-long). If `table_definition` is also passed, the definition sets the column's type, and `read` raises an error when `unsigned_long_target` implies a different type.

</Param>
<Param name="is_legacy_parquet" type="bool" optional>

Whether the Parquet data is in legacy Parquet format. When `True`, `read` loads `BINARY` and `FIXED_LEN_BYTE_ARRAY` columns that have no logical type annotation and no recorded codec as strings rather than as byte arrays. Some older Parquet writers store strings this way. The default is `False`.

</Param>
<Param name="is_refreshing" type="bool" optional>

Whether the Parquet data represents a refreshing source. When `True`, Deephaven checks a partitioned directory for new Parquet files and adds their rows to the table, so the result is a [refreshing table](../../../conceptual/table-types.md). `read` does not support refreshing reads of a single Parquet file or of a directory read through its metadata files. The default is `False`.

</Param>
<Param name="file_layout" type="ParquetFileLayout | None" optional>

The layout of the Parquet data, as a [`ParquetFileLayout`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.ParquetFileLayout): `SINGLE_FILE`, `FLAT_PARTITIONED`, `KV_PARTITIONED`, or `METADATA_PARTITIONED`. See [File layouts](../../../how-to-guides/data-import-export/parquet-formats.md#file-layouts). The default is `None`, which infers the layout. For how Deephaven reads a directory when `file_layout` is not set, see [Partitioned datasets](#partitioned-datasets).

</Param>
<Param name="table_definition" type="TableDefinitionLike | None" optional>

The table definition, as a [`TableDefinitionLike`](../../table-operations/create/TableDefinitionLike.md). The default is `None`, which infers the table definition from the Parquet file(s). Pass a definition to read only a subset of the columns, or to read a directory that has no Parquet files yet with `is_refreshing=True`, since Deephaven cannot infer a definition without at least one file. For a key-value partitioned directory, the definition must still include every partition key column, created with `column_type=ColumnType.PARTITIONING`. The definition can leave out data columns.

</Param>
<Param name="special_instructions" type="s3.S3Instructions | None" optional>

Special instructions for reading Parquet files, as an [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) object. These apply when reading from S3, an S3-compatible store, or Google Cloud Storage (`gs://` URIs). The default is `None`.

</Param>
</ParamTable>

## Returns

A new table from a Parquet file, metadata file, or directory with a recognized layout.

## Examples

> [!NOTE]
> All examples except [S3 and Google Cloud Storage](#s3-and-google-cloud-storage) use data mounted in `/data` in Deephaven. For how this location maps to a directory on the host filesystem, see [Docker bind mounts](../../../conceptual/docker-data-volumes.md). The single Parquet file and partitioned dataset examples use data in [Deephaven's example repository](https://github.com/deephaven/examples). Follow the instructions in [Launch Deephaven from pre-built images](../../../getting-started/docker-install.md) to download and manage the example data.

### Single Parquet file

In this example, `read` loads the file `/data/examples/Taxi/parquet/taxi.parquet` into a Deephaven table.

```python
from deephaven.parquet import read

source = read("/data/examples/Taxi/parquet/taxi.parquet")
```

### Compression codec

In this example, [`write`](./writeTable.md) creates the file `/data/output_GZIP.parquet` with `GZIP` compression, and `read` loads it into a Deephaven table. `read` detects the compression codec from the file, so the codec is not passed to `read`.

```python order=source,result
from deephaven.parquet import read, write
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "B", "C", "B", "A", "B", "B", "C"]),
        int_col("Y", [2, 4, 2, 1, 2, 3, 4, 2, 3]),
        int_col("Z", [55, 76, 20, 4, 230, 50, 73, 137, 214]),
    ]
)

write(source, "/data/output_GZIP.parquet", compression_codec_name="GZIP")

result = read("/data/output_GZIP.parquet")
```

### Partitioned datasets

In this example, `read` loads the directory `/data/examples/Pems/parquet/pems` into a Deephaven table.

```python order=null
from deephaven.parquet import read

source = read("/data/examples/Pems/parquet/pems")
```

![The above `source` table](../../../assets/reference/data-import-export/readTable3.png)

The `pems` directory contains `_metadata` and `_common_metadata` files, so `read` uses them to find the data files. The resulting table has no `station` column, even though the data files sit in `station=<id>` subdirectories. Some frameworks write `_metadata` and `_common_metadata` files alongside a partitioned dataset. Deephaven can use these files to load the dataset more quickly, but it does not need them. For what each file contains and how Deephaven uses it, see [Metadata-partitioned directories](../../../how-to-guides/data-import-export/parquet-formats.md#metadata-partitioned-directories).

> [!WARNING]
> When `file_layout` is not set, `read` chooses how to read a directory as follows:
>
> - **With a `_metadata` file:** Deephaven reads the Parquet files that `_metadata` lists and does not search the directory.
> - **Without a `_metadata` file:** Deephaven searches the directory and its subdirectories and reads every file whose name ends in `.parquet`. Each subdirectory that contains Parquet files must be named `key=value`, and every Parquet file must be at the same depth. Otherwise, `read` raises an error or, for some mixed-depth layouts, loads rows with a null partition value. On the local filesystem, `read` skips files and subdirectories whose names start with `.`.
>
> Unless `table_definition` is passed, Deephaven infers the table definition from the metadata files or, without them, from one of the Parquet files, so all of the files should have the same schema.

### Refreshing tables

The following example set reads a partitioned directory into a [refreshing table](../../../conceptual/table-types.md).

First, the example empties `/data/grades` so that earlier runs leave no extra files. Then [`write`](./writeTable.md) writes two tables to `part1.parquet` and `part2.parquet` in `/data/grades`. Each file is one partition of the dataset. Then `read` reads the directory twice: once with `is_refreshing=True` and once with `is_refreshing=False`.

```python test-set=1 order=null ticking-table
from deephaven import new_table
from deephaven.column import int_col, double_col, string_col
from deephaven.parquet import read, write
import shutil

# Start from an empty directory
shutil.rmtree("/data/grades", ignore_errors=True)

# Create new tables
grades1 = new_table(
    [
        string_col("Name", ["Ashton", "Jeffrey", "Samantha", "Zachary"]),
        int_col("Test1", [92, 78, 87, 74]),
        int_col("Test2", [94, 88, 81, 70]),
        int_col("Average", [93, 83, 84, 72]),
        double_col("GPA", [3.9, 2.9, 3.0, 1.8]),
    ]
)
grades2 = new_table(
    [
        string_col("Name", ["Josh", "Martin", "Mariah", "Rick"]),
        int_col("Test1", [67, 92, 87, 54]),
        int_col("Test2", [97, 99, 92, 63]),
        int_col("Average", [82, 96, 90, 59]),
        double_col("GPA", [4.0, 3.2, 3.6, 2.7]),
    ]
)

# Write both tables to Parquet files
write(grades1, "/data/grades/part1.parquet")
write(grades2, "/data/grades/part2.parquet")

# Read the directory as a refreshing table and as a static table
refreshing_result = read(path="/data/grades/", is_refreshing=True)

static_result = read(path="/data/grades/", is_refreshing=False)
```

![The four above tables, displayed in a 2x2 grid in the Deephaven UI](../../../assets/reference/data-import-export/parquet-isrefreshing-1.png)

Finally, copying `part1.parquet` to `part3.parquet` adds a third partition. Only `refreshing_result` picks up the new file's rows. By default, this can take up to a minute.

```python test-set=1 order=null
# Make a third partition by copying the first
shutil.copyfile("/data/grades/part1.parquet", "/data/grades/part3.parquet")
```

![`refreshing_result` displayed beside `static_result`](../../../assets/reference/data-import-export/parquet-isrefreshing-3.png)

### S3 and Google Cloud Storage

Deephaven can read Parquet files from the local filesystem, [S3](https://aws.amazon.com/s3/) and S3-compatible storage, and Google Cloud Storage (`gs://`).

To set the region, credentials, endpoint, or read tuning for S3, pass an [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) object as `special_instructions`. Without one, Deephaven uses default S3 instructions. These take the region and credentials from the environment and use anonymous access when no credentials are found. For `gs://` URIs, the default endpoint is Google Cloud Storage. For each [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) argument and its default, see [Special instructions (S3 and GCS)](../../../how-to-guides/data-import-export/parquet-import.md#special-instructions-s3-and-gcs).

The following code block reads a Parquet file from an S3-compatible bucket, with basic credentials and an endpoint override.

```python docker-config=rustfs order=grades
from deephaven import parquet
from deephaven.experimental import s3
from datetime import timedelta

grades = parquet.read(
    "s3://example-bucket/grades/grades.parquet",
    special_instructions=s3.S3Instructions(
        region_name="us-east-1",
        credentials=s3.Credentials.basic(
            access_key_id="example_username", secret_access_key="example_password"
        ),
        endpoint_override="http://rustfs.example.com:9000",
        read_ahead_count=8,
        fragment_size=65536,
        read_timeout=timedelta(seconds=10),
    ),
)
```

## Related documentation

- [Docker bind mounts](../../../conceptual/docker-data-volumes.md)
- [Table types](../../../conceptual/table-types.md)
- [Launch Deephaven from pre-built images](../../../getting-started/docker-install.md)
- [Read Parquet files](../../../how-to-guides/data-import-export/parquet-import.md)
- [Supported Parquet formats](../../../how-to-guides/data-import-export/parquet-formats.md)
- [Export Parquet files](../../../how-to-guides/data-import-export/parquet-export.md)
- [Import Parquet into Deephaven video](https://youtu.be/k4gI6hSZ2Jc)
- [`write`](./writeTable.md)
- [`ColumnInstruction`](./ColumnInstruction.md)
- [`TableDefinitionLike`](../../table-operations/create/TableDefinitionLike.md)
- [`ParquetFileLayout` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.ParquetFileLayout)
- [`S3Instructions` Pydoc](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [`read` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.read)
