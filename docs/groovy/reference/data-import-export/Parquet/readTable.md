---
title: readTable
---

The `readTable` method reads a single Parquet file, a [metadata file](../../../how-to-guides/data-import-export/parquet-formats.md#metadata-partitioned-directories), or a directory in one of the [supported file layouts](../../../how-to-guides/data-import-export/parquet-formats.md#file-layouts) into a Deephaven table.

## Syntax

```groovy syntax
ParquetTools.readTable(source)
ParquetTools.readTable(source, readInstructions)
ParquetTools.readTable(locationKeyFinder, readInstructions)
```

## Parameters

<ParamTable>
<Param name="source" type="String">

The Parquet file, metadata file, or directory to read, as a local path or URI (such as `s3://...`).

</Param>
<Param name="readInstructions" type="ParquetInstructions" optional>

A [`ParquetInstructions`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html) object that customizes how `readTable` reads the data. Its builder methods include:

- [`setIsRefreshing`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setIsRefreshing(boolean)): whether to check a partitioned directory for new Parquet files, which makes the result a refreshing table
- [`setFileLayout`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setFileLayout(io.deephaven.parquet.table.ParquetInstructions.ParquetFileLayout)): which file layout to use
- [`setTableDefinition`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setTableDefinition(io.deephaven.engine.table.TableDefinition)): which table definition to use, for example to read only a subset of the columns or to read an empty directory as a refreshing table, since Deephaven cannot infer a definition without at least one file. For a key-value partitioned directory, the definition must still include every partition key column as a partitioning column, for example `ColumnDefinition.ofInt("Year").withPartitioning()`. The definition can leave out data columns.
- [`setSpecialInstructions`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setSpecialInstructions(java.lang.Object)): how to access S3 or Google Cloud Storage
- [`addColumnNameMapping`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#addColumnNameMapping(java.lang.String,java.lang.String)): which Deephaven column name to give a Parquet column
- [`setUnsignedLongTarget`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setUnsignedLongTarget(java.lang.String,io.deephaven.parquet.table.ParquetInstructions.UnsignedLongTarget)): which type to read an unsigned 64-bit integer (`UINT_64`) column as. See [Reading `UINT_64` as a `long`](../../../how-to-guides/data-import-export/parquet-formats.md#reading-uint_64-as-a-long).

`readTable` does not support refreshing reads of a single Parquet file or of a directory read through its metadata files. For how Deephaven reads a directory when no file layout is set, see [Partitioned datasets](#partitioned-datasets).

[`ParquetTools.LEGACY`](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html#LEGACY) is a predefined instance that loads `BINARY` and `FIXED_LEN_BYTE_ARRAY` columns that have no logical type annotation and no recorded codec as strings rather than as byte arrays. Some older Parquet writers store strings this way.

For every reading option, see [Reading options](../../../how-to-guides/data-import-export/parquet-instructions.md#reading-options).

</Param>
<Param name="locationKeyFinder" type="TableLocationKeyFinder<ParquetTableLocationKey>">

An advanced alternative to `source`: a [`TableLocationKeyFinder`](/core/javadoc/io/deephaven/engine/table/impl/locations/impl/TableLocationKeyFinder.html) that supplies the Parquet files to read. Most users pass `source` instead. With `locationKeyFinder`, `readInstructions` is required.

</Param>
</ParamTable>

## Returns

A new Deephaven table from a Parquet file, metadata file, or directory with a recognized layout.

## Examples

> [!NOTE]
> All examples except [S3 and Google Cloud Storage](#s3-and-google-cloud-storage) use data mounted in `/data` in Deephaven. For how this location maps to a directory on the host filesystem, see [Docker bind mounts](../../../conceptual/docker-data-volumes.md). The single Parquet file and partitioned dataset examples use data in [Deephaven's example repository](https://github.com/deephaven/examples). Follow the instructions in [Launch Deephaven from pre-built images](../../../getting-started/docker-install.md) to download and manage the example data.

### Single Parquet file

In this example, `readTable` loads the file `/data/examples/Taxi/parquet/taxi.parquet` into a Deephaven table.

```groovy
import io.deephaven.parquet.table.ParquetTools

source = ParquetTools.readTable("/data/examples/Taxi/parquet/taxi.parquet")
```

### Compression codec

In this example, [`writeTable`](./writeTable.md) creates the file `/data/output_GZIP.parquet` with `GZIP` compression, and `readTable` loads it into a Deephaven table. `readTable` detects the compression codec from the file, so the read instructions do not need to specify the codec.

```groovy order=source,result
import io.deephaven.parquet.table.ParquetTools

source = newTable(
    stringCol("X", "A", "B", "B", "C", "B", "A", "B", "B", "C"),
    intCol("Y", 2, 4, 2, 1, 2, 3, 4, 2, 3),
    intCol("Z", 55, 76, 20, 4, 230, 50, 73, 137, 214)
)

ParquetTools.writeTable(source, "/data/output_GZIP.parquet", ParquetTools.GZIP)

result = ParquetTools.readTable("/data/output_GZIP.parquet")
```

### Partitioned datasets

In this example, `readTable` loads the directory `/data/examples/Pems/parquet/pems` into a Deephaven table.

```groovy order=null
import io.deephaven.parquet.table.ParquetTools

source = ParquetTools.readTable("/data/examples/Pems/parquet/pems")
```

![The above `source` table](../../../assets/reference/data-import-export/readTable3.png)

The `pems` directory contains `_metadata` and `_common_metadata` files, so `readTable` uses them to find the data files. The resulting table has no `station` column, even though the data files sit in `station=<id>` subdirectories. Some frameworks write `_metadata` and `_common_metadata` files alongside a partitioned dataset. Deephaven can use these files to load the dataset more quickly, but it does not need them. For what each file contains and how Deephaven uses it, see [Metadata-partitioned directories](../../../how-to-guides/data-import-export/parquet-formats.md#metadata-partitioned-directories).

> [!WARNING]
> When the read instructions do not set a file layout, `readTable` chooses how to read a directory as follows:
>
> - **With a `_metadata` file:** Deephaven reads the Parquet files that `_metadata` lists and does not search the directory.
> - **Without a `_metadata` file:** Deephaven searches the directory and its subdirectories and reads every file whose name ends in `.parquet`. Each subdirectory that contains Parquet files must be named `key=value`, and every Parquet file must be at the same depth. Otherwise, `readTable` throws an exception or, for some mixed-depth layouts, loads rows with a null partition value. On the local filesystem, `readTable` skips files and subdirectories whose names start with `.`.
>
> Unless the read instructions set a table definition, Deephaven infers the table definition from the metadata files or, without them, from one of the Parquet files, so all of the files should have the same schema.

### Refreshing tables

The following example set reads a partitioned directory into a [refreshing table](../../../conceptual/table-types.md). To make the result refresh, pass [`ParquetInstructions`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html) built with [`setIsRefreshing(true)`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setIsRefreshing(boolean)).

First, the example empties `/data/grades` so that earlier runs leave no extra files. Then [`writeTable`](./writeTable.md) writes two tables to `part1.parquet` and `part2.parquet` in `/data/grades`. Each file is one partition of the dataset. Then `readTable` reads the directory twice: once with the refreshing instructions and once without them.

```groovy test-set=1 order=null ticking-table
import io.deephaven.parquet.table.ParquetInstructions
import io.deephaven.parquet.table.ParquetTools

// Start from an empty directory
new File("/data/grades").deleteDir()

// Create new tables
grades1 = newTable(
    stringCol("Name", "Ashton", "Jeffrey", "Samantha", "Zachary"),
    intCol("Test1", 92, 78, 87, 74),
    intCol("Test2", 94, 88, 81, 70),
    intCol("Average", 93, 83, 84, 72),
    doubleCol("GPA", 3.9, 2.9, 3.0, 1.8)
)
grades2 = newTable(
    stringCol("Name", "Josh", "Martin", "Mariah", "Rick"),
    intCol("Test1", 67, 92, 87, 54),
    intCol("Test2", 97, 99, 92, 63),
    intCol("Average", 82, 96, 90, 59),
    doubleCol("GPA", 4.0, 3.2, 3.6, 2.7)
)

// Write both tables to Parquet files
ParquetTools.writeTable(grades1, "/data/grades/part1.parquet")
ParquetTools.writeTable(grades2, "/data/grades/part2.parquet")

// Read the directory as a refreshing table and as a static table
refreshingInstructions = ParquetInstructions.builder().setIsRefreshing(true).build()
refreshingResult = ParquetTools.readTable("/data/grades/", refreshingInstructions)

staticResult = ParquetTools.readTable("/data/grades/")
```

Finally, copying `part1.parquet` to `part3.parquet` adds a third partition. Only `refreshingResult` picks up the new file's rows. By default, this can take up to a minute.

```groovy test-set=1 order=null
import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardCopyOption

// Make a third partition by copying the first
Files.copy(
    Paths.get("/data/grades/part1.parquet"),
    Paths.get("/data/grades/part3.parquet"),
    StandardCopyOption.REPLACE_EXISTING
)
```

### S3 and Google Cloud Storage

Deephaven can read Parquet files from the local filesystem, [S3](https://aws.amazon.com/s3/) and S3-compatible storage, and Google Cloud Storage (`gs://`).

To set the region, credentials, endpoint, or read tuning for S3, pass an [`S3Instructions`](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html) object to [`setSpecialInstructions`](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.Builder.html#setSpecialInstructions(java.lang.Object)). Without one, Deephaven uses default S3 instructions. These take the region and credentials from the environment and use anonymous access when no credentials are found. For `gs://` URIs, the default endpoint is Google Cloud Storage. For each [`S3Instructions`](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html) option and its default, see the [`S3Instructions` section of the Parquet instructions guide](../../../how-to-guides/data-import-export/parquet-instructions.md#s3instructions).

The following code block reads a Parquet file from an S3-compatible bucket, with basic credentials and an endpoint override.

```groovy docker-config=rustfs order=grades
import io.deephaven.parquet.table.ParquetInstructions
import io.deephaven.extensions.s3.S3Instructions
import io.deephaven.parquet.table.ParquetTools
import io.deephaven.extensions.s3.Credentials

s3Instructions = S3Instructions.builder()
    .regionName("us-east-1")
    .endpointOverride("http://rustfs.example.com:9000")
    .credentials(Credentials.basic("example_username", "example_password"))
    .readAheadCount(8)
    .fragmentSize(65536)
    .readTimeout(parseDuration("PT10s"))
    .build()

parquetInstructions = ParquetInstructions.builder()
    .setSpecialInstructions(s3Instructions)
    .build()

grades = ParquetTools.readTable("s3://example-bucket/grades/grades.parquet", parquetInstructions)
```

## Related documentation

- [Docker bind mounts](../../../conceptual/docker-data-volumes.md)
- [Table types](../../../conceptual/table-types.md)
- [Launch Deephaven from pre-built images](../../../getting-started/docker-install.md)
- [Read Parquet files](../../../how-to-guides/data-import-export/parquet-import.md)
- [Parquet instructions](../../../how-to-guides/data-import-export/parquet-instructions.md)
- [Supported Parquet formats](../../../how-to-guides/data-import-export/parquet-formats.md)
- [Export Parquet files](../../../how-to-guides/data-import-export/parquet-export.md)
- [Import Parquet into Deephaven video](https://youtu.be/k4gI6hSZ2Jc)
- [`writeTable`](./writeTable.md)
- [`ParquetTools.readTable` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html#readTable(java.lang.String))
- [`ParquetInstructions` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetInstructions.html)
- [`S3Instructions` Javadoc](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html)
- [`TableLocationKeyFinder` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/locations/impl/TableLocationKeyFinder.html)
