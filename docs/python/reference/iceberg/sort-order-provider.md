---
title: SortOrderProvider
---

The `SortOrderProvider` class specifies the sort order to use when writing data to an Iceberg table from Deephaven. It selects a sort order by ID, uses the table's default sort order, or writes unsorted data. A provider can also override the sort order ID written to the table and control whether creating a writer fails when the sort order cannot be applied to the data being written.

Pass a `SortOrderProvider` as the `sort_order_provider` argument of [`TableParquetWriterOptions`](./table-parquet-writer-options.md) to control the sort order of data written from Deephaven tables to Iceberg. If `sort_order_provider` is omitted, Deephaven uses the table's default sort order. Deephaven resolves the sort order when it creates the [`IcebergTableWriter`](./iceberg-table-writer.md), and the resolved order does not change if the table's sort order changes later.

## Syntax

Construct a `SortOrderProvider` with one of the following class methods. Optionally, call `with_id` to get a provider that records a different sort order ID, or call `with_fail_on_unmapped` to set the provider's failure behavior:

```python syntax
SortOrderProvider.from_sort_id(sort_order_id: int) -> SortOrderProvider
SortOrderProvider.use_table_default() -> SortOrderProvider
SortOrderProvider.unsorted() -> SortOrderProvider

provider.with_id(sort_order_id: int) -> SortOrderProvider
provider.with_fail_on_unmapped(fail_on_unmapped: bool) -> SortOrderProvider
```

## Constructors

- [`from_sort_id`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SortOrderProvider.from_sort_id): Selects a sort order by its ID from the Iceberg table metadata. Creating a writer fails if no sort order with that ID exists in the table.
- [`use_table_default`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SortOrderProvider.use_table_default): Uses the table's default sort order. If the table has no sort order, Deephaven writes the data without sorting it.
- [`unsorted`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SortOrderProvider.unsorted): Writes data without sorting it.

## Methods

- [`with_id`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SortOrderProvider.with_id): Returns a new sort order provider that sorts on the existing provider's columns but writes the given sort order ID to the Iceberg table.
- [`with_fail_on_unmapped`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SortOrderProvider.with_fail_on_unmapped): Sets whether creating a writer fails when the provider's sort order cannot be applied to the data being written.

For `with_id`, the existing provider's sort order must satisfy the sort order with the given ID, or creating a writer fails. For example, sorting by columns `A`, `B`, and `C` satisfies a sort order on `A` and `B` when `A` and `B` come first, in that order, with the same directions, null orders, and transforms in both sort orders. Deephaven writes the ID only when it can [declare the sort order](#sort-order-metadata) in the data file.

For `with_fail_on_unmapped`, a sort order cannot be applied when a sort column is not in the table definition being written, or when a sort field is neither ascending with nulls first nor descending with nulls last.

Unlike `with_id`, `with_fail_on_unmapped` changes the existing provider in place and returns a provider backed by that same object. Calling it on a provider returned by `with_id` also changes the provider that `with_id` was called on. Calling it on a provider created with `unsorted`, or on a `with_id` provider built from one, raises an error.

## Parameters

<ParamTable>
<Param name="sort_order_id" type="int">

For `from_sort_id`, the ID of the sort order to sort by, as defined in the Iceberg table's metadata.

For `with_id`, the sort order ID to record in the Iceberg table.

</Param>
<Param name="fail_on_unmapped" type="bool">

Used by `with_fail_on_unmapped`. If `True` (the default), creating a writer fails when the sort order cannot be applied to the data being written. If `False` and the sort order cannot be applied, Deephaven writes the data without sorting it.

</Param>
</ParamTable>

## Sort order metadata

Deephaven sorts the data it writes by the source columns of the resolved sort order's fields, comparing column values rather than transformed values. Its ordering matches the Iceberg specification's only for some column types. For example, Deephaven orders strings and floating-point values differently. Other engines that read the table rely on a data file's declared sort order following the Iceberg specification's ordering, so Deephaven declares a sort order only when its own ordering agrees with the specification's.

The sort order to record is the one whose ID was passed to `with_id`, or the resolved sort order if `with_id` was not used. Each new data file declares that sort order in the Iceberg metadata only when Deephaven sorted the data and every field of the sort order meets both of these conditions:

- The field is on a boolean, integer, date, time, or timestamp column.
- The field uses the [identity transform](https://iceberg.apache.org/spec/#partition-transforms). The last field may instead use any order-preserving transform, such as `day`.

Otherwise, the data file declares no sort order.

Whether or not the data file declares a sort order, Deephaven records the leading sort column in Deephaven-specific metadata in each data file it sorts.

## Examples

The following example creates a [`TableParquetWriterOptions`](./table-parquet-writer-options.md) that writes data using the table's default sort order. This is equivalent to omitting `sort_order_provider`:

```python order=null
from deephaven.experimental import iceberg
from deephaven import dtypes as dht

source_def = {"ID": dht.int32, "Name": dht.string, "Value": dht.double}

sort_order_provider = iceberg.SortOrderProvider.use_table_default()
writer_options = iceberg.TableParquetWriterOptions(
    table_definition=source_def, sort_order_provider=sort_order_provider
)
```

The following example selects a sort order by ID and writes unsorted data instead of failing when that sort order cannot be applied. Sort order ID `1` is a placeholder for an ID that exists in the table:

```python order=null
from deephaven.experimental import iceberg
from deephaven import dtypes as dht

source_def = {"ID": dht.int32, "Name": dht.string, "Value": dht.double}

sort_order_provider = iceberg.SortOrderProvider.from_sort_id(1).with_fail_on_unmapped(
    False
)
writer_options = iceberg.TableParquetWriterOptions(
    table_definition=source_def, sort_order_provider=sort_order_provider
)
```

The following example sorts by the columns of sort order `2` but records sort order ID `1` in the Iceberg table. Both IDs are placeholders for IDs that exist in the table, and sort order `2` must satisfy sort order `1`:

```python order=null
from deephaven.experimental import iceberg
from deephaven import dtypes as dht

source_def = {"ID": dht.int32, "Name": dht.string, "Value": dht.double}

sort_order_provider = iceberg.SortOrderProvider.from_sort_id(2).with_id(1)
writer_options = iceberg.TableParquetWriterOptions(
    table_definition=source_def, sort_order_provider=sort_order_provider
)
```

The following example writes data without sorting it:

```python order=null
from deephaven.experimental import iceberg
from deephaven import dtypes as dht

source_def = {"ID": dht.int32, "Name": dht.string, "Value": dht.double}

sort_order_provider = iceberg.SortOrderProvider.unsorted()
writer_options = iceberg.TableParquetWriterOptions(
    table_definition=source_def, sort_order_provider=sort_order_provider
)
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`adapter`](./adapter.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`SchemaProvider`](./schema-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SortOrderProvider)
