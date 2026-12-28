---
title: data_index
---

A [data index](../../how-to-guides/data-indexes.md), represented by a [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex), maps each key value in a table to the rows that contain it. The engine can use an index to locate data by key faster, so some table operations perform better when one is present. `data_index` gets the [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex) for the given key columns on a table, and can create one when none is present.

`data_index` is in the [`deephaven.experimental.data_index`](/core/pydoc/code/deephaven.experimental.data_index.html) module.

To check only whether an index exists, use [`has_data_index`](./has-data-index.md). To stop keeping an index for a table, use [`remove_data_index`](./remove-data-index.md).

## Syntax

```python syntax
data_index(
    table: Table,
    key_cols: Sequence[str],
    create_if_absent: bool = True
) -> DataIndex | None
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The table to index.

</Param>
<Param name="key_cols" type="Sequence[str]">

The names of the key column(s) to index.

</Param>
<Param name="create_if_absent" type="bool" optional>

If `True`, create the index if it does not already exist. If `False`, return the existing index, or `None` in the cases listed under [Returns](#returns). Default is `True`.

</Param>
</ParamTable>

## Returns

The [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex) whose key columns are exactly the columns in `key_cols`, in any order.

`data_index` identifies a key column by its data, not its name. For example, after [`rename_columns`](../table-operations/select/rename-columns.md), `data_index` on the new name can return the index created before the rename. That index's [`keys`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.keys) property still reports the original name.

The returned [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex) provides these properties:

- [`keys`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.keys): the names of the indexed key columns.
- [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table): the index's backing table, with one row for each unique key. It holds the key columns and a `dh_row_set` column with the row keys of the source rows that contain that key.

If `create_if_absent` is `False`, `data_index` returns `None` in any of these cases:

- No such index exists.
- The table has an index on these key columns, but the index can no longer be used. For example, some of the Parquet files behind the table are missing their [saved index](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), or the index's backing [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) failed during an update.
- The index is [refreshing](../../conceptual/table-types.md) and is no longer [live](../../conceptual/liveness-scope-concept.md).
- The index is [refreshing](../../conceptual/table-types.md) and already computed, and the calling code runs on an [update graph thread](../../conceptual/periodic-update-graph-configuration.md#updatethreads) before the index finishes updating for the current update cycle. Code inside a [table listener](../../how-to-guides/table-listeners-python.md) runs on such a thread.
- `key_cols` is empty.
- A key column does not exist, and the table is not yet set up for indexing, as described below.

Once a table is set up for indexing, a missing key column raises a `DHError` instead of returning `None`. A table is set up for indexing the first time any of these happens to it or to a table that shares its [row set](../../conceptual/table-update-model.md#describing-table-updates):

- `data_index` is called on it with `create_if_absent=True` and at least one key column, even if the call fails because a column is missing.
- It is [written to Parquet with index columns](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet).
- It is a [Parquet table](../../how-to-guides/data-import-export/parquet-import.md#read-partitioned-parquet-directories) with at least one partitioning column, such as one read from a key-value partitioned directory. Deephaven creates an index on each partitioning column. A flat partitioned directory has no partitioning columns, so it is set up for indexing only if its files have saved indexes, as described in the next item.
- It is a [static](../../conceptual/table-types.md) Parquet table that has at least one row and whose files have [saved indexes](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet) on columns the table includes.

`data_index` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the index cannot be retrieved or created. For example, it raises one when `create_if_absent` is `True` and `key_cols` is empty, or when a key column does not exist, except in the `create_if_absent=False` case listed above.

If the table has not yet assembled its rows from its source, such as a [Parquet table](../../how-to-guides/data-import-export/parquet-import.md) that no operation has read from yet, `data_index` assembles the full table before it looks for an index, even when it then returns `None`. Assembling the table finds its files and builds its [row set](../../conceptual/table-update-model.md#describing-table-updates), but does not read column data.

## How long the index is kept

When `create_if_absent` is `True`, `data_index` keeps each index it returns for the table passed to it, so other operations can use the index without a reference to the returned [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex). When `create_if_absent` is `False`, `data_index` does not change which indexes are kept. [`remove_data_index`](./remove-data-index.md) stops keeping an index for the table passed to it. How long a kept index lasts depends on the table:

- On a [static](../../conceptual/table-types.md#static-tables) table, the index lasts as long as any table that keeps it is in use.
- On a [refreshing](../../conceptual/table-types.md) table, the innermost open [liveness scope](../../conceptual/liveness-scope-concept.md) manages the returned index. The index and its backing [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) update as the table ticks, until every [liveness scope](../../conceptual/liveness-scope-concept.md) and table operation that manages the index releases it. To control when the index stops updating, create it inside a [`liveness_scope`](./liveness-scope.md).

Some derived tables, such as the results of [`update`](../table-operations/select/update.md) and [`view`](../table-operations/select/view.md), share their parent's [row set](../../conceptual/table-update-model.md#describing-table-updates). An operation on any table that shares the [row set](../../conceptual/table-update-model.md#describing-table-updates) can find an index that `data_index` created while both of these hold:

- The table still has the index's key columns, unchanged.
- The index is still kept for at least one table that shares the [row set](../../conceptual/table-update-model.md#describing-table-updates).

An index that the table's source provides, such as a [partitioning-column index](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes) or an index [saved with a Parquet table](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), lasts as long as the table. Operations find it whether or not `data_index` returned it, and [`remove_data_index`](./remove-data-index.md) raises a `DHError` for it.

If a derived table replaces a key column, for example with [`update("X = X * 2")`](../table-operations/select/update.md), operations on that table cannot find the index on that column. See [Data index inheritance](../../how-to-guides/data-indexes.md#data-index-inheritance) for which derived tables inherit an index.

## How table operations use a data index

Table operations do not take a [data index](../../how-to-guides/data-indexes.md) as an argument. An operation that can use an index finds it on the table. The [Data indexes guide](../../how-to-guides/data-indexes.md#usage-in-queries) lists every operation that can use an index.

Computing an index builds its backing [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) of unique keys and their row keys. [`where`](../table-operations/filter/where.md) uses a table-level index only after the index is computed, and never computes one itself. It can still use the index saved in each Parquet file directly. See [Persist data indexes with Parquet](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet) in the Data indexes guide. The time at which an index is computed depends on where the index comes from and on `create_if_absent`:

- When `create_if_absent` is `True` and the table's source does not provide the index, `data_index` computes the index before it returns, unless the index is already computed. Operations can use the index right away. The `data_index` call includes the time to compute the index.
- When the table's source provides the index, the index on a [partitioning column](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes) is already computed. Any other index that the source provides — such as an index [saved with a Parquet table](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet) — is computed the first time a join, sort, aggregation, or [`where_in`](../table-operations/filter/where-in.md) needs it, or when code reads its [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) property.
- When `create_if_absent` is `False`, the returned index may not be computed yet. Reading its [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) property computes it.

Which index an operation can use depends on its key columns:

- [Joins that can use an index](../../how-to-guides/data-indexes.md#join), [aggregations](../../how-to-guides/data-indexes.md#aggregate), and [`select_distinct`](../table-operations/select/select-distinct.md) need an index whose key columns exactly match theirs. So do [`partition_by`](../table-operations/group-and-aggregate/partitionBy.md), [`partitioned_agg_by`](../table-operations/group-and-aggregate/partitionedAggBy.md), [`update_by`](../table-operations/update-by-operations/updateBy.md), [`rollup`](../table-operations/create/rollup.md), and [`tree`](../table-operations/create/tree.md), which group rows the same way as an [aggregation](../../conceptual/aggregations.md). For [as-of joins](../../how-to-guides/joins-timeseries-range.md), such as [`aj`](../table-operations/join/aj.md) and [`raj`](../table-operations/join/raj.md), and for [`range_join`](../table-operations/join/range-join.md), the index must match the join's exact-match columns.
- [`where`](../table-operations/filter/where.md) can use an index whose key columns include the filtered columns. For example, an index on `X` and `Y` can speed up a [`where`](../table-operations/filter/where.md) filter on `X`.
- [`where_in`](../table-operations/filter/where-in.md) and [`where_not_in`](../table-operations/filter/where-not-in.md) can use an index on all or some of their key columns in the table being filtered, and an index on exactly the key columns of the filter table.
- A [sort](../table-operations/sort/sort.md) can use an index on all of its sort columns, or an index on its leading sort columns.

[`where`](../table-operations/filter/where.md) skips the index for some filter types. [`where`](../table-operations/filter/where.md), [`where_in`](../table-operations/filter/where-in.md), [`where_not_in`](../table-operations/filter/where-not-in.md), and [sorts](../table-operations/sort/sort.md) also skip the index when each key value covers too few rows. See the [Data indexes guide](../../how-to-guides/data-indexes.md#performance).

## Examples

The following example creates a data index on a single key column.

```python order=source_index,source
from deephaven.experimental.data_index import data_index
from deephaven import empty_table

source = empty_table(10).update("X = randomInt(0, 10)")

index = data_index(table=source, key_cols=["X"])

source_index = index.table
```

`source_index` has one row for each unique value in `X`.

The following example creates a data index on two key columns.

```python order=source_index,source
from deephaven.experimental.data_index import data_index
from deephaven import empty_table

source = empty_table(50).update(["Key1 = randomInt(0, 5)", "Key2 = randomInt(5, 8)"])

index = data_index(table=source, key_cols=["Key1", "Key2"])

source_index = index.table
```

`source_index` has one row for each unique combination of `Key1` and `Key2`.

The following example sets `create_if_absent` to `False`. No index exists on `X`, so `data_index` returns `None`.

```python order=:log,source
from deephaven.experimental.data_index import data_index
from deephaven import empty_table

source = empty_table(10).update("X = randomInt(0, 10)")

index = data_index(table=source, key_cols=["X"], create_if_absent=False)

print(index)
```

## Related documentation

- [Aggregations](../../conceptual/aggregations.md)
- [Incremental update model](../../conceptual/table-update-model.md)
- [Liveness scope concept](../../conceptual/liveness-scope-concept.md)
- [Periodic Update Graph](../../conceptual/periodic-update-graph-configuration.md)
- [Table types](../../conceptual/table-types.md)
- [Data indexes](../../how-to-guides/data-indexes.md)
- [Inexact, time-series, and range joins](../../how-to-guides/joins-timeseries-range.md)
- [Listen to ticking tables](../../how-to-guides/table-listeners-python.md)
- [Read Parquet files into Deephaven tables](../../how-to-guides/data-import-export/parquet-import.md)
- [`aj`](../table-operations/join/aj.md)
- [`empty_table`](../table-operations/create/emptyTable.md)
- [`has_data_index`](./has-data-index.md)
- [`liveness_scope`](./liveness-scope.md)
- [`partition_by`](../table-operations/group-and-aggregate/partitionBy.md)
- [`partitioned_agg_by`](../table-operations/group-and-aggregate/partitionedAggBy.md)
- [`raj`](../table-operations/join/raj.md)
- [`range_join`](../table-operations/join/range-join.md)
- [`remove_data_index`](./remove-data-index.md)
- [`rename_columns`](../table-operations/select/rename-columns.md)
- [`rollup`](../table-operations/create/rollup.md)
- [`select_distinct`](../table-operations/select/select-distinct.md)
- [`sort`](../table-operations/sort/sort.md)
- [`tree`](../table-operations/create/tree.md)
- [`update`](../table-operations/select/update.md)
- [`update_by`](../table-operations/update-by-operations/updateBy.md)
- [`view`](../table-operations/select/view.md)
- [`where`](../table-operations/filter/where.md)
- [`where_in`](../table-operations/filter/where-in.md)
- [`where_not_in`](../table-operations/filter/where-not-in.md)
- [`data_index` Pydoc](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.data_index)
- [`DataIndex` Pydoc](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
