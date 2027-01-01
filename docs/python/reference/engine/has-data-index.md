---
title: has_data_index
---

`has_data_index` checks if a table has a [data index](../../how-to-guides/data-indexes.md) ([`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex)) for the given key column(s). A data index maps each key value to the rows that contain it, and many table operations can use one if it is present. To retrieve the index itself without creating one, use [`data_index`](./data-index.md) with `create_if_absent=False`. `has_data_index` is in the [`deephaven.experimental.data_index`](/core/pydoc/code/deephaven.experimental.data_index.html) module.

## Syntax

```python syntax
has_data_index(table: Table, key_cols: Sequence[str]) -> bool
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The table to check.

</Param>
<Param name="key_cols" type="Sequence[str]">

The names of the key column(s) to check.

</Param>
</ParamTable>

## Returns

`True` if the table has a [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex) whose key columns are exactly `key_cols`, in any order, and that index is still valid and [live](../../conceptual/liveness-scope-concept.md); `False` otherwise, including when `key_cols` is empty. Inside a [table listener](../../how-to-guides/table-listeners-python.md), the result can be `True` even though [`data_index`](./data-index.md#returns) returns `None`, because the index has not finished updating for the current update cycle.

A table can have a data index that [`data_index`](./data-index.md) did not create for it. Deephaven creates one for each [partitioning column](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes), registers [indexes saved with Parquet files](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), and some derived tables [inherit their parent's indexes](../../how-to-guides/data-indexes.md#data-index-inheritance).

`has_data_index` raises an error if a name in `key_cols` is not a column of the table. This does not apply to a table that is not yet [set up for indexing](./data-index.md#returns). For such a table, `has_data_index` returns `False` instead, even when a column name is misspelled.

The result describes the table at the time of the call. A later call for the same key column(s) can return `False` in these cases:

- [`remove_data_index`](./remove-data-index.md) removed the index.
- On a [refreshing](../../conceptual/table-types.md) table, the index's backing table failed during an update.
- On a refreshing table, every [liveness scope](../../conceptual/liveness-scope-concept.md) and table operation that manages the index released it.
- On a [static](../../conceptual/table-types.md) table, the index was kept only for other tables that share this table's [row set](../../conceptual/table-update-model.md#describing-table-updates), and none of those tables is still in use.

## Examples

The following example uses [`data_index`](./data-index.md) to create an index on `Key1` and then checks three sets of key columns. Only the check for `Key1` returns `True`. The check for `Key2` alone and the check for `Key1` and `Key2` together both return `False`, because `has_data_index` looks only for an index whose key columns are exactly the given columns.

```python order=:log,source
from deephaven.experimental.data_index import data_index, has_data_index
from deephaven import empty_table

source = empty_table(10).update(["Key1 = i % 3", "Key2 = i % 2", "Value = i"])

data_index(source, ["Key1"])

print(f"Index exists on Key1: {has_data_index(source, ['Key1'])}")
print(f"Index exists on Key2: {has_data_index(source, ['Key2'])}")
print(f"Index exists on Key1, Key2: {has_data_index(source, ['Key1', 'Key2'])}")
```

## Related documentation

- [Incremental update model](../../conceptual/table-update-model.md)
- [Liveness scopes](../../conceptual/liveness-scope-concept.md)
- [Table types](../../conceptual/table-types.md)
- [Data indexes](../../how-to-guides/data-indexes.md)
- [Listen to ticking tables](../../how-to-guides/table-listeners-python.md)
- [`data_index`](./data-index.md)
- [`empty_table`](../table-operations/create/emptyTable.md)
- [`remove_data_index`](./remove-data-index.md)
- [`update`](../table-operations/select/update.md)
- [`view`](../table-operations/select/view.md)
- [`DataIndex` Pydoc](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex)
- [`has_data_index` Pydoc](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.has_data_index)
