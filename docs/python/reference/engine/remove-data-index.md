---
title: remove_data_index
---

`remove_data_index` stops keeping a table's [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex) for the given key column(s). A [data index](../../how-to-guides/data-indexes.md) maps each key value to the rows that contain it, and many [table operations](../../how-to-guides/data-indexes.md#usage-in-queries) can use one if it is present.

[`data_index`](./data-index.md) keeps each index it returns for the table passed to it, unless `create_if_absent` is `False`. `remove_data_index` reverses this for one table. It also removes an index that no table keeps, such as one that an operation created for its own use.

`remove_data_index` is in the [`deephaven.experimental.data_index`](/core/pydoc/code/deephaven.experimental.data_index.html) module.

## When to use

Use `remove_data_index` when a table no longer needs an index that [`data_index`](./data-index.md) kept for it.

## Syntax

```python syntax
remove_data_index(table: Table, key_cols: Sequence[str]) -> bool
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The table for which to stop keeping the index.

</Param>
<Param name="key_cols" type="Sequence[str]">

The names of the index's key column(s).

</Param>
</ParamTable>

## Returns

`True` if the table had a [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex) for the key column(s) that was still valid and [live](../../conceptual/liveness-scope-concept.md), and the call either stopped keeping that index for the table or removed it. This happens in two cases:

- [`data_index`](./data-index.md) kept the index for the table. The table no longer keeps it.
- No table kept the index. The call removes it.

Otherwise, `False`. For example, `remove_data_index` returns `False` in these cases:

- The table has no index for the key column(s).
- The index is kept only for other tables that share the table's [row set](../../conceptual/table-update-model.md#describing-table-updates), such as the result of [`update`](../table-operations/select/update.md) or [`view`](../table-operations/select/view.md) on the table.

A `True` result does not always mean that operations stop finding the index. See [When an index is removed](#when-an-index-is-removed).

If the table has not yet assembled its rows from its source, such as a [Parquet table](../../how-to-guides/data-import-export/parquet-import.md) that no operation has read from yet, `remove_data_index` returns `False` without checking the key columns. Otherwise, it raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) in these cases:

- The index is one that the table's source provides, such as an index [saved with a Parquet table](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet) or the index Deephaven creates for a [partitioning column](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes).
- A key column does not exist, and the table is [set up for indexing](./data-index.md#returns). For a table that is not, `remove_data_index` returns `False`.

## When an index is removed

[Data indexes](../../how-to-guides/data-indexes.md) belong to a table's [row set](../../conceptual/table-update-model.md#describing-table-updates). Some derived tables, such as the results of [`update`](../table-operations/select/update.md) and [`view`](../table-operations/select/view.md), share their parent's [row set](../../conceptual/table-update-model.md#describing-table-updates). Each of these tables finds the same index while it still has the index's key columns, unchanged.

`remove_data_index` removes the index only when no table that shares the [row set](../../conceptual/table-update-model.md#describing-table-updates) still keeps it. Until then, every such table still finds the index, including the table passed to `remove_data_index`.

Once an index is removed:

- Operations no longer find it, and [`data_index`](./data-index.md) creates a new one.
- Operations that already use the removed index continue to use it.
- On a [static](../../conceptual/table-types.md#static-tables) table, the removed index is reclaimed once nothing else references it.
- On a [refreshing](../../conceptual/table-types.md) table, the removed index can keep its backing [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) of keys and [row sets](../../conceptual/table-update-model.md#describing-table-updates) up to date until every [liveness scope](../../conceptual/liveness-scope-concept.md) and table operation that manages it releases it. To control when a refreshing index stops updating, create it inside a [`liveness_scope`](./liveness-scope.md).

## Examples

The following example creates an index on `Key`, removes it, and then tries to remove it again. The second call returns `False` because the table no longer has an index on `Key`.

```python order=:log,source
from deephaven.experimental.data_index import (
    data_index,
    has_data_index,
    remove_data_index,
)
from deephaven import empty_table

source = empty_table(10).update(["Key = i % 3", "Value = i"])

data_index(source, ["Key"])
print("Index exists:", has_data_index(source, ["Key"]))

print("Removed:", remove_data_index(source, ["Key"]))
print("Index exists after removal:", has_data_index(source, ["Key"]))
print("Removed again:", remove_data_index(source, ["Key"]))
```

The following example keeps an index on `Key` for both `source` and `derived`. Because `derived` is the result of [`update`](../table-operations/select/update.md) on `source`, the two tables share a [row set](../../conceptual/table-update-model.md#describing-table-updates). Removing the index for `derived` before `derived` keeps it returns `False`. Removing the index for `source` returns `True`. However, `source` still finds the index because the index is still kept for `derived`. Once the index is removed for `derived` too, neither table finds it.

```python order=:log,source,derived
from deephaven.experimental.data_index import (
    data_index,
    has_data_index,
    remove_data_index,
)
from deephaven import empty_table

source = empty_table(10).update(["Key = i % 3", "Value = i"])
derived = source.update("Doubled = Value * 2")

data_index(source, ["Key"])
print("Removed for derived before keeping it:", remove_data_index(derived, ["Key"]))
data_index(derived, ["Key"])

print("Removed for source:", remove_data_index(source, ["Key"]))
print("Source still has index:", has_data_index(source, ["Key"]))

print("Removed for derived:", remove_data_index(derived, ["Key"]))
print("Source has index after both removals:", has_data_index(source, ["Key"]))
print("Derived has index after both removals:", has_data_index(derived, ["Key"]))
```

## Related documentation

- [Liveness scopes](../../conceptual/liveness-scope-concept.md)
- [Table types](../../conceptual/table-types.md)
- [Incremental update model](../../conceptual/table-update-model.md)
- [Data indexes](../../how-to-guides/data-indexes.md)
- [`data_index`](./data-index.md)
- [`empty_table`](../table-operations/create/emptyTable.md)
- [`has_data_index`](./has-data-index.md)
- [`liveness_scope`](./liveness-scope.md)
- [`update`](../table-operations/select/update.md)
- [`view`](../table-operations/select/view.md)
- [`DataIndex` Pydoc](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`remove_data_index` Pydoc](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.remove_data_index)
