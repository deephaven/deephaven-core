---
title: sort
---

`sort` returns a new [partitioned table](../../../how-to-guides/partitioned-tables.md) with its constituent tables in a different order. A constituent table is one of the tables that a partitioned table holds.

It works like the table operation [`sort`](../sort/sort.md) applied to the partitioned table's underlying [`table`](./metadata-methods.md#table), which has one row for each constituent. The rows inside each constituent are not sorted. To sort those rows, use [`sort`](../sort/sort.md) with a [`proxy`](./proxy.md) or in a [`transform`](./transform.md).

The order of the constituents determines the order of the rows that [`merge`](./partitioned-table-merge.md) returns.

## Syntax

```python syntax
sort(
    order_by: str | Sequence[str],
    order: SortDirection | Sequence[SortDirection] | None = None,
) -> PartitionedTable
```

## Parameters

<ParamTable>
<Param name="order_by" type="str | Sequence[str]">

The column(s) of the underlying [`table`](./metadata-methods.md#table) to sort by, such as the key columns. Sorting by the [constituent column](./metadata-methods.md#constituent_column) raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
<Param name="order" type="SortDirection | Sequence[SortDirection] | None" optional>

The [`SortDirection`](/core/pydoc/code/deephaven.html#deephaven.SortDirection) for each column in `order_by`. The number of directions must be the same as the number of columns. The default is `None`, which sorts every column in ascending order.

</Param>
</ParamTable>

## Returns

A new [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable) with its constituent tables in sorted order.

## Examples

The following example partitions `source` by `IntCol`, then sorts the partitioned table by that key column in descending order. `result_unsorted` and `result_sorted` are the underlying tables before and after the sort.

```python order=result_sorted,result_unsorted,source
from deephaven import empty_table
from deephaven import SortDirection

source = empty_table(12).update(["IntCol = i % 4", "Value = i"])
partitioned_table = source.partition_by(["IntCol"])

result_unsorted = partitioned_table.table
result_sorted = partitioned_table.sort(
    order_by="IntCol", order=SortDirection.DESCENDING
).table
```

The following example partitions a source table by two key columns. It then sorts the partitioned table in ascending order on `Exchange` and descending order on `Coin`.

```python order=result_sorted,result_unsorted,source
from deephaven.column import double_col, string_col
from deephaven import SortDirection
from deephaven import new_table

exchanges = ["Kraken", "Coinbase", "Coinbase", "Kraken", "Kraken", "Kraken", "Coinbase"]
coins = ["BTC", "ETH", "DOGE", "ETH", "DOGE", "BTC", "BTC"]
prices = [30100.5, 1741.91, 0.068, 1739.82, 0.065, 30097.96, 30064.25]

source = new_table(
    cols=[
        string_col(name="Exchange", data=exchanges),
        string_col(name="Coin", data=coins),
        double_col(name="Price", data=prices),
    ]
)

partitioned_table = source.partition_by(by=["Exchange", "Coin"])

result_unsorted = partitioned_table.table
result_sorted = partitioned_table.sort(
    order_by=["Exchange", "Coin"],
    order=[SortDirection.ASCENDING, SortDirection.DESCENDING],
).table
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`double_col`](../create/doubleCol.md)
- [`empty_table`](../create/emptyTable.md)
- [`merge`](./partitioned-table-merge.md)
- [`new_table`](../create/newTable.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`PartitionedTable` metadata properties](./metadata-methods.md)
- [`proxy`](./proxy.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [`transform`](./transform.md)
- [`update`](../select/update.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`SortDirection` Pydoc](/core/pydoc/code/deephaven.html#deephaven.SortDirection)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.sort)
