---
title: merge_sorted
---

`merge_sorted` combines tables that are each already sorted on a key column into one table sorted on that column, by interleaving their rows. It raises an error if any source table is [ticking](../../../conceptual/table-update-model.md). `merge_sorted` typically does less work than using [`merge`](./merge.md) followed by [`sort`](../sort/sort.md).

## Syntax

```python syntax
merge_sorted(tables: Sequence[Table], order_by: str) -> Table
```

## Parameters

<ParamTable>
<Param name="tables" type="Sequence[Table]">

Source tables to be merged.

- The tables to be merged must include the same columns of the same type.
- Each table must already be sorted in ascending order by `order_by`. Otherwise, the order of the result is undefined.
- Every element must be a table. `None` raises an error.
- The key column must not contain null values. A null can raise an error, even in a sorted table.

</Param>
<Param name="order_by" type="str">

The key column. Every source table must already be sorted by it, and `merge_sorted` interleaves rows by its values. It cannot be an array column, such as `int[]`. To combine tables in the order of an array column, use [`merge`](./merge.md) followed by [`sort`](../sort/sort.md).

</Param>
</ParamTable>

## Returns

A new table that holds the rows of every source table, sorted by the key column.

## Examples

The following example combines `source1` and `source2`, which are each already sorted by the `Letter` column, into one table sorted by `Letter`.

```python order=source1,source2,result
from deephaven import merge_sorted, new_table
from deephaven.column import int_col, string_col

source1 = new_table(
    [string_col("Letter", ["A", "D", "E"]), int_col("Number", [3, 4, 7])]
)
source2 = new_table(
    [string_col("Letter", ["B", "C", "D"]), int_col("Number", [1, 2, 5])]
)

result = merge_sorted([source1, source2], "Letter")
```

The following example combines three tables that are each already sorted by the `Number` column.

```python order=source1,source2,source3,result
from deephaven import merge_sorted, new_table
from deephaven.column import int_col, string_col

source1 = new_table(
    [string_col("Letter", ["A", "C", "G"]), int_col("Number", [1, 6, 9])]
)
source2 = new_table(
    [string_col("Letter", ["B", "D", "G"]), int_col("Number", [3, 5, 8])]
)
source3 = new_table(
    [string_col("Letter", ["D", "E", "F"]), int_col("Number", [2, 4, 7])]
)

result = merge_sorted([source1, source2, source3], "Number")
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create static tables](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Merge tables](../../../how-to-guides/merge-tables.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [`int_col`](../create/intCol.md)
- [`merge`](./merge.md)
- [`new_table`](../create/newTable.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [`merge_sorted` Pydoc](/core/pydoc/code/deephaven.table_factory.html#deephaven.table_factory.merge_sorted)
