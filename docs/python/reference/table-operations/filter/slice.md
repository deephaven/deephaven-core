---
title: slice
---

The `slice` method returns a table that is a subset of another table based on row positions.

> [!CAUTION]
> Calling `slice` on a [blink table](../../../conceptual/table-types.md#specialization-3-blink) raises an error. See [Unsupported operations](../../../conceptual/table-types.md#unsupported-operations). To work with a blink table's full history, first [convert it to an append-only table](../../../conceptual/table-types.md#create-an-append-only-table-from-a-blink-table).

## Syntax

```python syntax
table.slice(start: int, stop: int) -> Table
```

## Parameters

<ParamTable>
<Param name="start" type="int">

The row position at which the slice starts. If zero or positive, the row position is counted down from the top of the table. If negative, the row position is counted up from the bottom of the table. This position is inclusive.

</Param>
<Param name="stop" type="int">

The row position at which the slice ends. If zero or positive, the row position is counted down from the top of the table. If negative, the row position is counted up from the bottom of the table. When `start` is negative, a value of 0 means the end of the table. This position is not inclusive.

</Param>
</ParamTable>

## Returns

A new table containing the rows of the source table from position `start` (inclusive) to position `stop` (exclusive). Row positions start at 0. A negative position counts back from the end of the table, and a `stop` of 0 with a negative `start` means the end of the table. Positions that fall outside the table are clamped to the table's bounds.

If the source table is [refreshing](../../../conceptual/table-types.md), the result updates as the source changes. Each time the source table updates, the positions are resolved again against its current size, so a slice with negative positions follows the end of the table as rows are added.

The signs of `start` and `stop` determine how the two positions are counted:

- Both zero or positive: both positions are counted from the top of the table. `slice(0, N)` returns the same rows as [`head(N)`](./head.md).
- `start` zero or positive and `stop` negative: `start` is counted from the top of the table and `stop` from the bottom. For example, `slice(1, -1)` returns all rows except the first and last. If `stop` resolves to a position at or before `start`, the result is an empty table.
- Both negative: both positions are counted from the bottom of the table. For example, `slice(-2, -1)` returns the second-to-last row.
- `start` negative and `stop` 0: the slice runs from `start` to the end of the table. `slice(-N, 0)` returns the same rows as [`tail(N)`](./tail.md).
- `start` negative and `stop` positive: `start` is counted from the bottom of the table and `stop` from the top. If no rows lie between the two positions, the result is an empty table.

An error occurs if `start` is greater than `stop`, unless `start` is zero or positive and `stop` is negative. For example, `slice(5, 2)`, `slice(5, 0)`, and `slice(-1, -5)` raise an error. If `start` equals `stop`, the result is an empty table.

## When to use

On a table that is not a blink table, `slice(0, N)` returns the same rows as [`head(N)`](./head.md), and `slice(-N, 0)` returns the same rows as [`tail(N)`](./tail.md). Use [`head`](./head.md) or [`tail`](./tail.md) for rows at one end of a table. Both also work on blink tables, where `slice` raises an error. Use `slice` for a range that neither starts at the first row nor ends at the last row, such as the first four examples below.

## Examples

The following example filters the table to the middle 50 rows.

```python order=source,result
from deephaven import empty_table

source = empty_table(100).update(["X = i"])
result = source.slice(25, 75)
```

The following example uses a positive start position and negative stop position to remove the first 10 and last 10 rows of the table.

```python order=source,result
from deephaven import empty_table

source = empty_table(100).update(["X = i"])
result = source.slice(10, -10)
```

The following example uses negative start and stop positions to keep the rows from the fifth-to-last through the second-to-last.

```python order=source,result
from deephaven import empty_table

source = empty_table(100).update(["X = i"])
result = source.slice(-5, -1)
```

The following example uses a negative start position and positive stop position to return all rows starting from the seventh-to-last row through the fifth row of the table. On this 10-row table, `-7` resolves to position 3 (the seventh-to-last row), and the slice stops before position 5, so the result holds the rows at positions 3 and 4.

```python order=source,result
from deephaven import empty_table

source = empty_table(10).update(["X = i"])
result = source.slice(-7, 5)
```

`slice(0, N)` returns the same rows as [`head(N)`](./head.md), and `slice(-N, 0)` returns the same rows as [`tail(N)`](./tail.md). The following example shows the equivalence.

```python order=source,slice_head,head,slice_tail,tail
from deephaven import empty_table

source = empty_table(100).update(["X = i"])
slice_head = source.slice(0, 20)
head = source.head(20)
slice_tail = source.slice(-20, 0)
tail = source.tail(20)
```

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [`empty_table`](../create/emptyTable.md)
- [`head`](./head.md)
- [`slice_pct`](./slice-pct.md)
- [`tail`](./tail.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.slice)
