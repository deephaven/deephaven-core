---
title: slice_pct
---

The `slice_pct` method returns the rows of a table that fall between two fractions of the table's size, such as the rows from 10% to 70% of the way through the table.

> [!CAUTION]
> Calling `slice_pct` on a [blink table](../../../conceptual/table-types.md#specialization-3-blink) raises an error. See [Unsupported operations](../../../conceptual/table-types.md#unsupported-operations). To work with a blink table's full history, first [convert it to an append-only table](../../../conceptual/table-types.md#create-an-append-only-table-from-a-blink-table). [`tail`](./tail.md) accepts blink tables.

## Syntax

```python syntax
table.slice_pct(start_pct: float, end_pct: float) -> Table
```

## Parameters

<ParamTable>
<Param name="start_pct" type="float">

The fraction of the table's size at which the result starts (inclusive). It must be a fraction from 0.0 to 1.0, inclusive. A value outside this range raises an error.

</Param>
<Param name="end_pct" type="float">

The fraction of the table's size at which the result ends (exclusive). It must be a fraction from 0.0 to 1.0, inclusive. A value outside this range raises an error.

</Param>
</ParamTable>

## Returns

A new table containing the rows of the source table at positions `floor(start_pct * size)` through `floor(end_pct * size) - 1`. Here, `size` is the number of rows in the source table, and row positions start at 0. For example, for a table with 10 rows:

- `slice_pct(0.1, 0.7)` returns the rows at positions 1 through 6, which are the second through seventh rows.
- `slice_pct(0, 1)` returns the entire table.

If `floor(end_pct * size)` is less than or equal to `floor(start_pct * size)`, the result is empty. This always happens when `end_pct` is less than or equal to `start_pct`, and it can also happen when the two fractions are close together on a small table, such as `slice_pct(0.1, 0.15)` on a 10-row table.

Because Deephaven computes the products in floating point, a boundary can land one position earlier than exact decimal math suggests. For example, `0.29 * 100` evaluates to `28.999999999999996`, so a slice that starts at `0.29` on a 100-row table starts at position 28, not 29.

If the source table is [refreshing](../../../conceptual/table-types.md), `slice_pct` recomputes the positions from the source table's current size on every [update cycle](../../../conceptual/table-update-model.md) in which the source changes, so the rows in the result change as rows are added to or removed from the source table.

## Example

The following example applies `slice_pct(0.1, 0.7)` to a 100-row table. Because `X` holds each row's position, `result` contains the `X` values 10 through 69, which are the 11th through 70th rows.

```python order=source,result
from deephaven import empty_table

source = empty_table(100).update(["X = i"])
result = source.slice_pct(0.1, 0.7)
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [`empty_table`](../create/emptyTable.md)
- [`head_pct`](./head-pct.md)
- [`slice`](./slice.md)
- [`tail`](./tail.md)
- [`tail_pct`](./tail-pct.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.slice_pct)
