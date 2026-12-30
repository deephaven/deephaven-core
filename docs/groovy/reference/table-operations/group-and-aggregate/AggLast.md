---
title: AggLast
---

`AggLast` returns an aggregation that computes the last value of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes the last value separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

The last value is the value in the last row of the group, in the order the rows appear in the source table. Row order decides which row is last, not values in the data such as timestamps. `AggLast` does not skip null values: the result is the last row's value even when that value is null. It works on columns of any type.

- **[Refreshing tables](../../../conceptual/table-types.md#standard-streaming-tables):** new rows can appear anywhere in row order, so the last row is not necessarily the row that arrived most recently. The result updates whenever a group's last row changes.
- **[Blink tables](../../../conceptual/table-types.md#specialization-3-blink):** the result keeps each group's last value from the most recent update that included that group, even after that row leaves the table. See [Specialized semantics for blink tables](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables).

## Syntax

```groovy syntax
AggLast(pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The source column(s) for the calculations.

- `"X"` outputs the last value in the `X` column for each group.
- `"Y = X"` outputs the last value in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the last value in the `X` column for each group and the last value in the `B` column for each group, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggLast("X"), AggFirst("X")])` throws an error, because both `AggLast` and the [first](./AggFirst.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the last value of each input column for each group.

## When to use `AggLast`

Use `AggLast` in [`aggBy`](./aggBy.md) when the last value is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. To get the value from the row with the largest value in another column, use [`AggSortedLast`](./AggSortedLast.md). If the source is not a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), you can also [sort](../sort/sort.md) by that column first. When the last value is the only aggregation you need and you want it for every column that isn't a key column, use [`lastBy`](./lastBy.md), which needs no aggregation object. `AggLast` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table.

## Examples

In this example, `AggLast` returns the last `Y` value as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggLast("Y")], "X")
```

In this example, `AggLast` returns the last `Y` value as grouped by `X` and renames it to `Z`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggLast("Z = Y")], "X")
```

In this example, `AggLast` returns the last `Y` string and last `Number` integer as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggLast("Y", "Number")], "X")
```

In this example, `AggLast` returns the last `Number` integer as grouped by `X` and `Y`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggLast("Number")], "X", "Y")
```

In this example, [`AggFirst`](./AggFirst.md) returns the first `Number` integer and `AggLast` returns the last `Number` integer, as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggFirst
import static io.deephaven.api.agg.Aggregation.AggLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggFirst("FirstNumber = Number"), AggLast("LastNumber = Number")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`AggAvg`](./AggAvg.md)
- [`AggFirst`](./AggFirst.md)
- [`AggSortedLast`](./AggSortedLast.md)
- [`AggSum`](./AggSum.md)
- [`aggBy`](./aggBy.md)
- [`intCol`](../create/intCol.md)
- [`lastBy`](./lastBy.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggLast(java.lang.String...))
