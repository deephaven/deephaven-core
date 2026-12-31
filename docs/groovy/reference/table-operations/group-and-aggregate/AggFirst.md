---
title: AggFirst
---

`AggFirst` returns an aggregation that computes the first value of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes the first value separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns, which you pass to it as the arguments that follow the aggregations. When you pass no key columns, the whole table is one group.

The first value is the value in the first row of the group, in the order the rows appear in the source table, even when that value is null. When the source table ticks, the result updates whenever a group's first row changes. On a [blink table](../../../conceptual/table-types.md#specialization-3-blink), the result keeps the first value seen since the aggregation started, even after that row leaves the table. See [Specialized semantics for blink tables](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables).

## Syntax

```groovy syntax
AggFirst(pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The source columns for the calculations. Pass at least one column.

- `"X"` outputs the first value in the `X` column for each group.
- `"Y = X"` outputs the first value in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the first value in the `X` column for each group, and the first value in the `B` column for each group renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggFirst("X"), AggLast("X")])` throws an error, because both `AggFirst` and the [last](./AggLast.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the first value of each input column for each group.

## When to use `AggFirst`

Use `AggFirst` in [`aggBy`](./aggBy.md) when the first value is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. To take the first value by the order of a sort column instead of source-table order, use [`AggSortedFirst`](./AggSortedFirst.md). When the first value is the only aggregation you need and you want it for every column that is not a key column, use [`firstBy`](./firstBy.md), which needs no aggregation object. `AggFirst` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table.

## Examples

In this example, [`aggBy`](./aggBy.md) uses `AggFirst` to return the first `Y` value for each group of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggFirst("Y")], "X")
```

In this example, `AggFirst` returns the first `Y` value (renamed to `Z`), as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggFirst("Z = Y")], "X")
```

In this example, `AggFirst` returns the first `Y` string and first `Number` integer, as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggFirst("Y", "Number")], "X")
```

In this example, `AggFirst` returns the first `Number` integer, as grouped by `X` and `Y`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggFirst("Number")], "X", "Y")
```

For the `A`/`M` group, the result is `55`, the first of the group's two rows, not the smaller value `50`.

In this example, `AggFirst` and [`AggLast`](./AggLast.md) return the first and last `Number` values for each group of `X`. The aggregations rename their outputs to `FirstNumber` and `LastNumber`, so the result does not contain two columns named `Number`.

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
- [`aggBy`](./aggBy.md)
- [`AggLast`](./AggLast.md)
- [`AggSortedFirst`](./AggSortedFirst.md)
- [`firstBy`](./firstBy.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggFirst(java.lang.String...))
