---
title: AggGroup
---

`AggGroup` returns an aggregation that collects every value of each input column into a [vector](../../../conceptual/arrays-vs-vectors.md). Pass the aggregation to [`aggBy`](./aggBy.md), which produces one vector per input column, for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

The vectors include null values. Rows with a null key form their own group.

> [!NOTE]
> `AggGroup` is not supported on [blink tables](../../../conceptual/table-types.md#specialization-3-blink). To group a blink table's rows, [convert it to an append-only table](../../../conceptual/table-types.md#create-an-append-only-table-from-a-blink-table) first.

## When to use `AggGroup`

Use `AggGroup` instead of [`groupBy`](./groupBy.md) when the grouped vectors must come from the same [`aggBy`](./aggBy.md) call as other [aggregations](../../../conceptual/aggregations.md), or when only some columns should be grouped. [`groupBy`](./groupBy.md) groups every column that is not a key column, while `AggGroup` groups only the columns passed to it.

`AggGroup` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table, and it is the only aggregation that [`rangeJoin`](../join/range-join.md) accepts. In a range join, each group is the set of right-table rows in a left-table row's range.

## Syntax

```groovy syntax
AggGroup(pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The source column(s) whose values are collected into vectors.

- `"X"` outputs a [vector](../../../conceptual/arrays-vs-vectors.md) of all values in the `X` column for each group.
- `"Y = X"` outputs a [vector](../../../conceptual/arrays-vs-vectors.md) of all values in the `X` column for each group, renamed to `Y`.
- `"X", "A = B"` outputs a [vector](../../../conceptual/arrays-vs-vectors.md) of all values in the `X` column for each group and a [vector](../../../conceptual/arrays-vs-vectors.md) of all values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggGroup("X"), AggMax("X")])` throws an error, because both `AggGroup` and the [maximum](./AggMax.md) write column `X`. The `resultWithMax` example below avoids this by renaming the outputs.

## Returns

An aggregation that produces one [vector](../../../conceptual/arrays-vs-vectors.md) per input column for each group, holding that column's values in the group.

## Examples

In this example, `AggGroup` collects values into [vectors](../../../conceptual/arrays-vs-vectors.md) for each group:

- `result` holds a [vector](../../../conceptual/arrays-vs-vectors.md) of the values of `Y` for each value of `X`. The `Number` column is not passed to `AggGroup`, so it does not appear in the result.
- `resultRenamed` holds the same [vectors](../../../conceptual/arrays-vs-vectors.md) in an output column named `Z`.
- `resultTwoCols` holds two [vectors](../../../conceptual/arrays-vs-vectors.md) for each value of `X`. The `Letters` column holds the values of `Y`, and the `Numbers` column holds the values of `Number`.
- `resultTwoKeys` holds a [vector](../../../conceptual/arrays-vs-vectors.md) of `Number` values for each combination of `X` and `Y`. The output column is named `Numbers`.
- `resultWithMax` uses `AggGroup` and [`AggMax`](./AggMax.md) on the same `Number` column in one [`aggBy`](./aggBy.md) call. For each value of `X`, `Numbers` holds the [vector](../../../conceptual/arrays-vs-vectors.md) of `Number` values and `MaxNumber` holds the largest one.

The null value in `X` forms its own group, and the null values in `Y` stay in the [vectors](../../../conceptual/arrays-vs-vectors.md).

```groovy order=source,result,resultRenamed,resultTwoCols,resultTwoKeys,resultWithMax
import static io.deephaven.api.agg.Aggregation.AggGroup
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", null),
    stringCol("Y", "M", "N", null, "N", "P", "M", null, "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggGroup("Y")], "X")
resultRenamed = source.aggBy([AggGroup("Z = Y")], "X")
resultTwoCols = source.aggBy([AggGroup("Letters = Y", "Numbers = Number")], "X")
resultTwoKeys = source.aggBy([AggGroup("Numbers = Number")], "X", "Y")
resultWithMax = source.aggBy([AggGroup("Numbers = Number"), AggMax("MaxNumber = Number")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to group and ungroup data](../../../how-to-guides/grouping-data.md)
- [Arrays](../../query-language/types/arrays.md)
- [`AggAvg`](./AggAvg.md)
- [`aggBy`](./aggBy.md)
- [`AggMax`](./AggMax.md)
- [`AggSum`](./AggSum.md)
- [`groupBy`](./groupBy.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rangeJoin`](../join/range-join.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggGroup(java.lang.String...))
