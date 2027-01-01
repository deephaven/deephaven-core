---
title: AggCountDistinct
---

`AggCountDistinct` returns an aggregation that counts the distinct values in each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one count for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. `AggCountDistinct` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Syntax

```groovy syntax
AggCountDistinct(countNulls, pairs...)
AggCountDistinct(pairs...)
```

## Parameters

<ParamTable>
<Param name="countNulls" type="boolean" optional>

If `true`, the aggregation counts [null](../../query-language/types/nulls.md) as one distinct value. In floating-point columns, it also counts [NaN](../../query-language/types/NaNs.md) as one distinct value. If `false`, the aggregation ignores [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values. A group with no other values gets a null count, not 0. The `AggCountDistinct(pairs...)` overload, which omits this argument, ignores null and NaN values.

</Param>
<Param name="pairs" type="String...">

The source column(s) for the calculations.

- `"X"` outputs the number of distinct values in the `X` column for each group.
- `"Y = X"` outputs the number of distinct values in the `X` column for each group, in an output column named `Y`.
- `"X", "A = B"` (two arguments) outputs the number of distinct values in the `X` column for each group, and the number of distinct values in the `B` column in an output column named `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggCountDistinct("X"), AggLast("X")])` throws an error, because both `AggCountDistinct` and the [last](./AggLast.md) aggregation write column `X`.

## Returns

An aggregation that computes the number of distinct values of each input column for each group. Each output column is of type `long`.

## When to use `AggCountDistinct`

Use `AggCountDistinct` to find how many distinct values each group holds. To get the distinct values themselves, use [`AggDistinct`](./AggDistinct.md). To count the rows in each group, use [`AggCount`](./AggCount.md).

## Examples

The first five examples use the following table:

```groovy order=source test-set=1
import static io.deephaven.api.agg.Aggregation.AggCountDistinct
import static io.deephaven.api.agg.Aggregation.AggLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "A", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "M", "N", "N", "M", "O", "P", "N", "M", "N", "M", "N", "N", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 55, 130, 230, 50, 76, 137, 214, 55, 76, 55, 130, 230, 50, 76, 137, 214),
)
```

In this example, `AggCountDistinct` returns the number of distinct values of `Y` as grouped by `X`.

```groovy order=result test-set=1
result = source.aggBy([AggCountDistinct("Y")], "X")
```

In this example, `AggCountDistinct` returns the number of distinct values of `Y` (renamed to `Z`), as grouped by `X`.

```groovy order=result test-set=1
result = source.aggBy([AggCountDistinct("Z = Y")], "X")
```

In this example, `AggCountDistinct` returns the number of distinct values of `Y` and the number of distinct values of `Number`, as grouped by `X`.

```groovy order=result test-set=1
result = source.aggBy([AggCountDistinct("Y", "Number")], "X")
```

In this example, `AggCountDistinct` returns the number of distinct values of `Number`, as grouped by `X` and `Y`.

```groovy order=result test-set=1
result = source.aggBy([AggCountDistinct("Number")], "X", "Y")
```

In this example, `AggCountDistinct` returns the number of distinct values of `Number`, and [`AggLast`](./AggLast.md) returns the last `Number` value, as grouped by `X`.

```groovy order=result test-set=1
result = source.aggBy([AggCountDistinct("DistinctNumbers = Number"), AggLast("LastNumber = Number")], "X")
```

This example demonstrates the effect of the `countNulls` parameter. It uses a new `source` table that is the same as the one above, with two differences. Three of the `Number` values are [null](../../query-language/types/nulls.md): one in group `A` and two in group `B`. There is also a fourth group, `D`, whose `Number` values are all null.

```groovy order=source,resultWithNulls,resultWithoutNulls
import static io.deephaven.api.agg.Aggregation.AggCountDistinct

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "A", "A", "B", "A", "C", "B", "A", "B", "B", "C", "D", "D"),
    stringCol("Y", "M", "N", "M", "N", "N", "M", "O", "P", "N", "M", "N", "M", "N", "N", "M", "O", "P", "N", "M", "N"),
    intCol("Number", 55, NULL_INT, 55, 130, 230, 50, 76, 137, NULL_INT, 55, 76, 55, 130, NULL_INT, 50, 76, 137, 214, NULL_INT, NULL_INT),
)

resultWithNulls = source.aggBy([AggCountDistinct(true, "DistinctNumbers = Number")], "X")

resultWithoutNulls = source.aggBy([AggCountDistinct(false, "DistinctNumbers = Number")], "X")
```

In `resultWithNulls`, [null](../../query-language/types/nulls.md) counts as one distinct value, so `DistinctNumbers` is one higher for groups `A` and `B` than in `resultWithoutNulls`. Group `C` has no null values, so its count is the same in both tables. Group `D` has only null values, so its count is 1 in `resultWithNulls` and null in `resultWithoutNulls`.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Nulls](../../query-language/types/nulls.md)
- [NaNs](../../query-language/types/NaNs.md)
- [`aggBy`](./aggBy.md)
- [`AggAvg`](./AggAvg.md)
- [`AggCount`](./AggCount.md)
- [`AggDistinct`](./AggDistinct.md)
- [`AggLast`](./AggLast.md)
- [`AggSum`](./AggSum.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggCountDistinct(boolean,java.lang.String...))
