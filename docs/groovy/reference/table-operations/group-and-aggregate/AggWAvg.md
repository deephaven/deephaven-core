---
title: AggWAvg
---

`AggWAvg` returns an aggregation that computes the weighted average of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one weighted average for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. The weighted average of a column is the sum of each value multiplied by its weight, divided by the sum of the weights. A value's weight is the value of the weight column `weightColumn` in the same row.

The weight column and every input column must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type, such as a string, `BigInteger`, or `BigDecimal` column, throws an error.

## Syntax

```groovy syntax
AggWAvg(String weightColumn, String... pairs)
```

## Parameters

<ParamTable>
<Param name="weightColumn" type="String">

The weight column for the calculation.

</Param>
<Param name="pairs" type="String...">

The input and output column names for the calculations. Pass at least one pair; `AggWAvg` with no pairs throws an error. To compute the weighted average of every column except the key columns and the weight column, use [`aggAllBy`](./AggAllBy.md) with [`AggSpec.wavg`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#wavg(java.lang.String)) instead, for example `source.aggAllBy(AggSpec.wavg("Weight"), "X")` after `import io.deephaven.api.agg.spec.AggSpec`, or use [`wavgBy`](./wavgBy.md). Every such column must be numeric or `char`, so drop other columns first.

- `"X"` outputs the weighted average of values in the `X` column for each group.
- `"Y = X"` outputs the weighted average of values in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the weighted average of values in the `X` column for each group and the weighted average of values in the `B` column for each group, renamed to `A`.

</Param>

</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggWAvg("W", "X"), AggAvg("X")])` throws an error, because both `AggWAvg` and the [average](./AggAvg.md) aggregation write column `X`. The example under [Examples](#examples) that computes both the weighted and the unweighted average renames both outputs to avoid this.

## Returns

An aggregation that computes the weighted average of each input column for each group.

- Each weighted-average column in the result is a `double`.
- If a value or its weight in a group is NaN or infinite, that column's weighted average for the group is NaN, even when the other one in that row is null.
- Otherwise, rows where that column's value or the weight is null are skipped. If that skips every row in a group, that column's weighted average for the group is null.
- If the weights of the remaining rows in a group add up to zero, that column's weighted average for the group is NaN or infinite.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggWAvg`

Use `AggWAvg` in [`aggBy`](./aggBy.md) to compute weighted averages of selected columns, rename the output, or compute weighted averages alongside other [aggregations](../../../how-to-guides/combined-aggregations.md) for the same groups. When the weighted average is the only aggregation you need and you want it for every column except the key columns and the weight column, use [`wavgBy`](./wavgBy.md), which needs no aggregation object. `AggWAvg` also works as one of the aggregations passed to [`rollup`](../create/rollup.md). In a rollup, a parent row shows `NaN` for a column if, in one of its child groups, the positive and negative weights of the rows that are not skipped for that column add up to zero, even when the total weight of the parent row is not zero.

## Examples

In this example, `AggWAvg` computes the weighted average of `Number`, weighted by `Weight` and grouped by `X`. The next two examples reuse this `source` table.

```groovy test-set=wavg order=source,result
import static io.deephaven.api.agg.Aggregation.AggWAvg

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
    intCol("Weight", 1, 2, 1, 3, 2, 1, 4, 1, 2),
)

result = source.aggBy([AggWAvg("Weight", "Number")], "X")
```

In this example, `AggWAvg` computes the weighted average of `Number`, weighted by `Weight`, and names the result `WAvgNumber`. `resultX` groups by `X`, and `resultXY` groups by `X` and `Y`.

```groovy test-set=wavg order=resultX,resultXY
resultX = source.aggBy([AggWAvg("Weight", "WAvgNumber = Number")], "X")

resultXY = source.aggBy([AggWAvg("Weight", "WAvgNumber = Number")], "X", "Y")
```

In this example, `AggWAvg` computes the weighted average of `Number`, using `Weight` as the weight column, and names the result `WAvgNumber`. [`AggAvg`](./AggAvg.md) computes the unweighted average of `Number` and names the result `Avg`. Both aggregations group by `X`.

```groovy test-set=wavg order=resultWAvgAvg
import static io.deephaven.api.agg.Aggregation.AggAvg

resultWAvgAvg = source.aggBy([AggWAvg("Weight", "WAvgNumber = Number"), AggAvg("Avg = Number")], "X")
```

Every row in group `A` has weight 1, so its weighted and unweighted averages are equal. In groups `B` and `C`, the heavier weights pull the weighted average away from the unweighted one.

In this example, `AggWAvg` computes the weighted averages of `Number1` and `Number2`, using `Weight` as the weight column and grouping by `X`. The results are named `WAvgNumber1` and `WAvgNumber2`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggWAvg

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    intCol("Weight", 1, 2, 1, 3, 2, 1, 4, 1, 2),
    intCol("Number1", 55, 76, 20, 130, 230, 50, 73, 137, 214),
    intCol("Number2", 25, 14, 51, 23, 12, 15, 17, 72, 21),
)

result = source.aggBy([AggWAvg("Weight", "WAvgNumber1 = Number1", "WAvgNumber2 = Number2")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`aggAllBy`](./AggAllBy.md)
- [`AggAvg`](./AggAvg.md)
- [`aggBy`](./aggBy.md)
- [`avgBy`](./avgBy.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [`wavgBy`](./wavgBy.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggWAvg(java.lang.String,java.lang.String...))
- [`AggSpec.wavg` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#wavg(java.lang.String))
