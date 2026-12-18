---
title: CumMax
---

`CumMax` calculates a cumulative maximum in an [`updateBy`](./updateBy.md) table operation. Each row's result is the largest value in the column from the first row of its group through that row. `CumMax` skips [null values](../../query-language/types/nulls.md), so a row whose group has no non-null value yet gets a null result.

The grouping columns are the columns passed as `byColumns` to [`updateBy`](./updateBy.md). Rows that share the same values in those columns form a group. With no grouping columns, the whole table is one group.

In `float` and `double` columns, `CumMax` ignores a [NaN value](../../query-language/types/NaNs.md) that appears after the first non-null value in a group. If the first non-null value in a group is [NaN](../../query-language/types/NaNs.md), the result stays [NaN](../../query-language/types/NaNs.md) for the rest of that group.

## Syntax

```groovy syntax
CumMax(pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The columns to calculate the cumulative maximum of. Each entry is one of the following:

- A column name, such as `X`. The result replaces that column.
- A rename expression, such as `NewCol = Col`. The result goes in a new column.

If no columns are given, as in `CumMax()`, `CumMax` calculates the cumulative maximum of every applicable column except the grouping columns. Each result replaces its input column.

Applicable columns are:

- Numeric columns.
- `char` columns.
- Columns of other comparable types, such as `String` and `Instant`, except Boolean columns.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Examples

The following example performs an [`updateBy`](./updateBy.md) on the `source` table using the `CumMax` operation. This example passes no grouping columns, so `CumMax` calculates the cumulative maximum across all rows of the table.

```groovy order=source,result
source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)")

result = source.updateBy(CumMax("MaxX = X"))
```

In `result`, `MaxX` never decreases from one row to the next.

The following example builds on the previous example by specifying `Letter` as the grouping column. Thus, `CumMax` calculates a separate cumulative maximum for each unique letter.

```groovy order=source,result
source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)")

result = source.updateBy(CumMax("MaxX = X"), "Letter")
```

Within each letter, `MaxX` never decreases, but the `A` and `B` rows each track their own maximum.

The following example builds on the previous example by calculating the cumulative maximum for two columns using a single [`UpdateByOperation`](./updateBy.md#parameters).

```groovy order=source,result
source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)", "Y = randomInt(25, 50)")

result = source.updateBy(CumMax("MaxX = X", "MaxY = Y"), "Letter")
```

The following example builds on the previous example by specifying two grouping columns. Thus, each group is a unique combination of a letter in the `Letter` column and a Boolean value in the `Truth` column.

```groovy order=source,result
source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = randomInt(0, 25)", "Y = randomInt(25, 50)")

result = source.updateBy(CumMax("MaxX = X", "MaxY = Y"), "Letter", "Truth")
```

The following example uses [`newTable`](../create/newTable.md) to create a table that contains [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values, and then shows how `CumMax` handles them. In group `A`, the first value is [null](../../query-language/types/nulls.md), so the first result is [null](../../query-language/types/nulls.md), and `CumMax` ignores the [NaN](../../query-language/types/NaNs.md) in the third row. In group `B`, the first value is [NaN](../../query-language/types/NaNs.md), so every result in that group is [NaN](../../query-language/types/NaNs.md).

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "A", "A", "A", "B", "B", "B"),
    doubleCol("X", NULL_DOUBLE, 5.0d, Double.NaN, 7.0d, Double.NaN, 2.0d, 1.0d)
)

result = source.updateBy(CumMax("MaxX = X"), "Letter")
```

## Related documentation

- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`CumMin`](./cum-min.md)
- [`doubleCol`](../create/doubleCol.md)
- [`EmMax`](./em-max.md)
- [`emptyTable`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [NaNs](../../query-language/types/NaNs.md)
- [`newTable`](../create/newTable.md)
- [Nulls](../../query-language/types/nulls.md)
- [`RollingMax`](./rolling-max.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#CumMax(java.lang.String...))
