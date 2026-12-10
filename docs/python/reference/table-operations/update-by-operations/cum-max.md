---
title: cum_max
---

`cum_max` calculates a cumulative maximum in an [`update_by`](./updateBy.md) table operation. Each row's result is the largest value in the column from the first row of its group through that row. `cum_max` skips [null values](../../query-language/types/nulls.md), so a row whose group has no non-null value yet gets a null result.

The grouping columns are the columns named in the `by` argument of [`update_by`](./updateBy.md). Rows that share the same values in those columns form a group. With no grouping columns, the whole table is one group.

In `float` and `double` columns, `cum_max` ignores a [NaN value](../../query-language/types/NaNs.md) that appears after the first non-null value in a group. If the first non-null value in a group is [NaN](../../query-language/types/NaNs.md), the result stays [NaN](../../query-language/types/NaNs.md) for the rest of that group.

## Syntax

```python syntax
cum_max(cols: str | Sequence[str]) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the cumulative maximum of. Each entry is one of the following:

- A column name, such as `X`. The result replaces that column.
- A rename expression, such as `NewCol = Col`. The result goes in a new column.

If `cols` is `None` or an empty list, `cum_max` calculates the cumulative maximum of every applicable column except the grouping columns. Each result replaces its input column.

Applicable columns are:

- Numeric columns.
- `char` columns.
- Columns of other comparable types, such as `String` and `Instant`, except Boolean columns.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Examples

The following example performs an [`update_by`](./updateBy.md) on the `source` table using the `cum_max` operation. Here `by` is an empty list, so there are no grouping columns and `cum_max` calculates the cumulative maximum across all rows of the table.

```python order=source,result
from deephaven.updateby import cum_max
from deephaven import empty_table

source = empty_table(25).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)"]
)

result = source.update_by(ops=cum_max(cols=["MaxX = X"]), by=[])
```

In `result`, `MaxX` never decreases from one row to the next.

The following example builds on the previous example by specifying `Letter` as the grouping column. Thus, `cum_max` calculates a separate cumulative maximum for each unique letter.

```python order=source,result
from deephaven.updateby import cum_max
from deephaven import empty_table

source = empty_table(25).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)"]
)

result = source.update_by(ops=cum_max(cols=["MaxX = X"]), by=["Letter"])
```

Within each letter, `MaxX` never decreases, but the `A` and `B` rows each track their own maximum.

The following example builds on the previous example by calculating the cumulative maximum for two columns using a single [`UpdateByOperation`](./updateBy.md#parameters).

```python order=source,result
from deephaven.updateby import cum_max
from deephaven import empty_table

source = empty_table(25).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = randomInt(0, 25)",
        "Y = randomInt(25, 50)",
    ]
)

result = source.update_by(ops=cum_max(cols=["MaxX = X", "MaxY = Y"]), by=["Letter"])
```

The following example builds on the previous example by specifying two grouping columns. Thus, each group is a unique combination of a letter in the `Letter` column and a Boolean value in the `Truth` column.

```python order=source,result
from deephaven.updateby import cum_max
from deephaven import empty_table

source = empty_table(25).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = randomInt(25, 50)",
    ]
)

result = source.update_by(
    ops=cum_max(cols=["MaxX = X", "MaxY = Y"]), by=["Letter", "Truth"]
)
```

The following example uses [`new_table`](../create/newTable.md) to create a table that contains [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values, and then shows how `cum_max` handles them. In group `A`, the first value is [null](../../query-language/types/nulls.md), so the first result is [null](../../query-language/types/nulls.md), and `cum_max` ignores the [NaN](../../query-language/types/NaNs.md) in the third row. In group `B`, the first value is [NaN](../../query-language/types/NaNs.md), so every result in that group is [NaN](../../query-language/types/NaNs.md).

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, double_col
from deephaven.constants import NULL_DOUBLE
from deephaven.updateby import cum_max

source = new_table(
    [
        string_col("Letter", ["A", "A", "A", "A", "B", "B", "B"]),
        double_col("X", [NULL_DOUBLE, 5.0, float("nan"), 7.0, float("nan"), 2.0, 1.0]),
    ]
)

result = source.update_by(ops=cum_max(cols=["MaxX = X"]), by=["Letter"])
```

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`cum_min`](./cum-min.md)
- [`double_col`](../create/doubleCol.md)
- [`emmax_tick`](./emmax-tick.md)
- [`emmax_time`](./emmax-time.md)
- [`empty_table`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [NaNs](../../query-language/types/NaNs.md)
- [`new_table`](../create/newTable.md)
- [Nulls](../../query-language/types/nulls.md)
- [`rolling_max_tick`](./rolling-max-tick.md)
- [`rolling_max_time`](./rolling-max-time.md)
- [`string_col`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#CumMax(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.cum_max)
