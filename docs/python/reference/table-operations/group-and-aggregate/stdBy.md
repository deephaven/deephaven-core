---
title: std_by
---

`std_by` groups a table by the key columns — the columns named in `by`, sometimes called grouping columns or group-by columns — and returns the [sample standard deviation](#sample-standard-deviation-formula) of each non-key column for each group. It ignores null values.

The sample standard deviation needs at least two non-null values. A group with fewer than two has no defined sample standard deviation:

- A group with exactly one non-null value produces `NaN`.
- A group with no non-null values produces null.
- In a `BigInteger` or `BigDecimal` column, a group with exactly one non-null value produces null instead of `NaN`.

In a `float` or `double` column, a group that contains a `NaN` or infinite value produces `NaN`.

In a `BigInteger` or `BigDecimal` column, the calculation rounds the variance to a limited number of decimal places (none for `BigInteger`), so the result can be inexact. For example, the sample standard deviation of the `BigInteger` values 1 and 2 is 0, not about 0.71. For a more precise result, convert the column to `double` first with [`update`](../select/update.md), as long as a `double` can hold its values without losing digits.

> [!CAUTION]
> `std_by` accepts non-key columns of type `byte`, `short`, `int`, `long`, `float`, `double`, `char`, `BigInteger`, and `BigDecimal`. A non-key column of any other type, such as a string, Boolean, or `Instant` column, raises an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```python syntax
table.std_by(by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns the sample standard deviation of every column in the table as a single row, or no rows if the source table is empty.
- `"X"` or `["X"]` returns the sample standard deviation of each non-key column for each unique value in column `X`.
- `["X", "Y"]` returns the sample standard deviation of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns and the sample standard deviation of each non-key column. Each result column is a `double`, except that a `BigInteger` or `BigDecimal` column produces a `BigDecimal` column. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `std_by`

Use `std_by` when you need the sample standard deviation of every non-key column. To compute the sample standard deviation of only some columns, or to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation, use [`agg_by`](./aggBy.md) with [`agg.std`](./AggStd.md).

## Sample standard deviation formula

Sample standard deviation measures how spread out data values are around the mean. Unlike [sample variance](./varBy.md), sample standard deviation is in the same units as the data. The formula for sample standard deviation is as follows:

$$
s = \sqrt{\frac{\sum_{i=1}^{n}{(x_i - \bar{x})^2}}{n-1}}
$$

where:

- $x_i$ is the $i$-th non-null value in the group.
- $\bar{x}$ is the mean of the non-null values in the group.
- $n$ is the number of non-null values in the group.

Dividing by $n-1$ instead of $n$ is called [Bessel's correction](https://en.wikipedia.org/wiki/Bessel%27s_correction). When the values are independent samples from the same distribution, it makes the [sample variance](./varBy.md) an [unbiased estimator](https://en.wikipedia.org/wiki/Bias_of_an_estimator) of the population variance. The sample standard deviation is the square root of that variance, and it is still a biased estimator of the population standard deviation.

## Examples

In this example, `std_by` returns the sample standard deviation of the whole table. `std_by` raises an error on string non-key columns, so the example drops `X` and `Y` with [`drop_columns`](../select/drop-columns.md) first.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.drop_columns(cols=["X", "Y"]).std_by()
```

In this example, `std_by` returns the sample standard deviation of `Number` for each unique value in `X`. `std_by` raises an error on string non-key columns, so the example drops `Y` with [`drop_columns`](../select/drop-columns.md) first. `X` can stay because it is the key column.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.drop_columns(cols=["Y"]).std_by(by=["X"])
```

In this example, `std_by` returns the sample standard deviation of `Number` for each unique combination of values in `X` and `Y`. This example does not call [`drop_columns`](../select/drop-columns.md), because `X` and `Y` are key columns and `std_by` aggregates only non-key columns.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.std_by(by=["X", "Y"])
```

Only two groups contain more than one row: the group where `X` is `A` and `Y` is `M`, and the group where `X` is `B` and `Y` is `P`. The other five groups contain one row each, so their sample standard deviation is `NaN`.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg_by`](./aggBy.md)
- [`agg.std`](./AggStd.md)
- [`drop_columns`](../select/drop-columns.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`var_by`](./varBy.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.std_by)
