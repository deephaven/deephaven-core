---
title: table_diff
---

The `table_diff` function from the `deephaven.table` module returns the differences between two provided tables as a string. If the two tables are the same, the function returns an empty string.

This function first compares the sizes of the two tables, then their schemas: the number of columns, column names, column types, and column order. It then compares the data of every column that exists in both tables with the same type, column by column (not row by row), and records only the first difference in each column.

Every difference the function records counts toward `max_diffs`, whether the difference is in size, schema, or data. The function stops once it reaches `max_diffs` differences, so with the default of `1`, the result usually contains only the first difference found.

Floating-point arithmetic rounds, so exact comparison can report insignificant differences. To compare floating-point columns within a tolerance, set the `floating_comparison` parameter to `'absolute'` or `'relative'`, as described in [Parameters](#parameters).

## Syntax

```python syntax
table_diff(
  t1: Table,
  t2: Table,
  max_diffs: int = 1,
  floating_comparison: Literal['exact', 'absolute', 'relative'] = 'exact',
  ignore_column_order: bool = False
)
```

## Parameters

<ParamTable>
<Param name="t1" type="Table">

The table to compare.

</Param>
<Param name="t2" type="Table">

The table to compare `t1` against. The function reports differences relative to `t2`, which it treats as the expected table.

</Param>
<Param name="max_diffs" type="int" optional>

The number of differences after which the comparison stops. Must be greater than 0. Default is `1`. A column that is both in the wrong position and of a different type adds two differences at once, so the result can have one line more than `max_diffs`.

</Param>
<Param name="floating_comparison" type="Literal['exact', 'absolute', 'relative']" optional>

The type of comparison to use for floating-point columns. Default is `'exact'`.

- `'exact'`: Values must match exactly.
- `'absolute'`: The function compares the absolute difference between two floating-point numbers against a threshold of 0.0001 for `double` columns and 0.005 for `float` columns, and records only differences greater than the threshold.
- `'relative'`: The function compares the relative difference between two floating-point numbers against the same thresholds. The relative difference is the absolute difference divided by the smaller absolute value of the two numbers.

</Param>
<Param name="ignore_column_order" type="bool" optional>

Whether to ignore the order of columns that exist in both tables. Default is `False`, which reports each shared column whose index differs between the two tables. One missing or extra column can therefore make every later column count as out of position. `True` skips this check.

</Param>
</ParamTable>

## Returns

The differences between `t1` and `t2` as a string, or an empty string if the function finds no differences. Each difference is on its own line and ends with a newline:

- A size or schema difference is described in words, for example `Expected column C is found but not on expected position (1)`.
- A data difference names the column and the zero-based row position of its first difference, followed by `encountered <t1 value> expected <t2 value>`.
- For a `float` or `double` column, a data difference also ends with `(difference = <absolute difference>)`, unless either value is NaN or null.

Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if `max_diffs` is less than 1, if `floating_comparison` is not one of the allowed values, or if the comparison fails.

## Examples

The following example compares two tables whose `B` and `C` columns differ on alternating rows.

```python order=:log
from deephaven import empty_table
from deephaven.table import table_diff

# Create some tables
t1 = empty_table(10).update(["A = i", "B = i", "C = i"])
t2 = empty_table(10).update(
    ["A = i", "B = i % 2 == 0 ? i : i + 1", "C = i % 2 == 0 ? i + 1 : i"]
)

# Get the diff string
d = table_diff(t1, t2, max_diffs=10).split("\n")

print(d)
```

The two tables have the same schema, so the only differences are in the data: column `B` first differs at row 1, and column `C` first differs at row 0. Column `A` is identical in both tables. Each line of the result ends with a newline, so the last element of the split list is an empty string.

The following example compares two tables that are identical except that `t2` swaps columns `B` and `C`. By default, the result reports the two columns that are not in their expected positions. With `ignore_column_order=True`, the result is an empty string.

```python order=:log
from deephaven import empty_table
from deephaven.table import table_diff

t1 = empty_table(10).update(["A = i", "B = i", "C = i"])
t2 = empty_table(10).update(["A = i", "C = i", "B = i"])

print("Column order matters:\n" + table_diff(t1, t2, max_diffs=10))
print(
    "Column order ignored:\n"
    + table_diff(t1, t2, max_diffs=10, ignore_column_order=True)
)
```

The following example compares a table of `double` values with two tables that differ from it slightly. Every value in `t2` differs from `t1` by 0.00001, which is within the absolute threshold of 0.0001. Every value in `t3` is 0.005% larger than the matching value in `t1`. That relative difference of 0.00005 is within the relative threshold of 0.0001, but the absolute differences (0.05 and more) are not within the absolute threshold.

```python order=:log
from deephaven import empty_table
from deephaven.table import table_diff

t1 = empty_table(5).update("X = (i + 1) * 1000.0")
t2 = empty_table(5).update("X = (i + 1) * 1000.0 + 0.00001")
t3 = empty_table(5).update("X = (i + 1) * 1000.05")

print("t2, exact: " + table_diff(t1, t2))
print("t2, absolute: " + table_diff(t1, t2, floating_comparison="absolute"))
print("t3, absolute: " + table_diff(t1, t3, floating_comparison="absolute"))
print("t3, relative: " + table_diff(t1, t3, floating_comparison="relative"))
```

## Related documentation

- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Access table metadata](../../../how-to-guides/metadata.md#table_diff)
- [`empty_table`](../create/emptyTable.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.table_diff)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
