---
title: unique
---

`agg.unique` returns an aggregation that computes the single unique value of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one result for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group. `agg.unique` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

For each group, the result is:

- the single unique value contained in each specified column,
- `null`, if the group contains only null values,
- or the `non_unique_sentinel` value (`null` by default), if the group contains more than one distinct value.

To collect every distinct value in each group instead, use [`agg.distinct`](./AggDistinct.md).

## Syntax

```python syntax
unique(
    cols: str | Sequence[str] | None = None,
    include_nulls: bool = False,
    non_unique_sentinel: Any | None = None
) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) to compute uniqueness for. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `"X"` outputs the single unique value in the `X` column for each group.
- `"Y = X"` outputs the single unique value in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the single unique value in the `X` column and the single unique value in the `B` column, renamed to `A`, for each group.

</Param>
<Param name="include_nulls" type="bool" optional>

Whether a null counts as a distinct value when determining uniqueness. When `True`, a group that contains both a non-null value and a null is non-unique and returns `non_unique_sentinel`. The default is `False`. For `float` and `double` columns, `NaN` is handled the same way as null: it is ignored by default, so a group that contains only `NaN` and null values returns `null`, and it counts as a distinct value when `include_nulls` is `True`.

</Param>
<Param name="non_unique_sentinel" type="Any | None" optional>

The value to output when a group contains more than one distinct value. The default is `None`, which outputs `null`. When `include_nulls` is `True`, pass a value other than `None`. If you don't, `agg.unique` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

The sentinel must be compatible with the type of the aggregated column. For example, use a string for a `String` column, and a number within the range of the column's type for a numeric column. Write an integer below -128 or above 127 as a float, such as `300.0` instead of `300`. Otherwise, `agg.unique` returns the wrong sentinel without raising an error.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.unique(cols=["X"]), agg.distinct(cols=["X"])])` raises an error, because both `agg.unique` and the [distinct](./AggDistinct.md) aggregation write column `X`.

## Returns

An aggregation that computes the single unique value of each input column for each group. If a group contains only nulls, the result is `null`. If it contains more than one distinct value, the result is the `non_unique_sentinel` value (`null` by default).

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## Examples

In the following example, `agg.unique` returns the single unique value of `Y` for each group of `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "A", "B", "B", "B", "C", "C", "D"]),
        string_col("Y", ["Q", "Q", "R", "R", None, "S", "T", None]),
    ]
)

result = source.agg_by([agg.unique(cols=["Y"])], by=["X"])
```

Group `B` returns `R` because, by default, `agg.unique` does not count nulls as values. Group `C` contains two distinct values and group `D` contains only nulls, so both return `null`.

In the following example, `include_nulls=True` makes `agg.unique` count nulls as values, so a group that contains both a value and a null is non-unique. `non_unique_sentinel="#$#"` sets the value returned for each non-unique group.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "A", "B", "B", "B", "C", "C", "D"]),
        string_col("Y", ["Q", "Q", "R", "R", None, "S", "T", None]),
    ]
)

result = source.agg_by(
    [agg.unique(cols=["Y"], include_nulls=True, non_unique_sentinel="#$#")], by=["X"]
)
```

Because the null in group `B` counts as a value, groups `B` and `C` both return `#$#`. Group `D` contains only nulls, so it returns `null`.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.distinct`](./AggDistinct.md)
- [`agg.sum_`](./AggSum.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.unique)
