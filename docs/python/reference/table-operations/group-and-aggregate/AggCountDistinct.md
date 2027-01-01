---
title: count_distinct
---

`agg.count_distinct` returns an aggregation that counts the distinct values in each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one count for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group. `agg.count_distinct` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Syntax

```python syntax
count_distinct(cols: str | Sequence[str] | None = None, count_nulls: bool = False) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that is not a key column.

- `["X"]` outputs the number of distinct values in the `X` column for each group.
- `["Y = X"]` outputs the number of distinct values in the `X` column for each group, in an output column named `Y`.
- `["X", "A = B"]` outputs the number of distinct values in the `X` column for each group, and the number of distinct values in the `B` column in an output column named `A`.

</Param>
<Param name="count_nulls" type="bool" optional>

If `True`, the aggregation counts [null](../../query-language/types/nulls.md) as one distinct value. In floating-point columns, it also counts [NaN](../../query-language/types/NaNs.md) as one distinct value. If `False`, the aggregation ignores [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values. A group with no other values gets a null count, not 0. Default is `False`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.count_distinct(cols=["X"]), agg.last(cols=["X"])])` raises an error, because both `agg.count_distinct` and the [last](./AggLast.md) aggregation write column `X`.

## Returns

An aggregation that computes the number of distinct values of each input column for each group. Each output column is of type `long`.

## When to use `agg.count_distinct`

Use `agg.count_distinct` to find how many distinct values each group holds. To get the distinct values themselves, use [`agg.distinct`](./AggDistinct.md). To count the rows in each group, use [`agg.count_`](./AggCount.md).

## Examples

The first five examples use the following table:

```python order=source test-set=1
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col(
            "X",
            [
                "A",
                "B",
                "A",
                "C",
                "B",
                "A",
                "B",
                "B",
                "A",
                "A",
                "B",
                "A",
                "C",
                "B",
                "A",
                "B",
                "B",
                "C",
            ],
        ),
        string_col(
            "Y",
            [
                "M",
                "N",
                "M",
                "N",
                "N",
                "M",
                "O",
                "P",
                "N",
                "M",
                "N",
                "M",
                "N",
                "N",
                "M",
                "O",
                "P",
                "N",
            ],
        ),
        int_col(
            "Number",
            [
                55,
                76,
                55,
                130,
                230,
                50,
                76,
                137,
                214,
                55,
                76,
                55,
                130,
                230,
                50,
                76,
                137,
                214,
            ],
        ),
    ]
)
```

In this example, `agg.count_distinct` returns the number of distinct values of `Y` as grouped by `X`.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by([agg.count_distinct(cols=["Y"])], by=["X"])
```

In this example, `agg.count_distinct` returns the number of distinct values of `Y` (renamed to `Z`), as grouped by `X`.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by([agg.count_distinct(cols=["Z = Y"])], by=["X"])
```

In this example, `agg.count_distinct` returns the number of distinct values of `Y` and the number of distinct values of `Number`, as grouped by `X`.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by([agg.count_distinct(cols=["Y", "Number"])], by=["X"])
```

In this example, `agg.count_distinct` returns the number of distinct values of `Number`, as grouped by `X` and `Y`.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by([agg.count_distinct(cols=["Number"])], by=["X", "Y"])
```

In this example, `agg.count_distinct` returns the number of distinct values of `Number`, and [`agg.last`](./AggLast.md) returns the last `Number` value, as grouped by `X`.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by(
    [
        agg.count_distinct(cols=["DistinctNumbers = Number"]),
        agg.last(cols=["LastNumber = Number"]),
    ],
    by=["X"],
)
```

This example demonstrates the effect of the `count_nulls` parameter. It uses a new `source` table that is the same as the one above, with two differences. Three of the `Number` values are [null](../../query-language/types/nulls.md): one in group `A` and two in group `B`. There is also a fourth group, `D`, whose `Number` values are all null.

```python order=source,result_with_nulls,result_without_nulls
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col(
            "X",
            [
                "A",
                "B",
                "A",
                "C",
                "B",
                "A",
                "B",
                "B",
                "A",
                "A",
                "B",
                "A",
                "C",
                "B",
                "A",
                "B",
                "B",
                "C",
                "D",
                "D",
            ],
        ),
        string_col(
            "Y",
            [
                "M",
                "N",
                "M",
                "N",
                "N",
                "M",
                "O",
                "P",
                "N",
                "M",
                "N",
                "M",
                "N",
                "N",
                "M",
                "O",
                "P",
                "N",
                "M",
                "N",
            ],
        ),
        int_col(
            "Number",
            [
                55,
                NULL_INT,
                55,
                130,
                230,
                50,
                76,
                137,
                NULL_INT,
                55,
                76,
                55,
                130,
                NULL_INT,
                50,
                76,
                137,
                214,
                NULL_INT,
                NULL_INT,
            ],
        ),
    ]
)

result_with_nulls = source.agg_by(
    [agg.count_distinct(cols=["DistinctNumbers = Number"], count_nulls=True)],
    by=["X"],
)

result_without_nulls = source.agg_by(
    [agg.count_distinct(cols=["DistinctNumbers = Number"], count_nulls=False)],
    by=["X"],
)
```

In `result_with_nulls`, [null](../../query-language/types/nulls.md) counts as one distinct value, so `DistinctNumbers` is one higher for groups `A` and `B` than in `result_without_nulls`. Group `C` has no null values, so its count is the same in both tables. Group `D` has only null values, so its count is 1 in `result_with_nulls` and null in `result_without_nulls`.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Nulls](../../query-language/types/nulls.md)
- [NaNs](../../query-language/types/NaNs.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.count_`](./AggCount.md)
- [`agg.distinct`](./AggDistinct.md)
- [`agg.last`](./AggLast.md)
- [`agg.sum_`](./AggSum.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.count_distinct)
