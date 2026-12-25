---
title: cum_count_where
---

`cum_count_where` counts the rows that pass a set of [filters](../../../how-to-guides/filters.md) in an [`update_by`](./updateBy.md) table operation. Each output row holds the number of rows, from the first row of its group up to and including the current row, that pass every filter. `cum_count_where` evaluates the filters on every row, including rows with [null](../../query-language/types/nulls.md) values, and counts a row with a null value when the filters match it.

The grouping columns are the columns named in the `by` argument of [`update_by`](./updateBy.md). Each unique combination of their values forms a group. With no grouping columns, the whole table is one group.

A row that fails the filters holds the same count as the previous row in its group, or `0` if it is the first row of its group.

## Syntax

```python syntax
cum_count_where(col: str, filters: str | Filter | Sequence[str] | Sequence[Filter]) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="col" type="str">

The name of the output column. The column has type `long` and holds the cumulative count of rows that pass the filters.

</Param>
<Param name="filters" type="str | Filter | Sequence[str] | Sequence[Filter]">

One or more [filter](../../../how-to-guides/filters.md) condition expressions or [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) objects.

Filters have these restrictions:

- A filter cannot be refreshing, such as the filter that [`incremental_release`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release) creates. A refreshing filter can change which rows it matches between update cycles even when a row's data does not change.
- A filter cannot use the [special variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k`.
- A filter cannot use [column arrays](../../query-language/types/arrays.md#columns-as-arrays) such as `X_[i-1]`.

[`update_by`](./updateBy.md) raises an error if a filter breaks any of these rules.

</Param>
</ParamTable>

> [!TIP]
> When `filters` contains more than one filter, a row must pass all of them to be counted. For example, `["Number % 3 == 0", "Number % 5 == 0"]` counts rows where `Number` is evenly divisible by both `3` and `5`. The single filter `"Number % 3 == 0 && Number % 5 == 0"` counts the same rows.
>
> To count rows that match any of several conditions, combine the conditions with `||` in a single filter string. For example, ``"Letter == `A` || Y > 90"`` matches rows where `Letter` is `A` or `Y` is greater than `90`.

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Examples

The following example uses `cum_count_where` in an [`update_by`](./updateBy.md) on the `source` table to count rows where `Y` is at least `20` and less than `99`. It passes no `by` argument, so the count runs across the whole table.

```python order=result,source
from deephaven.updateby import cum_count_where
from deephaven import empty_table

source = empty_table(30).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i % 3", "Y = randomInt(0, 100)"]
)

result = source.update_by(
    ops=cum_count_where(col="Count", filters=["Y >= 20", "Y < 99"])
)
```

The next example counts rows where `Letter` is `A` and `Y` is greater than `50`. The filters can test any column, including the string column `Letter`.

```python order=result,source
from deephaven.updateby import cum_count_where
from deephaven import empty_table

source = empty_table(30).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i % 3", "Y = randomInt(0, 100)"]
)

result = source.update_by(
    ops=cum_count_where(col="Count", filters=["Letter == `A`", "Y > 50"])
)
```

Building on the first example, the following example specifies `Letter` as the grouping column and combines the two filters into a single string with `&&`. The `Count` column holds the cumulative count of rows where `Y` is at least `20` and less than `99`, calculated separately for each letter.

```python order=result,source
from deephaven.updateby import cum_count_where
from deephaven import empty_table

source = empty_table(30).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i % 3", "Y = randomInt(0, 100)"]
)

result = source.update_by(
    ops=cum_count_where(col="Count", filters="Y >= 20 && Y < 99"), by="Letter"
)
```

In this example, the `Count` column holds the cumulative count of rows where `Y` is at least `50` and less than `90`, calculated separately for each combination of `Letter` and `X`.

```python order=result,source
from deephaven.updateby import cum_count_where
from deephaven import empty_table

source = empty_table(30).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i % 3", "Y = randomInt(0, 100)"]
)

result = source.update_by(
    ops=cum_count_where(col="Count", filters=["Y >= 50", "Y < 90"]),
    by=["Letter", "X"],
)
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Filters in query strings](../../../how-to-guides/filters.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [Arrays](../../query-language/types/arrays.md)
- [Null values](../../query-language/types/nulls.md)
- [`empty_table`](../create/emptyTable.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`rolling_count_where_tick`](./rolling-count-where-tick.md)
- [`rolling_count_where_time`](./rolling-count-where-time.md)
- [`agg.count_where`](../group-and-aggregate/AggCountWhere.md)
- [`cum_count_where` Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.cum_count_where)
- [`Filter` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter)
- [`incremental_release` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release)
- [`CumCountWhere` Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#CumCountWhere(java.lang.String,java.lang.String...))
