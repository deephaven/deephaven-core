---
title: CumCountWhere
---

`CumCountWhere` counts the rows that pass a set of [filters](../../../how-to-guides/filters.md) in an [`updateBy`](./updateBy.md) table operation. Each output row holds the number of rows, from the first row of its group up to and including the current row, that pass every filter. `CumCountWhere` evaluates the filters on every row, including rows with [null](../../query-language/types/nulls.md) values, and counts a row with a null value when the filters match it.

The grouping columns are the column names passed after the operation in the [`updateBy`](./updateBy.md) call. Each unique combination of their values forms a group. With no grouping columns, the whole table is one group.

A row that fails the filters holds the same count as the previous row in its group, or `0` if it is the first row of its group.

## Syntax

```groovy syntax
CumCountWhere(resultColumn, filters...)
CumCountWhere(resultColumn, filter)
```

## Parameters

<ParamTable>
<Param name="resultColumn" type="String">

The name of the output column. The column has type `long` and holds the cumulative count of rows that pass the filters.

</Param>
<Param name="filters" type="String...">

The [filter](../../../how-to-guides/filters.md) condition expressions, as one or more strings.

Filters have these restrictions:

- A filter cannot be refreshing, such as a [`TimeSeriesFilter`](../../time/time-series-filter.md). A refreshing filter can change which rows it matches between update cycles even when a row's data does not change.
- A filter cannot use the [special variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k`.
- A filter cannot use [column arrays](../../query-language/types/arrays.md#access-a-column-as-an-array) such as `X_[i-1]`.

[`updateBy`](./updateBy.md) throws an exception if a filter breaks any of these rules.

</Param>
<Param name="filter" type="Filter">

A [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object to apply. The same restrictions as for `filters` apply.

</Param>
</ParamTable>

> [!TIP]
> When `filters` contains more than one filter, a row must pass all of them to be counted. For example, `CumCountWhere("Count", "Number % 3 == 0", "Number % 5 == 0")` counts rows where `Number` is evenly divisible by both `3` and `5`. The single filter `"Number % 3 == 0 && Number % 5 == 0"` counts the same rows.
>
> To count rows that match any of several conditions, combine the conditions with `||` in a single filter string. For example, ``"Letter == `A` || Y > 90"`` matches rows where `Letter` is `A` or `Y` is greater than `90`.

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Examples

The following example uses `CumCountWhere` in an [`updateBy`](./updateBy.md) on the `source` table to count rows where `Y` is at least `20` and less than `99`. It passes no grouping columns, so the count runs across the whole table.

```groovy order=result,source
source = emptyTable(30).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i % 3", "Y = randomInt(0, 100)")

result = source.updateBy(CumCountWhere("Count", "Y >= 20", "Y < 99"))
```

The next example counts rows where `Letter` is `A` and `Y` is greater than `50`. The filters can test any column, including the string column `Letter`.

```groovy order=result,source
source = emptyTable(30).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i % 3", "Y = randomInt(0, 100)")

result = source.updateBy(CumCountWhere("Count", "Letter == `A`", "Y > 50"))
```

Building on the first example, the following example specifies `Letter` as the grouping column and combines the two filters into a single string with `&&`. The `Count` column holds the cumulative count of rows where `Y` is at least `20` and less than `99`, calculated separately for each letter.

```groovy order=result,source
source = emptyTable(30).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i % 3", "Y = randomInt(0, 100)")

result = source.updateBy(CumCountWhere("Count", "Y >= 20 && Y < 99"), "Letter")
```

In this example, the `Count` column holds the cumulative count of rows where `Y` is at least `50` and less than `90`, calculated separately for each combination of `Letter` and `X`.

```groovy order=result,source
source = emptyTable(30).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i % 3", "Y = randomInt(0, 100)")

result = source.updateBy(CumCountWhere("Count", "Y >= 50", "Y < 90"), "Letter", "X")
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Filters in query strings](../../../how-to-guides/filters.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [Arrays](../../query-language/types/arrays.md)
- [Null values](../../query-language/types/nulls.md)
- [`emptyTable`](../create/emptyTable.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`RollingCountWhere`](./rolling-count-where.md)
- [`AggCountWhere`](../group-and-aggregate/AggCountWhere.md)
- [`TimeSeriesFilter`](../../time/time-series-filter.md)
- [`CumCountWhere` Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#CumCountWhere(java.lang.String,java.lang.String...))
- [`Filter` Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
