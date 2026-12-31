---
title: count_where
---

`agg.count_where` returns an aggregation that counts the rows that pass a set of [filters](../../../how-to-guides/filters.md). Pass the aggregation to [`agg_by`](./aggBy.md), which computes the count separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

## Syntax

```python syntax
count_where(col: str, filters: str | Filter | Sequence[str] | Sequence[Filter]) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="col" type="str">

The name of the column that contains the count of rows that pass the filters. The column has type `long`.

</Param>
<Param name="filters" type="str | Filter | Sequence[str] | Sequence[Filter]">

One or more filters, given as a [string](../../query-language/types/strings.md), a [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) object, a sequence of strings, or a sequence of [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) objects. When you pass more than one filter, a row is counted only if it passes every filter.

A filter string can be any [conditional filter](../../../how-to-guides/use-filters.md#conditional-filtering) that tests one row at a time, such as a [match filter](../../../how-to-guides/use-filters.md#match-filters) or a [range filter](../../../how-to-guides/use-filters.md#range-filters), and can call a [custom function](../../../how-to-guides/python-functions.md). The function needs a `-> bool` return type hint, or the filter must cast its result to `boolean`, such as `(boolean)my_function(Number)`. [`agg_by`](./aggBy.md) raises an error if a filter uses the [special row variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k`, or a [column array](../../../how-to-guides/work-with-arrays.md#using-the-underscore-operator), such as `Number > avg(Number_)`.

To build a [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) object, use the functions in [`deephaven.filters`](/core/pydoc/code/deephaven.filters.html). [`agg_by`](./aggBy.md) also raises an error for a filter that changes over time, such as one from [`incremental_release`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release).

To count rows that match any of several conditions, [combine them](../../../how-to-guides/use-filters.md#disjunctive) with `||` in one filter string, or pass a [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) built with [`or_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_).

</Param>
</ParamTable>

## Returns

An aggregation that computes the number of rows in each group that pass the provided filters.

## When to use `agg.count_where`

Use `agg.count_where` in [`agg_by`](./aggBy.md) to count the rows in each group that pass filters:

- It keeps every group in the result. A group with no matching rows gets a count of 0, whereas filtering with [`where`](../filter/where.md) and then counting with [`count_by`](./countBy.md) drops such groups.
- It combines with [other aggregations](../../../how-to-guides/combined-aggregations.md) in the same [`agg_by`](./aggBy.md) call, so the filtered count appears alongside them.

`agg.count_where` also works as one of the aggregations passed to [`rollup`](../create/rollup.md). For a running or windowed count of matching rows within each group, use [`cum_count_where`](../update-by-operations/cum-count-where.md), [`rolling_count_where_tick`](../update-by-operations/rolling-count-where-tick.md), or [`rolling_count_where_time`](../update-by-operations/rolling-count-where-time.md) with [`update_by`](../update-by-operations/updateBy.md).

Pass `agg.count_where` a [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) object instead of a filter string when your code combines conditions with [`or_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_) or [`not_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.not_), or builds them with the other functions in [`deephaven.filters`](/core/pydoc/code/deephaven.filters.html). Filter strings do not need to be converted: a list of strings that your code builds at runtime can be passed to `filters` as it is.

## Examples

All the examples use the following table:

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

In this example, `agg.count_where` counts the rows in each `X` group where `Number` is at least `20` and less than `99`.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by(
    aggs=[agg.count_where(col="CountNum", filters=["Number >= 20", "Number < 99"])],
    by=["X"],
)
```

The `CountNum` column is 6 for `A`, 4 for `B`, and 0 for `C`, because every `Number` in the `C` group is at least `130`. The `C` group stays in the result with a count of 0.

In this example, `agg.count_where` counts the rows in each `X` group where `Y` is `M` or `N`.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by(
    aggs=[agg.count_where(col="CountY", filters="Y == `M` || Y == `N`")], by=["X"]
)
```

The `CountY` column is 7 for `A`, 4 for `B`, and 3 for `C`.

In this example, a [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) object built with [`or_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_) replaces the `||` expression from the previous example and produces the same counts.

```python order=result test-set=1
from deephaven import agg
from deephaven.filters import or_

result = source.agg_by(
    aggs=[agg.count_where(col="CountY", filters=or_(["Y == `M`", "Y == `N`"]))],
    by=["X"],
)
```

In this example, [`agg_by`](./aggBy.md) has no `by` argument, so `agg.count_where` treats the whole table as one group and counts the rows where `Y` equals `M` and `Number` is greater than `50`.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by(
    aggs=[agg.count_where(col="Count", filters=["Y == `M`", "Number > 50"])]
)
```

The result has a single row with a `Count` of 4. Six rows have a `Y` of `M`, but two of them have a `Number` of exactly `50`.

In this example, [`agg_by`](./aggBy.md) groups by two columns, `X` and `Y`, and `agg.count_where` counts the rows in each group where `Number` is between `50` and `100`, inclusive.

```python order=result test-set=1
from deephaven import agg

result = source.agg_by(
    aggs=[agg.count_where(col="CountNum", filters=["Number >= 50", "Number <= 100"])],
    by=["X", "Y"],
)
```

The result has one row for each `X` and `Y` combination in `source`. Three combinations (`A`/`N`, `B`/`P`, and `C`/`N`) have a count of 0. The `A`/`M` count of 6 includes the two rows where `Number` is exactly `50`, because both filters are inclusive.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Filters](../../../how-to-guides/filters.md)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Python functions in query strings](../../../how-to-guides/python-functions.md)
- [Arrays](../../../how-to-guides/work-with-arrays.md)
- [`agg_by`](./aggBy.md)
- [`count_by`](./countBy.md)
- [`cum_count_where`](../update-by-operations/cum-count-where.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rolling_count_where_tick`](../update-by-operations/rolling-count-where-tick.md)
- [`rolling_count_where_time`](../update-by-operations/rolling-count-where-time.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [`update_by`](../update-by-operations/updateBy.md)
- [`where`](../filter/where.md)
- [Strings](../../query-language/types/strings.md)
- [Special variables and constants](../../query-language/variables/special-variables.md)
- [`count_where` Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.count_where)
- [`deephaven.filters` Pydoc](/core/pydoc/code/deephaven.filters.html)
- [`Filter` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter)
- [`or_` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_)
- [`not_` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.not_)
- [`incremental_release` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release)
