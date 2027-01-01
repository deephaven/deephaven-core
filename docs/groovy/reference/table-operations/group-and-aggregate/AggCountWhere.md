---
title: AggCountWhere
---

`AggCountWhere` returns an aggregation that counts the rows that pass a set of [filters](../../../how-to-guides/filters.md). Pass the aggregation to [`aggBy`](./aggBy.md), which computes the count separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it after the aggregation. When you pass no key columns, the whole table is one group.

## Syntax

```groovy syntax
AggCountWhere(resultColumn, filters...)
AggCountWhere(resultColumn, filter)
```

## Parameters

<ParamTable>
<Param name="resultColumn" type="String">

The name of the column that contains the count of rows that pass the filters. The column has type `long`.

</Param>
<Param name="filters" type="String...">

One or more filter [strings](../../query-language/types/strings.md). When you pass more than one filter, a row is counted only if it passes every filter.

A filter string can be any [conditional filter](../../../how-to-guides/use-filters.md#conditional-filtering) that tests one row at a time, such as a [match filter](../../../how-to-guides/use-filters.md#match-filters) or a [range filter](../../../how-to-guides/use-filters.md#range-filters), and can call a [custom closure](../../../how-to-guides/groovy-closures.md) if the filter casts its result to `boolean`, such as `(boolean)myClosure(Number)`. [`aggBy`](./aggBy.md) throws an exception if a filter uses the [special row variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k`, or a [column array](../../../how-to-guides/work-with-arrays.md#using-the-underscore-operator), such as `Number > avg(Number_)`.

To count rows that match any of several conditions, [combine them](../../../how-to-guides/use-filters.md#disjunctive) with `||` in one filter string, or pass a single [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object as the `filter` parameter.

</Param>
<Param name="filter" type="Filter">

A [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object. [`Filter.from`](/core/javadoc/io/deephaven/api/filter/Filter.html#from(java.lang.String...)) turns filter strings into [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) objects. [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html#or(java.util.Collection)) combines several [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) objects into one that a row passes when any of them matches. [`aggBy`](./aggBy.md) also throws an exception for a filter that changes over time, such as an [`IncrementalReleaseFilter`](/core/javadoc/io/deephaven/engine/table/impl/select/IncrementalReleaseFilter.html).

</Param>
</ParamTable>

## Returns

An aggregation that computes the number of rows in each group that pass the provided filters.

## When to use `AggCountWhere`

Use `AggCountWhere` in [`aggBy`](./aggBy.md) to count the rows in each group that pass filters:

- It keeps every group in the result. A group with no matching rows gets a count of 0, whereas filtering with [`where`](../filter/where.md) and then counting with [`countBy`](./countBy.md) drops such groups.
- It combines with [other aggregations](../../../how-to-guides/combined-aggregations.md) in the same [`aggBy`](./aggBy.md) call, so the filtered count appears alongside them.

`AggCountWhere` also works as one of the aggregations passed to [`rollup`](../create/rollup.md). For a running or windowed count of matching rows within each group, use [`CumCountWhere`](../update-by-operations/cum-count-where.md) or [`RollingCountWhere`](../update-by-operations/rolling-count-where.md) with [`updateBy`](../update-by-operations/updateBy.md).

Pass `AggCountWhere` a [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object instead of filter strings when your code combines conditions with [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html#or(java.util.Collection)) or [`Filter.not`](/core/javadoc/io/deephaven/api/filter/Filter.html#not(F)). Filter strings do not need to be converted: to pass a list of strings that your code builds at runtime, expand it into the `filters` arguments with the spread operator (`*`), as in `AggCountWhere("Count", *conditions)`.

## Examples

All the examples use the following table:

```groovy order=source test-set=1
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "A", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "M", "N", "N", "M", "O", "P", "N", "M", "N", "M", "N", "N", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 55, 130, 230, 50, 76, 137, 214, 55, 76, 55, 130, 230, 50, 76, 137, 214),
)
```

In this example, `AggCountWhere` counts the rows in each `X` group where `Number` is at least `20` and less than `99`.

```groovy order=result test-set=1
result = source.aggBy(AggCountWhere("CountNum", "Number >= 20", "Number < 99"), "X")
```

The `CountNum` column is 6 for `A`, 4 for `B`, and 0 for `C`, because every `Number` in the `C` group is at least `130`. The `C` group stays in the result with a count of 0.

In this example, `AggCountWhere` counts the rows in each `X` group where `Y` is `M` or `N`.

```groovy order=result test-set=1
result = source.aggBy(AggCountWhere("CountY", "Y == `M` || Y == `N`"), "X")
```

The `CountY` column is 7 for `A`, 4 for `B`, and 3 for `C`.

In this example, a [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object built with [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html#or(java.util.Collection)) replaces the `||` expression from the previous example and produces the same counts.

```groovy order=result test-set=1
result = source.aggBy(AggCountWhere("CountY", Filter.or(Filter.from("Y == `M`", "Y == `N`"))), "X")
```

In this example, [`aggBy`](./aggBy.md) receives no key columns, so `AggCountWhere` treats the whole table as one group and counts the rows where `Y` equals `M` and `Number` is greater than `50`.

```groovy order=result test-set=1
result = source.aggBy(AggCountWhere("Count", "Y == `M`", "Number > 50"))
```

The result has a single row with a `Count` of 4. Six rows have a `Y` of `M`, but two of them have a `Number` of exactly `50`.

In this example, [`aggBy`](./aggBy.md) groups by two columns, `X` and `Y`, and `AggCountWhere` counts the rows in each group where `Number` is between `50` and `100`, inclusive.

```groovy order=result test-set=1
result = source.aggBy(AggCountWhere("CountNum", "Number >= 50", "Number <= 100"), "X", "Y")
```

The result has one row for each `X` and `Y` combination in `source`. Three combinations (`A`/`N`, `B`/`P`, and `C`/`N`) have a count of 0. The `A`/`M` count of 6 includes the two rows where `Number` is exactly `50`, because both filters are inclusive.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Filters](../../../how-to-guides/filters.md)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Groovy closures in queries](../../../how-to-guides/groovy-closures.md)
- [Arrays](../../../how-to-guides/work-with-arrays.md)
- [`aggBy`](./aggBy.md)
- [`countBy`](./countBy.md)
- [`CumCountWhere`](../update-by-operations/cum-count-where.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`RollingCountWhere`](../update-by-operations/rolling-count-where.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [`updateBy`](../update-by-operations/updateBy.md)
- [`where`](../filter/where.md)
- [Strings](../../query-language/types/strings.md)
- [Special variables and constants](../../query-language/variables/special-variables.md)
- [`AggCountWhere` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggCountWhere(java.lang.String,java.lang.String...))
- [`Filter` Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
- [`IncrementalReleaseFilter` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/select/IncrementalReleaseFilter.html)
