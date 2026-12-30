---
title: AggMax
---

`AggMax` returns an aggregation that computes the maximum value of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one maximum for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

- **Column types:** each input column must be numeric or `Comparable`, such as a string or timestamp column.
- **String order:** strings compare character by character by Unicode value, the same order [`sort`](../sort/sort.md) uses, so ASCII uppercase letters come before lowercase letters.
- **Null values:** `AggMax` ignores null values. A group whose values are all null has a null maximum.
- **NaN values:** by default, a `NaN` in a `float` or `double` column makes that group's maximum `NaN`. To ignore NaN values, set [`ignoreNaN`](#parameters) to `true`.

## Syntax

```groovy syntax
AggMax(String... pairs)
AggMax(boolean ignoreNaN, String... pairs)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The source column(s) for the calculations. To compute the maximum of every column that isn't a key column, pass [`AggSpec.max`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#max()) to [`aggAllBy`](./AggAllBy.md).

- `"X"` outputs the maximum value in the `X` column for each group.
- `"Y = X"` outputs the maximum value in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the maximum value in the `X` column for each group and the maximum value in the `B` column, renamed to `A`.

</Param>
<Param name="ignoreNaN" type="boolean" optional>

Whether to ignore NaN values. Only applies to floating-point columns.

- When set to `true`, NaN values are treated like null values. NaN values are left out of the group, and a group with only null and NaN values returns null.
- When set to `false`, a group that contains any NaN value returns NaN.
- When no value is given, the [`AggregationProcessor.minMaxIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property decides. The property is `false` unless the server configuration changes it.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggMax("X"), AggLast("X")])` throws an error, because both `AggMax` and the [last](./AggLast.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the maximum value of each input column for each group.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggMax`

Use `AggMax` in [`aggBy`](./aggBy.md) when the maximum is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. When the maximum is the only aggregation you need and you want it for every column that isn't a key column, use [`maxBy`](./maxBy.md), which needs no aggregation object. `AggMax` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `AggMax` returns the maximum `Y` value as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMax("Y")], "X")
```

For a string column, the maximum is the value that sorts last, so group `A` returns `O`.

In this example, `AggMax` returns the maximum `Y` value, renamed to `Z`, as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMax("Z = Y")], "X")
```

In this example, `AggMax` returns the maximum `Y` string and maximum `Number` integer as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMax("Y", "Number")], "X")
```

In this example, `AggMax` returns the maximum `Number` integer as grouped by `X` and `Y`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "P", "O", "N", "P", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMax("Number")], "X", "Y")
```

In this example, `AggMax` returns the maximum `Name` and `Price` values as grouped by `X`. `Name` mixes uppercase and lowercase strings, and `Price` contains a null and a `NaN`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "A", "B", "B", "C", "C"),
    stringCol("Name", "apple", "Banana", "cherry", "Date", "egg", "Fig"),
    doubleCol("Price", 1.5, NULL_DOUBLE, 2.0, Double.NaN, 3.0, 0.5),
)

result = source.aggBy([AggMax("Name", "Price")], "X")
```

Lowercase `apple` sorts after uppercase `Banana`, so it is the maximum `Name` for `A`. The null `Price` is skipped, so the maximum `Price` for `A` is `1.5`. By default, a `NaN` makes the maximum `NaN`, so the maximum `Price` for `B` is `NaN`.

This example demonstrates the effect of the `ignoreNaN` parameter. Group `A` mixes NaN with other values, group `B` has no NaN values, and group `C` has only NaN values. `KeepNaN` holds the maximum `Number` with `ignoreNaN` set to `false`, and `IgnoreNaN` holds the maximum `Number` with `ignoreNaN` set to `true`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "A", "A", "B", "B", "C"),
    doubleCol("Number", 1.0, NAN_DOUBLE, 3.0, 4.0, 6.0, NAN_DOUBLE),
)

result = source.aggBy([
    AggMax(false, "KeepNaN = Number"),
    AggMax(true, "IgnoreNaN = Number"),
], "X")
```

In this example, `AggMax` returns the maximum `Number` integer, and [`AggLast`](./AggLast.md) returns the last `Number` integer, as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMax
import static io.deephaven.api.agg.Aggregation.AggLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "P", "O", "N", "P", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMax("MaxNumber = Number"), AggLast("LastNumber = Number")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`AggAvg`](./AggAvg.md)
- [`AggLast`](./AggLast.md)
- [`AggMin`](./AggMin.md)
- [`AggSum`](./AggSum.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`doubleCol`](../create/doubleCol.md)
- [`intCol`](../create/intCol.md)
- [`maxBy`](./maxBy.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`stringCol`](../create/stringCol.md)
- [`AggSpec` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html)
- [`AggMax(String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggMax(java.lang.String...))
- [`AggMax(boolean, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggMax(boolean,java.lang.String...))
