---
title: keyedTranspose
---

The `keyedTranspose` operation applies a set of [aggregations](../../../how-to-guides/combined-aggregations.md) to a source table and turns the values of the `columnByColumns` columns into column names. The result is like a pivot table flattened into a single table, and further table operations accept it like any other table. Each unique combination of values in the `rowByColumns` columns produces a new row, and each unique combination of values in the `columnByColumns` columns supplies a column name. The optional `initialGroups` table makes the output contain the full set of aggregated columns, even when the source table has no data for them yet.

`keyedTranspose` is a static method of the [`io.deephaven.engine.table.impl.util.KeyedTranspose`](/core/javadoc/io/deephaven/engine/table/impl/util/KeyedTranspose.html) class, so a Groovy script imports that class and calls [`KeyedTranspose.keyedTranspose`](/core/javadoc/io/deephaven/engine/table/impl/util/KeyedTranspose.html).

## Syntax

```groovy syntax
import io.deephaven.engine.table.impl.util.KeyedTranspose

KeyedTranspose.keyedTranspose(source, aggregations, rowByColumns, columnByColumns)
KeyedTranspose.keyedTranspose(source, aggregations, rowByColumns, columnByColumns, initialGroups)
KeyedTranspose.keyedTranspose(source, aggregations, rowByColumns, columnByColumns, initialGroups, newColumnBehavior)
```

## Parameters

<ParamTable>
<Param name="source" type="Table">

The source table to transpose.

</Param>
<Param name="aggregations" type="Collection<? extends Aggregation>">

The [aggregations](../../../how-to-guides/combined-aggregations.md) to apply to the source table.

</Param>
<Param name="rowByColumns" type="Collection<? extends ColumnName>">

The columns to use as row keys in the transposed table, for example `ColumnName.from("Date")`.

</Param>
<Param name="columnByColumns" type="Collection<? extends ColumnName>">

The columns whose values become the new aggregated columns, for example `ColumnName.from("Level")` or `ColumnName.from("Level", "NodeId")`.

</Param>
<Param name="initialGroups" type="Table" optional>

A table that contains both the `rowByColumns` and the `columnByColumns` columns. Each row is a combination of key values that appears in the output, even if the source table has no data for it yet.

When `initialGroups` has rows, a combination that it lists holds the [aggregation](../../../how-to-guides/combined-aggregations.md)'s result for an empty group while it has no data, such as `0` for a [count](../group-and-aggregate/AggCount.md). So does a group whose rows were all removed from a [ticking](../../../conceptual/table-types.md) source. A combination that is not listed and has never had data is null. Without `initialGroups`, every cell with no data is null.

If the source table has no rows and `initialGroups` is `null` or empty, the operation raises an error.

</Param>
<Param name="newColumnBehavior" type="KeyedTranspose.NewColumnBehavior" optional>

How the result handles a `columnByColumns` value that arrives in a [ticking](../../../conceptual/table-types.md) source table after the result table is created and has no column in the result. With several `columnByColumns` columns, each combination of values counts as one value. This setting has no effect on a static source table. The options are:

- [`KeyedTranspose.NewColumnBehavior.FAIL`](/core/javadoc/io/deephaven/engine/table/impl/util/KeyedTranspose.NewColumnBehavior.html) puts the result table into an error state. When `initialGroups` is `null` or empty, it also does this when a value comes back after all of its rows were removed. This is the default.
- [`KeyedTranspose.NewColumnBehavior.IGNORE`](/core/javadoc/io/deephaven/engine/table/impl/util/KeyedTranspose.NewColumnBehavior.html) leaves the new value out of the result and keeps the result table updating. Once it leaves a value out, the result no longer matches a newly created `keyedTranspose` of the same source. A value that comes back after all of its rows were removed fills its existing column again. Use it when the `columnByColumns` values cannot be listed in `initialGroups` ahead of time.

To set `newColumnBehavior` without initial groups, pass `null` for `initialGroups`.

</Param>
</ParamTable>

## Returns

The transposed table.

## Basic example

This example starts with a two-column table that has `Date` and `Level` columns. The values in the `Level` column become the column names in the result, and each `Date` becomes a row.

```groovy order=result,source
import io.deephaven.engine.table.impl.util.KeyedTranspose

source = newTable(
    stringCol("Date", "2025-08-05", "2025-08-05", "2025-08-06", "2025-08-07"),
    stringCol("Level", "INFO", "INFO", "WARN", "ERROR")
)
result = KeyedTranspose.keyedTranspose(
    source, List.of(AggCount("Count")),
    ColumnName.from("Date"), ColumnName.from("Level")
)
```

Each cell of `result` holds the number of `source` rows with that `Date` and `Level`. A cell is null where `source` has no such rows.

## Example with initial groups

The operation fixes the result's columns when it creates the result table. In a [ticking](../../../conceptual/table-types.md) source, rows can arrive later, so the `initialGroups` parameter creates columns for `columnByColumns` values that have no data yet:

- Without `initialGroups`, a `columnByColumns` value that first arrives later puts the result table into an error state under the default [`KeyedTranspose.NewColumnBehavior.FAIL`](/core/javadoc/io/deephaven/engine/table/impl/util/KeyedTranspose.NewColumnBehavior.html).
- With every expected value listed in `initialGroups`, the columns exist from the start. The error happens only if a value that is not listed arrives.

The following example transposes the same table twice: `result1` without `initialGroups` and `result2` with it. `initialGroups` must contain the `rowByColumns` column as well as the `columnByColumns` columns, so the example builds `initGroups` with [`join`](../join/join.md). The join pairs each expected `Level` and `NodeId` combination with each distinct `Date` from [`selectDistinct`](../select/select-distinct.md).

```groovy order=result1,result2,source
import io.deephaven.engine.table.impl.util.KeyedTranspose

source = newTable(
    stringCol("Date", "2025-08-05", "2025-08-05", "2025-08-06", "2025-08-07"),
    stringCol("Level", "INFO", "INFO", "WARN", "ERROR"),
    intCol("NodeId", 10, 10, 10, 10)
)

result1 = KeyedTranspose.keyedTranspose(
    source, List.of(AggCount("Count")), ColumnName.from("Date"),
    ColumnName.from("Level", "NodeId")
)

initGroups = newTable(
    stringCol("Level", "ERROR", "WARN", "INFO", "INFO", "WARN", "ERROR"),
    intCol("NodeId", 10, 10, 10, 20, 20, 20)
).join(source.selectDistinct("Date"))

result2 = KeyedTranspose.keyedTranspose(
    source, List.of(AggCount("Count")), ColumnName.from("Date"),
    ColumnName.from("Level", "NodeId"), initGroups
)
```

`result1` has columns only for the `Level` and `NodeId` pairs present in `source`, and its empty cells are null. `result2` also has the `INFO_20`, `WARN_20`, and `ERROR_20` columns, and its empty groups show a [count](../group-and-aggregate/AggCount.md) of `0`. Its columns follow the order of the groups in `initGroups`. [Column naming conventions](#column-naming-conventions) explains how the operation builds these names. For an example with a [ticking](../../../conceptual/table-types.md) source, see [Ticking tables and initial groups](../../../how-to-guides/keyed-transpose.md#ticking-tables-and-initial-groups).

## Column naming conventions

In the [basic example](#basic-example), the output column names (`INFO`, `WARN`, and `ERROR`) come from the values in the `Level` column. The raw values can produce duplicate column names or strings that are not valid column names. With more than one [aggregation](../../../how-to-guides/combined-aggregations.md) in `aggregations` or more than one column in `columnByColumns`, the same value would otherwise name more than one column.

To avoid conflicts, column naming works in two steps. Each column name starts from a base name:

- One [aggregation](../../../how-to-guides/combined-aggregations.md) and one `columnByColumns` column: the name is the value of the `columnByColumns` column (for example, `INFO`, `WARN`).
- More than one [aggregation](../../../how-to-guides/combined-aggregations.md): the name starts with the [aggregation](../../../how-to-guides/combined-aggregations.md) output column name and an underscore (for example, `Count_INFO`, `MySum_INFO`).
- More than one `columnByColumns` column: an underscore joins the values from each column (for example, `INFO_OTHER1`, `WARN_OTHER2`).
- More than one [aggregation](../../../how-to-guides/combined-aggregations.md) and more than one `columnByColumns` column: both rules apply, so the [aggregation](../../../how-to-guides/combined-aggregations.md) output column name prefixes the underscore-joined values (for example, `Count_INFO_10`).

The operation converts each value to text before it builds the name. A null value becomes `null`, so a base name made only of a null value becomes the column `column_null`. A `float` value `20` becomes `20.0`, which becomes the column `column_200`.

The operation then applies these rules to the base name, in this order:

1. Reserved words: A name that is a reserved word gets the prefix `column_` (for example, `class` becomes `column_class`). Reserved words are the Java keywords and literals plus `i`, `ii`, `k`, `in`, and `not`.
2. Illegal characters: The operation removes every character other than ASCII letters, digits, `_`, and `$` (for example, `1-2.3/4` becomes `1234`). If no characters remain, as with an empty string or `--`, the operation raises an error. It also raises an error if what remains is a reserved word, such as `class` from `cl-ass`, because rule 1 has already run.
3. Starts with a number: A name that starts with a digit gets the prefix `column_` (for example, `123` becomes `column_123`, and `1234` from the previous rule becomes `column_1234`).
4. Duplicate column names: When two generated names match, a suffix, starting at `2`, differentiates the columns (for example, `INFO`, `INFO2`). A single [aggregation](../../../how-to-guides/combined-aggregations.md) with two output columns, such as [`AggSum("A", "B")`](../group-and-aggregate/AggSum.md), produces duplicates like these. A generated name that matches a `rowByColumns` column name does not get a suffix. Instead, the operation raises an error.

These rules can turn data values into column names that are hard to read. For example, the value `12.34` becomes the column `column_1234`. To control the column names, clean up the values in the `columnByColumns` columns before calling `keyedTranspose`, as shown in [Sanitize data before transposing](../../../how-to-guides/keyed-transpose.md#sanitize-data-before-transposing).

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Keyed transpose](../../../how-to-guides/keyed-transpose.md)
- [Multi-aggregation](../../../how-to-guides/combined-aggregations.md)
- [`aggBy`](../group-and-aggregate/aggBy.md)
- [`AggCount`](../group-and-aggregate/AggCount.md)
- [`AggSum`](../group-and-aggregate/AggSum.md)
- [`columnsToRows`](./columnsToRows.md)
- [`intCol`](../create/intCol.md)
- [`join`](../join/join.md)
- [`newTable`](../create/newTable.md)
- [`selectDistinct`](../select/select-distinct.md)
- [`stringCol`](../create/stringCol.md)
- [`KeyedTranspose` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/KeyedTranspose.html)
- [`KeyedTranspose.NewColumnBehavior` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/KeyedTranspose.NewColumnBehavior.html)
