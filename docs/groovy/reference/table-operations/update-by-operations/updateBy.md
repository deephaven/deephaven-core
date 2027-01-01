---
title: updateBy
---

`updateBy` performs one or more [`UpdateByOperations`](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html) on columns of a source table to compute cumulative, rolling-window, exponentially weighted, and other row-by-row results. An [`UpdateByOperation`](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html) is a single calculation, such as [`CumSum`](./cum-sum.md), [`RollingAvg`](./rolling-avg.md), or [`Ema`](./ema.md). Unlike [`aggBy`](../group-and-aggregate/aggBy.md), which returns one row per group, `updateBy` keeps every source row and adds columns.

The `byColumns` argument takes zero or more key columns, also called grouping columns or group-by columns. Without key columns, each operation runs over all rows of the table. With key columns, each operation runs separately on each group of rows that share the same key values.

Most operations fall into three families, and two stand alone:

- **Cumulative** operations use all rows from the start of the table or group up to and including the current row.
- **Rolling** operations use a window of rows relative to the current row. Tick-based rolling operations size the window by a number of rows, and time-based rolling operations size it by a duration on a timestamp column.
- **Exponential moving** operations apply a decay factor to earlier rows that compounds with distance from the current row, so a row's influence depends on how far back it is. Their tick-based overloads set the decay in rows, and their time-based overloads set it as a duration on a timestamp column.
- **Delta**: [`Delta`](./delta.md) computes the difference between each row's value and the previous row's value.
- **Fill**: [`Fill`](./fill.md) replaces null values with the most recent non-null value.

When rows in a [ticking](../../../conceptual/table-types.md#standard-streaming-tables) source table are added, modified, or removed, `updateBy` updates its output incrementally. Which rows it recomputes depends on the operation:

- Rolling operations recompute the rows whose windows include the change.
- All other operations recompute the changed row and every later row in the table or group.

On a [blink table](../../../conceptual/table-types.md#specialization-3-blink), `updateBy` with key columns throws an error. Without key columns, it sees only the rows in the current update cycle, so a cumulative operation such as [`CumSum`](./cum-sum.md) starts over each cycle.

## Syntax

```groovy syntax
result = source.updateBy(operation)
result = source.updateBy(control, operation)
result = source.updateBy(operations)
result = source.updateBy(control, operations)
result = source.updateBy(operation, byColumns...)
result = source.updateBy(control, operation, byColumns...)
result = source.updateBy(operations, byColumns...)
result = source.updateBy(operations, byColumns)
result = source.updateBy(control, operations, byColumns)
```

## Parameters

<ParamTable>
<Param name="operation" type="UpdateByOperation">

An [`UpdateByOperation`](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html) that produces a calculation from one or more given columns in a source table. The following [`UpdateByOperations`](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html) are available:

- [`CumCountWhere`](./cum-count-where.md)
- [`CumMax`](./cum-max.md)
- [`CumMin`](./cum-min.md)
- [`CumProd`](./cum-prod.md)
- [`CumSum`](./cum-sum.md)
- [`Delta`](./delta.md)
- [`Ema`](./ema.md)
- [`EmMax`](./em-max.md)
- [`EmMin`](./em-min.md)
- [`Ems`](./ems.md)
- [`EmStd`](./em-std.md)
- [`Fill`](./fill.md)
- [`RollingAvg`](./rolling-avg.md)
- [`RollingCount`](./rolling-count.md)
- [`RollingCountWhere`](./rolling-count-where.md)
- [`RollingFormula`](./rolling-formula.md)
- [`RollingGroup`](./rolling-group.md)
- [`RollingMax`](./rolling-max.md)
- [`RollingMin`](./rolling-min.md)
- [`RollingProduct`](./rolling-product.md)
- [`RollingStd`](./rolling-std.md)
- [`RollingSum`](./rolling-sum.md)
- [`RollingWAvg`](./rolling-wavg.md)

</Param>
<Param name="operations" type="Collection<? extends UpdateByOperation>">

A collection, such as a Groovy list, of one or more [`UpdateByOperations`](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html) that produce calculations from one or more given columns in a source table. The collection can include any of the operations listed under `operation`.

</Param>
<Param name="control" type="UpdateByControl" optional>

An [`UpdateByControl`](/core/javadoc/io/deephaven/api/updateby/UpdateByControl.html) that applies to the whole `updateBy` call. It sets:

- Memory and sizing options: row redirection, chunk capacity, and the sparse memory overhead limit for static tables.
- The `MathContext` for cumulative and rolling operations that produce `BigDecimal` results, such as a cumulative sum of a `BigDecimal` column or a rolling average of a `BigInteger` column. Exponential moving operations take their `MathContext` from their [`OperationControl`](./OperationControl.md) instead.

The [`UpdateByControl` Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByControl.html) describes each setting.

Build one with [`UpdateByControl.builder`](/core/javadoc/io/deephaven/api/updateby/UpdateByControl.html#builder()). If omitted, `updateBy` uses [`UpdateByControl.defaultInstance`](/core/javadoc/io/deephaven/api/updateby/UpdateByControl.html#defaultInstance()), which takes each setting from its system property, or from the built-in default when the property is not set.

To control how a single operation handles bad data, such as null or NaN values, pass an [`OperationControl`](./OperationControl.md) to that operation instead. [`Ema`](./ema.md) is one operation that accepts an [`OperationControl`](./OperationControl.md). [`Delta`](./delta.md) instead accepts a [`DeltaControl`](./DeltaControl.md) that sets how it handles null values.

</Param>
<Param name="byColumns" type="String..." optional>

One or more key columns that group rows of the table. If omitted, the operations run over all rows of the table.

</Param>
<Param name="byColumns" type="Collection<? extends ColumnName>" optional>

A collection of key columns that group rows of the table, built with [`ColumnName.from`](/core/javadoc/io/deephaven/api/ColumnName.html#from(java.lang.String...)), for example `ColumnName.from("Letter", "Truth")`. Only the overloads that take `operations` accept this form. It is the only form the `control, operations, byColumns` overload accepts.

</Param>
</ParamTable>

## Returns

A new table with the same rows as the source table. It contains every source column plus the output columns of the specified operations. An output column with the same name as a source column replaces it.

## Examples

The following example creates a `source` table with one column, `X`, and applies `updateBy` with [`CumSum`](./cum-sum.md) and no key columns. `SumX` holds the cumulative sum of `X` over all rows of the table.

```groovy order=source,result
source = emptyTable(10).update("X = i")

result = source.updateBy(CumSum("SumX = X"))
```

The following example creates a `source` table with two columns, `Letter` and `X`. `Letter` is `A` when `X` is even, and `B` when odd. The query applies `updateBy` to `source` with [`CumSum`](./cum-sum.md) and passes `Letter` as the `byColumns` argument, so each letter has its own cumulative sum. The `result` table has a new column, `SumX`, that holds the cumulative sum of `X` within each `Letter` group.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

result = source.updateBy(CumSum("SumX = X"), "Letter")
```

The following example uses the `Letter` and `X` source data from the previous example and computes a tick-based rolling sum with [`RollingSum`](./rolling-sum.md) in each `Letter` group. `revTicks` counts the current row, so `revTicks` set to 3 covers the current row and the two previous rows, and `fwdTicks` set to 2 adds the two following rows. Each `RollingSumX` value is the sum of that five-row window. Rows near the start or end of a group have fewer neighbors, so their sums cover fewer rows.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

result = source.updateBy(RollingSum(3, 2, "RollingSumX = X"), "Letter")
```

The following example adds a second data column, `Y`, to the `Letter` and `X` source table from the grouped cumulative sum example. The [`CumSum`](./cum-sum.md) operation then receives two columns, so it calculates the cumulative sums of both `X` and `Y`.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = randomInt(0, 10)")

result = source.updateBy(CumSum("SumX = X", "SumY = Y"), "Letter")
```

The following example reuses the `Letter`, `X`, and `Y` source data from the previous example, and performs two separate [`UpdateByOperations`](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html) in one call. The first applies [`CumSum`](./cum-sum.md) to `X`. The second applies a tick-based rolling sum to `Y` with [`RollingSum`](./rolling-sum.md), over a window of the previous row, the current row, and the next row in the same `Letter` group.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = randomInt(0, 10)")

result = source.updateBy([CumSum("SumX = X"), RollingSum(2, 1, "RollingSumY = Y")], "Letter")
```

The following example reuses the [`CumSum`](./cum-sum.md) on `X` and the [`RollingSum`](./rolling-sum.md) on `Y` from the previous example, and adds a second key column, `Truth`, which contains boolean values. Each unique combination of `Letter` and `Truth` values defines a group.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = i", "Y = randomInt(0, 10)")

result = source.updateBy([CumSum("SumX = X"), RollingSum(2, 1, "RollingSumY = Y")], "Letter", "Truth")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [Rolling aggregations](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [`aggBy`](../group-and-aggregate/aggBy.md)
- [`CumCountWhere`](./cum-count-where.md)
- [`CumMax`](./cum-max.md)
- [`CumMin`](./cum-min.md)
- [`CumProd`](./cum-prod.md)
- [`CumSum`](./cum-sum.md)
- [`Delta`](./delta.md)
- [`DeltaControl`](./DeltaControl.md)
- [`Ema`](./ema.md)
- [`EmMax`](./em-max.md)
- [`EmMin`](./em-min.md)
- [`emptyTable`](../create/emptyTable.md)
- [`Ems`](./ems.md)
- [`EmStd`](./em-std.md)
- [`Fill`](./fill.md)
- [`OperationControl`](./OperationControl.md)
- [`RollingAvg`](./rolling-avg.md)
- [`RollingCount`](./rolling-count.md)
- [`RollingCountWhere`](./rolling-count-where.md)
- [`RollingFormula`](./rolling-formula.md)
- [`RollingGroup`](./rolling-group.md)
- [`RollingMax`](./rolling-max.md)
- [`RollingMin`](./rolling-min.md)
- [`RollingProduct`](./rolling-product.md)
- [`RollingStd`](./rolling-std.md)
- [`RollingSum`](./rolling-sum.md)
- [`RollingWAvg`](./rolling-wavg.md)
- [`update`](../select/update.md)
- [`updateBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#updateBy(java.util.Collection))
- [`UpdateByOperation` Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html)
- [`UpdateByControl` Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByControl.html)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
