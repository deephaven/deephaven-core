---
title: Delta
---

Creates a `Delta` [`UpdateByOperation`](./updateBy.md#parameters) for the supplied column names. The `Delta` operation calculates the difference between the current row's value and the previous row's value.

A [null value](../../query-language/types/nulls.md) in the current cell always produces null output. When the current cell is valid and the previous cell is null, [`DeltaControl`](./DeltaControl.md) sets the output, which is null by default. The first row of the table has no previous cell, so `Delta` treats it as following a null value. With key columns, this applies to the first row of each group.

Supported column types are numeric primitives and their boxed types, `BigInteger`, `BigDecimal`, `char`, and `Instant`. The output column has the same type as the input column, except that the delta of an `Instant` column is a `long` number of nanoseconds.

Integer and `char` deltas are computed in the column's own type:

- A difference outside that type's range wraps around.
- A difference equal to that type's [null value](../../query-language/types/nulls.md) reads as null. For example, a `char` value that drops by 1 produces `NULL_CHAR`, and a `byte` value that drops by 128 produces `NULL_BYTE`.

## Syntax

```
Delta(pairs...)
Delta(control, pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The input/output column name pairs, e.g., `"NewCol = Col"`. A name without a rename replaces that column with its delta. When `Delta` receives no pairs, [`updateBy`](./updateBy.md) replaces every numeric and `char` column that is not a key column with its delta. To include `Instant` columns, name them explicitly.

</Param>
<Param name="control" type="DeltaControl" optional>

Defines the output for a valid value that follows a null value, including the first row of the table or of each group. See [`DeltaControl`](./DeltaControl.md). Defaults to [`DeltaControl.NULL_DOMINATES`](./DeltaControl.md#values).

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Examples

### One delta column, no groups

The following example uses [`updateBy`](./updateBy.md) to calculate the delta of the `X` column and write it to a new `DeltaX` column. The example passes no key columns to [`updateBy`](./updateBy.md), so `Delta` operates over all rows.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)")

result = source.updateBy([Delta("DeltaX = X")])
```

### One delta column, one key column

The following example adds `Letter` as a key column to the [One delta column, no groups](#one-delta-column-no-groups) example, so `Delta` operates on each letter separately.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)")

result = source.updateBy([Delta("DeltaX = X")], "Letter")
```

### Multiple delta columns, multiple key columns

The following example calculates the delta of the `X` and `Y` columns in one `Delta` [`UpdateByOperation`](./updateBy.md#parameters). The groups are unique combinations of the `Letter` and `Truth` columns.

```groovy order=source,result
source = emptyTable(20).update("Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = randomInt(0, 25)", "Y = randomInt(0, 25)")

result = source.updateBy([Delta("DeltaX = X", "DeltaY = Y")], "Letter", "Truth")
```

### Multiple `UpdateByOperation` objects, multiple key columns

The following example calculates the delta of the `X` and `Y` columns with a separate `Delta` [`UpdateByOperation`](./updateBy.md#parameters) for each column. Use separate operations when columns need different `control` values, as in the [`DeltaControl` example](#change-null-handling-with-deltacontrol). The groups are unique combinations of the `Letter` and `Truth` columns.

```groovy order=source,result
source = emptyTable(20).update("Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = randomInt(0, 25)", "Y = randomInt(0, 25)")

deltaX = Delta("DeltaX = X")
deltaY = Delta("DeltaY = Y")

result = source.updateBy([deltaX, deltaY], "Letter", "Truth")
```

### Change null handling with `DeltaControl`

The following example calculates the delta of a column that contains a null value, once with the default [`DeltaControl.NULL_DOMINATES`](./DeltaControl.md#values) and once with [`DeltaControl.VALUE_DOMINATES`](./DeltaControl.md#values). Both columns are null in the row where `X` is null. In `DeltaNull`, the first row and the row after the null value are also null. In `DeltaValue`, those two rows contain the value of `X` instead.

```groovy order=source,result
source = newTable(intCol("X", 1, 3, NULL_INT, 7, 10))

result = source.updateBy([
    Delta("DeltaNull = X"),
    Delta(DeltaControl.VALUE_DOMINATES, "DeltaValue = X"),
])
```

## Related documentation

- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`DeltaControl`](./DeltaControl.md)
- [`emptyTable`](../create/emptyTable.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [Null values](../../query-language/types/nulls.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`Delta` Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#Delta(java.lang.String...))
- [`Delta` with `DeltaControl` Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#Delta(io.deephaven.api.updateby.DeltaControl,java.lang.String...))
- [`DeltaControl` Javadoc](/core/javadoc/io/deephaven/api/updateby/DeltaControl.html)
