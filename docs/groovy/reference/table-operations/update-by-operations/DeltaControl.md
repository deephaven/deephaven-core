---
title: DeltaControl
---

`DeltaControl` defines how a [`Delta`](./delta.md) [`UpdateByOperation`](./updateBy.md#parameters) handles [null values](../../query-language/types/nulls.md). [`Delta`](./delta.md) returns the difference between the current row and the previous row. Pass the `DeltaControl` as the first argument of [`Delta`](./delta.md).

`DeltaControl` is abstract and cannot be instantiated with `new`. Use one of its predefined constants, or create an instance with the [builder](#builder).

## Syntax

```groovy syntax
DeltaControl.NULL_DOMINATES
DeltaControl.VALUE_DOMINATES
DeltaControl.ZERO_DOMINATES
DeltaControl.DEFAULT
DeltaControl.builder().nullBehavior(nullBehavior).build()
```

## Values

A null current value always produces null, regardless of the `DeltaControl` value. The values below control the output when the current value is valid and the previous value is null. The first row of the table has no previous value, so [`Delta`](./delta.md) treats it as following a null value. When [`updateBy`](./updateBy.md) is given key columns, the same applies to the first row of each group. [`Delta`](./delta.md) compares each row with the row directly before it, even when that row holds a null value, so null values are not skipped.

- `DeltaControl.NULL_DOMINATES`: A valid value following a null value returns null.
- `DeltaControl.VALUE_DOMINATES`: A valid value following a null value returns the valid value.
- `DeltaControl.ZERO_DOMINATES`: A valid value following a null value returns zero.
- `DeltaControl.DEFAULT`: The same as `DeltaControl.NULL_DOMINATES`. A [`Delta`](./delta.md) call without a `DeltaControl` uses `DeltaControl.DEFAULT`.

## Builder

Use the constants when the null behavior is fixed. Use the builder's `nullBehavior` method when the behavior comes from a [`NullBehavior`](/core/javadoc/io/deephaven/api/updateby/NullBehavior.html) value, such as a variable.

[`DeltaControl.builder`](/core/javadoc/io/deephaven/api/updateby/DeltaControl.html#builder()) returns a builder that creates the same configurations as `DeltaControl.NULL_DOMINATES`, `DeltaControl.VALUE_DOMINATES`, and `DeltaControl.ZERO_DOMINATES`. Set the null behavior with one of the following methods, then call `build`:

- `nullDominates`: Sets the null behavior to `NullBehavior.NullDominates`, the same as `DeltaControl.NULL_DOMINATES`.
- `valueDominates`: Sets the null behavior to `NullBehavior.ValueDominates`, the same as `DeltaControl.VALUE_DOMINATES`.
- `zeroDominates`: Sets the null behavior to `NullBehavior.ZeroDominates`, the same as `DeltaControl.ZERO_DOMINATES`.
- `nullBehavior(NullBehavior nullBehavior)`: Sets the null behavior to the given [`NullBehavior`](/core/javadoc/io/deephaven/api/updateby/NullBehavior.html) value: `NullBehavior.NullDominates`, `NullBehavior.ValueDominates`, or `NullBehavior.ZeroDominates`.

[`NullBehavior`](/core/javadoc/io/deephaven/api/updateby/NullBehavior.html) is not imported by default. Import `io.deephaven.api.updateby.NullBehavior` to use it.

If no null behavior is set, `build` returns a `DeltaControl` equivalent to `DeltaControl.NULL_DOMINATES`.

## Examples

The following example creates a table with three `int` columns. Then it uses [`updateBy`](./updateBy.md) and invokes the [`Delta`](./delta.md) [`UpdateByOperation`](./updateBy.md#parameters) to show how `DeltaControl.NULL_DOMINATES`, `DeltaControl.VALUE_DOMINATES`, and `DeltaControl.ZERO_DOMINATES` affect the output.

```groovy test-set=1 order=source,result
source = newTable(
    intCol("X", 1, NULL_INT, 3, NULL_INT, 5, NULL_INT, NULL_INT, 8, 9),
    intCol("Y", 0, 5, 3, NULL_INT, NULL_INT, 3, 0, NULL_INT, 9),
    intCol("Z", 5, 6, 3, 4, 2, NULL_INT, 5, 0, 3)
)

result = source.updateBy([
    Delta(DeltaControl.NULL_DOMINATES, "X_null = X", "Y_null = Y", "Z_null = Z"),
    Delta(DeltaControl.VALUE_DOMINATES, "X_value = X", "Y_value = Y", "Z_value = Z"),
    Delta(DeltaControl.ZERO_DOMINATES, "X_zero = X", "Y_zero = Y", "Z_zero = Z"),
])
```

In each column, the first row has no previous value, so it is treated as following a null value. A valid value after a null value also appears in rows 3, 5, and 8 of `X`, rows 6 and 9 of `Y`, and row 7 of `Z`. In those rows:

- The `_null` columns are null.
- The `_value` columns equal the input value. The first row of `Y` is 0, so `Y_value` is 0 there.
- The `_zero` columns are 0.

Rows where the input is null are null in all three output columns. In all remaining rows, all three output columns hold the difference from the previous row. For example, the last row of `X` is 9 - 8 = 1.

The following example stores the null behavior in a variable and builds the `DeltaControl` with `nullBehavior`.

```groovy test-set=1 order=result2
import io.deephaven.api.updateby.NullBehavior

behavior = NullBehavior.ZeroDominates
control = DeltaControl.builder().nullBehavior(behavior).build()

result2 = source.updateBy(Delta(control, "X_zero = X"))
```

The `X_zero` column of `result2` matches the `X_zero` column of `result`.

## Related documentation

- [Rolling aggregations](../../../how-to-guides/rolling-aggregations.md)
- [Null values](../../query-language/types/nulls.md)
- [`newTable`](../create/newTable.md)
- [`Delta`](./delta.md)
- [`intCol`](../create/intCol.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`DeltaControl` Javadoc](/core/javadoc/io/deephaven/api/updateby/DeltaControl.html)
- [`NullBehavior` Javadoc](/core/javadoc/io/deephaven/api/updateby/NullBehavior.html)
