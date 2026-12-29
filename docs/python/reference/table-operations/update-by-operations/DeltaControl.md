---
title: DeltaControl
---

`DeltaControl` is a Python enum that defines ways to handle [null values](../../query-language/types/nulls.md) during a [`delta`](./delta.md) [`UpdateByOperation`](./updateBy.md#parameters). [`delta`](./delta.md) calculates the difference between the current row and the previous row. Pass a `DeltaControl` value as the `delta_control` argument of [`delta`](./delta.md).

## Syntax

```python syntax
DeltaControl.NULL_DOMINATES
DeltaControl.VALUE_DOMINATES
DeltaControl.ZERO_DOMINATES
```

## Values

A null current value always produces null, regardless of the `DeltaControl` value. The values below control the output when the current value is valid and the previous value is null. The first row of the table has no previous value, so [`delta`](./delta.md) treats it as following a null value. When [`update_by`](./updateBy.md) is given `by` columns, the same applies to the first row of each group. [`delta`](./delta.md) compares each row with the row directly before it, even when that row holds a null value, so null values are not skipped.

- `DeltaControl.NULL_DOMINATES`: A valid value following a null value returns null. This is the default for [`delta`](./delta.md).
- `DeltaControl.VALUE_DOMINATES`: A valid value following a null value returns the valid value.
- `DeltaControl.ZERO_DOMINATES`: A valid value following a null value returns zero.

## Examples

The following example creates a table with three `int` columns. Then it uses [`update_by`](./updateBy.md) and invokes the [`delta`](./delta.md) [`UpdateByOperation`](./updateBy.md#parameters) to demonstrate how the three enum values for `DeltaControl` affect the output.

```python order=source,result
from deephaven import new_table
from deephaven.updateby import delta, DeltaControl
from deephaven.column import int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        int_col("X", [1, NULL_INT, 3, NULL_INT, 5, NULL_INT, NULL_INT, 8, 9]),
        int_col("Y", [0, 5, 3, NULL_INT, NULL_INT, 3, 0, NULL_INT, 9]),
        int_col("Z", [5, 6, 3, 4, 2, NULL_INT, 5, 0, 3]),
    ]
)

result = source.update_by(
    [
        delta(["X_null = X", "Y_null = Y", "Z_null = Z"], DeltaControl.NULL_DOMINATES),
        delta(
            ["X_value = X", "Y_value = Y", "Z_value = Z"], DeltaControl.VALUE_DOMINATES
        ),
        delta(["X_zero = X", "Y_zero = Y", "Z_zero = Z"], DeltaControl.ZERO_DOMINATES),
    ]
)
```

In each column, the first row has no previous value, so it is treated as following a null value. A valid value after a null value also appears in rows 3, 5, and 8 of `X`, rows 6 and 9 of `Y`, and row 7 of `Z`. In those rows:

- The `_null` columns are null.
- The `_value` columns equal the input value. The first row of `Y` is 0, so `Y_value` is 0 there.
- The `_zero` columns are 0.

Rows where the input is null are null in all three output columns. In all remaining rows, all three output columns hold the difference from the previous row. For example, the last row of `X` is 9 - 8 = 1.

## Related documentation

- [Rolling aggregations](../../../how-to-guides/rolling-aggregations.md)
- [Null values](../../query-language/types/nulls.md)
- [`new_table`](../create/newTable.md)
- [`delta`](./delta.md)
- [`int_col`](../create/intCol.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.DeltaControl)
