---
title: delta
---

`delta` calculates the difference between the current row's value and the previous row's value in an [`update_by`](./updateBy.md) table operation.

A [null value](../../query-language/types/nulls.md) in the current cell always produces null output. When the current cell is valid and the previous cell is null, [`DeltaControl`](./DeltaControl.md) sets the output, which is null by default. The first row of the table has no previous cell, so `delta` treats it as following a null value. With `by` columns, this applies to the first row of each group.

Supported column types are numeric primitives and their boxed types, `BigInteger`, `BigDecimal`, `char`, and `Instant`. The output column has the same type as the input column, except that the delta of an `Instant` column is a `long` number of nanoseconds.

Integer and `char` deltas are computed in the column's own type:

- A difference outside that type's range wraps around.
- A difference equal to that type's [null value](../../query-language/types/nulls.md) reads as null. For example, a `char` value that drops by 1 produces `NULL_CHAR`, and a `byte` value that drops by 128 produces `NULL_BYTE`.

## Syntax

```
delta(cols: str | Sequence[str], delta_control: DeltaControl = DeltaControl.NULL_DOMINATES) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The names of the columns to operate on. To write the delta to a new column, use `"NewCol = Col"`; a name without a rename replaces that column with its delta. When `cols` is an empty list, [`update_by`](./updateBy.md) replaces every numeric and `char` column that is not a key column with its delta. To include `Instant` columns, name them explicitly.

</Param>
<Param name="delta_control" type="DeltaControl" optional>

Defines the output for a valid value that follows a null value, including the first row of the table or of each group. See [`DeltaControl`](./DeltaControl.md). Defaults to [`DeltaControl.NULL_DOMINATES`](./DeltaControl.md#values).

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Examples

### One delta column, no groups

The following example uses [`update_by`](./updateBy.md) to calculate the delta of the `X` column and write it to a new `DeltaX` column. The example does not pass `by`, so `delta` operates over all rows.

```python order=source,result
from deephaven.updateby import delta
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)"]
)

result = source.update_by(ops=[delta(cols="DeltaX = X")])
```

### One delta column, one key column

The following example adds `Letter` as a key column to the [One delta column, no groups](#one-delta-column-no-groups) example, so `delta` operates on each letter separately.

```python order=source,result
from deephaven.updateby import delta
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)"]
)

result = source.update_by(ops=[delta(cols="DeltaX = X")], by=["Letter"])
```

### Multiple delta columns, multiple key columns

The following example calculates the delta of the `X` and `Y` columns in one [`UpdateByOperation`](./updateBy.md#parameters). The groups are unique combinations of the `Letter` and `Truth` columns.

```python order=source,result
from deephaven.updateby import delta
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = randomInt(0, 25)",
    ]
)

result = source.update_by(
    ops=[delta(cols=["DeltaX = X", "DeltaY = Y"])], by=["Letter", "Truth"]
)
```

### Multiple `UpdateByOperation` objects, multiple key columns

The following example calculates the delta of the `X` and `Y` columns with a separate [`UpdateByOperation`](./updateBy.md#parameters) for each column. Use separate operations when columns need different `delta_control` values, as in the [`DeltaControl` example](#change-null-handling-with-deltacontrol). The groups are unique combinations of the `Letter` and `Truth` columns.

```python order=source,result
from deephaven.updateby import delta
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = randomInt(0, 25)",
    ]
)

delta_x = delta(cols=["DeltaX = X"])
delta_y = delta(cols=["DeltaY = Y"])

result = source.update_by(ops=[delta_x, delta_y], by=["Letter", "Truth"])
```

### Change null handling with `DeltaControl`

The following example calculates the delta of a column that contains a null value, once with the default [`DeltaControl.NULL_DOMINATES`](./DeltaControl.md#values) and once with [`DeltaControl.VALUE_DOMINATES`](./DeltaControl.md#values). Both columns are null in the row where `X` is null. In `DeltaNull`, the first row and the row after the null value are also null. In `DeltaValue`, those two rows contain the value of `X` instead.

```python order=source,result
from deephaven import new_table
from deephaven.column import int_col
from deephaven.constants import NULL_INT
from deephaven.updateby import delta, DeltaControl

source = new_table([int_col("X", [1, 3, NULL_INT, 7, 10])])

result = source.update_by(
    ops=[
        delta(cols="DeltaNull = X"),
        delta(cols="DeltaValue = X", delta_control=DeltaControl.VALUE_DOMINATES),
    ]
)
```

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`DeltaControl`](./DeltaControl.md)
- [`empty_table`](../create/emptyTable.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [Null values](../../query-language/types/nulls.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`delta` Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.delta)
- [`DeltaControl` Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.DeltaControl)
