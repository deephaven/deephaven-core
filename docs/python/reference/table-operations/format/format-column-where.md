---
title: format_column_where
---

The `format_column_where` method applies color formatting to a column of the source table in the rows that satisfy a condition.

It is shorthand for a [`format_columns`](./format-columns.md) [formula](../../../how-to-guides/formulas.md) of the form `"<col> = (<cond>) ? <formula> : NO_FORMATTING"`, where `<col>`, `<cond>`, and `<formula>` are the `col`, `cond`, and `formula` arguments. [`NO_FORMATTING`](../../../how-to-guides/format-columns.md#named-color-values) leaves the cell unformatted. Unlike that formula, `format_column_where` converts `formula` and `NO_FORMATTING` to the same type before it chooses between them.

## Syntax

```python syntax
table.format_column_where(col: str, cond: str, formula: str) -> Table
```

## Parameters

<ParamTable>
<Param name="col" type="str">

The name of the column to format. It must be a column of the source table.

</Param>
<Param name="cond" type="str">

A boolean [formula](../../../how-to-guides/formulas.md) evaluated for each row, such as `"X > 2 && X < 5"`. Rows where `cond` is `true` get the color from `formula`. Rows where `cond` is `false` get no column color from this method. `cond` must not evaluate to null in any row, because a null value raises an error when the formatting is computed.

</Param>
<Param name="formula" type="str">

A color expression to apply to `col` in rows where `cond` is `true`, such as `"RED"`. Do not write an assignment such as `"Timestamp = RED"`, because `col` already names the column to format.

The expression must return one of the following:

- A color string: a hexadecimal RGB color such as `#040427`, or a color name in any case, such as `red`. A string literal inside the expression needs backticks: ``"`#040427`"``.
- A [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html) object, such as one of the [named colors](./named-colors.md).
- A `long` formatting value, such as the value returned by [`bg`](../../query-language/query-library/auto-imported/gui.md), [`fg`](../../query-language/query-library/auto-imported/gui.md), [`bgfg`](../../query-language/query-library/auto-imported/gui.md), or [`bgfga`](../../query-language/query-library/auto-imported/gui.md). See [Background and foreground colors](../../../how-to-guides/format-columns.md#background-and-foreground-colors).

</Param>
</ParamTable>

## Returns

A new table that includes all the original columns and one hidden format column for `col`. The UI applies it to `col` and does not display it as a data column.

## When to use `format_column_where`

Use `format_column_where` to color one column in the rows that satisfy a condition. Compared with the equivalent [`format_columns`](./format-columns.md) [ternary](../../../how-to-guides/ternary-if-how-to.md), it has two advantages:

- It takes less code.
- It accepts any color type for `formula`: a [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html), a color string, or a `long` formatting value such as the result of [`bg`](../../../how-to-guides/format-columns.md#background-and-foreground-colors). In a [`format_columns`](./format-columns.md) ternary, both branches must return the same type, so a `bg` branch needs `bg(NO_FORMATTING)` as its fallback.

Use something else in these cases:

- To apply several colors to one column, use one [ternary](../../../how-to-guides/ternary-if-how-to.md) in [`format_columns`](./format-columns.md). A second `format_column_where` call on the same column does not add to the first. It replaces all color formatting that earlier [`format_columns`](./format-columns.md) or `format_column_where` calls set on that column, including in rows where its `cond` is `false`.
- To color entire rows instead of one column, use [`format_row_where`](./format-row-where.md).
- To apply a decimal or date format with `Decimal(...)` or `Date(...)`, use [`format_columns`](./format-columns.md).
- To format a table displayed in a [`deephaven.ui`](/core/ui/docs/) component, see [`deephaven.ui` table formatting](/core/ui/docs/components/table/#formatting-rows-and-columns).

## Examples

The following example uses `format_column_where` to give the `Timestamp` column a red background in rows where `X` is greater than 2 and less than 5:

```python order=result,source
from deephaven import empty_table

source = empty_table(8).update(
    ["Timestamp = '2024-01-01T09:30:00 ET' + ii * SECOND", "X = ii"]
)

result = source.format_column_where(
    col="Timestamp", cond="X > 2 && X < 5", formula="RED"
)
```

The [`ii`](../../query-language/variables/special-variables.md) special variable numbers rows from 0, so only the `Timestamp` cells in the rows where `X` is 3 or 4 have a red background.

On a ticking table, such as one from [`time_table`](../create/timeTable.md), the condition uses each row's current values, so the coloring stays current as rows are added and modified.

## Related documentation

- [How to apply color formatting to columns in a table](../../../how-to-guides/format-columns.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [How to `select`, `view`, and `update` data](../../../how-to-guides/use-select-view-update.md)
- [Use the ternary conditional operator in query strings](../../../how-to-guides/ternary-if-how-to.md)
- [`deephaven.ui`](/core/ui/docs/)
- [`deephaven.ui` table formatting](/core/ui/docs/components/table/#formatting-rows-and-columns)
- [`empty_table`](../create/emptyTable.md)
- [`format_columns`](./format-columns.md)
- [`format_row_where`](./format-row-where.md)
- [GUI functions](../../query-language/query-library/auto-imported/gui.md)
- [Named colors](./named-colors.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`time_table`](../create/timeTable.md)
- [`update`](../select/update.md)
- [`format_column_where` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.format_column_where)
- [`Color` Javadoc](/core/javadoc/io/deephaven/gui/color/Color.html)
