---
title: formatColumnWhere
---

The `formatColumnWhere` method applies color formatting to a column of the source table in the rows that satisfy a condition.

It is shorthand for a [`formatColumns`](./format-columns.md) [formula](../../../how-to-guides/formulas.md) of the form `"<columnName> = (<condition>) ? <formula> : NO_FORMATTING"`, where `<columnName>`, `<condition>`, and `<formula>` are the `columnName`, `condition`, and `formula` arguments. [`NO_FORMATTING`](../../../how-to-guides/format-columns.md#named-color-values) leaves the cell unformatted. Unlike that formula, `formatColumnWhere` converts `formula` and `NO_FORMATTING` to the same type before it chooses between them.

## Syntax

```groovy syntax
table.formatColumnWhere(columnName, condition, formula)
```

## Parameters

<ParamTable>
<Param name="columnName" type="String">

The name of the column to format. It must be a column of the source table.

</Param>
<Param name="condition" type="String">

A boolean [formula](../../../how-to-guides/formulas.md) evaluated for each row, such as `"X > 2 && X < 5"`. Rows where `condition` is `true` get the color from `formula`. Rows where `condition` is `false` get no column color from this method. `condition` must not evaluate to null in any row, because a null value throws an error when the formatting is computed.

</Param>
<Param name="formula" type="String">

A color expression to apply to `columnName` in rows where `condition` is `true`, such as `"RED"`. Do not write an assignment such as `"Timestamp = RED"`, because `columnName` already names the column to format.

The expression must return one of the following:

- A color string: a hexadecimal RGB color such as `#040427`, or a color name in any case, such as `red`. A string literal inside the expression needs backticks: ``"`#040427`"``.
- A [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html) object, such as one of the [named colors](./named-colors.md).
- A `long` formatting value, such as the value returned by [`bg`](../../query-language/query-library/auto-imported/gui.md), [`fg`](../../query-language/query-library/auto-imported/gui.md), [`bgfg`](../../query-language/query-library/auto-imported/gui.md), or [`bgfga`](../../query-language/query-library/auto-imported/gui.md). See [Background and foreground colors](../../../how-to-guides/format-columns.md#background-and-foreground-colors).

</Param>
</ParamTable>

## Returns

A new table that includes all the original columns and one hidden format column for `columnName`. The UI applies it to `columnName` and does not display it as a data column.

## When to use `formatColumnWhere`

Use `formatColumnWhere` to color one column in the rows that satisfy a condition. Compared with the equivalent [`formatColumns`](./format-columns.md) [ternary](../../../how-to-guides/ternary-if-how-to.md), it has two advantages:

- It takes less code.
- It accepts any color type for `formula`: a [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html), a color string, or a `long` formatting value such as the result of [`bg`](../../../how-to-guides/format-columns.md#background-and-foreground-colors). In a [`formatColumns`](./format-columns.md) ternary, both branches must return the same type, so a `bg` branch needs `bg(NO_FORMATTING)` as its fallback.

Use a different method in these cases:

- To apply several colors to one column, use one [ternary](../../../how-to-guides/ternary-if-how-to.md) in [`formatColumns`](./format-columns.md). A second `formatColumnWhere` call on the same column does not add to the first. It replaces all color formatting that earlier [`formatColumns`](./format-columns.md) or `formatColumnWhere` calls set on that column, including in rows where its `condition` is `false`.
- To color entire rows instead of one column, use [`formatRowWhere`](./format-row-where.md).
- To apply a decimal or date format with `Decimal(...)` or `Date(...)`, use [`formatColumns`](./format-columns.md).

## Examples

The following example uses `formatColumnWhere` to give the `Timestamp` column a red background in rows where `X` is greater than 2 and less than 5:

```groovy order=result,source
source = emptyTable(8).update("Timestamp = '2024-01-01T09:30:00 ET' + ii * SECOND", "X = ii")

result = source.formatColumnWhere("Timestamp", "X > 2 && X < 5", "RED")
```

The [`ii`](../../query-language/variables/special-variables.md) special variable numbers rows from 0, so only the `Timestamp` cells in the rows where `X` is 3 or 4 have a red background.

On a ticking table, such as one from [`timeTable`](../create/timeTable.md), the condition uses each row's current values, so the coloring stays current as rows are added and modified.

## Related documentation

- [How to apply color formatting to columns in a table](../../../how-to-guides/format-columns.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [How to `select`, `view`, and `update` data](../../../how-to-guides/use-select-view-update.md)
- [Use the ternary conditional operator in query strings](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [`dropColumnFormats`](./dropColumnFormats.md)
- [`formatColumns`](./format-columns.md)
- [`formatRowWhere`](./format-row-where.md)
- [GUI functions](../../query-language/query-library/auto-imported/gui.md)
- [Named colors](./named-colors.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`timeTable`](../create/timeTable.md)
- [`update`](../select/update.md)
- [`formatColumnWhere` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#formatColumnWhere(java.lang.String,java.lang.String,java.lang.String))
- [`Color` Javadoc](/core/javadoc/io/deephaven/gui/color/Color.html)
