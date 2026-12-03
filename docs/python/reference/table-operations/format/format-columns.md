---
title: format_columns
---

The `format_columns` method returns a new table with one added formula column for each [formula](../../../how-to-guides/formulas.md). Each added column defines a format for a column or row of the source table. `format_columns` is a special case of [`update_view`](../select/update-view.md) that creates columns that hold format information instead of regular data.

Because `format_columns` is implemented using [`update_view`](../select/update-view.md), it does not store the new columns in memory. Instead, it stores a [formula](../../../how-to-guides/formulas.md). The engine evaluates that formula to find the format of each cell or row when it needs it.

## Syntax

```python syntax
table.format_columns(formulas: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="formulas" type="str | Sequence[str]">

[Formulas](../../../how-to-guides/formulas.md) that compute formats for columns or rows in the table. For example, `"X = Y > 5 ? RED : NO_FORMATTING"` gives column `X` a red background, with a contrasting text color, in every row where `Y` is greater than 5.

The left side of each formula names the column to format, which must be a column of the source table, or `*` to color entire rows. The right side sets a color, decimal, or date format. A `*` formula takes only a color; a decimal or date format with `*` raises an error. See [Formula forms](#formula-forms).

</Param>
</ParamTable>

## Returns

A new table that includes all the original columns and one hidden format column for each formula. The UI applies a format column to the column or row it names and does not display it as a data column.

## When to use `format_columns`

Use `format_columns` to:

- Set decimal or date formats.
- Apply a color to every row of a column.
- Choose among several colors with one [ternary](../../../how-to-guides/ternary-if-how-to.md).
- Apply several formats in one call.

To color one column, or whole rows, where a condition holds, use [`format_column_where`](./format-column-where.md) or [`format_row_where`](./format-row-where.md). They take less code, and their color can be any of the three color types, because they convert the color and [`NO_FORMATTING`](../../../how-to-guides/format-columns.md#named-color-values) to the same type.

To format a table that you display in a [`deephaven.ui`](/core/ui/docs/) component, set the formatting on the component instead. See [Formatting rows and columns](/core/ui/docs/components/table/#formatting-rows-and-columns).

## Formula forms

Each formula has the form `<column> = <format>`. The right side sets one of three kinds of format:

| Kind    | Right side                                                                                                 | Example                             |
| ------- | ---------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| Color   | A color string, a [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html), or a `long` formatting value | `"X = Y > 5 ? RED : NO_FORMATTING"` |
| Decimal | `Decimal(<pattern>)`                                                                                       | ``"X = Decimal(`$#,##0.00`)"``      |
| Date    | `Date(<pattern>)`                                                                                          | ``"X = Date(`yyyy-MM-dd`)"``        |

To color an entire row, use `*` as the column name. For example, `"* = B > 2 ? BLUE : NO_FORMATTING"` colors every row where `B` is greater than 2.

### Color formats

[`RED`](./named-colors.md) and [`BLUE`](./named-colors.md) are predefined colors. [`NO_FORMATTING`](../../../how-to-guides/format-columns.md#named-color-values) is a predefined value that applies no format. See [Named colors](./named-colors.md) for the full list of predefined colors.

For color formats, each formula returns one of these types:

- A color string: a hexadecimal RGB color such as `#040427`, or a color name in any case, such as `red`. Enclose the string in backticks, for example ``"X = `#040427`"``. It sets the background and picks a contrasting text color.
- A [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html) object, such as one of the [named colors](./named-colors.md). It sets the background and picks a contrasting text color.
- A `long` formatting value, which can set the background, the text color, or both. The [GUI functions](../../query-language/query-library/auto-imported/gui.md) that build formats, such as [`bg`, `fg`, `bgfg`, `bgfga`](../../../how-to-guides/format-columns.md#background-and-foreground-colors), and [`heatmap`](../../../how-to-guides/format-columns.md#heat-maps), return this type.

Both branches of a [ternary](../../../how-to-guides/ternary-if-how-to.md) must return the same type. The [named colors](./named-colors.md) and [`NO_FORMATTING`](../../../how-to-guides/format-columns.md#named-color-values) are [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html) objects, but the functions in the last bullet return a `long` formatting value. To pair one of those functions with an unformatted branch, write the unformatted branch as [`bg(NO_FORMATTING)`](../../../how-to-guides/format-columns.md#background-and-foreground-colors), for example `"X = Y > 5 ? bg(RED) : bg(NO_FORMATTING)"`.

### Decimal and date formats

For decimal formats, make the whole right side of the formula `Decimal(<pattern>)`, where `<pattern>` is an expression that returns a decimal format pattern string. For example, ``"X = Decimal(`$#,##0.00`)"`` formats column `X` as currency. `Decimal` is not a function, so it cannot appear inside a larger expression. To choose a pattern conditionally, put the condition inside it: ``"X = Decimal(Y > 0 ? `0.00` : `0`)"``.

For date formats, make the whole right side `Date(<pattern>)`, where `<pattern>` is an expression that returns a date format pattern string. For example, ``"X = Date(`yyyy-MM-dd`)"`` formats the date-time column `X` as a year, month, and day.

### Replacing earlier formats

Each formula replaces any format of the same kind that an earlier call set on the same column or row. A color format, a decimal format, and a date format on one column are separate and do not replace each other. To apply several colors to one column, use one [ternary](../../../how-to-guides/ternary-if-how-to.md).

## Examples

The following example applies three formats in one call: it gives column `A` a blue background in the rows where column `B` is greater than 2, colors the whole row where `B` equals 1, and displays column `C` as percentages with the decimal format pattern `0.00%`.

```python order=source,result
from deephaven import new_table
from deephaven.column import int_col, double_col, string_col

source = new_table(
    [
        string_col("A", ["The", "At", "Is", "On"]),
        int_col("B", [1, 2, 3, 4]),
        double_col("C", [0.5, 0.66, 0.777, 0.888]),
    ]
)

result = source.format_columns(
    [
        "A = B > 2 ? BLUE : NO_FORMATTING",
        "* = B == 1 ? VIVID_YELLOW : NO_FORMATTING",
        "C = Decimal(`0.00%`)",
    ]
)
```

In the following example, we give the `Timestamp` column a date format that shows only the year, month, and day, and give column `B` a red background in the rows where `B` is greater than 2. Column `B` holds the row index from the [`ii`](../../query-language/variables/special-variables.md) special variable. Because [`bg`](../../../how-to-guides/format-columns.md#background-and-foreground-colors) returns a `long` formatting value, the other branch of the [ternary](../../../how-to-guides/ternary-if-how-to.md) is `bg(NO_FORMATTING)`.

```python order=source,result
from deephaven import empty_table

source = empty_table(4).update(
    ["Timestamp = '2024-01-01T09:30:00 ET' + ii * DAY", "B = ii"]
)

result = source.format_columns(
    ["Timestamp = Date(`yyyy-MM-dd`)", "B = B > 2 ? bg(RED) : bg(NO_FORMATTING)"]
)
```

## Related documentation

- [How to apply color formatting to columns in a table](../../../how-to-guides/format-columns.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [Use the ternary conditional operator in query strings](../../../how-to-guides/ternary-if-how-to.md)
- [How to `select`, `view`, and `update` data](../../../how-to-guides/use-select-view-update.md)
- [`deephaven.ui`](/core/ui/docs/)
- [`deephaven.ui` table formatting](/core/ui/docs/components/table/#formatting-rows-and-columns)
- [`format_column_where`](./format-column-where.md)
- [`format_row_where`](./format-row-where.md)
- [GUI functions](../../query-language/query-library/auto-imported/gui.md)
- [Named colors](./named-colors.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`double_col`](../create/doubleCol.md)
- [`empty_table`](../create/emptyTable.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`update_view`](../select/update-view.md)
- [`format_columns` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.format_columns)
- [`formatColumns` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#formatColumns(java.lang.String...))
- [`Color` Javadoc](/core/javadoc/io/deephaven/gui/color/Color.html)
