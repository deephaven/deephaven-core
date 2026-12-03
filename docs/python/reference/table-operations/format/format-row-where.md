---
title: format_row_where
---

The `format_row_where` method applies color formatting to entire rows of the source table that meet a condition. Where a [column format](../../../how-to-guides/format-columns.md#combine-row-and-column-formatting) also sets a cell's background or foreground color, that column color takes precedence over the row color.

`format_row_where` works like [`format_column_where`](./format-column-where.md) with `*` as the column name: `*` stands for the entire row.

> [!NOTE]
> The [`deephaven.ui`](/core/ui/docs/) Python package can also [format rows](/core/ui/docs/components/table/#formatting-rows-and-columns).

## Syntax

```python syntax
table.format_row_where(cond: str, formula: str) -> Table
```

## Parameters

<ParamTable>
<Param name="cond" type="str">

A boolean [formula](../../../how-to-guides/formulas.md) evaluated for each row, such as `"X > 2"`. Rows where `cond` is `true` get the color from `formula`. Rows where `cond` is `false` get no row color from this method. `cond` must not evaluate to null in any row, because a null value raises an error when the formatting is computed.

Each call replaces any row formatting already on the table, whether it came from an earlier `format_row_where` call or from a `*` formula in [`format_columns`](./format-columns.md).

</Param>
<Param name="formula" type="str">

The color to apply to rows where `cond` is `true`, written as a [formula](../../../how-to-guides/formulas.md) such as `"RED"`. It must evaluate to one of these values:

- A color string: a hexadecimal RGB color such as `#040427`, or a color name in any case, such as `red`. A string literal inside a [formula](../../../how-to-guides/formulas.md) needs backticks: ``"`#040427`"``.
- A [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html) object, such as one of the [named colors](./named-colors.md).
- A `long` formatting value, such as the value returned by [`bg`](../../query-language/query-library/auto-imported/gui.md), [`fg`](../../query-language/query-library/auto-imported/gui.md), [`bgfg`](../../query-language/query-library/auto-imported/gui.md), or [`bgfga`](../../query-language/query-library/auto-imported/gui.md). See [Background and foreground colors](../../../how-to-guides/format-columns.md#background-and-foreground-colors).

The formula is the color only, not an assignment. Pass `"RED"`, not `"X = RED"`.

</Param>
</ParamTable>

## Returns

A new table that includes all the original columns and one hidden row format column. The UI applies it to each row and does not display it as a data column.

## When to use `format_row_where`

Use `format_row_where` to color entire rows that satisfy one condition with one color. To color one column instead, use [`format_column_where`](./format-column-where.md). To choose among several row colors, use one [ternary](../../../how-to-guides/ternary-if-how-to.md) with `*` as the column name in [`format_columns`](./format-columns.md), as shown in [Advanced row formatting](../../../how-to-guides/format-columns.md#advanced-row-formatting).

## Examples

The following example uses `format_row_where` to color the table's fourth row red. The example sets column `X` to the [`ii`](../../query-language/variables/special-variables.md) special variable, which holds each row's index starting at 0, so `X == 3` is `true` only for the fourth row.

```python order=result,source
from deephaven import empty_table

source = empty_table(8).update("X = ii")

result = source.format_row_where(cond="X == 3", formula="RED")
```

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
- [`format_column_where`](./format-column-where.md)
- [GUI functions](../../query-language/query-library/auto-imported/gui.md)
- [Named colors](./named-colors.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`time_table`](../create/timeTable.md)
- [`update`](../select/update.md)
- [`format_row_where` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.format_row_where)
- [`Color` Javadoc](/core/javadoc/io/deephaven/gui/color/Color.html)
