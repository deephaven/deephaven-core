---
title: formatRowWhere
---

The `formatRowWhere` method applies color formatting to entire rows of the source table that meet a condition. Where a [column format](../../../how-to-guides/format-columns.md#combine-row-and-column-formatting) also sets a cell's background or foreground color, that column color takes precedence over the row color.

`formatRowWhere` works like [`formatColumnWhere`](./format-column-where.md) with `*` as the column name: `*` stands for the entire row.

## Syntax

```groovy syntax
table.formatRowWhere(condition, formula)
```

## Parameters

<ParamTable>
<Param name="condition" type="String">

A boolean [formula](../../../how-to-guides/formulas.md) evaluated for each row, such as `"X > 2"`. Rows where `condition` is `true` get the color from `formula`. Rows where `condition` is `false` get no row color from this method. `condition` must not evaluate to null in any row, because a null value throws an error when the formatting is computed.

Each call replaces any row formatting already on the table, whether it came from an earlier `formatRowWhere` call or from a `*` formula in [`formatColumns`](./format-columns.md).

</Param>
<Param name="formula" type="String">

The color to apply to rows where `condition` is `true`, written as a [formula](../../../how-to-guides/formulas.md) such as `"RED"`. It must evaluate to one of these values:

- A color string: a hexadecimal RGB color such as `#040427`, or a color name in any case, such as `red`. A string literal inside a [formula](../../../how-to-guides/formulas.md) needs backticks: ``"`#040427`"``.
- A [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html) object, such as one of the [named colors](./named-colors.md).
- A `long` formatting value, such as the value returned by [`bg`](../../query-language/query-library/auto-imported/gui.md), [`fg`](../../query-language/query-library/auto-imported/gui.md), [`bgfg`](../../query-language/query-library/auto-imported/gui.md), or [`bgfga`](../../query-language/query-library/auto-imported/gui.md). See [Background and foreground colors](../../../how-to-guides/format-columns.md#background-and-foreground-colors).

The formula is the color only, not an assignment. Pass `"RED"`, not `"X = RED"`.

</Param>
</ParamTable>

## Returns

A new table that includes all the original columns and one hidden row format column. The UI applies it to each row and does not display it as a data column.

## When to use `formatRowWhere`

Use `formatRowWhere` to color entire rows that satisfy one condition with one color. To color one column instead, use [`formatColumnWhere`](./format-column-where.md). To choose among several row colors, use one [ternary](../../../how-to-guides/ternary-if-how-to.md) with `*` as the column name in [`formatColumns`](./format-columns.md), as shown in [Advanced row formatting](../../../how-to-guides/format-columns.md#advanced-row-formatting).

## Examples

The following example uses `formatRowWhere` to color the table's fourth row red. The example sets column `X` to the [`ii`](../../query-language/variables/special-variables.md) special variable, which holds each row's index starting at 0, so `X == 3` is `true` only for the fourth row.

```groovy order=result,source
source = emptyTable(8).update("X = ii")

result = source.formatRowWhere("X == 3", "RED")
```

On a ticking table, such as one from [`timeTable`](../create/timeTable.md), the condition uses each row's current values, so the coloring stays current as rows are added and modified.

## Related documentation

- [How to apply color formatting to columns in a table](../../../how-to-guides/format-columns.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [How to `select`, `view`, and `update` data](../../../how-to-guides/use-select-view-update.md)
- [Use the ternary conditional operator in query strings](../../../how-to-guides/ternary-if-how-to.md)
- [`dropColumnFormats`](./dropColumnFormats.md)
- [`emptyTable`](../create/emptyTable.md)
- [`formatColumns`](./format-columns.md)
- [`formatColumnWhere`](./format-column-where.md)
- [GUI functions](../../query-language/query-library/auto-imported/gui.md)
- [Named colors](./named-colors.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`timeTable`](../create/timeTable.md)
- [`update`](../select/update.md)
- [`formatRowWhere` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#formatRowWhere(java.lang.String,java.lang.String))
- [`Color` Javadoc](/core/javadoc/io/deephaven/gui/color/Color.html)
