---
title: whereNotIn
---

The `whereNotIn` method returns a new table containing the rows of the source table whose values in the matched columns **do not** appear together in any single row of the filter table. The source table is the table that `whereNotIn` is called on. The filter table is the table passed as `rightTable`. The result updates when the source table changes or when the set of values in the filter table changes.

## Syntax

```groovy syntax
table.whereNotIn(rightTable, columnsToMatch...)
table.whereNotIn(rightTable, columnsToMatch)
```

## Parameters

<ParamTable>
<Param name="rightTable" type="Table">

The filter table, which contains the set of values to filter on.

</Param>
<Param name="columnsToMatch" type="String...">

The columns to match between the two tables, as one or more [strings](../../query-language/types/strings.md).

- `"X"` matches on the same column name.
- `"X = Y"` matches columns with different names. `X` is the source table column, and `Y` is the filter table column.

With a single matched column, `whereNotIn` matches values the same way as the [`not in`](../../query-language/match-filters/not-in.md) match filter, except for `BigDecimal` values. `whereNotIn` matches two `BigDecimal` values only if they have the same scale, so `5.0` does not match `5.00`.

When `columnsToMatch` names more than one column, `whereNotIn` excludes a source row only if its values for all of the matched columns appear together in a single row of the filter table.

Each pair of matched columns must have the same data type. An [`Instant`](../../query-language/types/date-time.md#instant) column can also match a `long` column that holds nanoseconds since the epoch.

</Param>
<Param name="columnsToMatch" type="Collection<? extends JoinMatch>">

A collection of [`JoinMatch`](/core/javadoc/io/deephaven/api/JoinMatch.html) objects specifying the columns to match between the two tables. [`JoinMatch.from`](/core/javadoc/io/deephaven/api/JoinMatch.html#from(java.lang.String...)) creates this collection from the same strings that the `String...` form accepts. The matching rules for the `String...` form, including the multi-column and data type rules, apply to this form too.

</Param>
</ParamTable>

## Returns

A new table containing the rows of the source table whose values in the matched columns **do not** appear together in any single row of the filter table.

## When to use `whereNotIn`

Use `whereNotIn` when the values to exclude come from another table, especially one that can change. Use the [`not in`](../../query-language/match-filters/not-in.md) match filter when the values to exclude are a fixed list written in a [`where`](./where.md) filter string.

A changing filter table has a cost, so `whereNotIn` works best when the filter table changes infrequently. Each time the set of values in the filter table changes, `whereNotIn` re-evaluates the source rows whose result can change:

- When values are added, it re-evaluates the source rows that are in the result.
- When values are removed, it re-evaluates the source rows that are not in the result.
- When values are added and removed in the same update, it re-evaluates every source row.

A [data index](../../../how-to-guides/data-indexes.md) on the source table's match columns can speed up this re-evaluation when each key value appears in many source rows.

If the filter table is a [blink table](../../../conceptual/table-types.md#specialization-3-blink), values never leave the set, so `whereNotIn` excludes every value the filter table has held.

## Examples

The following example keeps only the rows of `source` whose `Color` value does not appear in the `Colors` column of `filterTable`.

```groovy order=source,filterTable,result
source = newTable(
    stringCol("Letter", "A", "C", "F", "B", "E", "D", "A"),
    intCol("Number", NULL_INT, 2, 1, NULL_INT, 4, 5, 3),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink", "blue"),
    intCol("Code", 12, 13, 11, 10, 16, 14, NULL_INT),
)

filterTable = newTable(
    stringCol("Colors", "blue", "red", "purple", "white")
)

result = source.whereNotIn(filterTable, "Color = Colors")
```

The following example matches on two columns. `whereNotIn` excludes a row of `source` only if its `Color` and `Code` values appear together in a single row of `filterTable`. Only the `red`/`12` row matches a filter row on both columns, so the result contains every other source row. The result keeps the `purple` row, whose `Code` is `10`, because `purple` and `10` appear in different rows of `filterTable`.

```groovy order=source,filterTable,result
source = newTable(
    stringCol("Letter", "A", "C", "F", "B", "E", "D", "A"),
    intCol("Number", NULL_INT, 2, 1, NULL_INT, 4, 5, 3),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink", "blue"),
    intCol("Code", 12, 13, 11, 10, 16, 14, NULL_INT),
)

filterTable = newTable(
    stringCol("Colors", "blue", "red", "purple", "white"),
    intCol("Codes", 10, 12, 14, 16)
)

result = source.whereNotIn(filterTable, "Color = Colors", "Code = Codes")
```

The following example filters a [ticking](../../../conceptual/table-update-model.md) source table, created with [`timeTable`](../create/timeTable.md), against a static filter table. The source cycles its `Color` value through `red`, `blue`, and `green` by using the [`ii`](../../query-language/variables/special-variables.md) row index. As new rows tick into `source`, `result` drops the rows whose `Color` is `red` or `blue` and keeps the `green` rows.

```groovy ticking-table order=null
source = timeTable("PT1s").update("Color = ii % 3 == 0 ? `red` : ii % 3 == 1 ? `blue` : `green`")
filterTable = newTable(stringCol("Colors", "red", "blue"))

result = source.whereNotIn(filterTable, "Color = Colors")
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [Data indexes](../../../how-to-guides/data-indexes.md)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Date-time types](../../query-language/types/date-time.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`not in`](../../query-language/match-filters/not-in.md)
- [Nulls](../../query-language/types/nulls.md)
- [Special variables and constants](../../query-language/variables/special-variables.md)
- [`stringCol`](../create/stringCol.md)
- [Strings](../../query-language/types/strings.md)
- [`timeTable`](../create/timeTable.md)
- [`update`](../select/update.md)
- [`where`](./where.md)
- [`whereIn`](./where-in.md)
- [`JoinMatch` Javadoc](/core/javadoc/io/deephaven/api/JoinMatch.html)
- [`JoinMatch.from` Javadoc](/core/javadoc/io/deephaven/api/JoinMatch.html#from(java.lang.String...))
- [`whereNotIn` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#whereNotIn(TABLE,java.lang.String...))
