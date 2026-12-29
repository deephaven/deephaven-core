---
title: dropColumns
---

The `dropColumns` method creates a table with the same number of rows as the source table but omits the columns named in `columnNames`. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```groovy syntax
table.dropColumns(columnNames...)
table.dropColumns(columnNames)
```

## Parameters

<ParamTable>
<Param name="columnNames" type="String...">

The columns to omit from the new table. Every named column must exist in the source table; otherwise, `dropColumns` throws a [`NoSuchColumnException`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html). If no columns are named, the method returns the source table unchanged.

</Param>
<Param name="columnNames" type="Collection<String>">

The columns to omit from the new table, as a collection of column names. The same rules apply as for the `String...` overload.

</Param>
<Param name="columnNames" type="ColumnName...">

The columns to omit from the new table, as [`ColumnName`](https://deephaven.io/core/javadoc/io/deephaven/api/ColumnName.html) objects - for example, `ColumnName.of("B")`. The same rules apply as for the `String...` overload.

</Param>
</ParamTable>

## Returns

A new table that includes the same number of rows as the source table, with the specified columns omitted.

## Examples

The following example drops columns `B` and `D` from `source`, so `result` contains only columns `A` and `C`.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3)
)

result = source.dropColumns("B", "D")
```

## Related documentation

- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md#drop-columns-from-a-table)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Choose the right column selection method](../../../how-to-guides/use-select-view-update.md#choose-the-right-column-selection-method)
- [`select`](./select.md)
- [`view`](./view.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/TableOperations.html#dropColumns(java.lang.String...))
- [`ColumnName` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/ColumnName.html)
- [`NoSuchColumnException` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html)
