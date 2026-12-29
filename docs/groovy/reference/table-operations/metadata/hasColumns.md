---
title: hasColumns
---

The `hasColumns` method checks whether a table contains all of the given column names.

## Syntax

```groovy syntax
source.hasColumns(columnNames...)
source.hasColumns(columnNames)
```

## Parameters

<ParamTable>
<Param name="columnNames" type="String...">

The column name(s).

</Param>
<Param name="columnNames" type="Collection<String>">

The column name(s).

</Param>
</ParamTable>

## Returns

A boolean value that is `true` if the table contains all of the provided column names, or `false` if the table lacks _any_ of them.

## Example

The following example checks for the existence of certain column names in a table with three columns. The first four calls pass column names as varargs. The second and fourth calls return `false` because `NotAColumnName` and `NotAName` are not columns in the table. The last call passes the names from the third call as a list, which uses the `Collection<String>` overload.

```groovy order=:log
source = newTable(
    stringCol("Title", "content"),
    stringCol("ColumnName", "column_content"),
    stringCol("AnotherColumn", "string"),
)

println source.hasColumns("Title")
println source.hasColumns("NotAColumnName")
println source.hasColumns("Title", "ColumnName")
println source.hasColumns("Title", "NotAName")
println source.hasColumns(["Title", "ColumnName"])
```

## Related documentation

- [Access table metadata](../../../how-to-guides/metadata.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [`newTable`](../create/newTable.md)
- [`hasColumns(String...)` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#hasColumns(java.lang.String...))
- [`hasColumns(Collection<String>)` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#hasColumns(java.util.Collection))
