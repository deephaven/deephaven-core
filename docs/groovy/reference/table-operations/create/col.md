---
title: col
---

The `col` method creates a column from the values passed. The column's type comes from the type of the array that holds the values. An array of a boxed numeric or character type, such as `Integer[]`, produces a column of the matching primitive type, such as `int`. Any other array, including a `Boolean[]`, produces a column of its element type, such as `String` for a `String[]`.

> [!NOTE]
> This method is commonly used with [`newTable`](./newTable.md) to create tables.

> [!CAUTION]
> When a Groovy script lists the values directly, as in `col("Values", 1, 2, 3)`, Groovy passes them as an `Object[]`, so the column's type is `Object`, even when every value has the same type. To create a column with data of one type, use the corresponding specialized method (for example, [`intCol`](./intCol.md) for ints). For a type with no specialized method, pass a typed array. For example, `col("Values", [[1, 2] as int[], [3] as int[]] as int[][])` creates an `int[]` column.

## Syntax

```groovy syntax
col(String name, T... data)
```

## Parameters

<ParamTable>
<Param name="name" type="String">

The name of the new column.

</Param>
<Param name="data" type="T...">

The column values.

</Param>
</ParamTable>

## Returns

A [`ColumnHolder`](/core/javadoc/io/deephaven/engine/table/impl/util/ColumnHolder.html).

## Example

The following example uses [`newTable`](./newTable.md) to create a table with a single `Object` column named `Values`, which holds values of different types.

```groovy
result = newTable(
    col("Values", "a", 1, -5.5)
)
```

## Related documentation

- [Create static tables](../../../how-to-guides/new-and-empty-table.md#newtable)
- [`intCol`](./intCol.md)
- [`newTable`](./newTable.md)
- [`ColumnHolder` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/ColumnHolder.html)
- [`TableTools.col` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#col(java.lang.String,T...))
