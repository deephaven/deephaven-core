---
title: renameColumns
---

The `renameColumns` method creates a new table with the specified columns renamed. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```groovy syntax
table.renameColumns(pairs...)
table.renameColumns(pairs)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

Columns to rename in the new table. Each rename uses the syntax `"X = Y"`, which renames source column `Y` to `X`.

- All renames apply simultaneously, so `"A = B", "B = A"` swaps two columns.
- The result keeps the original column order. Each renamed column stays in the position of its source column.
- `renameColumns` throws an `IllegalArgumentException` if a source column does not exist, or if a source or destination column appears more than once.

</Param>
<Param name="pairs" type="Collection<Pair>">

Columns to rename in the new table, as [`Pair`](https://deephaven.io/core/javadoc/io/deephaven/api/Pair.html) objects. Each `Pair` renames its input column to its output column. For example, `Pair.of(ColumnName.of("Y"), ColumnName.of("X"))`, which takes two [`ColumnName`](https://deephaven.io/core/javadoc/io/deephaven/api/ColumnName.html) objects, and `Pair.parse("X = Y")` both rename source column `Y` to `X`, and `Pair.from("X = Y", "A = B")` returns a list of `Pair` objects. The same rules apply as for the `String...` overload.

</Param>
</ParamTable>

> [!IMPORTANT]
> If a new column name matches an existing column that the same call does not also rename, `renameColumns` silently replaces the existing column.

## Returns

A new table with the specified columns renamed.

## Examples

The following example renames columns `A` and `C`:

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

result = source.renameColumns("Fruit = A", "Type = C")
```

The following example makes the same renames with a collection of `Pair` objects:

```groovy order=source,result
import io.deephaven.api.ColumnName
import io.deephaven.api.Pair

source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

pairs = [
    Pair.of(ColumnName.of("A"), ColumnName.of("Fruit")),
    Pair.of(ColumnName.of("C"), ColumnName.of("Type")),
]

result = source.renameColumns(pairs)
```

The following example swaps the names of columns `B` and `D`. Because the renames are simultaneous, neither column replaces the other. The data in each column stays in place and only the names change, so the result has columns `A`, `D`, `C`, and `B`:

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

result = source.renameColumns("B = D", "D = B")
```

The following example renames column `C` to `A`. Because `A` already exists and the call does not rename it, the renamed `C` column silently replaces it. The renamed column keeps the position of `C`, so the result has columns `B`, `A`, and `D`:

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

result = source.renameColumns("A = C")
```

## Rename every column with a function

To rename every column with a function instead of listing renames, use [`renameAllColumns`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#renameAllColumns(java.util.function.UnaryOperator)), which takes a closure from the old name to the new name. It applies the same simultaneous-rename and column-order rules, and throws an `IllegalArgumentException` if the function returns the same new name for more than one column.

The following example adds the prefix `Src` to every column name, so the result has columns `SrcA`, `SrcB`, `SrcC`, and `SrcD`:

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

result = source.renameAllColumns { name -> "Src" + name }
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#renameColumns(java.lang.String...))
- [`ColumnName` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/ColumnName.html)
- [`Pair` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/Pair.html)
- [`renameAllColumns` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#renameAllColumns(java.util.function.UnaryOperator))
