---
title: selectDistinct
---

The `selectDistinct` method creates a new table that contains one row for each unique combination of values in a set of key columns.

If the source table is [refreshing](../../../conceptual/table-types.md), the result updates with it: a new combination adds a row, and a combination's row is removed when the last source row with that combination is removed. If the source is a [blink](../../../conceptual/table-types.md#specialization-3-blink) table, rows that leave the source do not remove combinations, so the result holds every combination from the rows the source holds when `selectDistinct` is called and from every later update.

## When to use

Use `selectDistinct` to list the unique combinations of key values. To also count the rows that have each combination, use [`countBy`](../group-and-aggregate/countBy.md) instead.

## Syntax

```groovy syntax
table.selectDistinct()
table.selectDistinct(columns...)
table.selectDistinct(Collection<? extends Selectable> columns)
```

## Parameters

<ParamTable>
<Param name="columns" type="String...">

The key columns. Each entry is a column name, such as `"A"`, or a [formula](../../../how-to-guides/formulas.md) that computes a new column, such as `"Length = A.length()"`. Call `selectDistinct` with no arguments to use all columns.

</Param>
<Param name="columns" type="Collection<? extends Selectable>">

The key columns, as [`Selectable`](/core/javadoc/io/deephaven/api/Selectable.html) objects. This form takes `Selectable` objects, not strings. To pass column names or formulas that you build as a list of strings, spread the list into the `String...` form, for example `source.selectDistinct(*keys)`.

</Param>
</ParamTable>

## Returns

A new table that contains only the key columns, with one row for each distinct combination of their values.

## Examples

The following example returns the distinct values of column `A`.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "grape"),
    intCol("B", 1, 1, 2, 2, 3, 3),
)

result = source.selectDistinct("A")
```

The following example returns the distinct combinations of values in columns `A` and `B`. Because `source` has no other columns, calling `selectDistinct` with no arguments returns the same result.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "grape"),
    intCol("B", 1, 2, 2, 2, 3, 3),
)

result = source.selectDistinct("A", "B")
```

`apple` appears with two different values of `B`, so the result has a row for each pair.

The following example uses a [formula](../../../how-to-guides/formulas.md) to compute the length of each string in column `A`, and then returns the distinct lengths. `"apple"` and `"grape"` both have five characters, so the result has three rows.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "grape"),
    intCol("B", 1, 1, 2, 2, 3, 3),
)

result = source.selectDistinct("Length = A.length()")
```

The following example passes the same formula as a [`Selectable`](/core/javadoc/io/deephaven/api/Selectable.html) object. [`Selectable.parse`](/core/javadoc/io/deephaven/api/Selectable.html#parse(java.lang.String)) turns the formula string into a `Selectable`, and the list of `Selectable` objects uses the `Collection<? extends Selectable>` form of `selectDistinct`.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "grape"),
    intCol("B", 1, 1, 2, 2, 3, 3),
)

result = source.selectDistinct([Selectable.parse("Length = A.length()")])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Formulas](../../../how-to-guides/formulas.md)
- [`countBy`](../group-and-aggregate/countBy.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`selectDistinct` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#selectDistinct(java.lang.String...))
- [`Selectable` Javadoc](/core/javadoc/io/deephaven/api/Selectable.html)
